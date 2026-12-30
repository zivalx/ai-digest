"""
/health/deep: the shape the zivalx-ops watchdog reads, and the feeder-age logic.

    {"status": "ok" | "degraded" | "down", "checks": {name: {"ok": bool, "detail": str}}}
"""
import json
import uuid
from datetime import datetime, timedelta, timezone

import connectors
import pytest
from connectors.common.guard import reset_registry
from connectors.common.status import InMemoryStatusStore, SourceState, SourceStatus

from src.config import FeederSettings, get_settings
from src.health import deep_health, status_code_for
from src.models import Cycle, ExtractedMention, SourceConfig
from src.models.cycle import CycleStatus

NOW = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
INTERVAL = 6 * 3600
LIMIT = 2 * INTERVAL + 1800  # a missed tick is fine, two are not


def _settings(enabled=True, interval=INTERVAL, critical=""):
    return FeederSettings(
        trender_base_url="http://trender-app:8000", trender_ingest_token=None,
        anthropic_model="m", xai_model="x", deepseek_model="d", llm_providers="anthropic",
        feeder_interval_seconds=interval, feeder_enabled=enabled,
        health_critical_sources=critical,
    )


async def _source(session_factory, enabled=True, purpose="finance"):
    async with session_factory() as db:
        db.add(SourceConfig(id=uuid.uuid4(), name="F", source_type="youtube", credential_ref="X",
                            collect_spec={}, purpose=purpose, enabled=enabled))
        await db.commit()


async def _cycle(session_factory, age, status=CycleStatus.COMPLETED, stats=None, name="finance-feeder:F"):
    done = NOW - age
    async with session_factory() as db:
        db.add(Cycle(name=name, status=status, started_at=done - timedelta(minutes=5),
                     completed_at=done, config_snapshot={"stats": stats} if stats else {}))
        await db.commit()


async def _mention(session_factory, age, response=None, pushed=False):
    async with session_factory() as db:
        cycle = Cycle(name="finance-feeder:F", status=CycleStatus.COMPLETED, config_snapshot={})
        db.add(cycle)
        await db.commit()
        db.add(ExtractedMention(
            cycle_id=cycle.id, symbol="NVDA", citation_json={}, dedupe_key=str(uuid.uuid4()),
            pushed_to_trender=pushed, trender_response=response, created_at=NOW - age))
        await db.commit()


def _loader(*statuses):
    async def load():
        return list(statuses)
    return load


async def _health(session_factory, **kw):
    return await deep_health(
        session_factory=session_factory, settings=kw.pop("settings", _settings()),
        now=NOW, started_at=kw.pop("started_at", NOW - timedelta(days=3)),
        sources_loader=kw.pop("sources_loader", _loader()))


def _failing(result):
    return sorted(n for n, c in result["checks"].items() if not c["ok"])


@pytest.mark.asyncio
async def test_shape_is_what_the_watchdog_reads(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(hours=1))
    result = await _health(session_factory)
    assert result["status"] == "ok"
    assert set(result["checks"]) == {"database", "feeder", "extraction", "push", "standby", "sources"}
    for check in result["checks"].values():
        assert isinstance(check["ok"], bool) and isinstance(check["detail"], str)
    assert status_code_for(result) == 200


@pytest.mark.asyncio
async def test_recent_cycle_is_ok_and_one_missed_tick_is_still_ok(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(seconds=LIMIT - 60))
    assert (await _health(session_factory))["status"] == "ok"


@pytest.mark.asyncio
async def test_two_missed_ticks_is_degraded_not_down(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(seconds=LIMIT + 60))
    result = await _health(session_factory)
    assert result["status"] == "degraded"
    assert _failing(result) == ["feeder"]
    assert status_code_for(result) == 200


@pytest.mark.asyncio
async def test_failed_cycles_do_not_count_as_fresh(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(days=2))
    await _cycle(session_factory, timedelta(minutes=10), status=CycleStatus.FAILED)
    assert _failing(await _health(session_factory)) == ["feeder"]


@pytest.mark.asyncio
async def test_backfill_cycles_do_not_count_as_feeder_cycles(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(minutes=10), name="finance-backfill:F")
    assert _failing(await _health(session_factory)) == ["feeder"]


@pytest.mark.asyncio
async def test_no_cycle_yet_is_ok_right_after_start_and_degraded_later(session_factory):
    await _source(session_factory)
    fresh = await _health(session_factory, started_at=NOW - timedelta(minutes=20))
    assert fresh["status"] == "ok" and "starting" in fresh["checks"]["feeder"]["detail"]
    old = await _health(session_factory, started_at=NOW - timedelta(seconds=LIMIT + 60))
    assert _failing(old) == ["feeder"]


@pytest.mark.asyncio
async def test_old_cycle_but_just_restarted_gets_a_grace_period(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(days=4))
    result = await _health(session_factory, started_at=NOW - timedelta(minutes=10))
    assert result["status"] == "ok"


@pytest.mark.asyncio
async def test_feeder_disabled_or_no_sources_is_not_a_fault(session_factory):
    off = await _health(session_factory, settings=_settings(enabled=False))
    assert off["status"] == "ok" and "disabled" in off["checks"]["feeder"]["detail"]

    none = await _health(session_factory)  # enabled, but no finance source configured
    assert none["status"] == "ok" and "no finance" in none["checks"]["feeder"]["detail"]


@pytest.mark.asyncio
async def test_disabled_and_general_sources_do_not_count(session_factory):
    await _source(session_factory, enabled=False)
    await _source(session_factory, purpose="general")
    assert (await _health(session_factory))["status"] == "ok"


@pytest.mark.asyncio
async def test_limit_follows_the_configured_interval(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(hours=3))
    fast = await _health(session_factory, settings=_settings(interval=600))  # limit 1800 s
    assert _failing(fast) == ["feeder"]


@pytest.mark.asyncio
async def test_extraction_check_flags_a_cycle_where_every_item_failed(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(hours=1), stats={"new": 4, "extraction_failed": 4})
    assert _failing(await _health(session_factory)) == ["extraction"]

    await _cycle(session_factory, timedelta(minutes=5), stats={"new": 4, "extraction_failed": 1})
    assert (await _health(session_factory))["status"] == "ok"  # the latest cycle is what counts


@pytest.mark.asyncio
async def test_push_check_flags_old_unpushed_mentions(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(hours=1))
    await _mention(session_factory, timedelta(seconds=LIMIT + 60), response="error: boom")
    assert _failing(await _health(session_factory)) == ["push"]


@pytest.mark.asyncio
async def test_push_check_ignores_recent_pushed_refused_and_given_up_rows(session_factory):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(hours=1))
    await _mention(session_factory, timedelta(minutes=30), response="error: x")           # recent
    await _mention(session_factory, timedelta(days=2), pushed=True, response="{'ok': 1}")  # delivered
    await _mention(session_factory, timedelta(days=2), response="error: trender returned 422: bad")
    await _mention(session_factory, timedelta(days=30), response="error: x")              # given up
    assert (await _health(session_factory))["status"] == "ok"


@pytest.mark.asyncio
async def test_database_down_still_reports_sources_skipped():
    class Broken:
        def __call__(self):
            return self

        async def __aenter__(self):
            raise ConnectionRefusedError("db gone")

        async def __aexit__(self, *a):
            return False

    async def never():
        raise AssertionError("sources must not be loaded while the database is down")

    result = await deep_health(session_factory=Broken(), settings=_settings(), now=NOW, started_at=NOW,
                               sources_loader=never)
    assert result["status"] == "down"
    assert _failing(result) == ["database"]
    assert status_code_for(result) == 503
    assert "db gone" not in str(result)  # no error text leaks to the unauthenticated caller
    assert result["checks"]["sources"] == {"ok": True, "detail": "skipped, database down"}
    assert result["sources"] == []


# --- standby (collector contract, Step 2): shown, never degrading -----------------------------

def _standby_settings(**kw):
    from dataclasses import replace
    return replace(_settings(), track_record_standby_enabled=True, llm_daily_budget_usd=1.0, **kw)


@pytest.mark.asyncio
async def test_standby_is_reported_disabled_by_default(session_factory):
    result = await _health(session_factory)
    assert result["checks"]["standby"] == {"ok": True, "detail": "standby: disabled"}


@pytest.mark.asyncio
async def test_standby_state_idle_covering_and_budget_reached_never_degrade(session_factory, monkeypatch):
    from src.models import LlmDailySpend
    from src.services import standby_service

    monkeypatch.setattr(standby_service, "_LAST_STATE", {"state": "idle", "channels": [], "at": None})
    result = await _health(session_factory, settings=_standby_settings())
    assert result["checks"]["standby"]["detail"].startswith("standby: idle")

    monkeypatch.setattr(standby_service, "_LAST_STATE",
                        {"state": "covering", "channels": ["telegram:NoamGil"], "at": NOW})
    result = await _health(session_factory, settings=_standby_settings())
    assert result["checks"]["standby"]["ok"] is True
    assert result["checks"]["standby"]["detail"].startswith("standby: covering telegram:NoamGil")

    async with session_factory() as db:  # today's spend reached the cap (e.g. after a restart)
        db.add(LlmDailySpend(day=NOW.strftime("%Y-%m-%d"), usd=1.0, input_tokens=1, items=1))
        await db.commit()
    result = await _health(session_factory, settings=_standby_settings())
    assert result["checks"]["standby"]["ok"] is True
    assert result["checks"]["standby"]["detail"].startswith("standby: budget reached")
    assert "$1.00 of $1.00" in result["checks"]["standby"]["detail"]


# --- collector sources (breaker state): shown, degrading only when marked critical -------------

def _status(source, state=SourceState.OK, **kw):
    return SourceStatus(source=source, state=state, **kw)


@pytest.mark.asyncio
async def test_sources_ok_when_all_ok(session_factory):
    result = await _health(session_factory, sources_loader=_loader(_status("gnews"), _status("telegram")))
    assert result["checks"]["sources"] == {"ok": True, "detail": "2 source(s), all ok"}
    assert result["status"] == "ok"


@pytest.mark.asyncio
async def test_non_critical_cooling_down_source_is_reported_but_ok(session_factory):
    until = NOW + timedelta(hours=1, minutes=5)
    gnews = _status("gnews", SourceState.COOLING_DOWN, last_success_at=NOW - timedelta(hours=2),
                    last_failure_class="rate_limited", last_failure_at=NOW,
                    consecutive_failures=3, cooldown_until=until)
    result = await _health(session_factory, sources_loader=_loader(gnews))
    assert result["checks"]["sources"] == {"ok": True, "detail": "gnews: cooling_down until 13:05Z"}
    assert result["status"] == "ok"
    assert result["sources"] == [{
        "source": "gnews", "state": "cooling_down", "critical": False,
        "last_success_at": "2026-11-25T10:00:00+00:00",
        "last_failure_class": "rate_limited",
        "last_failure_at": "2026-11-25T12:00:00+00:00",
        "consecutive_failures": 3,
        "cooldown_until": "2026-11-25T13:05:00+00:00",
    }]


@pytest.mark.asyncio
async def test_non_ok_sources_are_listed_by_name(session_factory):
    result = await _health(session_factory, sources_loader=_loader(
        _status("youtube", SourceState.DOWN, consecutive_failures=1),
        _status("reddit"),
        _status("gnews", SourceState.COOLING_DOWN),  # no known end
    ))
    assert result["checks"]["sources"]["detail"] == "gnews: cooling_down; youtube: down"
    assert [s["source"] for s in result["sources"]] == ["gnews", "reddit", "youtube"]


@pytest.mark.asyncio
async def test_critical_source_cooling_down_degrades(session_factory):
    result = await _health(
        session_factory, settings=_settings(critical=" Gnews , twitter"),
        sources_loader=_loader(_status("gnews", SourceState.COOLING_DOWN, consecutive_failures=3),
                               _status("twitter")))
    assert result["checks"]["sources"] == {"ok": False, "detail": "gnews: cooling_down"}
    assert result["sources"][0]["critical"] is True
    assert result["status"] == "degraded"
    assert status_code_for(result) == 200


@pytest.mark.asyncio
async def test_critical_source_with_one_failure_is_listed_but_does_not_degrade(session_factory):
    result = await _health(
        session_factory, settings=_settings(critical="gnews"),
        sources_loader=_loader(_status("gnews", SourceState.DOWN, consecutive_failures=1)))
    assert result["checks"]["sources"] == {"ok": True, "detail": "gnews: down"}
    assert result["sources"][0]["critical"] is True
    assert result["status"] == "ok"


@pytest.mark.asyncio
async def test_critical_name_without_a_status_is_listed_but_does_not_degrade(session_factory):
    result = await _health(
        session_factory, settings=_settings(critical="Twitter, telegram,,gnews"),
        sources_loader=_loader(_status("gnews")))
    assert result["checks"]["sources"] == {
        "ok": True, "detail": "telegram: no status; twitter: no status"}
    assert [s["source"] for s in result["sources"]] == ["gnews"]
    assert result["status"] == "ok"


@pytest.mark.asyncio
async def test_critical_name_is_listed_when_no_source_has_a_status(session_factory):
    result = await _health(session_factory, settings=_settings(critical="gnews"))
    assert result["checks"]["sources"] == {"ok": True, "detail": "gnews: no status"}
    assert result["status"] == "ok"


@pytest.mark.asyncio
async def test_sources_never_include_error_text(session_factory):
    result = await _health(session_factory, sources_loader=_loader(
        _status("gnews", SourceState.DOWN, last_error="secret-ish", consecutive_failures=1)))
    assert result["sources"]
    assert "secret-ish" not in json.dumps(result)


@pytest.mark.asyncio
async def test_no_sources_yet(session_factory):
    result = await _health(session_factory)
    assert result["checks"]["sources"] == {"ok": True, "detail": "no breaker-guarded source used yet"}
    assert result["sources"] == []


@pytest.mark.asyncio
async def test_sources_check_survives_a_failing_loader(session_factory):
    async def broken():
        raise RuntimeError("store gone")

    result = await _health(session_factory, sources_loader=broken)
    assert result["checks"]["sources"] == {"ok": True, "detail": "source status unavailable"}
    assert result["sources"] == []
    assert result["status"] == "ok"
    assert "store gone" not in json.dumps(result)


@pytest.mark.asyncio
async def test_sources_come_from_the_collectors_registry_by_default(session_factory):
    reset_registry()
    store = InMemoryStatusStore()
    await store.save(_status("gnews", consecutive_failures=1))
    connectors.configure(store=store)
    try:
        result = await deep_health(session_factory=session_factory, settings=_settings(), now=NOW,
                                   started_at=NOW)
    finally:
        reset_registry()
    assert result["checks"]["sources"]["detail"] == "gnews: down"


def test_critical_sources_come_from_the_environment(monkeypatch):
    monkeypatch.delenv("HEALTH_CRITICAL_SOURCES", raising=False)
    assert get_settings().health_critical_sources == ""
    monkeypatch.setenv("HEALTH_CRITICAL_SOURCES", "gnews,twitter")
    assert get_settings().health_critical_sources == "gnews,twitter"


@pytest.mark.asyncio
@pytest.mark.parametrize("stats,failing", [
    ({"new": 2, "extraction_failed": 0, "no_text": 2}, []),           # nothing went to the LLM
    ({"new": 2, "extraction_failed": 1, "no_text": 1}, ["extraction"]),  # all that did was lost
])
async def test_items_without_text_are_not_llm_errors(session_factory, stats, failing):
    await _source(session_factory)
    await _cycle(session_factory, timedelta(minutes=5), stats=stats)
    result = await _health(session_factory)
    assert _failing(result) == failing
    assert "without text" in str(result)
