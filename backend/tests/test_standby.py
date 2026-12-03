"""
Server standby (Step 2 of the collector contract): each feeder tick, collect the allowed channels
trender reports stale, as collector "server", under a daily LLM budget; do nothing when the Mac
runner keeps them fresh. Fakes only.
"""
from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy import select

from collector_fakes import (
    NOW, FakeExtraction, FakeOrchestrator, FakeTrender, add_config, feeder, freshness_entry,
    tg_message,
)
from src.config import FeederSettings
from src.models import LlmDailySpend
from src.services import standby_service
from src.services.llm_budget import DailyBudget, estimate_item_cost
from src.services.standby_service import StandbyService, is_stale, standby_allows
from src.services.trender_client import TrenderPushError

RATE = 3.0  # USD per million input tokens


def _settings(**kw):
    base = FeederSettings(
        trender_base_url="http://t", trender_ingest_token=None, anthropic_model="m",
        xai_model="x", deepseek_model="d", llm_providers="anthropic",
        feeder_interval_seconds=21600, feeder_enabled=True,
        track_record_standby_enabled=True, track_record_standby_channels="telegram:NoamGil",
        track_record_standby_stale_hours=36.0, llm_daily_budget_usd=1.0, llm_usd_per_mtok=RATE,
    )
    return replace(base, **kw)


def _standby(session_factory, orchestrator, trender, extraction=None, **settings):
    fd = feeder(session_factory, orchestrator, extraction or FakeExtraction(), trender)
    return StandbyService(fd, settings=_settings(**settings), trender_client=trender,
                          now=lambda: NOW)


STALE = NOW - timedelta(hours=50)
FRESH = NOW - timedelta(hours=3)


# --- rules ------------------------------------------------------------------------------------

def test_staleness_uses_the_standby_hours_and_trender_only_without_history():
    assert is_stale(freshness_entry(last_ok_at=STALE), NOW, 36)
    assert not is_stale(freshness_entry(last_ok_at=FRESH, stale=True), NOW, 36)
    assert is_stale(freshness_entry(last_ok_at=NOW - timedelta(hours=30)), NOW, 24)
    assert is_stale(freshness_entry(stale=True), NOW, 36)      # no run yet, past trender's grace
    assert not is_stale(freshness_entry(stale=False), NOW, 36)  # no run yet, brand-new install


def test_allowed_channels_list_and_star():
    assert standby_allows("telegram:NoamGil, youtube:Joseph Carlson After Hours",
                          "telegram", "noamgil")
    assert standby_allows("telegram:NoamGil, youtube:Joseph Carlson After Hours",
                          "youtube", "Joseph Carlson After Hours")
    assert not standby_allows("telegram:NoamGil", "youtube", "NoamGil")
    assert not standby_allows("", "telegram", "NoamGil")
    assert standby_allows("*", "youtube", "anything")


# --- ticks ------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_only_allowed_stale_channels_are_collected_as_server(session_factory):
    # The server's configs may be switched off for the regular feeder; standby still uses them.
    await add_config(session_factory, channels=("NoamGil", "Other"), enabled=False)
    await add_config(session_factory, name="YT", source_type="youtube", channels=("@jcah",))
    orch = FakeOrchestrator({"NoamGil": [tg_message(1)], "Other": [tg_message(9, "Other")]})
    trender = FakeTrender(channels=[
        freshness_entry("NoamGil", last_ok_at=STALE),
        freshness_entry("Other", last_ok_at=STALE),                       # stale, not allowed
        freshness_entry("jcah", source="youtube", last_ok_at=FRESH),      # allowed, fresh
    ])
    svc = _standby(session_factory, orch, trender,
                   track_record_standby_channels="telegram:NoamGil,youtube:jcah")
    runs = await svc.tick()

    assert [c["spec"]["channels"] for c in orch.calls] == [["NoamGil"]]
    assert [(r["collector"], r["channel"], r["status"]) for r in trender.runs] == [
        ("server", "NoamGil", "ok")]
    assert trender.runs[0]["item_ids"] == ["noamgil:1"]
    assert len(runs) == 1
    assert svc.state == {"state": "covering", "channels": ["telegram:NoamGil"]}
    assert standby_service.last_state()["state"] == "covering"


@pytest.mark.asyncio
async def test_goes_idle_when_the_mac_has_posted(session_factory):
    await add_config(session_factory)
    orch = FakeOrchestrator([tg_message(1)])
    trender = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=FRESH)])
    svc = _standby(session_factory, orch, trender)
    assert await svc.tick() == []
    assert orch.calls == [] and trender.runs == [] and trender.lookups == []
    assert svc.state == {"state": "idle", "channels": []}


@pytest.mark.asyncio
async def test_disabled_standby_does_not_even_ask_trender(session_factory):
    trender = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=STALE)])
    svc = _standby(session_factory, FakeOrchestrator([]), trender,
                   track_record_standby_enabled=False)
    assert await svc.tick() == []
    assert trender.freshness_calls == 0 and svc.state["state"] == "disabled"


@pytest.mark.asyncio
async def test_trender_unreachable_means_no_collection(session_factory):
    await add_config(session_factory)
    orch = FakeOrchestrator([tg_message(1)])
    trender = FakeTrender(freshness_error=TrenderPushError("down"))
    assert await _standby(session_factory, orch, trender).tick() == []
    assert orch.calls == []


@pytest.mark.asyncio
async def test_stale_channel_without_a_source_config_is_skipped(session_factory):
    orch = FakeOrchestrator([tg_message(1)])
    trender = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=STALE)])
    svc = _standby(session_factory, orch, trender)
    assert await svc.tick() == []
    assert orch.calls == [] and svc.state["state"] == "idle"


@pytest.mark.asyncio
async def test_items_known_to_trender_cost_nothing(session_factory):
    await add_config(session_factory)
    ext = FakeExtraction()
    trender = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=STALE)],
                          known={"noamgil:1"})
    await _standby(session_factory, FakeOrchestrator([tg_message(1), tg_message(2)]), trender,
                   extraction=ext).tick()
    assert [it["message_link"] for it in ext.received] == ["https://t.me/NoamGil/2"]
    assert sorted(trender.runs[0]["item_ids"]) == ["noamgil:1", "noamgil:2"]


# --- budget -----------------------------------------------------------------------------------

def _one_item_cost():
    return estimate_item_cost(tg_message(1), "telegram", RATE)


@pytest.mark.asyncio
async def test_stops_at_the_budget_and_records_budget_reached(session_factory):
    await add_config(session_factory)
    cost = _one_item_cost()
    assert cost > 0
    ext = FakeExtraction()
    trender = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=STALE)])
    items = [tg_message(n) for n in (1, 2, 3)]
    svc = _standby(session_factory, FakeOrchestrator(items), trender, extraction=ext,
                   llm_daily_budget_usd=cost * 1.5)
    await svc.tick()

    assert len(ext.received) == 1
    run = trender.runs[0]
    assert run["status"] == "partial" and run["error"] == "budget reached"
    assert run["item_ids"] == ["noamgil:1"]
    assert svc.state == {"state": "budget reached", "channels": ["telegram:NoamGil"]}
    async with session_factory() as db:
        row = (await db.execute(select(LlmDailySpend))).scalar_one()
    assert row.day == "2026-12-02" and row.usd == pytest.approx(cost) and row.items == 1


@pytest.mark.asyncio
async def test_spend_survives_a_restart_and_a_spent_budget_collects_nothing(session_factory):
    await add_config(session_factory)
    cost = _one_item_cost()
    trender = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=STALE)])
    first = _standby(session_factory, FakeOrchestrator([tg_message(1)]), trender,
                     llm_daily_budget_usd=cost)
    await first.tick()  # spends the whole budget on one item

    orch, ext = FakeOrchestrator([tg_message(2)]), FakeExtraction()
    restarted = _standby(session_factory, orch, trender, extraction=ext, llm_daily_budget_usd=cost)
    assert await restarted.tick() == []
    assert orch.calls == [] and ext.received == []
    assert restarted.state["state"] == "budget reached"
    assert len(trender.runs) == 1  # nothing attempted, nothing posted


@pytest.mark.asyncio
async def test_spend_is_per_utc_day(session_factory):
    cost = _one_item_cost()
    today = DailyBudget(session_factory, cost, RATE, now=lambda: NOW)
    await today.select([tg_message(1)], "telegram")
    assert await today.remaining() == pytest.approx(0)
    tomorrow = DailyBudget(session_factory, cost, RATE, now=lambda: NOW + timedelta(days=1))
    assert await tomorrow.remaining() == pytest.approx(cost)


@pytest.mark.asyncio
async def test_feeder_tick_runs_the_standby_when_enabled(session_factory, monkeypatch):
    await add_config(session_factory, enabled=False)  # not a regular feeder source
    trender = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=STALE)])
    orch = FakeOrchestrator([tg_message(1)])
    fd = feeder(session_factory, orch, FakeExtraction(), trender)
    monkeypatch.setenv("TRACK_RECORD_STANDBY_ENABLED", "true")
    monkeypatch.setenv("TRACK_RECORD_STANDBY_CHANNELS", "*")
    await fd.run_all()
    assert [r["collector"] for r in trender.runs] == ["server"]

    monkeypatch.setenv("TRACK_RECORD_STANDBY_ENABLED", "false")
    trender.runs.clear()
    await fd.run_all()
    assert trender.runs == []
