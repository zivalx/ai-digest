"""
The shared collection path of the daily runner and the server standby (collector_runs).

Window rule, skipping items known locally or by trender, and the collector run posted to trender
for ok / partial / failed collections. Fakes only.
"""
from datetime import timedelta

import pytest
from sqlalchemy import select

from collector_fakes import (
    NOW, FakeExtraction, FakeOrchestrator, FakeTrender, add_config, feeder, freshness_entry,
    tg_message,
)
from src.models import CollectedData, Cycle
from src.services.collector_runs import (
    CollectorRunService, channel_key, citation_channel, collector_days, window_since,
)
from src.services.trender_client import TrenderPushError


# --- window ---------------------------------------------------------------------------------

def test_first_run_without_history_looks_back_seven_days():
    assert window_since(None, NOW) == NOW - timedelta(days=7)


def test_window_overlaps_the_last_success_by_48_hours():
    last_ok = NOW - timedelta(hours=24)
    assert window_since(last_ok, NOW) == last_ok - timedelta(hours=48)


def test_window_never_reaches_back_more_than_seven_days():
    assert window_since(NOW - timedelta(days=30), NOW) == NOW - timedelta(days=7)
    assert window_since(NOW - timedelta(days=6), NOW) == NOW - timedelta(days=7)


def test_collector_days_round_up_and_are_at_least_one():
    assert collector_days(NOW - timedelta(hours=72), NOW) == 3
    assert collector_days(NOW - timedelta(hours=73), NOW) == 4
    assert collector_days(NOW, NOW) == 1


def test_channel_names_match_loosely_and_aliases_win():
    assert channel_key("@NoamGil") == channel_key("https://t.me/noamgil") == channel_key("NoamGil")
    assert channel_key("Joseph Carlson After Hours") == channel_key("@JosephCarlsonAfterHours")
    spec = {"channels": ["@jcah"], "channel_names": {"@jcah": "Joseph Carlson After Hours"}}
    assert citation_channel(spec, "@jcah") == "Joseph Carlson After Hours"
    assert citation_channel({"channels": ["@NoamGil"]}, "@NoamGil") == "NoamGil"


# --- one channel run --------------------------------------------------------------------------

def _svc(session_factory, orchestrator, extraction, trender, collector="mac", **kw):
    return CollectorRunService(feeder(session_factory, orchestrator, extraction, trender),
                               collector=collector, trender_client=trender, now=lambda: NOW, **kw)


@pytest.mark.asyncio
async def test_window_from_freshness_goes_to_the_collector_and_older_items_are_dropped(session_factory):
    cfg = await add_config(session_factory)
    last_ok = NOW - timedelta(hours=24)  # since = NOW - 72 h, floored to midnight
    orch = FakeOrchestrator([tg_message(1, age=timedelta(hours=10)),
                             tg_message(2, age=timedelta(days=5))])
    ext, trender = FakeExtraction(), FakeTrender()
    run = await _svc(session_factory, orch, ext, trender).run_channel(
        cfg, "NoamGil", freshness_entry(last_ok_at=last_ok))

    assert orch.calls[0]["spec"]["channels"] == ["NoamGil"]
    assert orch.calls[0]["spec"]["days_back"] == 4  # 75 h back to midnight -> 4 days
    assert [it["message_link"] for it in ext.received] == ["https://t.me/NoamGil/1"]
    posted = trender.runs[0]
    assert posted["window_since"] == "2026-11-29T00:00:00Z"
    assert posted["item_ids"] == ["noamgil:1"]
    assert run.status == "ok"


@pytest.mark.asyncio
async def test_items_known_locally_or_by_trender_are_not_extracted(session_factory):
    cfg = await add_config(session_factory)
    items = [tg_message(n) for n in (1, 2, 3, 4)]
    # NoamGil:1 was processed by an earlier local cycle.
    await _svc(session_factory, FakeOrchestrator(items[:1]), FakeExtraction(), FakeTrender()
               ).run_channel(cfg, "NoamGil", None)

    ext, trender = FakeExtraction(), FakeTrender(known={"noamgil:2"})
    run = await _svc(session_factory, FakeOrchestrator(items), ext, trender).run_channel(
        cfg, "NoamGil", freshness_entry())

    assert trender.lookups == [{"source": "telegram", "channel": "NoamGil",
                                "item_ids": ["noamgil:2", "noamgil:3", "noamgil:4"]}]
    assert sorted(it["message_link"] for it in ext.received) == [
        "https://t.me/NoamGil/3", "https://t.me/NoamGil/4"]
    posted = trender.runs[0]
    assert posted["collector"] == "mac" and posted["status"] == "ok"
    assert sorted(posted["item_ids"]) == ["noamgil:1", "noamgil:2", "noamgil:3", "noamgil:4"]
    assert posted["items_seen"] == 4 and posted["calls_sent"] == 2
    assert run.stats["known_elsewhere"] == 1 and run.stats["already_seen"] == 1

    # Items trender knew are ledgered locally: the next run does not even ask about them.
    trender2 = FakeTrender()
    await _svc(session_factory, FakeOrchestrator(items), FakeExtraction(), trender2).run_channel(
        cfg, "NoamGil", freshness_entry())
    assert trender2.lookups == []


@pytest.mark.asyncio
async def test_run_without_trender_lookup_still_runs_on_the_mac(session_factory):
    cfg = await add_config(session_factory)
    ext, trender = FakeExtraction(), FakeTrender(lookup_error=TrenderPushError("down"))
    run = await _svc(session_factory, FakeOrchestrator([tg_message(1)]), ext, trender).run_channel(
        cfg, "NoamGil", None)
    assert len(ext.received) == 1 and run.status == "ok"


@pytest.mark.asyncio
async def test_lookup_required_fails_the_run_instead_of_extracting_blind(session_factory):
    cfg = await add_config(session_factory)
    ext, trender = FakeExtraction(), FakeTrender(lookup_error=TrenderPushError("down"))
    run = await _svc(session_factory, FakeOrchestrator([tg_message(1)]), ext, trender,
                     collector="server").run_channel(cfg, "NoamGil", None, require_lookup=True)
    assert ext.received == []
    assert run.status == "failed" and trender.runs[0]["status"] == "failed"


@pytest.mark.asyncio
async def test_extraction_failure_posts_a_partial_run_without_the_failed_item(session_factory):
    cfg = await add_config(session_factory)
    ext = FakeExtraction(fail={"https://t.me/NoamGil/2"})
    trender = FakeTrender()
    run = await _svc(session_factory, FakeOrchestrator([tg_message(1), tg_message(2)]), ext,
                     trender).run_channel(cfg, "NoamGil", None)
    posted = trender.runs[0]
    assert posted["status"] == "partial" and run.status == "partial"
    assert posted["item_ids"] == ["noamgil:1"]
    assert "1 item(s) failed extraction" in posted["error"]


@pytest.mark.asyncio
async def test_collector_failing_on_an_item_is_partial(session_factory):
    cfg = await add_config(session_factory)
    trender = FakeTrender()
    await _svc(session_factory, FakeOrchestrator([tg_message(1), tg_message(2, status="failed")]),
               FakeExtraction(), trender).run_channel(cfg, "NoamGil", None)
    posted = trender.runs[0]
    assert posted["status"] == "partial" and posted["item_ids"] == ["noamgil:1"]
    assert "1 item(s) failed collection" in posted["error"]


@pytest.mark.asyncio
async def test_failed_collection_still_posts_a_failed_run(session_factory):
    cfg = await add_config(session_factory)
    trender = FakeTrender()
    run = await _svc(session_factory, FakeOrchestrator(fail=RuntimeError("session expired")),
                     FakeExtraction(), trender).run_channel(cfg, "NoamGil", freshness_entry())
    posted = trender.runs[0]
    assert posted["status"] == "failed" and run.status == "failed"
    assert posted["item_ids"] == [] and posted["items_seen"] == 0 and posted["calls_sent"] == 0
    assert "session expired" in posted["error"]
    assert posted["channel"] == "NoamGil" and posted["source"] == "telegram"
    assert posted["started_at"].endswith("Z") and posted["finished_at"].endswith("Z")


@pytest.mark.asyncio
async def test_a_run_trender_cannot_take_is_reported_not_raised(session_factory):
    cfg = await add_config(session_factory)
    trender = FakeTrender(run_error=TrenderPushError("trender returned 422: unmapped", status_code=422))
    run = await _svc(session_factory, FakeOrchestrator([tg_message(1)]), FakeExtraction(),
                     trender).run_channel(cfg, "NoamGil", None)
    assert run.status == "ok" and not run.posted and "422" in run.post_error


@pytest.mark.asyncio
async def test_run_channel_name_comes_from_the_items_for_youtube(session_factory):
    cfg = await add_config(session_factory, name="YT", source_type="youtube", channels=("@jcah",))
    video = {"video_id": "v1", "channel": "Joseph Carlson After Hours", "transcript": "buy nvda",
             "published_at": (NOW - timedelta(hours=3)).isoformat(), "status": "success"}
    trender = FakeTrender()
    await _svc(session_factory, FakeOrchestrator([video]), FakeExtraction(), trender).run_channel(
        cfg, "@jcah", None)
    assert trender.lookups[0]["channel"] == "Joseph Carlson After Hours"
    assert trender.runs[0]["channel"] == "Joseph Carlson After Hours"
    assert trender.runs[0]["item_ids"] == ["v1"]


@pytest.mark.asyncio
async def test_youtube_videos_already_processed_here_are_not_fetched_again(session_factory):
    cfg = await add_config(session_factory, name="YT", source_type="youtube", channels=("@jcah",))
    video = {"video_id": "v1", "channel": "JCAH", "transcript": "buy nvda",
             "published_at": (NOW - timedelta(hours=3)).isoformat(), "status": "success"}
    await _svc(session_factory, FakeOrchestrator([video]), FakeExtraction(), FakeTrender()
               ).run_channel(cfg, "@jcah", None)
    orch = FakeOrchestrator([])
    await _svc(session_factory, orch, FakeExtraction(), FakeTrender()).run_channel(cfg, "@jcah", None)
    assert orch.calls[0]["spec"]["skip_video_ids"] == ["v1"]


@pytest.mark.asyncio
async def test_cycles_are_named_per_collector_and_keep_the_ledger(session_factory):
    cfg = await add_config(session_factory)
    await _svc(session_factory, FakeOrchestrator([tg_message(1)]), FakeExtraction(), FakeTrender()
               ).run_channel(cfg, "NoamGil", None)
    async with session_factory() as db:
        names = (await db.execute(select(Cycle.name))).scalars().all()
        ledger = (await db.execute(select(CollectedData))).scalars().all()
    assert names == ["collector-mac:TG"]
    assert [it["message_id"] for it in ledger[0].data] == [1]


def test_shared_item_ids_ignore_how_a_telegram_channel_is_spelled():
    from src.services.collector_runs import shared_item_id
    assert shared_item_id("@NoamGil:19299", "telegram") == "noamgil:19299"
    assert shared_item_id("Micha.Stocks:5", "telegram") == "micha.stocks:5"
    assert shared_item_id("dQw4w9WgXcQ", "youtube") == "dQw4w9WgXcQ"


@pytest.mark.asyncio
async def test_server_spelling_a_channel_differently_still_skips_the_macs_items(session_factory):
    cfg = await add_config(session_factory, channels=("@noamgil",))
    ext = FakeExtraction()
    trender = FakeTrender(known={"noamgil:1"})  # posted by the Mac's "NoamGil" config
    run = await _svc(session_factory, FakeOrchestrator([tg_message(1, "@noamgil"),
                                                        tg_message(2, "@noamgil")]),
                     ext, trender, collector="server").run_channel(cfg, "@noamgil", None)
    assert [it["message_link"] for it in ext.received] == ["https://t.me/@noamgil/2"]
    assert sorted(run.item_ids) == ["noamgil:1", "noamgil:2"]


@pytest.mark.asyncio
async def test_blank_telegram_post_is_retried_and_counted_but_the_run_stays_ok(session_factory):
    """A post with only a picture never gets a text: it must not hold the channel's window back."""
    cfg = await add_config(session_factory)
    trender = FakeTrender()
    run = await _svc(session_factory, FakeOrchestrator([tg_message(1), tg_message(2, text=" ")]),
                     FakeExtraction(), trender).run_channel(cfg, "NoamGil", None)
    assert run.status == "ok" and run.stats["no_text"] == 1 and run.stats["extraction_failed"] == 0
    assert trender.runs[0]["item_ids"] == ["noamgil:1"]

    ext = FakeExtraction()  # the post was edited and has text now
    await _svc(session_factory, FakeOrchestrator([tg_message(1), tg_message(2)]), ext,
               FakeTrender()).run_channel(cfg, "NoamGil", None)
    assert [it["message_link"] for it in ext.received] == ["https://t.me/NoamGil/2"]


@pytest.mark.asyncio
async def test_video_without_text_makes_the_run_partial_and_shows_in_the_report(session_factory):
    from src.daily_runner import RunnerReport, format_report
    cfg = await add_config(session_factory, name="YT", source_type="youtube", channels=("@c",))
    video = {"video_id": "V1", "channel": "C", "title": "t", "transcript": "",
             "published_at": (NOW - timedelta(hours=5)).isoformat()}
    run = await _svc(session_factory, FakeOrchestrator([video]), FakeExtraction(),
                     FakeTrender()).run_channel(cfg, "@c", None)
    assert run.status == "partial" and "1 without text" in run.error
    assert run.summary()["stats"]["no_text"] == 1
    text = format_report(RunnerReport(runs=[run]))
    assert "1 without text" in text and "retried next run" not in text


@pytest.mark.asyncio
async def test_a_run_with_a_blank_video_does_not_move_the_local_window(session_factory):
    cfg = await add_config(session_factory, name="YT", source_type="youtube", channels=("@c",))
    video = {"video_id": "V1", "channel": "C", "title": "t", "transcript": "",
             "published_at": (NOW - timedelta(hours=5)).isoformat()}
    svc = _svc(session_factory, FakeOrchestrator([video]), FakeExtraction(), FakeTrender(),
               window_source="local")
    await svc.run_channel(cfg, "@c", None)
    assert await svc.last_local_ok(cfg, "@c") is None

    tg = await add_config(session_factory)
    svc = _svc(session_factory, FakeOrchestrator([tg_message(2, text="")]), FakeExtraction(),
               FakeTrender(), window_source="local")
    await svc.run_channel(tg, "NoamGil", None)
    assert await svc.last_local_ok(tg, "NoamGil") == NOW
