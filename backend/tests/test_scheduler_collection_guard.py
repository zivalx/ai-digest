"""
The scheduler's guard around one collection: an outer timeout, and a report (not a silent
success) when a source that usually has items comes back empty. Fakes only.
"""
import asyncio
import logging
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import select

from collector_fakes import (
    NOW, FakeExtraction, FakeOrchestrator, FakeTrender, add_config, feeder,
)
from src.config import get_settings
from src.models import Cycle
from src.models.cycle import CycleStatus
from src.services.collection_orchestrator import CollectionError
from src.services.collector_runs import EMPTY_UNEXPECTED, CollectorRunService
from src.services.scheduler_service import SchedulerService

SCHEDULER_LOGGER = "src.services.scheduler_service"


class SlowOrchestrator(FakeOrchestrator):
    def __init__(self, seconds):
        super().__init__([])
        self.seconds = seconds
        self.cancelled = False

    async def collect(self, source_type, credential_ref, collect_spec, timeframe_days):
        try:
            await asyncio.sleep(self.seconds)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        return await super().collect(source_type, credential_ref, collect_spec, timeframe_days)


def service(session_factory, orchestrator, **kw) -> SchedulerService:
    return SchedulerService(session_factory=session_factory, orchestrator=orchestrator,
                            extraction_service=FakeExtraction(), trender_client=FakeTrender(),
                            interval_seconds=60, **kw)


async def add_history(session_factory, name, collected, *, age=timedelta(days=1),
                      channels=("NoamGil",), status=CycleStatus.COMPLETED):
    async with session_factory() as db:
        db.add(Cycle(
            id=uuid.uuid4(), name=name, status=status,
            started_at=NOW - age, completed_at=NOW - age,
            config_snapshot={"collect_spec": {"channels": list(channels)},
                             "stats": {"collected": collected}},
        ))
        await db.commit()


async def cycle_stats(session_factory, config, **kw):
    _, stats = await service(session_factory, FakeOrchestrator([])).run_cycle_with_stats(config, **kw)
    return stats


# ---------------------------------------------------------------- timeout

@pytest.mark.asyncio
async def test_collection_that_hangs_fails_the_cycle_with_kind_timeout(session_factory):
    cfg = await add_config(session_factory)
    slow = SlowOrchestrator(10)
    svc = service(session_factory, slow, collection_timeout_seconds=0.05)
    with pytest.raises(CollectionError) as err:
        await asyncio.wait_for(svc.run_cycle_with_stats(cfg), 2)
    assert err.value.kind == "Timeout" and err.value.source_type == "telegram"
    assert slow.cancelled

    async with session_factory() as db:
        cycle = (await db.execute(select(Cycle))).scalar_one()
    assert cycle.status == CycleStatus.FAILED and "Timeout" in cycle.error_message


@pytest.mark.asyncio
async def test_zero_timeout_means_no_timeout(session_factory):
    cfg = await add_config(session_factory)
    svc = service(session_factory, SlowOrchestrator(0.05), collection_timeout_seconds=0)
    cycle, _ = await svc.run_cycle_with_stats(cfg)
    assert cycle.status == CycleStatus.COMPLETED


def test_timeout_comes_from_the_environment(monkeypatch):
    monkeypatch.delenv("COLLECTION_TIMEOUT_SECONDS", raising=False)
    assert get_settings().collection_timeout_seconds == 7200.0
    assert SchedulerService(orchestrator=FakeOrchestrator()).collection_timeout_seconds == 7200.0
    monkeypatch.setenv("COLLECTION_TIMEOUT_SECONDS", "0")
    assert SchedulerService(orchestrator=FakeOrchestrator()).collection_timeout_seconds == 0


# ---------------------------------------------------------------- unexpected empty

@pytest.mark.asyncio
async def test_empty_result_after_busy_runs_is_flagged(session_factory, caplog):
    cfg = await add_config(session_factory)
    await add_history(session_factory, "finance-feeder:TG", 4)
    with caplog.at_level(logging.WARNING, logger=SCHEDULER_LOGGER):
        stats = await cycle_stats(session_factory, cfg)
    assert stats["empty_unexpected"] == 1
    assert any(r.levelno == logging.WARNING and "finance-feeder:TG" in r.getMessage()
               for r in caplog.records)


@pytest.mark.asyncio
async def test_empty_result_without_history_is_not_flagged(session_factory):
    cfg = await add_config(session_factory)
    assert (await cycle_stats(session_factory, cfg))["empty_unexpected"] == 0


@pytest.mark.asyncio
async def test_history_of_another_channel_does_not_count(session_factory):
    cfg = await add_config(session_factory)
    await add_history(session_factory, "finance-feeder:TG", 4, channels=("Other",))
    assert (await cycle_stats(session_factory, cfg))["empty_unexpected"] == 0


@pytest.mark.asyncio
async def test_failed_earlier_cycle_does_not_count_as_history(session_factory):
    cfg = await add_config(session_factory)
    await add_history(session_factory, "finance-feeder:TG", 4, status=CycleStatus.FAILED)
    assert (await cycle_stats(session_factory, cfg))["empty_unexpected"] == 0


@pytest.mark.asyncio
async def test_empty_after_three_empty_runs_is_not_flagged(session_factory):
    cfg = await add_config(session_factory)
    for days, collected in ((1, 0), (2, 0), (3, 0), (4, 5)):
        await add_history(session_factory, "finance-feeder:TG", collected, age=timedelta(days=days))
    assert (await cycle_stats(session_factory, cfg))["empty_unexpected"] == 0


@pytest.mark.asyncio
async def test_empty_gnews_result_is_always_flagged(session_factory):
    cfg = await add_config(session_factory, source_type="gnews", channels=(), query="nvda")
    assert (await cycle_stats(session_factory, cfg))["empty_unexpected"] == 1


@pytest.mark.asyncio
async def test_empty_youtube_result_with_skip_ids_is_not_flagged(session_factory):
    cfg = await add_config(session_factory, source_type="youtube")
    await add_history(session_factory, "finance-feeder:TG", 4)
    stats = await cycle_stats(session_factory, cfg, spec_overrides={"skip_video_ids": ["a"]})
    assert stats["empty_unexpected"] == 0


@pytest.mark.asyncio
async def test_dry_run_is_never_flagged(session_factory):
    cfg = await add_config(session_factory, source_type="gnews", channels=(), query="nvda")
    stats, _ = await service(session_factory, FakeOrchestrator([])).dry_run(cfg)
    assert stats["empty_unexpected"] == 0


# ---------------------------------------------------------------- reporting

@pytest.mark.asyncio
async def test_collector_run_is_partial_when_a_usually_busy_channel_comes_back_empty(session_factory):
    cfg = await add_config(session_factory)
    await add_history(session_factory, "collector-mac:TG", 4)
    trender = FakeTrender()
    fd = feeder(session_factory, FakeOrchestrator([]), FakeExtraction(), trender)
    runs = CollectorRunService(fd, "mac", now=lambda: NOW, window_source="local")
    before = await runs.last_local_ok(cfg, "NoamGil")

    run = await runs.run_channel(cfg, "NoamGil")

    assert run.status == "partial" and run.error == EMPTY_UNEXPECTED
    assert trender.runs[0]["status"] == "partial"
    assert await runs.last_local_ok(cfg, "NoamGil") == before == NOW - timedelta(days=1)


@pytest.mark.asyncio
async def test_failed_run_error_names_the_kind(session_factory):
    cfg = await add_config(session_factory)
    error = CollectionError("telegram: flood", source_type="telegram", kind="RateLimited")
    fd = feeder(session_factory, FakeOrchestrator(fail=error), FakeExtraction(), FakeTrender())
    run = await CollectorRunService(fd, "mac", now=lambda: NOW, window_source="local").run_channel(
        cfg, "NoamGil")
    assert run.status == "failed" and "RateLimited" in run.error


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,level,traceback", [
    ("SourceCoolingDown", logging.WARNING, False),
    ("Blocked", logging.ERROR, True),
])
async def test_tick_logs_a_cooling_source_without_a_traceback(
        session_factory, caplog, monkeypatch, kind, level, traceback):
    await add_config(session_factory)
    error = CollectionError("telegram: no", source_type="telegram", kind=kind)
    svc = service(session_factory, FakeOrchestrator(fail=error))

    async def nothing():
        return {}

    monkeypatch.setattr(svc, "run_standby", nothing)
    monkeypatch.setattr(svc, "drain_backlog", nothing)
    with caplog.at_level(logging.WARNING, logger=SCHEDULER_LOGGER):
        await svc.run_all()

    record, = [r for r in caplog.records
               if r.getMessage().startswith("Finance cycle failed for config TG")]
    assert record.levelno == level and bool(record.exc_info) is traceback


@pytest.mark.asyncio
@pytest.mark.parametrize("kind, level, traceback", [
    ("SourceCoolingDown", logging.WARNING, False),
    ("RateLimited", logging.ERROR, True),
])
async def test_failed_cycle_log_has_no_traceback_for_a_cooling_source(
        session_factory, caplog, kind, level, traceback):
    cfg = await add_config(session_factory)
    error = CollectionError("telegram: no", source_type="telegram", kind=kind)
    svc = service(session_factory, FakeOrchestrator(fail=error))
    with caplog.at_level(logging.WARNING, logger=SCHEDULER_LOGGER):
        with pytest.raises(CollectionError):
            await svc.run_cycle_with_stats(cfg)
    [record] = [r for r in caplog.records
                if r.getMessage().startswith("Cycle ") and " failed: " in r.getMessage()]
    assert record.levelno == level
    assert bool(record.exc_info) is traceback
