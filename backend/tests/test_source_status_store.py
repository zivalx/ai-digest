"""The ``source_status`` table as the collectors library's StatusStore."""
import asyncio
import logging
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import connectors
import pytest
from connectors.common.breaker import BreakerPolicy
from connectors.common.guard import reset_registry
from connectors.common.status import SourceState, SourceStatus
from sqlalchemy import func, select

from src.models import SourceStatusRow
from src.services.source_status_store import DbStatusStore, install_status_store

NOW = datetime(2026, 12, 25, 10, 0, 30, 123456, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _fresh_registry():
    """The breaker registry is process-global: never leak a store into other tests."""
    reset_registry()
    yield
    reset_registry()


def _full_status(source: str = "gnews") -> SourceStatus:
    plus_two = timezone(timedelta(hours=2))
    return SourceStatus(
        source=source,
        state=SourceState.COOLING_DOWN,
        last_success_at=NOW - timedelta(hours=1),
        last_failure_class="SourceDown",
        last_failure_at=NOW.astimezone(plus_two),
        last_error="boom",
        consecutive_failures=5,
        cooldown_until=NOW + timedelta(minutes=1),
    )


class _BrokenSession:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    async def get(self, *_args, **_kwargs):
        raise RuntimeError("database is down")

    async def execute(self, *_args, **_kwargs):
        raise RuntimeError("database is down")


async def test_save_then_load_roundtrip(session_factory):
    store = DbStatusStore(session_factory)
    status = _full_status()

    await store.save(status)

    assert await store.load("gnews") == status


async def test_roundtrip_keeps_times_utc(session_factory):
    store = DbStatusStore(session_factory)
    status = _full_status()

    await store.save(status)
    loaded = await store.load("gnews")

    for name in ("last_success_at", "last_failure_at", "cooldown_until"):
        value = getattr(loaded, name)
        assert value.utcoffset() == timedelta(0), name
        assert value == getattr(status, name), name


async def test_save_updates_an_existing_row(session_factory):
    store = DbStatusStore(session_factory)
    await store.save(_full_status())
    async with session_factory() as db:
        first_saved = (await db.get(SourceStatusRow, "gnews")).updated_at
    assert first_saved is not None

    await asyncio.sleep(0.01)
    latest = SourceStatus("gnews", last_success_at=NOW)
    await store.save(latest)

    async with session_factory() as db:
        assert (await db.execute(select(func.count()).select_from(SourceStatusRow))).scalar_one() == 1
        assert (await db.get(SourceStatusRow, "gnews")).updated_at > first_saved
    assert await store.load("gnews") == latest


async def test_save_that_loses_an_insert_race_updates_the_row(session_factory):
    """Another process inserts the source between our lookup and our insert."""
    await DbStatusStore(session_factory).save(SourceStatus("gnews"))
    missed = []

    def racing_factory():
        session = session_factory()
        real_get = session.get

        async def get(*args, **kwargs):
            if not missed:
                missed.append(True)
                return None
            return await real_get(*args, **kwargs)

        session.get = get
        return session

    ours = _full_status()
    await DbStatusStore(racing_factory).save(ours)

    assert missed
    assert await DbStatusStore(session_factory).load("gnews") == ours


async def test_load_missing_is_none_and_load_all_is_sorted(session_factory):
    store = DbStatusStore(session_factory)
    assert await store.load("gnews") is None
    assert await store.load_all() == []

    for source in ("youtube", "gnews", "reddit"):
        await store.save(replace(_full_status(), source=source))

    assert [s.source for s in await store.load_all()] == ["gnews", "reddit", "youtube"]


async def test_default_session_factory_is_resolved_at_first_use(session_factory, monkeypatch):
    import src.database

    store = DbStatusStore()
    monkeypatch.setattr(src.database, "AsyncSessionLocal", session_factory)

    await store.save(_full_status())

    assert await DbStatusStore(session_factory).load("gnews") == _full_status()


async def test_breaker_state_survives_a_restart(session_factory, caplog):
    async def fail():
        raise connectors.SourceDown("boom", source="gnews")

    calls = []

    async def ok():
        calls.append(True)
        return "ok"

    with caplog.at_level(logging.INFO, logger="src.services.source_status_store"):
        store = install_status_store(session_factory)
    assert isinstance(store, DbStatusStore)
    assert [r.levelno for r in caplog.records
            if r.name == "src.services.source_status_store"] == [logging.INFO]
    connectors.configure(policy=BreakerPolicy(failure_threshold=2))
    for _ in range(2):
        with pytest.raises(connectors.SourceDown):
            await connectors.guarded("gnews", fail)

    reset_registry()  # the restart
    install_status_store(session_factory)

    with pytest.raises(connectors.SourceCoolingDown):
        await connectors.guarded("gnews", ok)
    assert calls == []


async def test_store_errors_do_not_raise_out_of_a_collection(caplog):
    async def ok():
        return "value"

    install_status_store(_BrokenSession)

    assert await connectors.guarded("x", ok) == "value"
    assert "database is down" in caplog.text  # the store was really asked


async def test_startup_installs_the_store(monkeypatch):
    import src.config
    import src.database
    import src.main
    import src.services.source_status_store as module

    installed = []

    async def init_db():
        assert installed == []

    monkeypatch.setattr(src.database, "init_db", init_db)
    monkeypatch.setattr(module, "install_status_store", lambda: installed.append(True))
    monkeypatch.setattr(src.config, "get_settings",
                        lambda: type("S", (), {"feeder_enabled": False})())

    await src.main.startup_event()

    assert installed == [True]


async def test_startup_survives_a_failing_install(monkeypatch, caplog):
    import src.config
    import src.database
    import src.main
    import src.services.source_status_store as module

    async def init_db():
        pass

    def broken():
        raise RuntimeError("no store today")

    monkeypatch.setattr(src.database, "init_db", init_db)
    monkeypatch.setattr(module, "install_status_store", broken)
    monkeypatch.setattr(src.config, "get_settings",
                        lambda: type("S", (), {"feeder_enabled": False})())

    await src.main.startup_event()

    assert "no store today" in caplog.text


def test_daily_runner_services_install_the_store(monkeypatch):
    import src.services.scheduler_service
    import src.services.source_status_store as module
    import src.services.trender_client
    from src import daily_runner

    installed = []
    monkeypatch.setattr(module, "install_status_store", lambda: installed.append(True))
    monkeypatch.setattr(src.services.trender_client, "TrenderClient", lambda: object())
    monkeypatch.setattr(src.services.scheduler_service, "SchedulerService", lambda **_: object())

    daily_runner.build_services()

    assert installed == [True]
