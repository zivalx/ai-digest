"""
Every collector failure leaves the orchestrator as a CollectionError whose kind
is the shared library's error class name. No network: the per-source handlers or
the connector modules are faked.
"""
import asyncio
import sys
import types
from datetime import datetime, timedelta, timezone

import connectors
import pytest
from connectors import (
    AuthFailed,
    BadData,
    Blocked,
    Incomplete,
    NotFound,
    RateLimited,
    SourceCoolingDown,
    SourceDown,
    SourceState,
    SourceStatus,
)

from src.services import collection_orchestrator as orchestrator_module
from src.services.collection_orchestrator import (
    SOURCE_ERROR_KINDS,
    CollectionError,
    CollectionOrchestrator,
    UnsupportedSourceError,
    classify_exception,
)

UNTIL = datetime(2030, 1, 1, tzinfo=timezone.utc)

SHARED_ERRORS = [
    RateLimited("x", source="telegram", retry_after=30),
    Blocked("x", source="telegram"),
    SourceDown("x", source="telegram"),
    AuthFailed("x", source="telegram"),
    SourceCoolingDown("telegram", until=UNTIL),
    Incomplete("x", got=1, required=5),
    NotFound("x", source="telegram"),
    BadData("x", source="telegram"),
]


def _raising(monkeypatch, source_type, error):
    async def handler(self, credential_ref, collect_spec):
        raise error

    monkeypatch.setattr(CollectionOrchestrator, f"_collect_{source_type}", handler)


async def _collect_error(source_type="telegram", credential_ref="ERRTEST"):
    with pytest.raises(CollectionError) as info:
        await CollectionOrchestrator().collect(source_type, credential_ref, {})
    return info.value


@pytest.mark.asyncio
@pytest.mark.parametrize("err", SHARED_ERRORS, ids=lambda e: type(e).__name__)
async def test_each_shared_error_becomes_a_collection_error_of_that_kind(monkeypatch, err):
    _raising(monkeypatch, "telegram", err)
    exc = await _collect_error()
    assert exc.kind == type(err).__name__
    assert exc.kind in SOURCE_ERROR_KINDS
    assert exc.source_type == "telegram"
    assert exc.__cause__ is err
    assert str(exc).startswith(f"{exc.kind}: telegram: ")
    assert exc.retry_after == (30 if isinstance(err, RateLimited) else None)
    assert exc.until == (UNTIL if isinstance(err, SourceCoolingDown) else None)


@pytest.mark.asyncio
async def test_unknown_exception_is_unexpected(monkeypatch):
    _raising(monkeypatch, "telegram", ValueError("boom"))
    exc = await _collect_error()
    assert exc.kind == "Unexpected"
    assert str(exc) == "Unexpected: telegram: boom"


def test_classify_exception():
    assert classify_exception(asyncio.TimeoutError()) == "Timeout"
    assert classify_exception(TimeoutError()) == "Timeout"
    assert classify_exception(CollectionError("x", kind="Blocked")) == "Blocked"
    assert classify_exception(KeyError("x")) == "Unexpected"


@pytest.mark.parametrize("error, kind", [
    (connectors.AuthenticationError("bad token"), "AuthFailed"),
    (connectors.RateLimitError("slow down"), "RateLimited"),
    (connectors.DataFetchError("nope"), "Unexpected"),
], ids=["AuthenticationError", "RateLimitError", "DataFetchError"])
def test_classify_legacy_base_classes(error, kind):
    assert classify_exception(error) == kind


@pytest.mark.asyncio
async def test_existing_collection_error_passes_through_with_source_type(monkeypatch):
    err = CollectionError("no login", kind="AuthFailed")
    _raising(monkeypatch, "telegram", err)
    exc = await _collect_error()
    assert exc is err
    assert exc.source_type == "telegram"
    assert str(exc) == "AuthFailed: no login"


@pytest.mark.asyncio
async def test_unsupported_source_is_not_wrapped():
    with pytest.raises(UnsupportedSourceError):
        await CollectionOrchestrator().collect("myspace", "X", {})


@pytest.mark.asyncio
async def test_missing_credentials_kind(monkeypatch):
    monkeypatch.delenv("ERRTEST_BEARER_TOKEN", raising=False)
    monkeypatch.delenv("ERRTEST_BEARER_TOKEN_FILE", raising=False)
    exc = await _collect_error("twitter")
    assert exc.kind == "MissingCredentials"
    assert exc.source_type == "twitter"


@pytest.mark.asyncio
async def test_telegram_login_without_a_terminal_is_auth_failed(monkeypatch):
    mod = types.ModuleType("connectors.telegram")

    class Config:
        def __init__(self, **kw):
            self.auth_code_callback = kw["auth_code_callback"]

    class Spec:
        def __init__(self, channels, **kw):
            self.channels = channels

    class Collector:
        def __init__(self, config):
            self.config = config

        async def fetch(self, spec):
            await self.config.auth_code_callback()

    mod.TelegramClientConfig, mod.TelegramCollectSpec, mod.TelegramCollector = Config, Spec, Collector
    monkeypatch.setitem(sys.modules, "connectors.telegram", mod)
    monkeypatch.setattr(sys, "stdin", None)
    for key in ("API_ID", "API_HASH", "PHONE"):
        monkeypatch.setenv(f"ERRTEST_{key}", "1")
    exc = await _collect_error()
    assert exc.kind == "AuthFailed"


def _fake_gnews(monkeypatch, error):
    mod = types.ModuleType("connectors.gnews")

    class Config:
        def __init__(self, **kw):
            pass

    class Spec:
        def __init__(self, **kw):
            self.query, self.language = kw["query"], kw["language"]

    class Collector:
        def __init__(self, config):
            pass

        async def fetch(self, spec):
            return types.SimpleNamespace(status="failed", error=error, articles=[])

    mod.GNewsClientConfig, mod.GNewsCollectSpec, mod.GNewsCollector = Config, Spec, Collector
    monkeypatch.setitem(sys.modules, "connectors.gnews", mod)
    monkeypatch.setenv("ERRTEST_API_KEY", "test-key")


def _fake_statuses(monkeypatch, *statuses):
    async def load():
        return list(statuses)

    monkeypatch.setattr(orchestrator_module, "_load_statuses", load)


def _soon():
    return datetime.now(timezone.utc) + timedelta(minutes=1)


@pytest.mark.asyncio
async def test_gnews_cooling_down_text_is_source_cooling_down(monkeypatch):
    _fake_gnews(monkeypatch, "gnews is cooling down until 2030-01-01T00:00:00+00:00")
    _fake_statuses(monkeypatch)
    exc = await _collect_error("gnews")
    assert exc.kind == "SourceCoolingDown"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status_fields, expected",
    [
        (lambda: dict(state=SourceState.COOLING_DOWN, cooldown_until=UNTIL), "SourceCoolingDown"),
        (lambda: dict(last_failure_class="RateLimited", last_failure_at=_soon()), "RateLimited"),
        # an older failure says nothing about this call
        (lambda: dict(last_failure_class="RateLimited",
                      last_failure_at=datetime(2020, 1, 1, tzinfo=timezone.utc)), "Unexpected"),
        (lambda: dict(last_failure_class="KeyError", last_failure_at=_soon()), "Unexpected"),
        # the call that opened the breaker reports its own class
        (lambda: dict(state=SourceState.COOLING_DOWN, cooldown_until=UNTIL,
                      last_failure_class="RateLimited", last_failure_at=_soon()), "RateLimited"),
    ],
    ids=["cooling_down", "fresh_failure", "stale_failure", "foreign_class", "opened_the_breaker"],
)
async def test_gnews_failed_result_is_classified_from_the_breaker_status(
    monkeypatch, status_fields, expected
):
    _fake_gnews(monkeypatch, "request failed")
    _fake_statuses(monkeypatch, SourceStatus(source="gnews", **status_fields()))
    exc = await _collect_error("gnews")
    assert exc.kind == expected
    assert exc.source_type == "gnews"
    assert str(exc) == f"{expected}: GNews API error: request failed"


@pytest.mark.asyncio
async def test_gnews_failed_result_with_no_status_is_unexpected(monkeypatch):
    _fake_gnews(monkeypatch, "request failed")
    _fake_statuses(monkeypatch, SourceStatus(source="pytrends", state=SourceState.COOLING_DOWN))
    exc = await _collect_error("gnews")
    assert exc.kind == "Unexpected"


@pytest.mark.asyncio
async def test_pytrends_failed_result_is_classified(monkeypatch):
    mod = types.ModuleType("connectors.pytrends")

    class Anything:
        def __init__(self, *args, **kw):
            pass

    class Collector(Anything):
        async def fetch(self, spec):
            return types.SimpleNamespace(status="failed", error="nope")

    mod.PyTrendsClientConfig = mod.PyTrendsCollectSpec = Anything
    mod.PyTrendsCollector = Collector
    monkeypatch.setitem(sys.modules, "connectors.pytrends", mod)
    _fake_statuses(monkeypatch, SourceStatus(
        source="pytrends", last_failure_class="SourceDown", last_failure_at=_soon()))
    exc = await _collect_error("pytrends")
    assert exc.kind == "SourceDown"


@pytest.mark.asyncio
async def test_collect_multiple_reports_error_kind(monkeypatch):
    _raising(monkeypatch, "telegram", RateLimited("slow down", source="telegram"))
    [result] = await CollectionOrchestrator().collect_multiple(
        [{"source_type": "telegram", "credential_ref": "ERRTEST", "collect_spec": {}}]
    )
    assert result["status"] == "failed"
    assert result["error_kind"] == "RateLimited"


@pytest.mark.asyncio
@pytest.mark.parametrize("error, level, traceback", [
    (SourceCoolingDown("telegram", until=UNTIL), "WARNING", False),
    (SourceDown("x", source="telegram"), "ERROR", True),
])
async def test_cooling_down_is_logged_without_a_traceback(
    monkeypatch, caplog, error, level, traceback
):
    _raising(monkeypatch, "telegram", error)
    await _collect_error()
    [record] = [r for r in caplog.records if "failed" in r.getMessage()]
    assert record.levelname == level
    assert bool(record.exc_info) is traceback
