"""
A feeder tick drains the push backlog even when no finance source is enabled.

Incident (2026-11-30): all track-record sources were disabled, trender had been down, and 250
mentions sat unpushed; nothing retried them because the backlog was only pushed inside a source's
cycle, so /health/deep stayed "degraded" (push) until someone pushed by hand.
"""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from src.models import Cycle, ExtractedMention
from src.models.cycle import CycleStatus
from src.services.scheduler_service import BACKLOG_MAX_AGE_DAYS, SchedulerService
from src.services.trender_client import TrenderPushError


def _call_payload(symbol: str, item: str) -> dict:
    return {
        "symbol": symbol, "company_name": None, "source": "youtube", "action": "buy",
        "stance": "bullish", "horizon": "short", "conviction": 0.8, "entry_price": None,
        "target_price": None, "stop_price": None, "trigger_price": None, "thesis": "t",
        "quote": "q", "citation": {"channel": "@fin", "video_id": item}, "source_item_id": item,
        "said_at": "2026-11-20T12:00:00Z", "said_at_precision": "datetime", "origin": "feeder",
        "extractor_model": "m", "extraction_version": "tr-2",
    }


async def _seed(session_factory, *, mention_pushed=False, call_pushed=False, created_at=None):
    async with session_factory() as db:
        cycle = Cycle(name="finance-feeder:x", status=CycleStatus.COMPLETED, config_snapshot={})
        db.add(cycle)
        await db.flush()
        row = ExtractedMention(
            cycle_id=cycle.id, symbol="NVDA", stance="bullish", thesis="t",
            citation_json={"kind": "youtube", "channel": "@fin", "video_id": "V1"},
            dedupe_key=f"k-{uuid.uuid4()}",
            pushed_to_trender=mention_pushed, pushed_calls_to_trender=call_pushed,
            call_payload_json=_call_payload("NVDA", "V1"),
        )
        if created_at is not None:
            row.created_at = created_at
        db.add(row)
        await db.commit()


async def _flags(session_factory):
    async with session_factory() as db:
        row = (await db.execute(select(ExtractedMention))).scalars().one()
        return row.pushed_to_trender, row.pushed_calls_to_trender


class FakeTrender:
    def __init__(self, fail: Exception | None = None):
        self.fail = fail
        self.mention_requests = 0
        self.call_requests = 0

    async def push_mentions(self, mentions):
        self.mention_requests += 1
        if self.fail:
            raise self.fail
        return {"accepted": len(mentions), "rejected": []}

    async def push_calls(self, calls):
        self.call_requests += 1
        if self.fail:
            raise self.fail
        return {"accepted": len(calls), "duplicates": 0, "rejected": []}


def _svc(session_factory, trender):
    return SchedulerService(session_factory=session_factory, orchestrator=None,
                            extraction_service=None, trender_client=trender)


@pytest.mark.asyncio
async def test_tick_with_no_enabled_sources_drains_mentions_and_calls(session_factory):
    await _seed(session_factory)
    trender = FakeTrender()
    await _svc(session_factory, trender).run_all()
    assert trender.mention_requests == 1
    assert trender.call_requests == 1
    assert await _flags(session_factory) == (True, True)


@pytest.mark.asyncio
async def test_tick_with_nothing_waiting_sends_nothing(session_factory):
    await _seed(session_factory, mention_pushed=True, call_pushed=True)
    trender = FakeTrender()
    await _svc(session_factory, trender).run_all()
    assert trender.mention_requests == 0
    assert trender.call_requests == 0


@pytest.mark.asyncio
async def test_unreachable_trender_keeps_the_backlog_and_the_tick_survives(session_factory):
    await _seed(session_factory)
    trender = FakeTrender(fail=TrenderPushError("ConnectError: refused"))
    await _svc(session_factory, trender).run_all()  # must not raise
    assert await _flags(session_factory) == (False, False)


@pytest.mark.asyncio
async def test_backlog_older_than_the_window_is_left_alone(session_factory):
    old = datetime.now(timezone.utc) - timedelta(days=BACKLOG_MAX_AGE_DAYS + 1)
    await _seed(session_factory, created_at=old)
    trender = FakeTrender()
    await _svc(session_factory, trender).run_all()
    assert trender.mention_requests == 0
    assert trender.call_requests == 0
    assert await _flags(session_factory) == (False, False)
