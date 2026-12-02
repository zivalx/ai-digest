"""
Fakes for the daily runner and the server standby (no network, no LLM, no collectors).

Telegram items look like the collectors' ``TelegramMessage.model_dump()``; the extraction fake
returns one recommendation per item, so every item yields one call.
"""
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from src.models import SourceConfig
from src.services.scheduler_service import SchedulerService

NOW = datetime(2026, 12, 2, 3, 0, tzinfo=timezone.utc)


def tg_message(mid: int, channel: str = "NoamGil", *, age=timedelta(hours=5), text="buy NVDA now",
               status: Optional[str] = None) -> Dict[str, Any]:
    item = {"message_id": mid, "channel": channel, "text": text,
            "date": (NOW - age).isoformat(), "link": f"https://t.me/{channel}/{mid}"}
    if status:
        item["status"] = status
    return item


class FakeOrchestrator:
    """Returns ``data`` (or per-channel ``data[channel]``); ``fail`` raises like a dead collector."""

    def __init__(self, data=None, fail: Optional[Exception] = None, on_collect=None):
        self.data = data if data is not None else []
        self.fail = fail
        self.on_collect = on_collect
        self.calls: List[Dict[str, Any]] = []

    async def collect(self, source_type, credential_ref, collect_spec, timeframe_days):
        self.calls.append({"source_type": source_type, "spec": dict(collect_spec), "days": timeframe_days})
        if self.on_collect is not None:
            self.on_collect()
        if self.fail is not None:
            raise self.fail
        data = self.data
        if isinstance(data, dict):
            data = [it for ch in collect_spec.get("channels", []) for it in data.get(ch, [])]
        return {"data": [dict(it) for it in data], "item_count": len(data),
                "source_info": {"channels": collect_spec.get("channels", [])},
                "metadata": {"collection_time_ms": 1, "source_type": source_type}}


class FakeExtraction:
    """One BUY call per item; items whose message link / video id is in ``fail`` fail."""

    model = "fake-model"

    def __init__(self, fail=()):
        self.fail = set(fail)
        self.received: List[Dict[str, Any]] = []
        self.last_failed_indexes: List[int] = []

    async def extract(self, items):
        self.received.extend(items)
        self.last_failed_indexes = []
        out = []
        for i, it in enumerate(items):
            key = it.get("message_link") or it.get("video_id")
            if key in self.fail:
                self.last_failed_indexes.append(i)
                continue
            if not (it.get("transcript") or "").strip():
                continue
            source = it["source"]
            citation = ({"kind": "telegram", "message_link": key, "channel": it.get("channel"),
                         "quote": "q"} if source == "telegram" else
                        {"kind": "youtube", "url": f"https://youtu.be/{key}", "video_id": key,
                         "channel": it.get("channel"), "start_seconds": 0, "quote": "q"})
            out.append({
                "symbol": "NVDA", "company_name": None, "source": source, "stance": "bullish",
                "sentiment_score": 0.5, "confidence": 0.9, "context": "c", "citation": citation,
                "mentioned_at": it.get("ts"), "is_recommendation": True, "action": "buy",
                "horizon": None, "entry_price": None, "target_price": None, "stop_price": None,
                "trigger_price": None, "thesis": "t", "quote": "q", "said_at": it.get("ts"),
                "said_at_precision": "datetime",
            })
        return out


class FakeTrender:
    """Contract endpoints plus pushes, all recorded."""

    def __init__(self, channels=None, known=(), freshness_error=None, run_error=None,
                 lookup_error=None):
        self.channels = channels or []
        self.known = set(known)
        self.freshness_error = freshness_error
        self.run_error = run_error
        self.lookup_error = lookup_error
        self.freshness_calls = 0
        self.lookups: List[Dict[str, Any]] = []
        self.runs: List[Dict[str, Any]] = []
        self.calls: List[Dict[str, Any]] = []
        self.mentions: List[Dict[str, Any]] = []

    async def get_freshness(self):
        self.freshness_calls += 1
        if self.freshness_error:
            raise self.freshness_error
        return {"stale_after_hours": 36, "channels": list(self.channels)}

    async def lookup_items(self, source, channel, item_ids):
        self.lookups.append({"source": source, "channel": channel, "item_ids": list(item_ids)})
        if self.lookup_error:
            raise self.lookup_error
        return {i for i in item_ids if i in self.known}

    async def post_collector_run(self, run):
        if self.run_error:
            raise self.run_error
        self.runs.append(run)
        return {"recorded": True, "new_item_ids": len(run["item_ids"])}

    async def push_calls(self, calls):
        self.calls.extend(calls)
        return {"accepted": len(calls), "duplicates": 0, "rejected": []}

    async def push_mentions(self, mentions):
        self.mentions.extend(mentions)
        return {"accepted": len(mentions), "rejected": []}


def freshness_entry(channel="NoamGil", source="telegram", last_ok_at=None, stale=False):
    return {"influencer": "x", "source": source, "channel": channel,
            "last_ok_at": last_ok_at.isoformat().replace("+00:00", "Z") if last_ok_at else None,
            "last_ok_collector": "mac" if last_ok_at else None, "last_run_at": None,
            "last_run_status": None, "stale": stale}


async def add_config(session_factory, name="TG", source_type="telegram", channels=("NoamGil",),
                     track_record=True, enabled=True, purpose="finance", **spec):
    async with session_factory() as db:
        cfg = SourceConfig(id=uuid.uuid4(), name=name, source_type=source_type, credential_ref="TG",
                           collect_spec={"channels": list(channels), **spec}, purpose=purpose,
                           track_record=track_record, enabled=enabled)
        db.add(cfg)
        await db.commit()
        await db.refresh(cfg)
        return cfg


def feeder(session_factory, orchestrator, extraction, trender) -> SchedulerService:
    return SchedulerService(session_factory=session_factory, orchestrator=orchestrator,
                            extraction_service=extraction, trender_client=trender,
                            interval_seconds=60)
