"""
Collector runs - the collection path shared by the daily runner (Mac) and the server standby.

One run covers one channel of one track-record source config:

1. Window (the shared contract): ``since = max(last_ok - 48 h, now - 7 d)`` (no history:
   7 days). The server standby takes ``last_ok`` from trender's ``GET /freshness``
   (``window_source="freshness"``). The Mac runner does not call ``/freshness`` (it stays
   behind the edge's basic auth; only the two token-protected POSTs are exempt) and uses the
   start of its OWN last ``ok`` run of that channel from the local database
   (``window_source="local"``: a completed ``collector-mac`` / ``collector-manual`` cycle of
   that channel with no failed or deferred item; a partial run does not move the window, so
   its failed items are retried for up to 7 days; an
   unexpectedly empty run does not move it either). The start is floored to midnight UTC
   (YouTube dates have day precision) and handed to the collector as ``days_back``; items
   published before it are dropped.
2. The feeder cycle (``SchedulerService.run_cycle_with_stats``) collects, drops items in the
   local ledger, then this module's prefilter asks trender which of the rest any collector
   already processed (``collector-items/lookup``) and skips those, and (standby only) keeps
   the rest under the daily LLM budget. Extraction, storing, the calls and mentions push are
   the feeder's own.
3. ``POST /collector-runs`` with the ids of every in-window item that is now processed
   (extracted here, known locally or by trender): status ``ok``,
   ``partial`` (some items failed collection or extraction, a video has no text, the budget ran out, or a channel
   that usually has items came back empty) or
   ``failed`` (the collection or the cycle failed; still posted so trender records the
   attempt). A run trender refuses (e.g. 422 unmapped channel) is logged, never raised.

Channel identity is the name the calls cite (``citation.channel``): the collector's item
``channel``. Before anything is collected it is taken from the matching freshness entry, the
source config's ``collect_spec["channel_names"]`` alias map (``{"@handle": "Display Name"}``,
needed when a YouTube handle does not resemble the channel's display name), or the configured
channel without ``@`` / URL prefix.
"""
import logging
import math
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from sqlalchemy import select

from ..models import Cycle, SourceConfig
from ..models.cycle import CycleStatus
from .scheduler_service import SchedulerService, _parse_iso
from .trender_client import MAX_ITEM_IDS

logger = logging.getLogger(__name__)

WINDOW_OVERLAP = timedelta(hours=48)
MAX_LOOKBACK = timedelta(days=7)
ERROR_MAX_CHARS = 500
BUDGET_REACHED = "budget reached"
EMPTY_UNEXPECTED = "no items collected (earlier runs of this channel had some)"
# Collectors whose runs are this machine's own (the daily runner's), for the local window.
LOCAL_COLLECTORS = ("mac", "manual")
WINDOW_SOURCES = ("freshness", "local")
# Newest local cycles looked at for the last ok run (a week of daily runs of many channels).
LOCAL_RUNS_SCANNED = 1000
# Failure counters: any of them non-zero makes a run partial.
_PARTIAL_STATS = ("collector_failed", "extraction_failed", "deferred", "empty_unexpected")


def partial_stats(source_type: str) -> Tuple[str, ...]:
    """An item without text makes a run partial too, except on Telegram: a post can be just a
    picture and never get a text, and must not hold the channel's window back for a week."""
    return _PARTIAL_STATS if source_type == "telegram" else _PARTIAL_STATS + ("no_text",)


def window_since(last_ok_at: Optional[datetime], now: datetime) -> datetime:
    """Start of the collection window: ``max(last_ok_at - 48 h, now - 7 d)``."""
    floor = now - MAX_LOOKBACK
    if last_ok_at is None:
        return floor
    return max(last_ok_at - WINDOW_OVERLAP, floor)


def midnight(value: datetime) -> datetime:
    return value.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)


def collector_days(since: datetime, now: datetime) -> int:
    """Whole days back from ``now`` that cover ``since`` (the collectors' ``days_back``)."""
    return max(1, math.ceil((now - since).total_seconds() / 86400))


def iso_z(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


_URL_PREFIX = re.compile(
    r"^(https?://)?(www\.)?(t\.me/(s/)?|telegram\.me/|youtube\.com/(c/|user/|channel/)?)", re.I)


def _strip(name: str) -> str:
    return _URL_PREFIX.sub("", str(name or "").strip()).strip("/").lstrip("@")


def channel_key(name: Any) -> str:
    """Loose comparison key: no URL prefix, no ``@``, case and punctuation ignored."""
    return re.sub(r"[\W_]+", "", _strip(name)).lower()


def shared_item_id(item_id: str, source_type: str) -> str:
    """The id an item has in trender's shared ledger.

    Telegram ids are ``<channel>:<message id>`` with the channel as the source config spells it;
    the Mac and the server may spell it differently (``@NoamGil``, ``noamgil``), and trender
    compares channels case-insensitively, so the channel part is sent bare and lower-case.
    YouTube video ids are case-sensitive and go as they are.
    """
    if source_type == "telegram" and ":" in item_id:
        channel, message_id = item_id.rsplit(":", 1)
        return f"{_strip(channel).lower()}:{message_id}"
    return item_id


def citation_channel(collect_spec: Optional[Dict[str, Any]], configured: str) -> str:
    """The name calls of ``configured`` cite: its alias, else the bare configured name."""
    aliases = (collect_spec or {}).get("channel_names") or {}
    if isinstance(aliases, dict) and aliases.get(configured):
        return str(aliases[configured])
    return _strip(configured)


def configured_channels(config: SourceConfig) -> List[str]:
    channels = (config.collect_spec or {}).get("channels") or []
    if isinstance(channels, str):
        channels = [channels]
    return [str(c) for c in channels if str(c).strip()]


def find_entry(entries: Iterable[Dict[str, Any]], source_type: str, config: SourceConfig,
               configured: str) -> Optional[Dict[str, Any]]:
    """The freshness entry for ``configured`` (same source, loosely equal channel name)."""
    keys = {channel_key(configured), channel_key(citation_channel(config.collect_spec, configured))}
    for entry in entries:
        if entry.get("source") == source_type and channel_key(entry.get("channel")) in keys:
            return entry
    return None


@dataclass
class ChannelRun:
    """One collector run: what was posted to trender, plus local bookkeeping."""

    collector: str
    source: str
    channel: str
    config_name: str
    configured: str
    window_since: datetime
    started_at: datetime
    finished_at: Optional[datetime] = None
    status: str = "ok"
    error: Optional[str] = None
    items_seen: int = 0
    item_ids: List[str] = field(default_factory=list)
    calls_sent: int = 0
    stats: Dict[str, int] = field(default_factory=dict)
    posted: bool = False
    post_error: Optional[str] = None

    def payload(self) -> Dict[str, Any]:
        ids = self.item_ids
        if len(ids) > MAX_ITEM_IDS:
            logger.warning("Run for %s:%s processed %d items; reporting the first %d",
                           self.source, self.channel, len(ids), MAX_ITEM_IDS)
            ids = ids[:MAX_ITEM_IDS]
        return {
            "collector": self.collector, "source": self.source, "channel": self.channel,
            "started_at": iso_z(self.started_at),
            "finished_at": iso_z(self.finished_at or self.started_at),
            "status": self.status, "window_since": iso_z(self.window_since),
            "items_seen": self.items_seen, "item_ids": list(ids),
            "calls_sent": self.calls_sent, "error": self.error,
        }

    def summary(self) -> Dict[str, Any]:
        """Counts only, for run-log summaries."""
        return {"config": self.config_name, "channel": f"{self.source}:{self.channel}",
                "status": self.status, "error": self.error, "items_seen": self.items_seen,
                "processed": len(self.item_ids), "calls_sent": self.calls_sent,
                "window_since": iso_z(self.window_since), "posted": self.posted,
                "post_error": self.post_error, "stats": dict(self.stats)}


class CollectorRunService:
    """Runs one channel through the feeder cycle and reports it to trender as a collector run."""

    def __init__(self, feeder: SchedulerService, collector: str, trender_client=None,
                 now: Optional[Callable[[], datetime]] = None, window_source: str = "freshness"):
        if window_source not in WINDOW_SOURCES:
            raise ValueError(f"window_source must be one of {WINDOW_SOURCES}")
        self.feeder = feeder
        self.collector = collector
        self.trender = trender_client or feeder.trender_client
        self._now = now or (lambda: datetime.now(timezone.utc))
        self.window_source = window_source

    async def plan(self, config: SourceConfig, configured: str,
                   entry: Optional[Dict[str, Any]]) -> Tuple[str, datetime, Optional[datetime]]:
        """``(channel name, window start, last ok)`` for one configured channel, no collecting."""
        if self.window_source == "local":
            last_ok = await self.last_local_ok(config, configured)
        else:
            last_ok = _parse_iso((entry or {}).get("last_ok_at"))
        since = midnight(window_since(last_ok, self._now()))
        name = (entry or {}).get("channel") or citation_channel(config.collect_spec, configured)
        return name, since, last_ok

    async def last_local_ok(self, config: SourceConfig, configured: str) -> Optional[datetime]:
        """Start of this machine's last ``ok`` run of ``configured`` within the 7-day reach."""
        names = [f"collector-{c}:{config.name}" for c in LOCAL_COLLECTORS]
        async with self.feeder.session_factory() as db:
            rows = (await db.execute(
                select(Cycle.started_at, Cycle.config_snapshot).where(
                    Cycle.name.in_(names),
                    Cycle.status == CycleStatus.COMPLETED,
                    Cycle.started_at.is_not(None),
                ).order_by(Cycle.started_at.desc()).limit(LOCAL_RUNS_SCANNED)
            )).all()
        reach = self._now() - MAX_LOOKBACK
        best = None
        for started, snapshot in rows:
            snapshot = snapshot if isinstance(snapshot, dict) else {}
            channels = (snapshot.get("collect_spec") or {}).get("channels")
            stats = snapshot.get("stats") or {}
            if channels != [configured] or any(stats.get(k) for k in partial_stats(config.source_type)):
                continue
            started = started if started.tzinfo else started.replace(tzinfo=timezone.utc)
            if started < reach:
                continue
            best = started if best is None else max(best, started)
        return best

    async def run_channel(self, config: SourceConfig, configured: str,
                          entry: Optional[Dict[str, Any]] = None, *, require_lookup: bool = False,
                          budget=None) -> ChannelRun:
        """Collect, extract, push and report one configured channel. Never raises."""
        source_type = config.source_type
        name, since, _ = await self.plan(config, configured, entry)
        now = self._now()
        run = ChannelRun(collector=self.collector, source=source_type, channel=name,
                         config_name=config.name, configured=configured, window_since=since,
                         started_at=now)
        days = collector_days(since, now)
        overrides: Dict[str, Any] = {"channels": [configured],
                                     **_spec_overrides(source_type, days)}
        if source_type == "youtube":
            seen = await self._local_seen(source_type)
            if seen:
                overrides["skip_video_ids"] = sorted(seen)

        state: Dict[str, Any] = {"budget_reached": False}
        detail: Dict[str, Any] = {}
        logger.info("Collector run (%s) %s:%s from %s (%d day(s))",
                    self.collector, source_type, name, iso_z(since), days)
        try:
            _, stats = await self.feeder.run_cycle_with_stats(
                config, timeframe_days=days, spec_overrides=overrides, cutoff=since,
                cycle_prefix=f"collector-{self.collector}",
                prefilter=self._prefilter(source_type, name, require_lookup, budget, state),
                detail=detail, started_at=now,
            )
        except Exception as exc:  # noqa: BLE001 - a failed collection is still reported
            run.status = "failed"
            run.error = f"{type(exc).__name__}: {exc}"[:ERROR_MAX_CHARS]
            logger.error("Collector run %s:%s failed: %s", source_type, name, run.error)
        else:
            self._apply(run, stats, detail, state, entry)
        run.finished_at = self._now()
        await self._post(run)
        return run

    # ------------------------------------------------------------------ #
    def _prefilter(self, source_type: str, name: str, require_lookup: bool, budget, state):
        async def prefilter(new_items):
            known = await self._known_elsewhere(source_type, name, new_items, require_lookup)
            known_items = [it for it in new_items if self._id(it, source_type) in known]
            rest = [it for it in new_items if self._id(it, source_type) not in known]
            if budget is not None and rest:
                rest, over = await budget.select(rest, source_type)
                if over:
                    state["budget_reached"] = True
                    logger.warning("LLM budget reached: %d item(s) of %s:%s left for later",
                                   len(over), source_type, name)
            return rest, known_items
        return prefilter

    async def _known_elsewhere(self, source_type, name, items, require_lookup) -> set:
        groups: Dict[str, Dict[str, str]] = {}  # channel -> shared id -> local id
        for it in items:
            item_id = self._id(it, source_type)
            if item_id is not None:
                groups.setdefault(str(it.get("channel") or name), {})[
                    shared_item_id(item_id, source_type)] = item_id
        known: set = set()
        for channel, ids in groups.items():
            try:
                answer = await self.trender.lookup_items(source_type, channel, list(ids))
                known |= {ids[i] for i in answer if i in ids}
            except Exception as exc:  # noqa: BLE001
                if require_lookup:
                    raise RuntimeError(f"trender item lookup failed: {exc}") from exc
                logger.warning("trender item lookup for %s:%s failed (%s); going on with the "
                               "local ledger only", source_type, channel, exc)
        if known:
            logger.info("%d item(s) of %s:%s were already processed by another collector",
                        len(known), source_type, name)
        return known

    def _apply(self, run: ChannelRun, stats, detail, state, entry) -> None:
        run.stats = dict(stats)
        run.items_seen = stats.get("collected", 0)
        run.item_ids = list(dict.fromkeys(
            shared_item_id(i, run.source) for i in detail.get("processed_ids") or []))
        run.calls_sent = int(detail.get("calls_sent") or 0)
        channels = Counter(c for c in detail.get("channels") or [] if c)
        if entry is None and channels:
            run.channel = channels.most_common(1)[0][0]
        problems = []
        if stats.get("collector_failed"):
            problems.append(f"{stats['collector_failed']} item(s) failed collection")
        if detail.get("failed_ids"):
            problems.append(f"{len(detail['failed_ids'])} item(s) failed extraction")
        if stats.get("no_text") and "no_text" in partial_stats(run.source):
            problems.append(f"{stats['no_text']} without text")
        if state.get("budget_reached"):
            run.status, run.error = "partial", BUDGET_REACHED
        elif problems or detail.get("deferred_ids"):
            run.status, run.error = "partial", "; ".join(problems) or None
        elif stats.get("empty_unexpected"):
            run.status, run.error = "partial", EMPTY_UNEXPECTED

    async def _post(self, run: ChannelRun) -> None:
        try:
            await self.trender.post_collector_run(run.payload())
            run.posted = True
            logger.info("Collector run %s:%s posted: %s, %d item(s), %d call(s)",
                        run.source, run.channel, run.status, len(run.item_ids), run.calls_sent)
        except Exception as exc:  # noqa: BLE001 - the work is done; report, do not raise
            run.post_error = f"{type(exc).__name__}: {exc}"[:ERROR_MAX_CHARS]
            hint = (" (trender has no influencer for this channel: seed its influencer_channels "
                    "or set collect_spec channel_names)"
                    if getattr(exc, "status_code", None) == 422 else "")
            logger.error("Could not post the collector run for %s:%s: %s%s",
                         run.source, run.channel, run.post_error, hint)

    async def _local_seen(self, source_type: str) -> set:
        async with self.feeder.session_factory() as db:
            return await self.feeder._seen_ids(db, source_type)

    @staticmethod
    def _id(item, source_type):
        return SchedulerService._item_id(item, source_type)


def _spec_overrides(source_type: str, days: int) -> Dict[str, Any]:
    from ..backfill import spec_overrides_for  # collector limits for a multi-day window
    return spec_overrides_for(source_type, days, None)
