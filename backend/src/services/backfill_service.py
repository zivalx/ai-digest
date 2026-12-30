"""
Backfill Service - one-off track-record extraction over a channel's back catalog.

The scheduled feeder only sees NEW items. This collects a long window, filters
out items already read by a backfill (ledger: ``track_record_processed``) or by a feeder
cycle such as the daily runner (its ``CollectedData`` rows), prints an LLM cost estimate, asks for confirmation,
extracts, then pushes mentions to discovery and calls to the track record with
``origin="backfill"``. A new ``EXTRACTION_VERSION`` re-reads nothing by itself: items read
with an older version, or by the feeder (which does not record the version), are only read
again with ``reread_older=True``. trender keeps one call
per influencer, symbol and item, so a re-read adds newly found symbols but does not change
calls it already has.

Items whose collection failed, that have no transcript/text, or no publish time
are reported as unavailable and never ledgered, so a later run retries them.
``since`` is applied here on the normalized publish time (the collectors'
channel listing does not filter by date itself).

Calls are pushed for every extracted recommendation, including picks whose
mention row already existed; unpushed calls can be re-sent with ``repush()``.
Mapping/storing/pushing is reused from ``SchedulerService``.

Raw collected items (transcripts) are persisted as a ``CollectedData`` row on
EVERY run (real, dry and declined) under a ``backfill:<config name>`` cycle, so
the slow collection is never wasted. ``run(reuse_collected=True)`` replays them
instead of collecting again; ``scripts/export_transcripts.py`` dumps them to
disk. Collection is incremental: items stored successfully by earlier backfills are
passed to the collector as ``skip_video_ids`` (never re-fetched) and merged with
the newly collected ones; only the newly collected items are stored in the new
row. Dry runs make no LLM calls and no pushes but DO write that one row.
"""
import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from sqlalchemy import select

from ..models import CollectedData, Cycle, SourceConfig, TrackRecordProcessed
from ..models.cycle import CycleStatus
from .extraction_service import EXTRACTION_VERSION
from .scheduler_service import CallPushResult, SchedulerService, _iso
from .timestamps import normalize_published

logger = logging.getLogger(__name__)

BACKFILL_DEFAULT_CONCURRENCY = 1
BACKFILL_DEFAULT_DELAY_SECONDS = 6


@dataclass
class BackfillReport:
    items_found: int
    items_new: int
    est_input_tokens: int
    est_cost_usd: float
    calls_pushed: int  # accepted + duplicate (flagged pushed)
    dry_run: bool
    mentions_failed: int = 0
    calls_failed: int = 0  # transport / HTTP failures
    aborted_reason: Optional[str] = None  # extraction stopped early (e.g. bad API key)
    calls_accepted: int = 0
    calls_duplicate: int = 0
    calls_rejected: Dict[str, int] = field(default_factory=dict)  # reason -> count
    items: List[Dict[str, Any]] = field(default_factory=list)
    unavailable: List[Dict[str, Any]] = field(default_factory=list)  # id, title, reason
    items_read_before: int = 0  # read by the feeder or with an older version, left alone


def estimate_cost(items: List[Dict[str, Any]], usd_per_mtok: float) -> Tuple[int, float]:
    """Rough input-cost estimate: tokens = total transcript chars // 4."""
    chars = sum(len(it.get("transcript") or it.get("text") or "") for it in items)
    tokens = chars // 4
    return tokens, tokens / 1_000_000 * usd_per_mtok


def _published(item: Dict[str, Any]) -> Any:
    return item.get("published_at") or item.get("upload_date") or item.get("date")


def _unavailable_reason(item: Dict[str, Any], source_type: str, since: date) -> Tuple[str, bool]:
    """
    ``(reason, skip)`` for an item: reason is non-empty if it is unavailable
    (reported, retried next run); ``skip`` is True if it is simply older than
    ``since``.
    """
    if item.get("status") == "failed":
        return f"collection failed: {item.get('error') or 'unknown error'}", False
    if not (item.get("transcript") or item.get("text") or "").strip():
        return ("no text" if source_type == "telegram" else "no transcript"), False
    ts, _ = normalize_published(_published(item))
    if ts is None:
        return "no publish time", False
    return "", ts[:10] < since.isoformat()


def backfill_cycle_name(source_config_name: str) -> str:
    return f"backfill:{source_config_name}"


class BackfillService:
    def __init__(self, orchestrator, extraction_service, trender_client, session_factory,
                 usd_per_mtok: float = 3.0):
        self.orchestrator = orchestrator
        self.extraction_service = extraction_service
        self.trender_client = trender_client
        self.session_factory = session_factory
        self.usd_per_mtok = usd_per_mtok
        # Reuse the feeder's mapping / store / push helpers.
        self._feeder = SchedulerService(
            session_factory=session_factory,
            orchestrator=orchestrator,
            extraction_service=extraction_service,
            trender_client=trender_client,
            interval_seconds=1,
        )

    async def run(
        self,
        source_config_name: str,
        since: date,
        limit: int,
        dry_run: bool,
        confirm: Callable[[str], bool],
        reuse_collected: bool = False,
        concurrency: Optional[int] = None,
        delay: Optional[float] = None,
        cookies_file: Optional[str] = None,
        no_whisper: bool = False,
        reread_older: bool = False,
    ) -> BackfillReport:
        async with self.session_factory() as db:
            config = (await db.execute(
                select(SourceConfig).where(SourceConfig.name == source_config_name)
            )).scalars().first()
            if config is None:
                raise ValueError(f"No source config named {source_config_name!r}")
            source_type = config.source_type

            # Explicit overrides: the orchestrator only setdefault()s the timeframe.
            days_back = max((date.today() - since).days, 1)
            spec = dict(config.collect_spec or {})
            spec["days_back"] = days_back
            spec["max_videos_per_channel"] = limit
            spec["max_messages"] = limit  # telegram's equivalent (no date filter there)
            if source_type == "youtube":
                # Gentle by default: a burst of requests gets the IP blocked.
                spec.setdefault("max_concurrency", BACKFILL_DEFAULT_CONCURRENCY)
                spec.setdefault("delay_seconds", BACKFILL_DEFAULT_DELAY_SECONDS)
                if concurrency is not None:
                    spec["max_concurrency"] = concurrency
                if delay is not None:
                    spec["delay_seconds"] = delay
                if cookies_file:
                    spec["cookies_file"] = cookies_file
                if no_whisper:
                    # Captions only: videos without captions fail fast and are
                    # retried next run instead of slow local transcription.
                    spec["whisper_model"] = ""
            cycle = Cycle(
                name=backfill_cycle_name(source_config_name),
                status=CycleStatus.COLLECTING,
                config_snapshot={"source_type": source_type, "collect_spec": spec,
                                 "purpose": "backfill"},
                started_at=datetime.now(timezone.utc),
            )
            db.add(cycle)
            await db.commit()
            await db.refresh(cycle)
            cycle_id = cycle.id

            try:
                if reuse_collected:
                    items = await self._load_collected(db, source_config_name, source_type)
                else:
                    # Incremental: items already collected successfully by earlier
                    # backfills are not fetched again (only youtube honours the
                    # skip list); they are merged back in below.
                    stored_ok = await self._load_collected(
                        db, source_config_name, source_type, required=False,
                        successful_only=True,
                    )
                    collect_spec = dict(spec)
                    if source_type == "youtube" and stored_ok:
                        collect_spec["skip_video_ids"] = [
                            SchedulerService._item_id(it, source_type) for it in stored_ok
                        ]
                    result = await self.orchestrator.collect(
                        source_type=source_type,
                        credential_ref=config.credential_ref,
                        collect_spec=collect_spec,
                        timeframe_days=days_back,
                    )
                    collected = result.get("data", []) or []
                    new_ids = {SchedulerService._item_id(it, source_type) for it in collected}
                    items = collected + [
                        it for it in stored_ok
                        if SchedulerService._item_id(it, source_type) not in new_ids
                    ]
                    if stored_ok:
                        logger.info(
                            "Backfill %s: %d newly collected, %d reused from earlier runs",
                            source_config_name, len(collected), len(items) - len(collected),
                        )
                    # Persist raw items right away: transcripts are slow to get
                    # and worth keeping even if this run is dry or declined.
                    raw = _iso(collected)
                    db.add(CollectedData(
                        cycle_id=cycle_id,
                        source_type=source_type,
                        source_name=SchedulerService._source_name(result),
                        data=raw,
                        data_size_bytes=len(str(raw)),
                        item_count=len(collected),
                        collection_time_ms=(result.get("metadata") or {}).get("collection_time_ms"),
                    ))
                    await db.commit()
            except Exception as e:  # noqa: BLE001
                await self._fail_cycle(db, cycle_id, e)
                raise

            current = set((await db.execute(
                select(TrackRecordProcessed.item_id).where(
                    TrackRecordProcessed.source_type == source_type,
                    TrackRecordProcessed.extraction_version == EXTRACTION_VERSION,
                )
            )).scalars().all())
            # Read by the feeder or by a backfill of any version.
            done = current if reread_older else await self._feeder._seen_ids(db, source_type)
            read_before = 0
            new_items = []
            unavailable = []
            queued: set = set()
            for it in items:
                item_id = SchedulerService._item_id(it, source_type)
                if item_id is None or item_id in queued:
                    continue
                queued.add(item_id)
                reason, too_old = _unavailable_reason(it, source_type, since)
                if item_id in done:
                    read_before += item_id not in current and not reason and not too_old
                    continue
                if reason:
                    unavailable.append({"id": item_id, "title": it.get("title"), "reason": reason})
                elif not too_old:
                    new_items.append(it)

            tokens, cost = estimate_cost(new_items, self.usd_per_mtok)
            listing = [
                {
                    "id": SchedulerService._item_id(it, source_type),
                    "title": it.get("title"),
                    "published": _published(it),
                    "transcript_chars": len(it.get("transcript") or it.get("text") or ""),
                }
                for it in new_items
            ]
            report = BackfillReport(
                len(items), len(new_items), tokens, cost, 0, dry_run,
                items=listing, unavailable=unavailable, items_read_before=read_before,
            )
            summary = (
                f"{len(items)} item(s) found, {len(new_items)} new for extraction "
                f"{EXTRACTION_VERSION} ({len(unavailable)} unavailable); "
                f"est. {tokens} input tokens (~${cost:.2f})"
                + (f"; {read_before} already read (by the feeder or an older version), not read again"
                   if read_before else "")
            )
            logger.info("Backfill %s: %s", source_config_name, summary)
            proceed = bool(new_items) and not dry_run
            if proceed and not confirm(f"{summary}. Proceed?"):
                logger.info("Backfill declined; nothing extracted")
                proceed = False
            if not proceed:
                # Collection-only run: data is stored, nothing extracted/pushed.
                cycle.status = CycleStatus.COMPLETED
                cycle.completed_at = datetime.now(timezone.utc)
                await db.commit()
                return report

            cycle.status = CycleStatus.SUMMARIZING
            await db.commit()
            try:
                ext_items = [self._feeder._to_extraction_item(it, source_type) for it in new_items]
                raw_by_ext = {id(e): it for e, it in zip(ext_items, new_items)}
                failed_ids: set = set()

                def on_error(ext_item, exc):
                    raw = raw_by_ext.get(id(ext_item))
                    if raw is not None:
                        failed_ids.add(SchedulerService._item_id(raw, source_type))

                mentions = await self.extraction_service.extract(ext_items, on_error=on_error)
                report.aborted_reason = getattr(self.extraction_service, "aborted_reason", None)
                stored = await self._feeder._store_mentions(db, cycle.id, mentions)
                await self._feeder._push(db, stored)
                report.mentions_failed = sum(1 for row, _ in stored if not row.pushed_to_trender)
                # Calls for ALL extracted recommendations, incl. pre-existing rows.
                pending = await self._feeder._attach_calls(db, mentions, origin="backfill")
                self._apply_calls(report, await self._feeder._push_calls(db, pending))

                # Failed items get no ledger row so the next run retries them.
                for listed in listing:
                    if listed["id"] in failed_ids:
                        continue
                    db.add(TrackRecordProcessed(
                        source_type=source_type,
                        item_id=listed["id"],
                        extraction_version=EXTRACTION_VERSION,
                    ))
                cycle.status = CycleStatus.COMPLETED
                cycle.completed_at = datetime.now(timezone.utc)
                await db.commit()
            except Exception as e:  # noqa: BLE001
                await self._fail_cycle(db, cycle_id, e)
                raise
            return report

    @staticmethod
    async def _fail_cycle(db, cycle_id, exc: Exception) -> None:
        await db.rollback()
        fresh = await db.execute(select(Cycle).where(Cycle.id == cycle_id))
        cycle = fresh.scalar_one()
        cycle.status = CycleStatus.FAILED
        cycle.error_message = str(exc)
        cycle.completed_at = datetime.now(timezone.utc)
        await db.commit()
        logger.error("Backfill cycle %s failed: %s", cycle_id, exc, exc_info=True)

    @staticmethod
    async def _load_collected(
        db, source_config_name: str, source_type: str,
        required: bool = True, successful_only: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Items stored by earlier backfills of this source config. Rows are tied to
        the config via their cycle's name (``backfill:<config name>``); merged
        newest-first, deduped by item id (newest wins).
        """
        rows = (await db.execute(
            select(CollectedData)
            .join(Cycle, Cycle.id == CollectedData.cycle_id)
            .where(Cycle.name == backfill_cycle_name(source_config_name))
            .order_by(Cycle.started_at.desc(), CollectedData.collected_at.desc())
        )).scalars().all()
        rows = [r for r in rows if isinstance(r.data, list) and r.data]
        if not rows and not required:
            return []
        if not rows:
            raise ValueError(
                f"No stored collected data for source config {source_config_name!r}; "
                "run a backfill (or --dry-run) without --from-collected first"
            )
        items: List[Dict[str, Any]] = []
        seen: set = set()
        for row in rows:
            for it in row.data:
                item_id = SchedulerService._item_id(it, source_type)
                if item_id is None or item_id in seen:
                    continue
                if successful_only and (
                    it.get("status") == "failed"
                    or not (it.get("transcript") or it.get("text") or "").strip()
                ):
                    continue  # not marked seen: an older successful copy may exist
                seen.add(item_id)
                items.append(it)
        return items

    async def repush(self) -> CallPushResult:
        """Re-send stored, not-yet-accepted calls only (any age): no collection, no LLM."""
        async with self.session_factory() as db:
            return await self._feeder.repush_unpushed_calls(db, max_age_days=None)

    @staticmethod
    def _apply_calls(report: BackfillReport, calls: CallPushResult) -> None:
        report.calls_pushed = calls.pushed
        report.calls_accepted = calls.accepted
        report.calls_duplicate = calls.duplicate
        report.calls_rejected = dict(calls.rejected)
        report.calls_failed = calls.failed
