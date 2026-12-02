"""
Server standby (Step 2 of the trender collector contract).

The owner's Mac collects and extracts every channel once a day (``python -m src.daily_runner``,
collector ``mac``). While it does, trender's ``GET /freshness`` shows each channel fresh and the
server does nothing extra. When a channel goes stale (no ``ok``/``partial`` run for
``TRACK_RECORD_STANDBY_STALE_HOURS``, default 36), each feeder tick of the server collects and
extracts that channel itself, as collector ``server`` with the paid API key, through the same
path as the runner (``collector_runs``): items any collector already processed are skipped,
and extraction stops when today's estimated LLM spend would pass ``LLM_DAILY_BUDGET_USD``
(the run is then posted as ``partial`` with error ``budget reached``). Once the Mac posts again
the channel is fresh and the standby goes idle.

Settings: ``TRACK_RECORD_STANDBY_ENABLED`` (default false), ``TRACK_RECORD_STANDBY_CHANNELS``
(comma list of ``source:channel``, ``*`` = all), ``TRACK_RECORD_STANDBY_STALE_HOURS``,
``LLM_DAILY_BUDGET_USD``, ``LLM_USD_PER_MTOK``. It runs inside the feeder tick, so it also
needs ``FEEDER_ENABLED=true``.

A stale channel is collected through a finance, track-record source config of the same source
type that lists it (``collect_spec.channels``, names compared loosely, or its
``channel_names`` alias). The config's ``enabled`` flag is not required: with the Mac doing
the daily work the server's regular feeder sources are usually switched off, and the allow-list
is the opt-in. ``last_state()`` feeds ``/health/deep`` (never degraded by the standby).
"""
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from sqlalchemy import select

from .. import run_log
from ..config import FeederSettings, get_settings
from ..models import SourceConfig
from .collector_runs import (
    BUDGET_REACHED, ChannelRun, CollectorRunService, channel_key, citation_channel,
    configured_channels,
)
from .llm_budget import DailyBudget
from .scheduler_service import _parse_iso

logger = logging.getLogger(__name__)

COLLECTOR = "server"

_LAST_STATE: Dict[str, Any] = {"state": "idle", "channels": [], "at": None}


def last_state() -> Dict[str, Any]:
    """The standby state after the last tick in this process (``idle`` before the first)."""
    return dict(_LAST_STATE)


def standby_allows(allowed: str, source: str, channel: str) -> bool:
    """Is ``source:channel`` in the comma list ``allowed`` (``*`` = every channel)?"""
    for entry in (allowed or "").split(","):
        entry = entry.strip()
        if entry == "*":
            return True
        if ":" not in entry:
            continue
        src, name = entry.split(":", 1)
        if src.strip().lower() == source and channel_key(name) == channel_key(channel):
            return True
    return False


def is_stale(entry: Dict[str, Any], now: datetime, stale_hours: float) -> bool:
    """Stale when the last ok/partial run is older than ``stale_hours``.

    A channel with no run at all follows trender's own ``stale`` flag, which waits a grace
    period on a brand-new install instead of reporting every channel stale at once.
    """
    last_ok = _parse_iso(entry.get("last_ok_at"))
    if last_ok is None:
        return bool(entry.get("stale"))
    return now - last_ok > timedelta(hours=stale_hours)


class StandbyService:
    def __init__(self, feeder, settings: Optional[FeederSettings] = None, trender_client=None,
                 now: Optional[Callable[[], datetime]] = None):
        self.feeder = feeder
        self.settings = settings
        self.trender = trender_client
        self._now = now or (lambda: datetime.now(timezone.utc))
        self.state: Dict[str, Any] = {"state": "idle", "channels": []}

    async def tick(self) -> List[ChannelRun]:
        """One standby pass. Never raises; returns the runs it made."""
        settings = self.settings or get_settings()
        if not settings.track_record_standby_enabled:
            self._set("disabled", [])
            return []
        trender = self.trender or self.feeder.trender_client
        try:
            freshness = await trender.get_freshness()
        except Exception as exc:  # noqa: BLE001 - try again next tick
            logger.warning("Standby: trender freshness unavailable (%s); nothing done", exc)
            return []

        now = self._now()
        stale = [
            e for e in (freshness or {}).get("channels") or []
            if standby_allows(settings.track_record_standby_channels,
                              str(e.get("source")), str(e.get("channel")))
            and is_stale(e, now, settings.track_record_standby_stale_hours)
        ]
        if not stale:
            self._set("idle", [])
            return []

        targets = await self._targets(stale)
        if not targets:
            self._set("idle", [])
            return []

        budget = DailyBudget(self.feeder.session_factory, settings.llm_daily_budget_usd,
                             settings.llm_usd_per_mtok, now=self._now)
        runner = CollectorRunService(self.feeder, COLLECTOR, trender_client=trender, now=self._now)
        covering = [f"{e['source']}:{e['channel']}" for e, _, _ in targets]
        runs: List[ChannelRun] = []
        for entry, config, configured in targets:
            if await budget.remaining() <= 0:
                budget.reached = True
                logger.warning("Standby: daily LLM budget of $%.2f reached; %s:%s waits",
                               settings.llm_daily_budget_usd, entry["source"], entry["channel"])
                continue
            label = f"{entry['source']}:{entry['channel']}"
            logger.info("Standby: %s is stale, collecting it on the server", label)
            with run_log.run_log("standby", label) as log:
                run = await runner.run_channel(config, configured, entry, require_lookup=True,
                                               budget=budget)
                log.summary["stats"] = run.summary()
            runs.append(run)
            if run.error == BUDGET_REACHED:
                budget.reached = True
        self._set(BUDGET_REACHED if budget.reached else "covering", covering)
        return runs

    async def _targets(self, entries) -> List[Tuple[Dict[str, Any], SourceConfig, str]]:
        """``(freshness entry, source config, configured channel)`` for each stale channel."""
        async with self.feeder.session_factory() as db:
            configs = (await db.execute(
                select(SourceConfig).where(
                    SourceConfig.purpose == "finance",
                    SourceConfig.track_record == True,  # noqa: E712
                ).order_by(SourceConfig.name)
            )).scalars().all()
        out = []
        for entry in entries:
            match = None
            for config in configs:
                if config.source_type != entry.get("source"):
                    continue
                for configured in configured_channels(config):
                    names = {channel_key(configured),
                             channel_key(citation_channel(config.collect_spec, configured))}
                    if channel_key(entry.get("channel")) in names:
                        match = (entry, config, configured)
                        break
                if match:
                    break
            if match is None:
                logger.warning(
                    "Standby: %s:%s is stale but no finance track-record source config lists it "
                    "(collect_spec channels, or a channel_names alias); skipped",
                    entry.get("source"), entry.get("channel"))
                continue
            out.append(match)
        return out

    def _set(self, state: str, channels: List[str]) -> None:
        self.state = {"state": state, "channels": list(channels)}
        _LAST_STATE.update(self.state, at=self._now())
