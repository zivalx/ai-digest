"""
Once-a-day collection runner (Option A of the trender collector contract).

    cd backend && python -m src.daily_runner                    # sources from DAILY_RUNNER_SOURCES
    python -m src.daily_runner --source "Finance TG" --source "Finance YT"
    python -m src.daily_runner --dry-run                       # windows only: no collection, no LLM

Meant for cron / launchd on the owner's Mac (``scripts/mac/install.sh``), with
``LLM_PROVIDERS=claude_code`` so extraction runs on the signed-in Claude Code account. It never
prompts: stdin is detached and ``input()`` raises, so an expired Telegram session fails that
channel (reported to trender as a ``failed`` run) instead of hanging the job.

For every opted-in source config (finance purpose, track record on) and every channel in its
``collect_spec.channels``, one collector run (``services/collector_runs.py``):

* window ``since = max(start of this machine's last ok run of the channel - 48 h, now - 7 d)``
  from the local database (no history: 7 days). The runner never calls trender's
  ``GET /freshness``: from the Mac that route sits behind the edge's basic auth, and only the
  two token-protected POSTs below are reachable. A partial run does not move the window;
* items in the local ledger or that trender reports as known (``collector-items/lookup``)
  are not extracted again;
* the rest is extracted, calls and mentions are pushed (the feeder's own push, retries
  included), then ``POST /collector-runs`` with the processed item ids, status ``ok``,
  ``partial`` (some items failed) or ``failed`` (collection failed; still posted).
Earlier unpushed calls and mentions are retried at the end (the feeder's backlog drain).

Opt-in: ``DAILY_RUNNER_SOURCES`` (comma list of source config names, ``*`` = every enabled
finance source with the track record on), overridden by ``--source``. A named source runs
even if it is switched off for the server-style feeder (``enabled``); it must have the
track record on.

Logs: ``LOG_DIR/<UTC time>_daily-runner_<sources>.log`` plus ``.summary.json`` (one entry
per channel run). Exit code: 0 all ok, 1 a run failed, could not be posted, or a named source
is unusable, 2 nothing opted in, 3 some runs partial (rerun later: finished items are skipped).
"""
import argparse
import asyncio
import builtins
import logging
import os
import sys
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple, Union

from sqlalchemy import select

from .run_log import LOG_FORMAT, run_log

logger = logging.getLogger("daily_runner")

COLLECTORS = ("mac", "manual")


class RunnerError(Exception):
    """Nothing can run (no source opted in): the operator has to fix the configuration."""


@dataclass
class RunnerReport:
    runs: List[Any] = field(default_factory=list)          # ChannelRun
    problems: List[str] = field(default_factory=list)
    plan: List[Dict[str, Any]] = field(default_factory=list)
    dry_run: bool = False

    def exit_code(self) -> int:
        if self.problems or any(r.status == "failed" or not r.posted for r in self.runs):
            return 1
        if any(r.status == "partial" for r in self.runs):
            return 3
        return 0

    def status(self) -> str:
        return {0: "ok", 3: "partial"}.get(self.exit_code(), "failed")


def _names(sources: Union[str, Sequence[str], None]) -> List[str]:
    if sources is None:
        return []
    if isinstance(sources, str):
        sources = sources.split(",")
    return [s.strip() for s in sources if s and s.strip()]


async def select_configs(session_factory, sources) -> Tuple[list, List[str]]:
    """The opted-in source configs, plus a problem line per unusable name."""
    from .models import SourceConfig

    names = _names(sources)
    if not names:
        raise RunnerError(
            "no source is opted in to the daily runner: set DAILY_RUNNER_SOURCES (source config "
            "names, or * for every enabled finance source with the track record on) or pass --source")
    async with session_factory() as db:
        rows = (await db.execute(
            select(SourceConfig).where(SourceConfig.purpose == "finance").order_by(SourceConfig.name)
        )).scalars().all()
    if "*" in names:
        return [c for c in rows if c.enabled and c.track_record], []

    picked, problems = [], []
    for name in names:
        match = [c for c in rows if c.name.strip().lower() == name.lower()]
        if not match:
            problems.append(f"no finance source config named {name!r}")
        elif not match[0].track_record:
            problems.append(f"source config {name!r} does not have the track record on")
        elif match[0] not in picked:
            picked.append(match[0])
    return picked, problems


async def run_daily(
    *,
    sources: Union[str, Sequence[str], None],
    feeder=None,
    trender_client=None,
    collector: str = "mac",
    dry_run: bool = False,
    now: Optional[Callable[[], datetime]] = None,
) -> RunnerReport:
    """One daily pass. ``feeder`` / ``trender_client`` are injectable for tests."""
    from .services.collector_runs import CollectorRunService, configured_channels, iso_z

    if feeder is None:
        feeder, trender_client = build_services()
    trender = trender_client or feeder.trender_client
    report = RunnerReport(dry_run=dry_run)
    configs, report.problems = await select_configs(feeder.session_factory, sources)
    for problem in report.problems:
        logger.error("daily runner: %s", problem)

    service = CollectorRunService(feeder, collector, trender_client=trender, now=now,
                                  window_source="local")
    for config in configs:
        channels = configured_channels(config)
        if not channels:
            report.problems.append(f"source config {config.name!r} lists no channels")
            continue
        for configured in channels:
            if dry_run:
                name, since, last_ok = await service.plan(config, configured, None)
                report.plan.append({"config": config.name, "source": config.source_type,
                                    "channel": name, "window_since": iso_z(since),
                                    "last_ok_at": iso_z(last_ok) if last_ok else None})
                continue
            report.runs.append(await service.run_channel(config, configured, None))

    if not dry_run:
        await feeder.drain_backlog()
    return report


def build_services():
    """The real feeder (collectors, LLM chain from LLM_PROVIDERS, database) and trender client."""
    from .services.scheduler_service import SchedulerService
    from .services.source_status_store import install_status_store
    from .services.trender_client import TrenderClient

    install_status_store()
    trender = TrenderClient()
    return SchedulerService(trender_client=trender, interval_seconds=86400), trender


@contextmanager
def no_prompts() -> Iterator[None]:
    """Detach stdin and make ``input()`` fail, so nothing can wait for a keyboard."""
    def refuse(*_args, **_kwargs):
        raise RuntimeError("the daily runner never prompts")

    old_stdin, old_input = sys.stdin, builtins.input
    devnull = open(os.devnull, "r")
    sys.stdin, builtins.input = devnull, refuse
    try:
        yield
    finally:
        sys.stdin, builtins.input = old_stdin, old_input
        devnull.close()


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m src.daily_runner",
        description="Collect, extract and push the opted-in track-record channels once "
                    "(see the module docstring).")
    parser.add_argument("--source", action="append", metavar="NAME",
                        help="source config to run (repeatable; overrides DAILY_RUNNER_SOURCES)")
    parser.add_argument("--collector", choices=COLLECTORS, default="mac",
                        help="collector name reported to trender (default mac)")
    parser.add_argument("--dry-run", action="store_true",
                        help="print each channel's window; collect, extract and post nothing")
    return parser.parse_args(argv)


def format_report(report: RunnerReport) -> str:
    lines = []
    if report.dry_run:
        lines.append("DRY RUN (nothing collected, extracted or posted)")
        for p in report.plan:
            lines.append(f"  {p['config']}: {p['source']}:{p['channel']} from {p['window_since']}"
                         + (f" (last ok run {p['last_ok_at']})" if p["last_ok_at"]
                            else " (no ok run in 7 days)"))
    for run in report.runs:
        s = run.stats
        line = (f"  {run.config_name}: {run.source}:{run.channel} {run.status}"
                f" - seen {run.items_seen}, processed {len(run.item_ids)}, "
                f"sent to the LLM {s.get('new', 0) - s.get('known_elsewhere', 0) - s.get('deferred', 0) - s.get('no_text', 0)}, "
                f"calls {run.calls_sent}")
        if s.get("no_text"):
            line += f", {s['no_text']} without text (not marked as read, tried again while in the window)"
        if run.error:
            line += f" ({run.error})"
        if not run.posted:
            line += f" [run NOT posted to trender: {run.post_error}]"
        lines.append(line)
    for problem in report.problems:
        lines.append(f"  ERROR: {problem}")
    return "\n".join(lines) or "nothing to do"


def main(argv: Optional[List[str]] = None) -> int:
    from .config import get_settings

    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    sources = args.source or get_settings().daily_runner_sources
    label = ",".join(_names(sources)) or "none"
    with no_prompts():
        try:
            with run_log("daily-runner", label) as run:
                if run.log_path:
                    print(f"run log: {run.log_path}", file=sys.stderr)
                feeder, trender = build_services()
                report = asyncio.run(run_daily(
                    sources=sources, feeder=feeder, trender_client=trender,
                    collector=args.collector, dry_run=args.dry_run))
                run.summary["status"] = report.status()  # replaces run_log's "ok" (= did not crash)
                run.summary["stats"] = {
                    "collector": args.collector, "dry_run": args.dry_run,
                    "runs": [r.summary() for r in report.runs], "plan": report.plan,
                    "problems": report.problems, "exit_code": report.exit_code(),
                }
        except RunnerError as exc:
            print(f"daily runner: {exc}", file=sys.stderr)
            return 2
    print(format_report(report))
    return report.exit_code()


if __name__ == "__main__":
    sys.exit(main())
