"""
The once-a-day Mac runner (``python -m src.daily_runner``, collector "mac"): per-source opt-in,
one collector run per configured channel, never an interactive prompt. Fakes only.
"""
import builtins
import json
import sys
from datetime import datetime, timedelta, timezone
from functools import partial
from types import SimpleNamespace

import pytest

from collector_fakes import (
    NOW, FakeExtraction, FakeOrchestrator, FakeTrender, add_config, feeder, freshness_entry,
    tg_message,
)
from src import daily_runner
from src.run_log import run_log
from src.services.trender_client import TrenderPushError


async def _run(session_factory, orch, trender, sources="*", **kw):
    fd = feeder(session_factory, orch, kw.pop("extraction", FakeExtraction()), trender)
    return await daily_runner.run_daily(sources=sources, feeder=fd, trender_client=trender,
                                        now=lambda: NOW, **kw)


@pytest.mark.asyncio
async def test_star_runs_every_enabled_track_record_finance_source(session_factory):
    await add_config(session_factory, name="TG", channels=("NoamGil", "Micha.Stocks"))
    await add_config(session_factory, name="Off", channels=("Off",), enabled=False)
    await add_config(session_factory, name="NoTR", channels=("NoTR",), track_record=False)
    await add_config(session_factory, name="General", channels=("Gen",), purpose="general")
    orch = FakeOrchestrator({"NoamGil": [tg_message(1)],
                             "Micha.Stocks": [tg_message(5, "Micha.Stocks")]})
    trender = FakeTrender()
    report = await _run(session_factory, orch, trender)

    assert [c["spec"]["channels"] for c in orch.calls] == [["NoamGil"], ["Micha.Stocks"]]
    assert [(r["collector"], r["channel"], r["status"]) for r in trender.runs] == [
        ("mac", "NoamGil", "ok"), ("mac", "Micha.Stocks", "ok")]
    assert [r["window_since"] for r in trender.runs] == ["2026-11-25T00:00:00Z"] * 2  # no history
    assert report.exit_code() == 0


@pytest.mark.asyncio
async def test_window_comes_from_the_runners_own_last_ok_run_not_from_freshness(session_factory):
    await add_config(session_factory, channels=("NoamGil", "Micha.Stocks"))
    # Trender's freshness must not be consulted from the Mac (it sits behind the edge's auth).
    trender = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=NOW)])
    ext = FakeExtraction(fail={"https://t.me/Micha.Stocks/5"})  # Micha.Stocks: a partial run
    await _run(session_factory, FakeOrchestrator({"NoamGil": [tg_message(1)],
                                                  "Micha.Stocks": [tg_message(5, "Micha.Stocks")]}),
               trender, extraction=ext)

    later = NOW + timedelta(days=1)
    trender2 = FakeTrender(channels=[freshness_entry("NoamGil", last_ok_at=NOW)])
    fd = feeder(session_factory, FakeOrchestrator([]), FakeExtraction(), trender2)
    await daily_runner.run_daily(sources="*", feeder=fd, trender_client=trender2, now=lambda: later)

    assert trender.freshness_calls == 0 and trender2.freshness_calls == 0
    windows = {r["channel"]: r["window_since"] for r in trender2.runs}
    # NoamGil: last ok run started at NOW -> NOW - 48 h, floored to midnight.
    assert windows["NoamGil"] == "2026-11-30T00:00:00Z"
    # Micha.Stocks: the partial run does not count, so still 7 days back from `later`.
    assert windows["Micha.Stocks"] == "2026-11-26T00:00:00Z"


@pytest.mark.asyncio
async def test_named_sources_opt_in_even_when_switched_off_for_the_feeder(session_factory):
    await add_config(session_factory, name="TG", channels=("NoamGil",), enabled=False)
    await add_config(session_factory, name="Other", channels=("Other",))
    orch = FakeOrchestrator({"NoamGil": [tg_message(1)]})
    report = await _run(session_factory, orch, FakeTrender(), sources=["tg"])
    assert [c["spec"]["channels"] for c in orch.calls] == [["NoamGil"]]
    assert report.exit_code() == 0


@pytest.mark.asyncio
async def test_unknown_or_non_track_record_names_are_errors(session_factory):
    await add_config(session_factory, name="TG")
    await add_config(session_factory, name="NoTR", track_record=False)
    report = await _run(session_factory, FakeOrchestrator([tg_message(1)]), FakeTrender(),
                        sources=["TG", "Nope", "NoTR"])
    assert len(report.runs) == 1
    assert any("Nope" in p for p in report.problems) and any("NoTR" in p for p in report.problems)
    assert report.exit_code() == 1


@pytest.mark.asyncio
async def test_nothing_opted_in_is_a_clear_error(session_factory):
    await add_config(session_factory)
    with pytest.raises(daily_runner.RunnerError, match="DAILY_RUNNER_SOURCES"):
        await _run(session_factory, FakeOrchestrator([]), FakeTrender(), sources="")


@pytest.mark.asyncio
async def test_exit_codes_partial_and_failed(session_factory):
    await add_config(session_factory)
    partial = await _run(session_factory, FakeOrchestrator([tg_message(1), tg_message(2)]),
                         FakeTrender(), extraction=FakeExtraction(fail={"https://t.me/NoamGil/2"}))
    assert partial.exit_code() == 3

    failed = await _run(session_factory, FakeOrchestrator(fail=RuntimeError("x")), FakeTrender())
    assert failed.exit_code() == 1

    unposted = await _run(session_factory, FakeOrchestrator([tg_message(3)]),
                          FakeTrender(run_error=TrenderPushError("down")))
    assert unposted.exit_code() == 1


@pytest.mark.asyncio
async def test_dry_run_plans_without_collecting_or_posting(session_factory):
    await add_config(session_factory)
    orch, trender = FakeOrchestrator([tg_message(1)]), FakeTrender()
    report = await _run(session_factory, orch, trender, dry_run=True)
    assert orch.calls == [] and trender.runs == [] and trender.lookups == []
    assert report.plan == [{"config": "TG", "source": "telegram", "channel": "NoamGil",
                            "window_since": "2026-11-25T00:00:00Z", "last_ok_at": None}]
    assert trender.freshness_calls == 0


@pytest.mark.asyncio
async def test_backlog_from_earlier_runs_is_pushed(session_factory):
    await add_config(session_factory)
    fd = feeder(session_factory, FakeOrchestrator([]), FakeExtraction(), FakeTrender())
    called = []

    async def drain():
        called.append(True)
        return {}

    fd.drain_backlog = drain
    await daily_runner.run_daily(sources="*", feeder=fd, trender_client=FakeTrender(), now=lambda: NOW)
    assert called == [True]


def test_runner_never_prompts(session_factory, monkeypatch, capsys):
    """Run from cron/launchd or a terminal alike, no code path may wait for keyboard input."""
    import asyncio

    asyncio.run(add_config(session_factory))
    seen = {}

    def try_to_prompt():
        seen["stdin_is_tty"] = sys.stdin.isatty()
        try:
            input("Enter Telegram login code: ")
        except Exception as exc:  # noqa: BLE001
            seen["input_error"] = str(exc)

    trender = FakeTrender()
    item = dict(tg_message(1), date=(datetime.now(timezone.utc) - timedelta(hours=1)).isoformat())
    orch = FakeOrchestrator([item], on_collect=try_to_prompt)
    fd = feeder(session_factory, orch, FakeExtraction(), trender)
    monkeypatch.setattr(daily_runner, "build_services", lambda: (fd, trender))
    monkeypatch.setattr(builtins, "input", lambda *a: pytest.fail("the runner prompted"))
    monkeypatch.setattr(sys, "argv", ["daily_runner"])

    assert daily_runner.main(["--source", "TG"]) == 0
    assert seen == {"stdin_is_tty": False, "input_error": "the daily runner never prompts"}
    assert [r["collector"] for r in trender.runs] == ["mac"]
    out = capsys.readouterr().out
    assert "telegram:NoamGil" in out and "ok" in out


def test_cli_rejects_unknown_collector():
    with pytest.raises(SystemExit):
        daily_runner.parse_args(["--collector", "server"])


@pytest.mark.parametrize("run_status, posted, expected", [
    ("ok", True, "ok"), ("partial", True, "partial"), ("failed", True, "failed"), ("ok", False, "failed"),
])
def test_summary_file_carries_the_run_status(tmp_path, monkeypatch, run_status, posted, expected):
    report = daily_runner.RunnerReport(
        runs=[SimpleNamespace(status=run_status, posted=posted, summary=lambda: {})])

    async def fake_run_daily(**_):
        return report

    monkeypatch.setattr(daily_runner, "build_services", lambda: (None, None))
    monkeypatch.setattr(daily_runner, "run_daily", fake_run_daily)
    monkeypatch.setattr(daily_runner, "format_report", lambda r: "")
    monkeypatch.setattr(daily_runner, "run_log", partial(run_log, log_dir=tmp_path))
    code = daily_runner.main(["--source", "X"])
    [summary] = tmp_path.glob("*.summary.json")
    assert json.loads(summary.read_text())["status"] == expected
    assert code == report.exit_code()
