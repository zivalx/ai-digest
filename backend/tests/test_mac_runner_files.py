"""
The Mac daily runner's launchd files (backend/scripts/mac). Only ``install.sh --print`` is run
here: it renders the plist to stdout and touches nothing (no LaunchAgents file, no launchctl).
"""
import os
import plistlib
import subprocess
import sys
from pathlib import Path

import pytest

MAC = Path(__file__).resolve().parents[1] / "scripts" / "mac"
INSTALL, UNINSTALL = MAC / "install.sh", MAC / "uninstall.sh"


def _render(tmp_path, *extra, collectors_src="/opt/collectors/src", **env_extra):
    token = tmp_path / "token"
    token.write_text("very-secret-token\n")
    token.chmod(0o600)
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    args = ["bash", str(INSTALL), "--print", "--python", sys.executable,
            "--database-url", "postgresql+asyncpg://me@localhost:5432/ai_digest_tr?ssl=disable&x=1",
            "--trender-base-url", "https://trender.example", "--token-file", str(token),
            "--telegram-session", "/Users/me/tg/telegram", "--log-dir", "/Users/me/logs", *extra]
    if collectors_src is not None:
        args += ["--collectors-src", collectors_src]
    env = {"HOME": str(home), "PATH": os.environ.get("PATH", "")}
    return subprocess.run(args, capture_output=True, text=True, env=env, timeout=30), home


def test_rendered_plist_runs_the_runner_daily_with_explicit_env(tmp_path):
    result, home = _render(tmp_path, "--hour", "5", "--minute", "30", "--sources", "TG,YT")
    assert result.returncode == 0, result.stderr
    plist = plistlib.loads(result.stdout.encode())

    assert plist["Label"] == "com.zivalx.ai-digest.daily-runner"
    assert plist["ProgramArguments"] == [sys.executable, "-m", "src.daily_runner"]
    assert plist["WorkingDirectory"] == str(MAC.parents[1])
    assert plist["StartCalendarInterval"] == {"Hour": 5, "Minute": 30}
    assert plist["RunAtLoad"] is False
    env = plist["EnvironmentVariables"]
    assert env["PYTHONPATH"] == "/opt/collectors/src"
    assert env["DATABASE_URL"] == "postgresql+asyncpg://me@localhost:5432/ai_digest_tr?ssl=disable&x=1"
    assert env["TRENDER_BASE_URL"] == "https://trender.example"
    assert env["TRENDER_INGEST_TOKEN_FILE"] == str(tmp_path / "token")
    assert "TRENDER_INGEST_TOKEN" not in env
    assert env["TELEGRAM_SESSION_PATH"] == "/Users/me/tg/telegram"
    assert env["LLM_PROVIDERS"] == "claude_code"
    assert env["LOG_DIR"] == "/Users/me/logs"
    assert env["DAILY_RUNNER_SOURCES"] == "TG,YT"
    assert env["FEEDER_ENABLED"] == "false"
    assert "/usr/bin" in env["PATH"].split(":")
    # --print writes nothing and the token never appears.
    assert "very-secret-token" not in result.stdout + result.stderr
    assert not (home / "Library").exists()


def test_defaults_are_six_am_and_every_track_record_source(tmp_path):
    result, _ = _render(tmp_path)
    plist = plistlib.loads(result.stdout.encode())
    assert plist["StartCalendarInterval"] == {"Hour": 6, "Minute": 0}
    assert plist["EnvironmentVariables"]["DAILY_RUNNER_SOURCES"] == "*"


def test_collectors_src_is_optional(tmp_path):
    # Without it the runner imports the connectors pinned in requirements.txt (the venv's).
    result, _ = _render(tmp_path, collectors_src=None)
    assert result.returncode == 0, result.stderr
    plist = plistlib.loads(result.stdout.encode())
    assert plist["EnvironmentVariables"]["PYTHONPATH"] == ""


@pytest.mark.parametrize("bad", [["--hour", "24"], ["--minute", "61"], ["--hour", "x"], ["--bogus"]])
def test_bad_arguments_are_refused(tmp_path, bad):
    result, _ = _render(tmp_path, *bad)
    assert result.returncode != 0 and not result.stdout


def test_required_values_are_required(tmp_path):
    env = {"HOME": str(tmp_path), "PATH": os.environ.get("PATH", "")}
    result = subprocess.run(["bash", str(INSTALL), "--print", "--python", sys.executable],
                            capture_output=True, text=True, env=env, timeout=30)
    assert result.returncode != 0 and "--database-url is required" in result.stderr


def test_scripts_are_valid_bash_and_executable():
    for script in (INSTALL, UNINSTALL):
        assert subprocess.run(["bash", "-n", str(script)]).returncode == 0
        assert os.access(script, os.X_OK)
    text = UNINSTALL.read_text()
    assert "launchctl bootout" in text and "com.zivalx.ai-digest.daily-runner" in text
    # install loads the agent only after writing a linted, private plist
    install = INSTALL.read_text()
    assert "plutil -lint" in install and "chmod 600" in install and "launchctl bootstrap" in install
