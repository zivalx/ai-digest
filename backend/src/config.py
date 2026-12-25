"""
Application settings for the channel-intelligence feeder.

Kept intentionally light: values are read from the environment on demand so
tests can set/override env vars and call `get_settings()` to pick them up.
The rest of ai-digest reads env via ``os.getenv`` directly; this module just
centralises the feeder-specific knobs.
"""
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class FeederSettings:
    """Channel-intel feeder configuration, sourced from environment variables."""

    trender_base_url: str
    trender_ingest_token: Optional[str]
    anthropic_model: str
    xai_model: str
    deepseek_model: str
    llm_providers: str
    feeder_interval_seconds: int
    feeder_enabled: bool
    trender_timeout_seconds: float = 120.0
    trender_push_batch_size: int = 50
    log_dir: str = ""
    # Daily collection runner (python -m src.daily_runner): SourceConfig names, "*" = all.
    daily_runner_sources: str = ""
    # Server standby: collect stale channels itself while the Mac runner is not reporting.
    track_record_standby_enabled: bool = False
    track_record_standby_channels: str = ""
    track_record_standby_stale_hours: float = 36.0
    llm_daily_budget_usd: float = 1.0
    llm_usd_per_mtok: float = 3.0
    # Outer limit on one collection in the feeder cycle; 0 = no limit.
    collection_timeout_seconds: float = 7200.0
    # Collector sources that degrade /health/deep while cooling down, comma-separated; empty = none.
    health_critical_sources: str = ""


def _as_bool(value: Optional[str], default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


def _positive(name: str, default: float, cast=float):
    """Env value as a positive number; unset, malformed or non-positive falls back."""
    try:
        value = cast(os.getenv(name, "").strip() or default)
    except ValueError:
        return default
    return value if value > 0 else default


def _non_negative(name: str, default: float) -> float:
    """Env value as a number >= 0 (0 is meaningful, e.g. a budget of nothing)."""
    try:
        value = float(os.getenv(name, "").strip() or default)
    except ValueError:
        return default
    return value if value >= 0 else default


logger = logging.getLogger(__name__)


def _clean_secret(name: str, value: Optional[str]) -> Optional[str]:
    value = (value or "").strip()
    if value.startswith("#"):
        # An env template line like "KEY=  # note" can load the note as the value.
        logger.warning("%s looks like a comment, not a value; treating it as unset", name)
        return None
    return value or None


def secret_env(name: str) -> Optional[str]:
    """A secret from the environment, trimmed; unset, blank or ``#...`` gives None.

    Only the variable's name is ever logged, never its value.
    """
    return _clean_secret(name, os.getenv(name))


def _ingest_token() -> Optional[str]:
    """TRENDER_INGEST_TOKEN, or the first line of the file TRENDER_INGEST_TOKEN_FILE names.

    The file form keeps the token out of launchd plists and process listings (the Mac
    runner). An unreadable file means no token; the value is never logged.
    """
    if os.getenv("TRENDER_INGEST_TOKEN"):
        return secret_env("TRENDER_INGEST_TOKEN")
    path = (os.getenv("TRENDER_INGEST_TOKEN_FILE") or "").strip()
    if not path or path.startswith("#"):
        return None
    try:
        lines = Path(path).expanduser().read_text(encoding="utf-8").splitlines()
    except OSError:
        logger.warning("TRENDER_INGEST_TOKEN_FILE cannot be read; no ingest token")
        return None
    return _clean_secret("TRENDER_INGEST_TOKEN_FILE", lines[0] if lines else "")


# backend/logs (gitignored); on the server LOG_DIR points at the data volume.
DEFAULT_LOG_DIR = str(Path(__file__).resolve().parent.parent / "logs")


def get_settings() -> FeederSettings:
    """Read feeder settings from the current environment."""
    return FeederSettings(
        trender_base_url=os.getenv("TRENDER_BASE_URL", "http://localhost:8000"),
        trender_ingest_token=_ingest_token(),
        trender_timeout_seconds=_positive("TRENDER_TIMEOUT_SECONDS", 120.0),
        trender_push_batch_size=_positive("TRENDER_PUSH_BATCH_SIZE", 50, int),
        log_dir=os.getenv("LOG_DIR") or DEFAULT_LOG_DIR,
        anthropic_model=os.getenv("ANTHROPIC_MODEL", "claude-sonnet-5"),
        xai_model=os.getenv("XAI_MODEL", "grok-4"),
        deepseek_model=os.getenv("DEEPSEEK_MODEL", "deepseek-chat"),
        llm_providers=os.getenv("LLM_PROVIDERS", "anthropic,xai,deepseek"),
        feeder_interval_seconds=int(os.getenv("FEEDER_INTERVAL_SECONDS", "21600")),
        feeder_enabled=_as_bool(os.getenv("FEEDER_ENABLED"), default=False),
        daily_runner_sources=os.getenv("DAILY_RUNNER_SOURCES", ""),
        track_record_standby_enabled=_as_bool(os.getenv("TRACK_RECORD_STANDBY_ENABLED"), default=False),
        track_record_standby_channels=os.getenv("TRACK_RECORD_STANDBY_CHANNELS", ""),
        track_record_standby_stale_hours=_positive("TRACK_RECORD_STANDBY_STALE_HOURS", 36.0),
        llm_daily_budget_usd=_non_negative("LLM_DAILY_BUDGET_USD", 1.0),
        llm_usd_per_mtok=_positive("LLM_USD_PER_MTOK", 3.0),
        collection_timeout_seconds=_non_negative("COLLECTION_TIMEOUT_SECONDS", 7200),
        health_critical_sources=os.getenv("HEALTH_CRITICAL_SOURCES", ""),
    )
