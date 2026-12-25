"""
Collection Orchestrator Service

Orchestrates data collection from multiple sources using the connectors library.
This service DOES NOT collect data itself - it delegates to the connectors library.

Architecture:
    UI Config → CollectionOrchestrator → Connectors Library → Raw Data

Error vocabulary: apart from UnsupportedSourceError, `collect` raises only
CollectionError. Its `kind` is one of SOURCE_ERROR_KINDS (the shared class names
in `connectors`), "MissingCredentials", "Timeout" or "Unexpected". The library's
legacy AuthenticationError and RateLimitError count as "AuthFailed" and
"RateLimited". GNews and PyTrends report failures as a result instead of raising:
GNews' kind is read from the library's source status. PyTrends has no breaker (so
no status) in 0.2.0: its failure is "SourceCoolingDown" if the error text says
"is cooling down", else "Unexpected".

In connectors 0.2.0 the Telegram, Reddit and YouTube collectors swallow
per-channel errors: such a failure looks like an empty result here, and empties
are handled by the scheduler.
"""
import os
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone
import asyncio

import connectors

from ..config import secret_env

logger = logging.getLogger(__name__)


class UnsupportedSourceError(Exception):
    """Raised when attempting to collect from an unsupported source type."""
    pass


# Shared error classes of the connectors library, by name. None subclasses another.
SOURCE_ERROR_KINDS: tuple[str, ...] = (
    "RateLimited", "Blocked", "SourceDown", "AuthFailed",
    "SourceCoolingDown", "Incomplete", "NotFound", "BadData",
)


class CollectionError(Exception):
    """Raised when collection fails. `str(e)` is "<kind>: <message>"."""

    def __init__(
        self,
        message: str,
        *,
        source_type: Optional[str] = None,
        kind: str = "Unexpected",
        retry_after: Optional[float] = None,
        until: Optional[datetime] = None,
    ):
        super().__init__(message)
        self.message = message
        self.source_type = source_type
        self.kind = kind
        self.retry_after = retry_after
        self.until = until

    def __str__(self) -> str:
        return f"{self.kind}: {self.message}"


def classify_exception(exc: BaseException) -> str:
    """The CollectionError kind that stands for `exc`."""
    if isinstance(exc, CollectionError):
        return exc.kind
    for kind in SOURCE_ERROR_KINDS:
        if isinstance(exc, getattr(connectors, kind)):
            return kind
    # Legacy base classes, raised directly; checked after the shared subclasses.
    if isinstance(exc, connectors.AuthenticationError):
        return "AuthFailed"
    if isinstance(exc, connectors.RateLimitError):
        return "RateLimited"
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
        return "Timeout"
    return "Unexpected"


async def _load_statuses():
    """The library's per-source health snapshots."""
    return await connectors.source_statuses()


class CollectionOrchestrator:
    """
    Orchestrates collection from multiple sources.

    This class maps UI configurations to connector library calls.
    It does NOT implement collection logic - that's in the connectors library.
    """

    SUPPORTED_SOURCES = ["reddit", "youtube", "telegram", "twitter", "gnews", "pytrends"]

    def __init__(self):
        """Initialize orchestrator."""
        self.logger = logging.getLogger(f"{__name__}.{self.__class__.__name__}")

    def _apply_timeframe(
        self,
        source_type: str,
        collect_spec: Dict[str, Any],
        timeframe_days: int
    ) -> Dict[str, Any]:
        """
        Apply timeframe to collect_spec based on source type.

        Args:
            source_type: Type of source
            collect_spec: Original collect spec
            timeframe_days: Number of days back to collect

        Returns:
            Updated collect_spec with timeframe applied
        """
        spec = collect_spec.copy()

        if source_type == "pytrends":
            # PyTrends uses format: "today 1-d", "today 3-d", "today 7-d"
            spec.setdefault("timeframe", f"today {timeframe_days}-d")
        elif source_type in ("youtube", "telegram"):
            # collectors honours days_back for YouTube and Telegram (feat/honor-days-back):
            # out-of-window items are skipped before any caption or message processing.
            spec.setdefault("days_back", timeframe_days)
        elif source_type == "gnews":
            # GNews might support from/to parameters (check connector docs)
            # For now, we'll rely on the connector's default behavior
            pass
        # Reddit, Twitter, Telegram don't have built-in time filtering in basic API
        # They will return recent posts by default

        return spec

    async def collect(
        self,
        source_type: str,
        credential_ref: str,
        collect_spec: Dict[str, Any],
        timeframe_days: int = 1
    ) -> Dict[str, Any]:
        """
        Collect data from a single source.

        Args:
            source_type: Type of source ("reddit", "youtube", etc.)
            credential_ref: Reference to environment variable containing credentials
            collect_spec: Collection specification (what to collect)
            timeframe_days: Number of days back to collect (1-7)

        Returns:
            Dict containing:
                - data: List of collected items (Pydantic models as dicts)
                - metadata: Collection metadata
                - source_info: Source identification

        Raises:
            UnsupportedSourceError: If source type is not supported
            CollectionError: If collection fails
        """
        # Apply timeframe to collect_spec based on source type
        collect_spec = self._apply_timeframe(source_type, collect_spec, timeframe_days)
        if source_type not in self.SUPPORTED_SOURCES:
            raise UnsupportedSourceError(f"Source type '{source_type}' not supported")

        self.logger.info(f"Starting collection from {source_type}")
        start_time = datetime.now()

        try:
            # Dispatch to appropriate collector
            if source_type == "reddit":
                result = await self._collect_reddit(credential_ref, collect_spec)
            elif source_type == "youtube":
                result = await self._collect_youtube(credential_ref, collect_spec)
            elif source_type == "telegram":
                result = await self._collect_telegram(credential_ref, collect_spec)
            elif source_type == "twitter":
                result = await self._collect_twitter(credential_ref, collect_spec)
            elif source_type == "gnews":
                result = await self._collect_gnews(credential_ref, collect_spec)
            elif source_type == "pytrends":
                result = await self._collect_pytrends(credential_ref, collect_spec)
            else:
                raise UnsupportedSourceError(f"Handler for {source_type} not implemented")

            # Add metadata
            end_time = datetime.now()
            duration_ms = int((end_time - start_time).total_seconds() * 1000)

            return {
                **result,
                "metadata": {
                    "collection_time_ms": duration_ms,
                    "collected_at": end_time.isoformat(),
                    "source_type": source_type,
                }
            }

        except UnsupportedSourceError:
            raise
        except Exception as e:
            kind = classify_exception(e)
            if kind == "SourceCoolingDown":
                # Expected while the source's breaker is open; no traceback.
                self.logger.warning(f"Collection from {source_type} failed: {e}")
            else:
                self.logger.error(f"Collection from {source_type} failed: {e}", exc_info=True)
            if isinstance(e, CollectionError):
                e.source_type = e.source_type or source_type
                raise
            raise CollectionError(
                f"{source_type}: {e}",
                source_type=source_type,
                kind=kind,
                retry_after=getattr(e, "retry_after", None),
                until=getattr(e, "until", None),
            ) from e

    async def _failed_result_kind(
        self, source: str, started: datetime, error: Optional[str]
    ) -> str:
        """The kind behind a `status="failed"` result (GNews, PyTrends)."""
        if "is cooling down" in (error or ""):
            return "SourceCoolingDown"
        for status in await _load_statuses():
            if status.source != source:
                continue
            # This call's own failure first: it may be the one that opened the breaker.
            if (
                status.last_failure_at is not None
                and status.last_failure_at >= started
                and status.last_failure_class in SOURCE_ERROR_KINDS
            ):
                return status.last_failure_class
            if status.state == connectors.SourceState.COOLING_DOWN:
                return "SourceCoolingDown"
        return "Unexpected"

    async def _collect_reddit(
        self,
        credential_ref: str,
        collect_spec: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Collect from Reddit using connectors library."""
        from connectors.reddit import RedditCollector, RedditClientConfig, RedditCollectSpec

        # Build client config from environment variables
        client_id = os.getenv(f"{credential_ref}_CLIENT_ID")
        client_secret = secret_env(f"{credential_ref}_CLIENT_SECRET")
        user_agent = os.getenv(f"{credential_ref}_USER_AGENT", "Daigest/2.0")

        if not client_id or not client_secret:
            raise CollectionError(
                f"Missing Reddit credentials for {credential_ref}", kind="MissingCredentials"
            )

        config = RedditClientConfig(
            client_id=client_id,
            client_secret=client_secret,
            user_agent=user_agent,
        )

        # Build collect spec from UI config
        spec = RedditCollectSpec(
            subreddits=collect_spec.get("subreddits", []),
            sort=collect_spec.get("sort", "hot"),
            max_posts_per_subreddit=collect_spec.get("max_posts", 50),
            include_comments=collect_spec.get("include_comments", False),
        )

        # Collect data
        collector = RedditCollector(config)
        posts = await collector.fetch(spec)

        # Convert Pydantic models to dicts
        return {
            "data": [post.model_dump() for post in posts],
            "item_count": len(posts),
            "source_info": {
                "subreddits": spec.subreddits,
                "sort": spec.sort,
            }
        }

    async def _collect_youtube(
        self,
        credential_ref: str,
        collect_spec: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Collect from YouTube using connectors library."""
        from connectors.youtube import YouTubeCollector, YouTubeClientConfig, YouTubeCollectSpec

        # Whisper (local speech-to-text fallback when a video has no captions) loads a model
        # into RAM on every collection. YOUTUBE_WHISPER_MODEL sets the default for the whole
        # deployment ("" = off, captions only); a source's own collect_spec still wins.
        whisper_default = os.getenv("YOUTUBE_WHISPER_MODEL", "base")

        # Build client config. Throttling keys are only passed when present so
        # older connector versions keep working.
        config_kwargs = dict(
            whisper_model=collect_spec.get("whisper_model", whisper_default),
            use_transcript_api=collect_spec.get("use_transcript_api", True),
            transcript_languages=collect_spec.get("transcript_languages", ["en"]),
            max_video_length=collect_spec.get("max_video_length", 3600),
        )
        throttle_kwargs = {
            k: collect_spec[k]
            for k in ("max_concurrency", "delay_seconds", "cookies_file",
                      "whisper_backend", "mlx_whisper_model", "transcript_cache_dir")
            if collect_spec.get(k) is not None
        }
        try:
            config = YouTubeClientConfig(**config_kwargs, **throttle_kwargs)
        except (TypeError, ValueError) as e:
            if not throttle_kwargs:
                raise
            self.logger.warning(
                f"Installed connectors YouTubeClientConfig rejected {sorted(throttle_kwargs)} "
                f"({e}); falling back without throttling options"
            )
            config = YouTubeClientConfig(**config_kwargs)
        if throttle_kwargs and not all(
            hasattr(config, k) for k in throttle_kwargs
        ):
            self.logger.warning(
                "Installed connectors lacks YouTube throttling options "
                f"{sorted(k for k in throttle_kwargs if not hasattr(config, k))}; ignored"
            )

        # Build collect spec
        spec_kwargs = dict(
            channels=collect_spec.get("channels", []),
            max_videos_per_channel=(
                collect_spec.get("max_videos_per_channel")
                or collect_spec.get("max_videos", 5)
            ),
            days_back=collect_spec.get("days_back", 7),
        )
        skip_ids = collect_spec.get("skip_video_ids")
        try:
            spec = YouTubeCollectSpec(
                **spec_kwargs, **({"skip_video_ids": skip_ids} if skip_ids else {})
            )
        except (TypeError, ValueError) as e:
            if not skip_ids:
                raise
            self.logger.warning(
                f"Installed connectors YouTubeCollectSpec rejected skip_video_ids ({e}); "
                "falling back without it"
            )
            spec = YouTubeCollectSpec(**spec_kwargs)
        if skip_ids and not hasattr(spec, "skip_video_ids"):
            self.logger.warning(
                "Installed connectors lacks skip_video_ids; already-collected videos will be re-fetched"
            )

        # Collect data
        collector = YouTubeCollector(config)
        videos = await collector.fetch(spec)

        return {
            "data": [video.model_dump() for video in videos],
            "item_count": len(videos),
            "source_info": {
                "channels": spec.channels,
                "max_videos_per_channel": spec.max_videos_per_channel,
            }
        }

    async def _collect_telegram(
        self,
        credential_ref: str,
        collect_spec: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Collect from Telegram using connectors library."""
        from connectors.telegram import TelegramCollector, TelegramClientConfig, TelegramCollectSpec

        # Build client config
        api_id = os.getenv(f"{credential_ref}_API_ID")
        api_hash = secret_env(f"{credential_ref}_API_HASH")
        # Older .env files use *_PHONE_NUMBER; accept both spellings.
        phone = os.getenv(f"{credential_ref}_PHONE") or os.getenv(f"{credential_ref}_PHONE_NUMBER")

        if not all([api_id, api_hash, phone]):
            raise CollectionError(
                f"Missing Telegram credentials for {credential_ref}", kind="MissingCredentials"
            )

        # Auth callbacks. Telethon only invokes get_code when there's no valid
        # session (first login or an expired/revoked one). On a headless server
        # (no TTY) there's nothing to read a code from, so fail fast with a clear
        # message instead of blocking forever on input().
        import sys

        async def get_code():
            if not sys.stdin or not sys.stdin.isatty():
                raise CollectionError(
                    f"Telegram session for {credential_ref} is missing or expired and no "
                    f"interactive terminal is available to enter the login code. Generate the "
                    f".session file locally (one interactive login) and deploy it, then retry.",
                    kind="AuthFailed",
                )
            return input("Enter Telegram login code: ")

        async def get_password():
            return (secret_env(f"{credential_ref}_PASSWORD") or "")

        # The login session is a file. TELEGRAM_SESSION_PATH puts it on a persistent volume
        # (the library default is a file in the working directory, lost when the container
        # is recreated). Telethon adds the ".session" suffix itself.
        # The older per-credential "<credential_ref>_SESSION" variable is still honoured.
        session_name = (
            os.getenv("TELEGRAM_SESSION_PATH")
            or os.getenv(f"{credential_ref}_SESSION")
            or "connector_session"
        )

        config = TelegramClientConfig(
            api_id=str(api_id),  # the collectors model types it as str (Telethon converts it)
            api_hash=api_hash,
            phone=phone,
            session_name=session_name,
            auth_code_callback=get_code,
            auth_password_callback=get_password,
        )

        # Build collect spec
        spec_kwargs = dict(
            channels=collect_spec.get("channels", []),
            max_messages_per_channel=collect_spec.get("max_messages", 200),
            include_replies=collect_spec.get("include_replies", True),
        )
        # Older collectors releases have no Telegram window; pass it only when supported.
        if collect_spec.get("days_back") and "days_back" in getattr(TelegramCollectSpec, "model_fields", {}):
            spec_kwargs["days_back"] = collect_spec["days_back"]
        spec = TelegramCollectSpec(**spec_kwargs)

        # Collect data
        collector = TelegramCollector(config)
        messages = await collector.fetch(spec)

        return {
            "data": [msg.model_dump() for msg in messages],
            "item_count": len(messages),
            "source_info": {
                "channels": spec.channels,
            }
        }

    async def _collect_twitter(
        self,
        credential_ref: str,
        collect_spec: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Collect from Twitter using connectors library."""
        from connectors.twitter import TwitterCollector, TwitterClientConfig, TwitterCollectSpec

        # Build client config
        bearer_token = secret_env(f"{credential_ref}_BEARER_TOKEN")

        if not bearer_token:
            raise CollectionError(
                f"Missing Twitter credentials for {credential_ref}", kind="MissingCredentials"
            )

        config = TwitterClientConfig(bearer_token=bearer_token)

        # Build collect spec
        spec = TwitterCollectSpec(
            query=collect_spec.get("query", ""),
            max_results=collect_spec.get("max_results", 100),
        )

        # Collect data
        collector = TwitterCollector(config)
        tweets = await collector.fetch(spec)

        return {
            "data": [tweet.model_dump() for tweet in tweets],
            "item_count": len(tweets),
            "source_info": {
                "query": spec.query,
            }
        }

    async def _collect_gnews(
        self,
        credential_ref: str,
        collect_spec: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Collect from GNews using connectors library."""
        from connectors.gnews import GNewsCollector, GNewsClientConfig, GNewsCollectSpec

        # Build client config
        api_key = secret_env(f"{credential_ref}_API_KEY")

        if not api_key:
            raise CollectionError(
                f"Missing GNews credentials for {credential_ref}", kind="MissingCredentials"
            )

        config = GNewsClientConfig(api_key=api_key)

        # Build collect spec
        spec = GNewsCollectSpec(
            query=collect_spec.get("query", ""),
            language=collect_spec.get("language", "en"),
            max_results=collect_spec.get("max_results", 10),
            sort_by=collect_spec.get("sort_by", "publishedAt"),
        )

        # Collect data
        collector = GNewsCollector(config)
        started = datetime.now(timezone.utc)
        result = await collector.fetch(spec)

        if result.status != "success":
            raise CollectionError(
                f"GNews API error: {result.error}",
                kind=await self._failed_result_kind("gnews", started, result.error),
            )

        return {
            "data": [article.model_dump() for article in result.articles],
            "item_count": len(result.articles),
            "source_info": {
                "query": spec.query,
                "language": spec.language,
            }
        }

    async def _collect_pytrends(
        self,
        credential_ref: str,
        collect_spec: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Collect from Google Trends using connectors library."""
        from connectors.pytrends import PyTrendsCollector, PyTrendsClientConfig, PyTrendsCollectSpec

        # Build client config (no credentials needed for PyTrends)
        config = PyTrendsClientConfig(
            timeout=30,
            retries=3,
        )

        # Build collect spec
        spec = PyTrendsCollectSpec(
            keywords=collect_spec.get("keywords", []),
            timeframe=collect_spec.get("timeframe", "today 3-m"),
            geo=collect_spec.get("geo", ""),
            include_related_queries=collect_spec.get("include_related_queries", True),
            include_interest_by_region=collect_spec.get("include_interest_by_region", False),
        )

        # Collect data
        collector = PyTrendsCollector(config)
        started = datetime.now(timezone.utc)
        result = await collector.fetch(spec)

        if result.status != "success":
            raise CollectionError(
                f"PyTrends error: {result.error}",
                kind=await self._failed_result_kind("pytrends", started, result.error),
            )

        # Serialize trend data
        trends_data = {
            "interest_over_time": [trend.model_dump() for trend in result.interest_over_time],
            "related_queries_top": {k: [q.model_dump() for q in v] for k, v in result.related_queries_top.items()},
        }

        return {
            "data": trends_data,
            "item_count": len(result.interest_over_time),
            "source_info": {
                "keywords": spec.keywords,
                "timeframe": spec.timeframe,
                "geo": spec.geo,
            }
        }

    async def collect_multiple(
        self,
        sources: List[Dict[str, Any]],
        timeframe_days: int = 1
    ) -> List[Dict[str, Any]]:
        """
        Collect from multiple sources concurrently.

        Args:
            sources: List of source configurations, each containing:
                - source_type: str
                - credential_ref: str
                - collect_spec: dict
            timeframe_days: Number of days back to collect (1-7)

        Returns:
            List of collection results (same order as input)
        """
        tasks = [
            self.collect(
                source["source_type"],
                source["credential_ref"],
                source["collect_spec"],
                timeframe_days
            )
            for source in sources
        ]

        results = await asyncio.gather(*tasks, return_exceptions=True)

        # Convert exceptions to error dicts
        processed_results = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                self.logger.error(f"Collection from {sources[i]['source_type']} failed: {result}")
                processed_results.append({
                    "error": str(result),
                    "source_type": sources[i]["source_type"],
                    "status": "failed",
                    "error_kind": classify_exception(result),
                })
            else:
                processed_results.append(result)

        return processed_results
