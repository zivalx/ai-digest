"""
Trender Client - pushes extracted mentions and track-record calls to trender.

POSTs batches to ``{TRENDER_BASE_URL}/api/discovery/mentions`` and
``{TRENDER_BASE_URL}/api/track-record/calls``. Sends a bearer
token when ``TRENDER_INGEST_TOKEN`` is set (Hetzner); open locally. Retries a
couple of times on network failure or HTTP 5xx with exponential backoff.

Collector-run contract (shared with trender, ``/api/track-record``):
``GET /freshness`` (per-channel last successful collection), ``POST
/collector-items/lookup`` (item ids any collector already processed) and ``POST
/collector-runs`` (one collection run with the ids it processed).
"""
import asyncio
import logging
from typing import Any, Dict, List, Optional, Set

import httpx

from ..config import get_settings

logger = logging.getLogger(__name__)


# trender accepts at most this many item ids per lookup / collector run.
MAX_ITEM_IDS = 5000


class TrenderPushError(Exception):
    """Raised when the mentions batch cannot be pushed after retries.

    ``status_code`` is set when trender answered with an HTTP error and is None when it
    could not be reached at all.
    """

    def __init__(self, message: str, status_code: Optional[int] = None, reason: Optional[str] = None):
        super().__init__(message)
        self.status_code = status_code
        # Short, count-free cause for summaries ("ReadTimeout after 120s", "HTTP 503").
        self.reason = reason or message


def describe_error(exc: BaseException, timeout: Optional[float] = None) -> str:
    """Say what happened: the exception type plus its message, which httpx leaves EMPTY for
    timeouts (``str(ReadTimeout())`` is ``""``). A timeout names how long it waited."""
    kind = type(exc).__name__
    message = str(exc).strip()
    if isinstance(exc, httpx.TimeoutException) and timeout is not None:
        suffix = f" after {timeout:g}s"
        return f"{kind}{suffix}" + (f": {message}" if message else "")
    return f"{kind}: {message}" if message else kind


class TrenderClient:
    """Thin async httpx client for trender's discovery ingest endpoint."""

    def __init__(
        self,
        base_url: Optional[str] = None,
        ingest_token: Optional[str] = None,
        max_retries: int = 2,
        backoff_base: float = 0.5,
        timeout: Optional[float] = None,
        client: Optional[httpx.AsyncClient] = None,
    ):
        settings = get_settings()
        self.base_url = (base_url or settings.trender_base_url).rstrip("/")
        # Explicit arg wins; otherwise fall back to env-derived token.
        self.ingest_token = ingest_token if ingest_token is not None else settings.trender_ingest_token
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        # Explicit arg wins; otherwise TRENDER_TIMEOUT_SECONDS (default 120).
        self.timeout = timeout if timeout is not None else settings.trender_timeout_seconds
        self._client = client  # injectable for tests

    def _headers(self) -> Dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.ingest_token:
            headers["Authorization"] = f"Bearer {self.ingest_token}"
        return headers

    async def push_mentions(self, mentions: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        POST a batch of mention dicts to trender.

        Returns the parsed JSON response. Retries on transport errors and 5xx;
        raises :class:`TrenderPushError` if all attempts fail.
        """
        if not mentions:
            logger.info("No mentions to push to trender")
            return {"pushed": 0, "response": None}

        return await self._post_with_retry(
            "/api/discovery/mentions", {"mentions": mentions}, f"{len(mentions)} mention(s)"
        )

    async def push_calls(self, calls: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        POST a batch of track-record call dicts to trender.

        Same retry/auth behaviour as :meth:`push_mentions`.
        """
        if not calls:
            logger.info("No calls to push to trender")
            return {"pushed": 0, "response": None}

        return await self._post_with_retry(
            "/api/track-record/calls", {"calls": calls}, f"{len(calls)} call(s)"
        )

    # ------------------------------------------------------------------ #
    # Collector runs / shared item ledger / freshness
    # ------------------------------------------------------------------ #
    async def get_freshness(self) -> Dict[str, Any]:
        """``GET /api/track-record/freshness``: per channel, when it was last collected OK."""
        return await self._request_with_retry(
            "GET", "/api/track-record/freshness", None, "freshness request"
        )

    async def lookup_items(self, source: str, channel: str, item_ids: List[str]) -> Set[str]:
        """The ids among ``item_ids`` any collector already processed for this channel.

        Sent in chunks of at most ``MAX_ITEM_IDS``. Raises :class:`TrenderPushError` when
        trender cannot answer (the caller decides whether to go on without it).
        """
        known: Set[str] = set()
        ids = list(dict.fromkeys(i for i in item_ids if i))
        for start in range(0, len(ids), MAX_ITEM_IDS):
            chunk = ids[start:start + MAX_ITEM_IDS]
            response = await self._post_with_retry(
                "/api/track-record/collector-items/lookup",
                {"source": source, "channel": channel, "item_ids": chunk},
                f"lookup of {len(chunk)} item id(s) for {source}:{channel}",
            )
            known.update(str(i) for i in (response or {}).get("known") or [])
        return known

    async def post_collector_run(self, run: Dict[str, Any]) -> Dict[str, Any]:
        """``POST /api/track-record/collector-runs``: record one collection run."""
        return await self._post_with_retry(
            "/api/track-record/collector-runs", run,
            f"{run.get('status')} collector run for {run.get('source')}:{run.get('channel')}",
        )

    async def _post_with_retry(self, path: str, payload: Dict[str, Any], label: str) -> Dict[str, Any]:
        """POST ``payload`` to ``base_url + path`` (see :meth:`_request_with_retry`)."""
        return await self._request_with_retry("POST", path, payload, label)

    async def _request_with_retry(
        self, method: str, path: str, payload: Optional[Dict[str, Any]], label: str
    ) -> Dict[str, Any]:
        """Send ``payload`` to ``base_url + path``.

        Transport errors and HTTP 5xx are retried with exponential backoff; a 4xx
        is the server rejecting the batch and fails fast.
        """
        url = f"{self.base_url}{path}"

        last_error: Optional[str] = None
        last_reason: Optional[str] = None
        last_status: Optional[int] = None  # HTTP status of the last 5xx; None for transport errors
        for attempt in range(self.max_retries + 1):
            try:
                if method == "GET":
                    response = await self._get(url)
                else:
                    response = await self._post(url, payload)
                response.raise_for_status()
                data = response.json()
                if method == "GET":
                    logger.info("Fetched %s from trender: %s", label, url)
                else:
                    logger.info("Pushed %s to trender: %s", label, url)
                return data
            except (httpx.TransportError, httpx.TimeoutException) as e:
                last_error = last_reason = describe_error(e, self.timeout)
                last_status = None
            except httpx.HTTPStatusError as e:
                status, body = e.response.status_code, e.response.text[:500]
                if status < 500:
                    logger.error("trender rejected %s at %s: %s %s", label, url, status, body)
                    raise TrenderPushError(
                        f"trender returned {status}: {body}", status_code=status, reason=f"HTTP {status}"
                    ) from e
                last_error = f"trender returned {status}: {body}"
                last_status = status
                last_reason = f"HTTP {status}"

            if attempt < self.max_retries:
                delay = self.backoff_base * (2 ** attempt)
                logger.warning(
                    "Sending %s to %s failed (attempt %d/%d): %s; retrying in %.1fs",
                    label, url, attempt + 1, self.max_retries + 1, last_error, delay,
                )
                await asyncio.sleep(delay)
            else:
                logger.error(
                    "Sending %s to %s failed after %d attempts: %s",
                    label, url, attempt + 1, last_error,
                )

        raise TrenderPushError(
            f"Failed to push {label} to {url} after {self.max_retries + 1} attempts: {last_error}",
            status_code=last_status, reason=last_reason,
        )

    async def _get(self, url: str) -> httpx.Response:
        """Perform the GET, using an injected client if provided else a fresh one."""
        if self._client is not None:
            return await self._client.get(url, headers=self._headers())
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            return await client.get(url, headers=self._headers())

    async def _post(self, url: str, payload: Dict[str, Any]) -> httpx.Response:
        """Perform the POST, using an injected client if provided else a fresh one."""
        if self._client is not None:
            return await self._client.post(url, json=payload, headers=self._headers())
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            return await client.post(url, json=payload, headers=self._headers())
