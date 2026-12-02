"""
Daily LLM budget for the server standby (``LLM_DAILY_BUDGET_USD``, default 1.00).

The cost of an item is estimated the way the backfill estimates it, from token counts
(characters // 4, see ``backfill_service.estimate_cost``), here including the extraction
prompt that goes with every item, at ``LLM_USD_PER_MTOK`` (default 3.0) USD per million input
tokens. It is a lower bound: output tokens are not counted.

Spend is reserved in ``llm_daily_spend`` (one row per UTC day) BEFORE the items are sent, so
a crash or restart mid-extraction never forgets money already committed. Items are taken in
order while they fit; the first one that would exceed the budget stops the selection (it and
everything after it wait for a later run or the next UTC day).
"""
import logging
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from sqlalchemy import select

from ..models import LlmDailySpend
from .backfill_service import estimate_cost
from .extraction_service import SYSTEM_PROMPT, ExtractionService
from .scheduler_service import SchedulerService

logger = logging.getLogger(__name__)


def estimate_item_cost(item: Dict[str, Any], source_type: str, usd_per_mtok: float) -> float:
    """Estimated input cost of extracting one raw collected item (0 when it has no text)."""
    text = ExtractionService._build_transcript(SchedulerService._to_extraction_item(item, source_type))
    if not text:
        return 0.0  # extraction skips it without calling the LLM
    return estimate_cost([{"transcript": SYSTEM_PROMPT + text}], usd_per_mtok)[1]


def utc_day(now: datetime) -> str:
    return now.astimezone(timezone.utc).strftime("%Y-%m-%d")


class DailyBudget:
    """Today's (UTC) estimated spend against the cap, persisted in the database."""

    def __init__(self, session_factory, budget_usd: float, usd_per_mtok: float,
                 now: Optional[Callable[[], datetime]] = None):
        self.session_factory = session_factory
        self.budget_usd = budget_usd
        self.usd_per_mtok = usd_per_mtok
        self._now = now or (lambda: datetime.now(timezone.utc))
        self.reached = False

    async def spent_today(self) -> float:
        async with self.session_factory() as db:
            row = await db.get(LlmDailySpend, utc_day(self._now()))
            return float(row.usd) if row is not None else 0.0

    async def remaining(self) -> float:
        return max(0.0, self.budget_usd - await self.spent_today())

    async def select(self, items: List[Dict[str, Any]], source_type: str
                     ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """``(affordable, over)``: reserve the affordable items' cost, leave the rest."""
        left = await self.remaining()
        affordable: List[Dict[str, Any]] = []
        spend = 0.0
        tokens = 0
        for index, item in enumerate(items):
            cost = estimate_item_cost(item, source_type, self.usd_per_mtok)
            if spend + cost > left + 1e-12:
                self.reached = True
                await self._reserve(spend, tokens, len(affordable))
                return affordable, items[index:]
            affordable.append(item)
            spend += cost
            tokens += int(round(cost / self.usd_per_mtok * 1_000_000)) if self.usd_per_mtok else 0
        await self._reserve(spend, tokens, len(affordable))
        return affordable, []

    async def _reserve(self, usd: float, tokens: int, items: int) -> None:
        if not items:
            return
        day = utc_day(self._now())
        async with self.session_factory() as db:
            row = (await db.execute(
                select(LlmDailySpend).where(LlmDailySpend.day == day)
            )).scalar_one_or_none()
            if row is None:
                row = LlmDailySpend(day=day, usd=0.0, input_tokens=0, items=0)
                db.add(row)
            row.usd = float(row.usd or 0.0) + usd
            row.input_tokens = int(row.input_tokens or 0) + tokens
            row.items = int(row.items or 0) + items
            await db.commit()
            logger.info("LLM spend %s: +$%.4f for %d item(s), $%.4f of $%.2f used",
                        day, usd, items, row.usd, self.budget_usd)
