"""
LlmDailySpend model - the estimated LLM spend of one UTC day.

Written by the server standby (``standby_service``) before it sends items to the paid
LLM, so the daily budget cap (``LLM_DAILY_BUDGET_USD``) survives restarts. One row per
UTC day; amounts are estimates from token counts (chars // 4), not invoices.
"""
from sqlalchemy import Column, DateTime, Float, Integer, String
from sqlalchemy.sql import func

from .base import Base


class LlmDailySpend(Base):
    __tablename__ = "llm_daily_spend"

    day = Column(String(10), primary_key=True)  # "YYYY-MM-DD" (UTC)
    usd = Column(Float, nullable=False, default=0.0)
    input_tokens = Column(Integer, nullable=False, default=0)
    items = Column(Integer, nullable=False, default=0)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())
