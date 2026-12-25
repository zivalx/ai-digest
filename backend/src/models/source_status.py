"""
SourceStatusRow model - the health of one third-party source.

Written through ``services/source_status_store.py``, the ``collectors`` library's
StatusStore, so circuit-breaker state survives restarts. One row per source name.
"""
from sqlalchemy import Column, DateTime, Integer, String

from .base import Base


class SourceStatusRow(Base):
    __tablename__ = "source_status"

    source = Column(String(100), primary_key=True)
    state = Column(String(20), nullable=False, default="ok")
    last_success_at = Column(DateTime(timezone=True))
    last_failure_class = Column(String(50))
    last_failure_at = Column(DateTime(timezone=True))
    last_error = Column(String(300))  # redacted by the library
    consecutive_failures = Column(Integer, nullable=False, default=0)
    cooldown_until = Column(DateTime(timezone=True))
    updated_at = Column(DateTime(timezone=True))  # set by the store on every save
