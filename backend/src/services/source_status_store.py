"""
The ``collectors`` library's StatusStore, kept in the ``source_status`` table.

The library logs and swallows store errors, so a missing table or an unreachable
database never breaks a collection; breaker state then lasts only as long as the process.
"""
import logging
from datetime import datetime, timezone
from typing import List, Optional

import connectors
from connectors.common.status import SourceStatus
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from ..models import SourceStatusRow

logger = logging.getLogger(__name__)


def _to_status(row: SourceStatusRow) -> SourceStatus:
    return SourceStatus.from_dict({
        column.name: getattr(row, column.name)
        for column in SourceStatusRow.__table__.columns
        if column.name != "updated_at"
    })


def _to_values(status: SourceStatus) -> dict:
    # to_dict names the fields; the DateTime columns need the datetimes, not its ISO strings.
    values = {name: getattr(status, name) for name in status.to_dict()}
    values["state"] = status.state.value
    values["updated_at"] = datetime.now(timezone.utc)
    return values


class DbStatusStore:
    def __init__(self, session_factory=None):
        self._session_factory = session_factory

    def _session(self):
        if self._session_factory is None:
            # Imported here so that importing this module never creates an engine.
            from ..database import AsyncSessionLocal

            self._session_factory = AsyncSessionLocal
        return self._session_factory()

    async def load(self, source: str) -> Optional[SourceStatus]:
        async with self._session() as db:
            row = await db.get(SourceStatusRow, source)
            return None if row is None else _to_status(row)

    async def save(self, status: SourceStatus) -> None:
        async with self._session() as db:
            try:
                await self._upsert(db, status)
            except IntegrityError:
                # Someone else inserted this source first: update their row.
                await db.rollback()
                await self._upsert(db, status)

    @staticmethod
    async def _upsert(db, status: SourceStatus) -> None:
        values = _to_values(status)
        row = await db.get(SourceStatusRow, status.source)
        if row is None:
            db.add(SourceStatusRow(**values))
        else:
            for name, value in values.items():
                setattr(row, name, value)
        await db.commit()

    async def load_all(self) -> List[SourceStatus]:
        async with self._session() as db:
            rows = (await db.execute(select(SourceStatusRow))).scalars().all()
        return sorted((_to_status(row) for row in rows), key=lambda s: s.source)


def install_status_store(session_factory=None) -> DbStatusStore:
    """Keep the library's breaker state in the database for the rest of the process."""
    store = DbStatusStore(session_factory)
    connectors.configure(store=store)
    logger.info("Source status (circuit breakers) is kept in the source_status table")
    return store
