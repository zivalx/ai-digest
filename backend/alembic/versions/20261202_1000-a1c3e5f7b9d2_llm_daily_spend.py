"""llm_daily_spend: the standby's estimated LLM spend per UTC day

Revision ID: a1c3e5f7b9d2
Revises: f7b9d1e3a5c7
Create Date: 2026-12-02 10:00:00

Idempotent: a brand-new database already has the table from the baseline's create_all.

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "a1c3e5f7b9d2"
down_revision: Union[str, None] = "f7b9d1e3a5c7"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    if "llm_daily_spend" in sa.inspect(op.get_bind()).get_table_names():
        return
    op.create_table(
        "llm_daily_spend",
        sa.Column("day", sa.String(length=10), nullable=False),
        sa.Column("usd", sa.Float(), nullable=False),
        sa.Column("input_tokens", sa.Integer(), nullable=False),
        sa.Column("items", sa.Integer(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=True),
        sa.PrimaryKeyConstraint("day"),
    )


def downgrade() -> None:
    if "llm_daily_spend" in sa.inspect(op.get_bind()).get_table_names():
        op.drop_table("llm_daily_spend")
