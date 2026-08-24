"""持久化市场采集槽以支持数据库窗口完整性校验。

Revision ID: 20260824_0004
Revises: 20260824_0003
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20260824_0004"
down_revision: str | None = "20260824_0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """新增不可空采集槽；旧行保守使用 observed_at，无法成窗时由引擎失败关闭。"""
    op.add_column(
        "market_observations",
        sa.Column("collection_slot_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.execute(
        "UPDATE market_observations SET collection_slot_at = observed_at "
        "WHERE collection_slot_at IS NULL"
    )
    op.alter_column("market_observations", "collection_slot_at", nullable=False)
    op.create_index(
        "ix_market_observations_instrument_collection_slot",
        "market_observations",
        ["instrument", "collection_slot_at"],
    )


def downgrade() -> None:
    """移除新增采集槽；原始 observed_at 与 observation 数据保持不变。"""
    op.drop_index(
        "ix_market_observations_instrument_collection_slot",
        table_name="market_observations",
    )
    op.drop_column("market_observations", "collection_slot_at")
