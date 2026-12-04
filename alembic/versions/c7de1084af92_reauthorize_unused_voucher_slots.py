"""Retain unused primary authorisations when a new DELIVER covers the same slot."""

import sqlalchemy as sa

from alembic import op

revision = "c7de1084af92"
down_revision = "f6b3c19d275a"
branch_labels = None
depends_on = None

ITEMS = "easyweek_voucher_followup_schedule_items"
PREVIOUS_UNIQUE = f"{ITEMS}_source_item_id_key"


def upgrade() -> None:
    op.create_unique_constraint("uq_ew_schedule_slot_permission", ITEMS, ["source_item_id", "schedule_id"])
    op.create_index(
        "uq_ew_schedule_reserved_source",
        ITEMS,
        ["source_item_id"],
        unique=True,
        postgresql_where=sa.text(
            "status <> 'excluded' OR reason_code IS DISTINCT FROM 'followup_primary_not_attempted'"
        ),
    )
    op.drop_constraint(PREVIOUS_UNIQUE, ITEMS, type_="unique")


def downgrade() -> None:
    conn = op.get_bind()
    conn.execute(sa.text(f"LOCK TABLE {ITEMS} IN ACCESS EXCLUSIVE MODE"))
    if conn.scalar(sa.text(f"SELECT EXISTS (SELECT FROM {ITEMS} GROUP BY source_item_id HAVING count(*) > 1)")):
        raise RuntimeError("Cannot remove the history of reauthorized follow-up slots")
    op.create_unique_constraint(PREVIOUS_UNIQUE, ITEMS, ["source_item_id"])
    op.drop_index("uq_ew_schedule_reserved_source", table_name=ITEMS)
    op.drop_constraint("uq_ew_schedule_slot_permission", ITEMS, type_="unique")
