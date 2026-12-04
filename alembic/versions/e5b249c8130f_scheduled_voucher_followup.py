"""Opt-in follow-up schedules authorised with a primary voucher delivery.

Existing approvals and sends retain their manual meaning. No schedules are
inferred from historical batches. A spent scheduled attempt cannot be discarded
by a downgrade without losing the historical authorisation and deduplication.
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op
from altegio_bot.models import whatsapp_status_keys_v1 as keys

revision = "e5b249c8130f"
down_revision = "d4a1c6b87e03"
branch_labels = None
depends_on = None

SCHEDULES = "easyweek_voucher_followup_schedules"
ITEMS = "easyweek_voucher_followup_schedule_items"
SENDS = "easyweek_voucher_followup_sends"
APPROVALS = "easyweek_voucher_production_approvals"


def upgrade() -> None:
    # A request ending at e5 needs the published index. A request continuing
    # into f6 builds the replacement concurrently and cancels this legacy DDL.
    op.get_context().opts["pending_whatsapp_index_ddl"] = (keys.CREATE_LEGACY_INDEX,)
    op.add_column(
        "easyweek_voucher_production_batch_attempts",
        sa.Column("production_approval_id", sa.BigInteger(), nullable=True),
    )
    op.create_foreign_key(
        "fk_ew_source_deliver_approval",
        "easyweek_voucher_production_batch_attempts",
        APPROVALS,
        ["production_approval_id"],
        ["id"],
        ondelete="RESTRICT",
    )
    op.add_column(APPROVALS, sa.Column("followup_rule", postgresql.JSONB(), nullable=True))
    op.create_table(
        SCHEDULES,
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column(
            "source_batch_id",
            sa.BigInteger(),
            sa.ForeignKey("easyweek_voucher_production_batches.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "production_approval_id",
            sa.BigInteger(),
            sa.ForeignKey(f"{APPROVALS}.id", ondelete="RESTRICT"),
            nullable=False,
            unique=True,
        ),
        sa.Column("audience_mode", sa.String(32), nullable=False),
        sa.Column("start_days", sa.Integer(), nullable=False),
        sa.Column("end_days", sa.Integer(), nullable=False),
        sa.Column("authorized_count", sa.Integer(), nullable=False),
        sa.Column("principal", sa.String(128), nullable=False),
        sa.Column("sender_digest", sa.String(64), nullable=False),
        sa.Column("template_body_digest", sa.String(64), nullable=False),
        sa.Column("policy_version", sa.String(32), nullable=False),
        sa.Column("source_frozen_digest", sa.String(64), nullable=False),
        sa.Column("authorized_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("cooldown_until", sa.DateTime(timezone=True)),
        sa.Column("stopped_at", sa.DateTime(timezone=True)),
        sa.Column("stopped_by", sa.String(128)),
        sa.CheckConstraint(
            "audience_mode IN ('delivered_unread','delivered_unread_or_read')", name="ck_ew_schedule_mode"
        ),
        sa.CheckConstraint(
            "start_days > 0 AND end_days > start_days AND end_days <= 365", name="ck_ew_schedule_window"
        ),
        sa.CheckConstraint("authorized_count > 0", name="ck_ew_schedule_count"),
        sa.CheckConstraint("(stopped_at IS NULL) = (stopped_by IS NULL)", name="ck_ew_schedule_stop"),
    )
    op.create_index("ix_ew_schedule_batch", SCHEDULES, ["source_batch_id"])
    op.create_index(
        "ix_ew_schedule_cooldown", SCHEDULES, ["cooldown_until"], postgresql_where=sa.text("cooldown_until IS NOT NULL")
    )
    op.create_table(
        ITEMS,
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column(
            "schedule_id", sa.BigInteger(), sa.ForeignKey(f"{SCHEDULES}.id", ondelete="RESTRICT"), nullable=False
        ),
        sa.Column(
            "source_item_id",
            sa.BigInteger(),
            sa.ForeignKey("easyweek_voucher_production_batch_items.id", ondelete="RESTRICT"),
            nullable=False,
            unique=True,
        ),
        sa.Column("status", sa.String(16), nullable=False, server_default="waiting"),
        sa.Column("reason_code", sa.String(96)),
        sa.Column("next_check_at", sa.DateTime(timezone=True)),
        sa.Column("checked_at", sa.DateTime(timezone=True)),
        sa.Column("lease_token", postgresql.UUID(as_uuid=True)),
        sa.CheckConstraint(
            "status IN ('waiting','checking','excluded','unknown','expired','stopped','attempted')",
            name="ck_ew_schedule_item_status",
        ),
        sa.UniqueConstraint("id", "source_item_id", name="uq_ew_schedule_item_source"),
    )
    op.create_index(
        "ix_ew_schedule_item_due",
        ITEMS,
        ["next_check_at", "id"],
        postgresql_where=sa.text("status IN ('waiting','checking')"),
    )
    op.create_index("ix_ew_schedule_members", ITEMS, ["schedule_id", "id"])
    op.add_column(SENDS, sa.Column("schedule_item_id", sa.BigInteger()))
    op.alter_column(SENDS, "run_id", existing_type=sa.BigInteger(), nullable=True)
    op.create_unique_constraint("uq_ew_followup_send_schedule_item", SENDS, ["schedule_item_id"])
    op.create_foreign_key(
        "fk_ew_send_schedule_item",
        SENDS,
        ITEMS,
        ["schedule_item_id", "source_item_id"],
        ["id", "source_item_id"],
        ondelete="RESTRICT",
    )
    op.create_check_constraint("ck_ew_send_single_authority", SENDS, "(run_id IS NULL) <> (schedule_item_id IS NULL)")


def downgrade() -> None:
    conn = op.get_bind()
    conn.execute(sa.text(f"LOCK TABLE {APPROVALS}, {SCHEDULES}, {ITEMS}, {SENDS} IN ACCESS EXCLUSIVE MODE"))
    if conn.scalar(
        sa.text(
            f"SELECT EXISTS (SELECT FROM {SCHEDULES}) OR EXISTS (SELECT FROM {APPROVALS} "
            "WHERE followup_rule IS NOT NULL AND status = 'pending' AND expires_at > now())"
        )
    ):
        raise RuntimeError("Cannot remove scheduled follow-up authorisations or a live DELIVER offer")
    op.drop_constraint("ck_ew_send_single_authority", SENDS)
    op.drop_constraint("fk_ew_send_schedule_item", SENDS)
    op.drop_constraint("uq_ew_followup_send_schedule_item", SENDS)
    op.alter_column(SENDS, "run_id", existing_type=sa.BigInteger(), nullable=False)
    op.drop_column(SENDS, "schedule_item_id")
    op.drop_table(ITEMS)
    op.drop_table(SCHEDULES)
    op.drop_column(APPROVALS, "followup_rule")
    op.drop_column("easyweek_voucher_production_batch_attempts", "production_approval_id")
    # A concurrent f6 build can be durable while the database is still
    # stamped e5. A direct rollback must also clean up its index and function.
    op.get_context().opts["pending_whatsapp_index_ddl"] = (keys.DROP_LEGACY_INDEX, keys.DROP_INDEX, keys.DROP_FUNCTION)
