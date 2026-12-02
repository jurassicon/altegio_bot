"""Publish scheduled provider pauses independently of operator-owned schedule rows."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "78602abed419"
down_revision = "23dc1f9e7a64"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "easyweek_voucher_followup_pauses",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("source_schedule_id", sa.BigInteger(), nullable=False),
        sa.Column("cooldown_until", sa.DateTime(timezone=True)),
        sa.Column("publisher_pid", sa.Integer()),
        sa.Column("publisher_started", sa.DateTime(timezone=True)),
        sa.Column("witness_pid", sa.Integer()),
        sa.Column("witness_started", sa.DateTime(timezone=True)),
    )


def downgrade() -> None:
    # Old executors rely on the original column. Rollback with the executors
    # stopped and retain even deadlines which could not be projected earlier.
    op.execute("LOCK TABLE easyweek_voucher_followup_pauses IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (
                SELECT 1 FROM easyweek_voucher_followup_pauses p JOIN pg_stat_activity a
                  ON (a.pid, a.backend_start) IN (
                      (p.publisher_pid, p.publisher_started), (p.witness_pid, p.witness_started)
                  )
            ) THEN
                RAISE EXCEPTION 'Stop active scheduled follow-up publishers before downgrade';
            END IF;
        END $$;
    """)
    op.execute("""
        UPDATE easyweek_voucher_followup_schedules s SET cooldown_until = p.until
        FROM (SELECT source_schedule_id, max(cooldown_until) AS until
              FROM easyweek_voucher_followup_pauses GROUP BY source_schedule_id) p
        WHERE s.id = p.source_schedule_id AND
              (s.cooldown_until IS NULL OR s.cooldown_until < p.until) AND p.until IS NOT NULL
    """)
    op.drop_table("easyweek_voucher_followup_pauses")
