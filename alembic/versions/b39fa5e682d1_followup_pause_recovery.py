"""Keep unresolved scheduled responses across a database disconnect."""

import sqlalchemy as sa

from alembic import op

revision = "b39fa5e682d1"
down_revision = "78602abed419"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("easyweek_voucher_followup_pauses", sa.Column("recovery_seen_at", sa.DateTime(timezone=True)))
    op.add_column("easyweek_voucher_followup_pauses", sa.Column("recovery_server_started", sa.DateTime(timezone=True)))
    op.add_column("easyweek_voucher_followup_pauses", sa.Column("recover_after", sa.DateTime(timezone=True)))


def downgrade() -> None:
    # The older reader has no recovery interval and can immediately discard
    # an unrecorded response after both of its connections have disappeared.
    op.execute("LOCK TABLE easyweek_voucher_followup_pauses IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (
                SELECT 1 FROM easyweek_voucher_followup_pauses
                WHERE publisher_pid IS NOT NULL OR witness_pid IS NOT NULL
            ) THEN
                RAISE EXCEPTION 'Resolve pending scheduled follow-up responses before downgrade';
            END IF;
        END $$;
    """)
    op.drop_column("easyweek_voucher_followup_pauses", "recovery_seen_at")
    op.drop_column("easyweek_voucher_followup_pauses", "recovery_server_started")
    op.drop_column("easyweek_voucher_followup_pauses", "recover_after")
