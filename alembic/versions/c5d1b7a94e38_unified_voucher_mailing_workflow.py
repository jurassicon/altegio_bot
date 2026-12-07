"""§48: one bounded authorisation for a whole voucher mailing, plus its Chatwoot copy state.

Three new tables. Not one existing table, column, constraint or row is changed:

* ``easyweek_voucher_mailing_workflows`` — the parent authority an operator
  creates with ONE confirmation, from which the executor derives each stage's
  approval;
* ``easyweek_voucher_mailing_workflow_stages`` — which stage approvals a chain
  derived, as a child table, so the historical approvals table is untouched and
  every code path that reads an approval keeps working against a schema that
  predates this phase;
* ``easyweek_voucher_chatwoot_notes`` — the narrow durable copy state of the
  administrator-facing private note of one accepted message.

The downgrade refuses while any of the new evidence exists. A chain that was
authorised, a stage that was derived from one, or a note whose copy state is
recorded are all facts about real decisions and real messages; dropping them to
roll back a deployment would erase the only record that an administrator was —
or was not — shown what a customer received.
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "c5d1b7a94e38"
down_revision = "b39fa5e682d1"
branch_labels = None
depends_on = None


def _create_stage_table() -> None:
    op.create_table(
        "easyweek_voucher_mailing_workflow_stages",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("workflow_id", sa.BigInteger(), nullable=False),
        sa.Column("approval_id", sa.BigInteger(), nullable=False),
        sa.Column("stage", sa.String(length=32), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint(
            "stage IN ('freeze', 'create', 'pay', 'deliver')",
            name="ck_ew_voucher_workflow_stage_name",
        ),
        sa.UniqueConstraint("approval_id", name="uq_ew_voucher_workflow_stage_approval"),
        sa.UniqueConstraint("workflow_id", "stage", name="uq_ew_voucher_workflow_stage_once"),
        sa.ForeignKeyConstraint(
            ["workflow_id"],
            ["easyweek_voucher_mailing_workflows.id"],
            name="fk_ew_voucher_workflow_stage_workflow",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_ew_voucher_workflow_stage_workflow",
        "easyweek_voucher_mailing_workflow_stages",
        ["workflow_id"],
    )


def upgrade() -> None:
    op.create_table(
        "easyweek_voucher_mailing_workflows",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("batch_scope", sa.String(length=128), nullable=False),
        sa.Column("provider", sa.String(length=32), server_default=sa.text("'altegio'"), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("request_schema_version", sa.String(length=16), nullable=False),
        sa.Column("product_contract_version", sa.String(length=64), nullable=False),
        sa.Column("principal", sa.String(length=128), nullable=False),
        sa.Column("session_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("identification_limit", sa.String(length=32), nullable=False),
        sa.Column("campaign_run_id", sa.BigInteger(), nullable=False),
        sa.Column("batch_id", sa.BigInteger(), nullable=True),
        sa.Column("campaign_period_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("campaign_period_end", sa.DateTime(timezone=True), nullable=False),
        sa.Column("composition_digest", sa.String(length=64), nullable=False),
        sa.Column("target_identities", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("recipient_count", sa.Integer(), nullable=False),
        sa.Column("nominal_total_minor", sa.Integer(), nullable=False),
        sa.Column("issue_price_total_minor", sa.Integer(), nullable=False),
        sa.Column("issuer_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("payment_account_digest", sa.String(length=64), nullable=False),
        sa.Column("sender_digest", sa.String(length=64), nullable=False),
        sa.Column("message_contract_digest", sa.String(length=64), nullable=False),
        sa.Column("followup_choice", sa.String(length=32), nullable=False),
        sa.Column("followup_start_days", sa.Integer(), nullable=True),
        sa.Column("followup_end_days", sa.Integer(), nullable=True),
        sa.Column("confirmation_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("authority_digest", sa.String(length=64), nullable=False),
        sa.Column("authorized_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("current_stage", sa.String(length=32), nullable=True),
        sa.Column("blocked_stage", sa.String(length=32), nullable=True),
        sa.Column("halted_reason", sa.String(length=128), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("provider = 'easyweek'", name="ck_ew_voucher_workflow_provider"),
        sa.CheckConstraint("company_id = 322579", name="ck_ew_voucher_workflow_company"),
        sa.CheckConstraint(
            "batch_scope = 'easyweek_voucher_production_mailing_v1'",
            name="ck_ew_voucher_workflow_scope",
        ),
        sa.CheckConstraint(
            "request_schema_version = '4' AND product_contract_version = 'easyweek-production-gift-10eur-v1'",
            name="ck_ew_voucher_workflow_product",
        ),
        sa.CheckConstraint(
            "recipient_count >= 1 AND nominal_total_minor = recipient_count * 1000 "
            "AND issue_price_total_minor = 0",
            name="ck_ew_voucher_workflow_amounts",
        ),
        sa.CheckConstraint(
            "status IN ('running', 'completed', 'halted', 'expired')",
            name="ck_ew_voucher_workflow_status",
        ),
        sa.CheckConstraint(
            "followup_choice IN ('off', 'delivered_unread', 'delivered_unread_or_read')",
            name="ck_ew_voucher_workflow_followup_choice",
        ),
        sa.CheckConstraint(
            "(followup_choice = 'off' AND followup_start_days IS NULL AND followup_end_days IS NULL) "
            "OR (followup_choice <> 'off' AND followup_start_days IS NOT NULL "
            "AND followup_end_days IS NOT NULL AND followup_start_days >= 1 "
            "AND followup_end_days <= 365 AND followup_start_days < followup_end_days)",
            name="ck_ew_voucher_workflow_followup_window",
        ),
        sa.CheckConstraint("expires_at > authorized_at", name="ck_ew_voucher_workflow_ttl"),
        sa.CheckConstraint(
            "(status IN ('completed', 'halted', 'expired')) = (finished_at IS NOT NULL)",
            name="ck_ew_voucher_workflow_finished",
        ),
        sa.CheckConstraint(
            "blocked_stage IS NULL OR "
            "(blocked_stage IN ('freeze', 'create', 'pay', 'deliver') AND status IN ('halted', 'expired'))",
            name="ck_ew_voucher_workflow_blocked_stage",
        ),
        sa.UniqueConstraint("confirmation_id", name="uq_ew_voucher_workflow_confirmation"),
        sa.ForeignKeyConstraint(
            ["campaign_run_id", "provider"],
            ["campaign_runs.id", "campaign_runs.provider"],
            name="fk_ew_voucher_workflow_run_provider",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["batch_id"],
            ["easyweek_voucher_production_batches.id"],
            name="fk_ew_voucher_workflow_batch",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    # One live chain per preview, enforced by PostgreSQL rather than by the
    # endpoint: two chains over one audience would mean two FREEZEs.
    op.create_index(
        "uq_ew_voucher_workflow_live_run",
        "easyweek_voucher_mailing_workflows",
        ["campaign_run_id"],
        unique=True,
        postgresql_where=sa.text("status = 'running'"),
    )
    op.create_index("ix_ew_voucher_workflow_status", "easyweek_voucher_mailing_workflows", ["status"])
    op.create_index("ix_ew_voucher_workflow_batch", "easyweek_voucher_mailing_workflows", ["batch_id"])

    op.create_table(
        "easyweek_voucher_chatwoot_notes",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("provider", sa.String(length=32), server_default=sa.text("'altegio'"), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("message_kind", sa.String(length=16), nullable=False),
        sa.Column("mailing_reference", sa.String(length=64), nullable=False),
        sa.Column("source_batch_id", sa.BigInteger(), nullable=True),
        sa.Column("source_slot", sa.Integer(), nullable=True),
        sa.Column("followup_send_id", sa.BigInteger(), nullable=True),
        sa.Column("workflow_id", sa.BigInteger(), nullable=True),
        sa.Column("provider_message_id", sa.String(length=255), nullable=False),
        sa.Column("accepted_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("last_reason", sa.String(length=64), nullable=True),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("chatwoot_scope_id", sa.String(length=200), nullable=True),
        sa.Column("chatwoot_route", sa.String(length=16), nullable=True),
        sa.Column("chatwoot_inbox_id", sa.Integer(), nullable=True),
        sa.Column("chatwoot_conversation_id", sa.BigInteger(), nullable=True),
        sa.Column("chatwoot_message_id", sa.BigInteger(), nullable=True),
        sa.Column("lease_owner", sa.String(length=128), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("provider = 'easyweek'", name="ck_ew_voucher_note_provider"),
        sa.CheckConstraint("message_kind IN ('primary', 'followup')", name="ck_ew_voucher_note_kind"),
        sa.CheckConstraint(
            "status IN ('pending', 'posted', 'failed', 'unknown')",
            name="ck_ew_voucher_note_status",
        ),
        sa.CheckConstraint("attempts >= 0", name="ck_ew_voucher_note_attempts"),
        sa.CheckConstraint("length(provider_message_id) > 0", name="ck_ew_voucher_note_message_id"),
        sa.CheckConstraint(
            "(status = 'posted') = (chatwoot_message_id IS NOT NULL AND chatwoot_conversation_id IS NOT NULL)",
            name="ck_ew_voucher_note_posted",
        ),
        sa.CheckConstraint(
            "(message_kind = 'primary' AND source_batch_id IS NOT NULL AND source_slot IS NOT NULL "
            "AND followup_send_id IS NULL) OR (message_kind = 'followup' AND followup_send_id IS NOT NULL)",
            name="ck_ew_voucher_note_source",
        ),
        sa.UniqueConstraint("message_kind", "provider_message_id", name="uq_ew_voucher_note_kind_message"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_ew_voucher_note_status", "easyweek_voucher_chatwoot_notes", ["status"])
    op.create_index("ix_ew_voucher_note_batch", "easyweek_voucher_chatwoot_notes", ["source_batch_id"])

    _create_stage_table()


def downgrade() -> None:
    # The older reader has no concept of a parent authority, so a stage that was
    # derived from one would look to it like a stage an operator confirmed on
    # its own — and a recorded copy state would simply disappear, leaving no
    # answer to "was this customer's offer shown to an administrator?".
    #
    # So the rollback refuses while that evidence exists, before any DDL, and
    # deletes nothing. ACCESS EXCLUSIVE on all three, so a chain cannot be
    # authorised or a note recorded between the check and the drop.
    op.execute(
        "LOCK TABLE easyweek_voucher_mailing_workflows, easyweek_voucher_mailing_workflow_stages, "
        "easyweek_voucher_chatwoot_notes IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM easyweek_voucher_mailing_workflows) THEN
                RAISE EXCEPTION 'Unified voucher mailing authorisations exist; downgrade would erase them';
            END IF;
            IF EXISTS (SELECT 1 FROM easyweek_voucher_mailing_workflow_stages) THEN
                RAISE EXCEPTION
                    'Derived stage approvals exist; downgrade would misrepresent them as operator-confirmed';
            END IF;
            IF EXISTS (SELECT 1 FROM easyweek_voucher_chatwoot_notes) THEN
                RAISE EXCEPTION 'Voucher Chatwoot copy states exist; downgrade would erase them';
            END IF;
        END $$;
    """)
    op.drop_index(
        "ix_ew_voucher_workflow_stage_workflow",
        table_name="easyweek_voucher_mailing_workflow_stages",
    )
    op.drop_table("easyweek_voucher_mailing_workflow_stages")
    op.drop_index("ix_ew_voucher_note_batch", table_name="easyweek_voucher_chatwoot_notes")
    op.drop_index("ix_ew_voucher_note_status", table_name="easyweek_voucher_chatwoot_notes")
    op.drop_table("easyweek_voucher_chatwoot_notes")
    op.drop_index("ix_ew_voucher_workflow_batch", table_name="easyweek_voucher_mailing_workflows")
    op.drop_index("ix_ew_voucher_workflow_status", table_name="easyweek_voucher_mailing_workflows")
    op.drop_index("uq_ew_voucher_workflow_live_run", table_name="easyweek_voucher_mailing_workflows")
    op.drop_table("easyweek_voucher_mailing_workflows")
