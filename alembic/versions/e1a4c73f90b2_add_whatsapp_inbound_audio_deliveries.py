"""add the inbound WhatsApp audio delivery claim

A customer's voice note must appear in the operator's Chatwoot conversation
exactly once. Three ordinary things work against that, and none of them can be
answered by asking Chatwoot:

* Meta redelivers a webhook, and the ingress stores the redelivery as a new
  ``whatsapp_events`` row with its own ``dedupe_key`` — so the event row cannot
  be the deduplication boundary, the wamid has to be;
* two deliveries of one wamid can be in flight at the same time;
* a POST can be delivered and its answer lost, with the process dying before
  anything is written down.

This table makes the ATTEMPT durable before the POST happens. The unique key on
``(chatwoot_installation_id, provider_message_id)`` is the claim itself: exactly
one caller inserts the row and may create the message, everybody else is told to
reconcile against the conversation the row names.

Why the search that already exists is not enough: a bounded page walk of a long
conversation runs out of budget, and refusing to deliver then would mean a first
recording never arrives in a busy chat; and an empty answer straight after a
timed-out POST does not prove Chatwoot created nothing, because it may still be
committing. The bounded search stays, but only to settle an attempt this table
says was begun.

Why not ``chatwoot_outbound_mirrors``: that table means "the private note an
OUTBOUND bot message became", it is keyed by a scope that stays inert until an
operator configures a generation token, and its rows back a cosmetic reply
preview. Reusing it would make one stored value mean two different things.

Nothing is backfilled. Audio that arrived before this revision has no row, and
no claim is invented for it.

Revision ID: e1a4c73f90b2
Revises: c5d1b7a94e38
Create Date: 2026-12-08
"""

import sqlalchemy as sa

from alembic import op

revision = "e1a4c73f90b2"
down_revision = "c5d1b7a94e38"
branch_labels = None
depends_on = None

DELIVERIES = "whatsapp_inbound_audio_deliveries"


def upgrade() -> None:
    op.create_table(
        DELIVERIES,
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        # -- the namespace the numeric Chatwoot ids below belong to -----------
        sa.Column("chatwoot_installation_id", sa.String(length=200), nullable=False),
        # -- the message, and the conversation the attempt targeted ----------
        sa.Column("provider_message_id", sa.String(length=128), nullable=False),
        sa.Column("chatwoot_conversation_id", sa.BigInteger(), nullable=False),
        sa.Column("chatwoot_inbox_id", sa.Integer(), nullable=True),
        # -- the outcome, once proven ----------------------------------------
        sa.Column("chatwoot_message_id", sa.BigInteger(), nullable=True),
        sa.Column(
            "attempt_started_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("settled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_reason", sa.String(length=64), nullable=True),
        # 1. THE claim, and the idempotency key of the write. Both columns are
        # NOT NULL on purpose: a nullable namespace would let PostgreSQL treat
        # two NULLs as distinct, two concurrent claims would both insert, and
        # the single right to POST would silently stop existing.
        sa.UniqueConstraint(
            "chatwoot_installation_id",
            "provider_message_id",
            name="uq_wa_inbound_audio_delivery_installation_message",
        ),
        # 2-3. An empty wamid identifies no Meta message, and an empty namespace
        # pins the ids below to no installation.
        sa.CheckConstraint("length(provider_message_id) > 0", name="ck_wa_inbound_audio_delivery_wamid_present"),
        sa.CheckConstraint(
            "length(chatwoot_installation_id) > 0",
            name="ck_wa_inbound_audio_delivery_scope_present",
        ),
        # 4. A conversation had to be chosen before the attempt could begin; a
        # claim naming none could not be reconciled against anything.
        sa.CheckConstraint("chatwoot_conversation_id > 0", name="ck_wa_inbound_audio_delivery_conversation_id"),
        # 5. A zero or negative Chatwoot message id is not a message.
        sa.CheckConstraint(
            "chatwoot_message_id IS NULL OR chatwoot_message_id > 0",
            name="ck_wa_inbound_audio_delivery_message_id",
        ),
        # 6. Settled and its message are one fact.
        sa.CheckConstraint(
            "(chatwoot_message_id IS NULL) = (settled_at IS NULL)",
            name="ck_wa_inbound_audio_delivery_settled_paired",
        ),
    )
    # The recovery pass asks exactly this: which attempts were begun in this
    # installation and never settled, oldest first?
    op.create_index(
        "ix_wa_inbound_audio_delivery_unsettled",
        DELIVERIES,
        ["chatwoot_installation_id", "attempt_started_at"],
        unique=False,
        postgresql_where=sa.text("settled_at IS NULL"),
    )


def downgrade() -> None:
    # Only the one object this revision created. Dropping it does not lose a
    # delivered recording: the proven pair also lives on the ``whatsapp_events``
    # row the audio arrived on. It does lose the record of attempts whose
    # outcome was never established, which is why a rollback should follow a
    # check for unsettled rows rather than precede one.
    op.drop_index("ix_wa_inbound_audio_delivery_unsettled", table_name=DELIVERIES)
    op.drop_table(DELIVERIES)
