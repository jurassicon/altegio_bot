"""link an inbound audio delivery attempt to its event, and give the queue a cursor

Two gaps in ``e1a4c73f90b2``, both of which only show up after a crash.

**The attempt could not find its way back to the event.** Recovery matched
events by wamid, and the wamid is not a reliable route: the worker stamps
``whatsapp_events.whatsapp_message_id`` inside the event transaction, so an
attempt that survived a rollback — the very case recovery exists for — points at
a row where that column is still NULL. The real production webhook is in exactly
that state. ``whatsapp_event_id`` records the event when the attempt begins, so a
late confirmation can reach it, fill in its wamid and its Chatwoot ids, and clear
the error this delivery left behind.

**The bounded queue could not advance.** The pass reads twenty rows ordered by
age. Twenty attempts that can never be confirmed are therefore re-read on every
pass for ever, and the twenty-first — which may be confirmable right now — is
never looked at. ``last_checked_at`` is the cursor: an examined row goes to the
back of the queue, so a finite number of bounded passes reaches every row.

Both columns are nullable, and rows written by the previous revision keep
working: a NULL ``whatsapp_event_id`` simply has no event to reconcile, and a
NULL ``last_checked_at`` sorts first, which is the right place for a row nobody
has looked at yet.

Revision ID: f2b6d80a41c7
Revises: e1a4c73f90b2
Create Date: 2026-12-08
"""

import sqlalchemy as sa

from alembic import op

revision = "f2b6d80a41c7"
down_revision = "e1a4c73f90b2"
branch_labels = None
depends_on = None

DELIVERIES = "whatsapp_inbound_audio_deliveries"


def upgrade() -> None:
    op.add_column(DELIVERIES, sa.Column("whatsapp_event_id", sa.BigInteger(), nullable=True))
    op.add_column(DELIVERIES, sa.Column("last_checked_at", sa.DateTime(timezone=True), nullable=True))
    # Deliberately NO foreign key, for the same reason
    # `chatwoot_outbound_mirrors` has none to `outbox_messages`: this row is
    # written from a transaction of its own WHILE the worker's event
    # transaction holds that very event row FOR UPDATE. A foreign key would make
    # the insert take FOR KEY SHARE on it, which conflicts with FOR UPDATE — the
    # claim would wait for the event transaction while the event transaction
    # waits for the claim, and every audio delivery would deadlock against
    # itself. A plain index serves the lookups this column is read by.
    op.create_index(
        "ix_wa_inbound_audio_delivery_event",
        DELIVERIES,
        ["whatsapp_event_id"],
        unique=False,
    )
    # The order the bounded recovery pass walks the queue in.
    op.create_index(
        "ix_wa_inbound_audio_delivery_queue",
        DELIVERIES,
        ["chatwoot_installation_id", "last_checked_at", "attempt_started_at"],
        unique=False,
    )


def downgrade() -> None:
    # Returns the table to the shape `e1a4c73f90b2` created. Recovery then falls
    # back to matching events by wamid and to an unadvanced queue — worse, but
    # never a second POST: the claim's unique key is untouched here.
    op.drop_index("ix_wa_inbound_audio_delivery_queue", table_name=DELIVERIES)
    op.drop_index("ix_wa_inbound_audio_delivery_event", table_name=DELIVERIES)
    op.drop_column(DELIVERIES, "last_checked_at")
    op.drop_column(DELIVERIES, "whatsapp_event_id")
