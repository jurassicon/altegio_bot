"""record whether an inbound media attempt binds the event row it belongs to

One Meta webhook can carry several messages. ``whatsapp_events`` has a single
``whatsapp_message_id`` and a single ``chatwoot_message_id``, so only one of
those messages can be recorded on the row — and before this revision the worker
expressed that by leaving ``whatsapp_event_id`` NULL on every attempt that did
not own its event.

That cost more than it bought. ``whatsapp_event_id`` is the only route from a
wamid back to the SENDER that sent it, because the sender lives in the event's
payload, and the reply-context lookups must prove that link before they will
quote an attachment: a wamid, its installation, its conversation and its sender
have to agree. With the link missing, a client replying to the second clip of a
delivery — and an operator replying to it in Chatwoot — resolved nothing, and
the reply silently lost its target.

So every attempt now records its event, and this flag carries the narrower fact
that used to be encoded by the NULL: whether the recovery pass may reconcile
that event against this attempt. Two attempts from one delivery would otherwise
both try to write the row, and the second would be refused as a conflict for
ever.

``binds_event`` is NOT NULL with a server default of TRUE:

* the default backfills every existing row, which is correct rather than
  convenient — before batched clip delivery existed, an attempt was always the
  one its event represented;
* it stays on the column, so a worker still running the previous revision's
  code during a rolling deploy writes a valid row instead of violating NOT
  NULL. Such a worker delivers one message per event, so TRUE is the truth for
  it too.

Revision ID: b2e7f41c8d53
Revises: a7d4e2c16b58
Create Date: 2026-12-09
"""

import sqlalchemy as sa

from alembic import op

revision = "b2e7f41c8d53"
down_revision = "a7d4e2c16b58"
branch_labels = None
depends_on = None

DELIVERIES = "whatsapp_inbound_audio_deliveries"


def upgrade() -> None:
    op.add_column(
        DELIVERIES,
        sa.Column(
            "binds_event",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
    )


def downgrade() -> None:
    # Returns the table to the shape `a7d4e2c16b58` created. An attempt that did
    # not bind its event then becomes indistinguishable from one that did, so a
    # recovery pass may report `conflict` on it — diagnosable, and never a
    # second POST: the claim's unique key is untouched here.
    op.drop_column(DELIVERIES, "binds_event")
