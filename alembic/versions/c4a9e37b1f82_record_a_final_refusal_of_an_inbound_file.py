"""record a final refusal of an inbound media file

A delivery attempt row could say two things: this file is in Chatwoot as message
N, or a POST may have happened and nobody knows which message it created. The
second one obliges the reconciliation to read the conversation before anything
is repeated, and that is right — for a file whose outcome really is unknown.

It is wrong for a file that cannot be delivered at all. A media type this
project does not accept, a size over the inbound ceiling and a payload carrying
no media id are properties of the message, not of the moment: every recovery
pass re-fetched the metadata from Meta to be told the same thing again, for ever.

``refused_at`` is that third answer, and the check constraint keeps it exclusive
with a proven delivery so no reader ever has to choose between them. Nullable,
so every existing row keeps its current meaning exactly: NULL is "not refused",
which is what all of them are.

Deliberately NOT written for a transient failure — Meta answering 503, a
transport error, an expired signed link, a conversation that could not be
resolved. Those leave no row at all, which is what lets the next pass try again.

Revision ID: c4a9e37b1f82
Revises: b2e7f41c8d53
Create Date: 2026-12-09
"""

import sqlalchemy as sa

from alembic import op

revision = "c4a9e37b1f82"
down_revision = "b2e7f41c8d53"
branch_labels = None
depends_on = None

DELIVERIES = "whatsapp_inbound_audio_deliveries"
REFUSED_EXCLUSIVE = "ck_wa_inbound_audio_delivery_refused_exclusive"


def upgrade() -> None:
    op.add_column(DELIVERIES, sa.Column("refused_at", sa.DateTime(timezone=True), nullable=True))
    op.create_check_constraint(
        REFUSED_EXCLUSIVE,
        DELIVERIES,
        "chatwoot_message_id IS NULL OR refused_at IS NULL",
    )


def downgrade() -> None:
    # Returns the table to the shape `b2e7f41c8d53` created. A refused file then
    # reads as an attempt of unknown outcome again, so the reconciliation will
    # look for a message that was never posted and the recovery pass will
    # re-fetch its metadata — wasteful, and never a second POST: the claim's
    # unique key is untouched here.
    op.drop_constraint(REFUSED_EXCLUSIVE, DELIVERIES, type_="check")
    op.drop_column(DELIVERIES, "refused_at")
