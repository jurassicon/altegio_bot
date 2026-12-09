"""record which media type an inbound delivery attempt is for

``whatsapp_inbound_audio_deliveries`` is the claim that lets exactly one caller
create one inbound attachment in Chatwoot, keyed by
``(chatwoot_installation_id, provider_message_id)``. That key is already right
for every inbound media type: a wamid names one Meta message, and that message
is either a recording or a clip, never both. So video reuses this table rather
than getting a second one keyed the same way.

What the table could not say is WHICH attachment type an unsettled attempt
uploaded — and a reconciliation has to know. Proving that an attempt landed
means finding, in the conversation it named, an incoming message whose
``source_id`` is the wamid AND whose attachment is of the expected type. Without
the type, a video attempt would be allowed to accept an audio message as its own
proof, which would settle the claim, clear the event, and leave the video
undelivered with nothing left to notice it.

``media_kind`` is NOT NULL with a server default of ``'audio'``:

* the default BACKFILLS every row this revision finds, which is correct and not
  merely convenient — until video delivery existed, this table could only ever
  hold audio attempts;
* it STAYS on the column afterwards, so a worker still running the previous
  revision's code during a rolling deploy inserts a valid row instead of
  violating NOT NULL. The only inserts that omit the column come from code that
  can deliver nothing but audio, so the default is the truth for them too.

The check constraint is added after the backfill, so it is validated against a
table that already satisfies it.

Revision ID: a7d4e2c16b58
Revises: f2b6d80a41c7
Create Date: 2026-12-09
"""

import sqlalchemy as sa

from alembic import op

revision = "a7d4e2c16b58"
down_revision = "f2b6d80a41c7"
branch_labels = None
depends_on = None

DELIVERIES = "whatsapp_inbound_audio_deliveries"
MEDIA_KIND_CHECK = "ck_wa_inbound_audio_delivery_media_kind"


def upgrade() -> None:
    op.add_column(
        DELIVERIES,
        sa.Column(
            "media_kind",
            sa.String(length=16),
            nullable=False,
            server_default="audio",
        ),
    )
    op.create_check_constraint(
        MEDIA_KIND_CHECK,
        DELIVERIES,
        "media_kind IN ('audio', 'video')",
    )


def downgrade() -> None:
    # Returns the table to the shape `f2b6d80a41c7` created. Any video attempt
    # recorded in the meantime loses the only record of its attachment type, so
    # reverting is a one-way loss of reconciliation precision — but never a
    # second POST: the claim's unique key is untouched here, and an unsettled
    # attempt still blocks a blind redelivery exactly as it did before.
    op.drop_constraint(MEDIA_KIND_CHECK, DELIVERIES, type_="check")
    op.drop_column(DELIVERIES, "media_kind")
