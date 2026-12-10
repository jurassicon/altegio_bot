"""record when a worker began a whatsapp event

``received_at`` says when Meta delivered a webhook and ``processed_at`` says
when the worker finished with it. Neither answers the question the inbound-media
continuation has to ask: has any worker BEGUN this event?

It matters because ``lock_next_batch`` reserves a whole batch in one committed
transaction and then processes those events one at a time. An event in the
middle of such a batch is already ``processing`` while nothing of its own has
started, and it can stay that way for as long as its predecessors take. Judged
by the webhook's age — the only clock there was — that is indistinguishable from
a delivery a stopped worker abandoned, and a continuation pass acting on it
posts a clip ahead of the text it arrived with.

``processing_started_at`` is that clock. Nullable, and NULL means "no worker has
begun this event", which is exactly what every row stored before this column
existed should say.

The backfill is deliberately narrow: only events that already have an inbound
VIDEO delivery row are given a value, and that value is their own
``received_at``. Those are the deliveries the inbound-video path was in the
middle of when this shipped, and they stay recoverable. Every other historical
event — including one whose payload carries a clip nobody ever delivered,
because the feature did not exist yet — keeps NULL and is therefore out of reach
of the background pass, which is not a limitation but the point: raising an old
webhook months later is an operator's decision, not a recovery pass's.

Both directions alter the inbox table, which live webhook ingress inserts into.
An ALTER holds its lock until the whole chain commits, so running it here would
block ingress for as long as any later revision in the same command waits on a
reader of its own table. The statements are registered with the chain instead
and run after every other revision, the same discipline the inbox index
follows; a downgrade that is refused further down rolls back without ever having
taken a lock on the inbox.

Revision ID: d5b1e8a473c6
Revises: c4a9e37b1f82
Create Date: 2026-12-09
"""

from alembic import op

revision = "d5b1e8a473c6"
down_revision = "c4a9e37b1f82"
branch_labels = None
depends_on = None

EVENTS = "whatsapp_events"
COLUMN = "processing_started_at"
DELIVERIES = "whatsapp_inbound_audio_deliveries"

ADD_COLUMN = f"ALTER TABLE {EVENTS} ADD COLUMN {COLUMN} TIMESTAMP WITH TIME ZONE"
DROP_COLUMN = f"ALTER TABLE {EVENTS} DROP COLUMN {COLUMN}"
# Only the events the inbound-video path had already touched. `received_at`
# rather than `now()`: the value is a statement about when that event was begun,
# and dating every in-flight delivery to the moment of the migration would hold
# them all back by the pass's own minimum age for no reason.
BACKFILL = f"""
    UPDATE {EVENTS} AS e
    SET {COLUMN} = e.received_at
    WHERE EXISTS (
        SELECT 1
        FROM {DELIVERIES} AS d
        WHERE d.whatsapp_event_id = e.id
          AND d.media_kind = 'video'
    )
"""


def _after_the_rest_of_the_chain(*statements: str) -> None:
    opts = op.get_context().opts
    opts["pending_whatsapp_table_ddl"] = (
        *opts.get("pending_whatsapp_table_ddl", ()),
        *statements,
    )


def upgrade() -> None:
    _after_the_rest_of_the_chain(ADD_COLUMN, BACKFILL)


def downgrade() -> None:
    _after_the_rest_of_the_chain(DROP_COLUMN)
