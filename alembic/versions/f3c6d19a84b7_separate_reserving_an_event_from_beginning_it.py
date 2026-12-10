"""separate reserving a whatsapp event from beginning it, and pace the media queue

Two columns, for two questions the previous round answered with one.

``processing_claimed_at`` — when a worker RESERVED the event.
``lock_next_batch`` commits a whole batch at once and then walks it one event at
a time, so this says who owns the event, never that anything has happened to it.
``processing_started_at`` keeps the meaning its own comment already claimed: a
worker has BEGUN this event. The previous revision stamped it at reservation
time, which made every unbegun event in a reserved batch look abandoned as soon
as the worker spent longer than the continuation's gap on an earlier row — and
the continuation then posted a clip ahead of the text it arrived with.

So the backfill moves what the old code wrote into the column that describes it,
and clears ``processing_started_at`` wherever nothing says this event's own work
began. "Says" is the same narrow evidence the previous revision used: an inbound
VIDEO delivery row for the event. Those deliveries really were in flight and
stay recoverable; every other stamp was a reservation and is now read as one.

``media_recovery_checked_at`` — when the continuation last examined this
webhook, whatever it concluded. A candidate can stay a candidate for the whole
window without anything being fetched for it, so without a cursor a page full of
stuck candidates starved a deliverable clip out of its window.

Both columns are nullable and both answers mean the same for an existing row:
nobody has reserved it under the new rules and nobody has examined it yet.

The ALTERs are registered with the chain rather than run here. Alembic executes
the requested revisions in ONE transaction, so an ALTER on the inbox table holds
its lock while a later revision waits on a reader of its own, and webhook
ingress cannot insert until the whole chain commits. ``alembic/env.py`` runs
these after every other revision, which also means a downgrade refused further
down rolls back without ever having taken a lock on the inbox.

Revision ID: f3c6d19a84b7
Revises: d5b1e8a473c6
Create Date: 2026-12-10
"""

from alembic import op

revision = "f3c6d19a84b7"
down_revision = "d5b1e8a473c6"
branch_labels = None
depends_on = None

EVENTS = "whatsapp_events"
CLAIMED = "processing_claimed_at"
STARTED = "processing_started_at"
CHECKED = "media_recovery_checked_at"
DELIVERIES = "whatsapp_inbound_audio_deliveries"

ADD_CLAIMED = f"ALTER TABLE {EVENTS} ADD COLUMN {CLAIMED} TIMESTAMP WITH TIME ZONE"
ADD_CHECKED = f"ALTER TABLE {EVENTS} ADD COLUMN {CHECKED} TIMESTAMP WITH TIME ZONE"
DROP_CLAIMED = f"ALTER TABLE {EVENTS} DROP COLUMN {CLAIMED}"
DROP_CHECKED = f"ALTER TABLE {EVENTS} DROP COLUMN {CHECKED}"

# Every value the previous code wrote was a reservation, so that is where it
# goes. Both statements read the same rows; the order matters, because the
# second one is what makes the first one the only remaining record of them.
ADOPT_THE_OLD_STAMPS = f"""
    UPDATE {EVENTS}
    SET {CLAIMED} = {STARTED}
    WHERE {STARTED} IS NOT NULL
"""
KEEP_ONLY_THE_DELIVERIES_IN_FLIGHT = f"""
    UPDATE {EVENTS} AS e
    SET {STARTED} = NULL
    WHERE e.{STARTED} IS NOT NULL
      AND NOT EXISTS (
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
    _after_the_rest_of_the_chain(
        ADD_CLAIMED,
        ADD_CHECKED,
        ADOPT_THE_OLD_STAMPS,
        KEEP_ONLY_THE_DELIVERIES_IN_FLIGHT,
    )


def downgrade() -> None:
    # The cleared stamps are not restored, and that is deliberate rather than a
    # gap: each of them was a reservation, and writing it back into a column the
    # old code reads as "begun" would hand the old continuation exactly the
    # events this revision took away from it.
    _after_the_rest_of_the_chain(DROP_CHECKED, DROP_CLAIMED)
