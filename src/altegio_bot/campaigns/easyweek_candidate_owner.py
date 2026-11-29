"""Is the booking's CURRENT owner the client whose row we are about to publish?

The defect
----------
A booking is mutable. The local pre-selection proves a candidate from a stored
``booking-succeeded`` delivery, which named a numeric customer and was written
when that booking still belonged to that person. EasyWeek can move the booking
to another card afterwards. The §47.1 live check then reads the booking, takes
the customer UUID the provider reports *now*, reads that customer's card and
that customer's whole booking list — and, with nothing comparing the two, would
judge client A's row on client B's history. If B happens to have exactly one
completed visit in the month, A's row is published as a proven first visit on
somebody else's evidence.

So the chain has to close: the row is published for a local client, and every
fact used to publish it must belong to that same client.

Why there is no new identity rule here
--------------------------------------
Because §44.2's rule already exists and is already proven. A card that carries
``easyweek_customer_uuid`` states its identity outright. An older card does not,
and for those the workspace-wide numeric↔UUID correspondence
(:func:`known_numeric_uuid_binding`) and its mirror image
(:func:`uuid_numeric_conflict`) are what the webhook bridge itself consults
before it binds anything. This module asks those two the same questions in the
same order; it stores nothing, binds nothing and relaxes nothing.

Ambiguity is a refusal
----------------------
Two different UUIDs stored against one numeric id, a card with no numeric id at
all, or an observed UUID that our own records already bind to a different
numeric customer: none of these can be resolved by reading harder, and none of
them is permission to continue. The row is left out with its own reason, which
an operator can tell apart from "this person came twice".
"""

from __future__ import annotations

import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.campaigns.easyweek_customer_history import (
    CANDIDATE_IDENTITY_AMBIGUOUS,
    SOURCE_BOOKING_OWNER_CHANGED,
)
from altegio_bot.campaigns.easyweek_manual_identity import (
    known_numeric_uuid_binding,
    uuid_numeric_conflict,
)
from altegio_bot.models.models import Client


async def owner_refusal(
    session: AsyncSession,
    *,
    stored_customer_uuid: uuid.UUID | None,
    numeric_customer_id: int | None,
    observed_customer_uuid: uuid.UUID,
) -> str | None:
    """``None`` when *observed* is this client, else the reason it is not.

    Read-only, and deliberately only a handful of rows: both lookups are keyed
    by the existing identity columns, never by a scan.
    """
    if stored_customer_uuid is not None:
        # The card names its own identity. Nothing else is consulted — a stored
        # UUID that disagrees with the provider is a reassignment or a mix-up,
        # and in neither case may this history decide this row.
        return None if stored_customer_uuid == observed_customer_uuid else SOURCE_BOOKING_OWNER_CHANGED
    if numeric_customer_id is None:
        # No UUID and no numeric id: the card binds nothing, so nothing connects
        # it to the person the provider just named.
        return CANDIDATE_IDENTITY_AMBIGUOUS
    known, conflict = await known_numeric_uuid_binding(session, numeric_customer_id)
    if conflict:
        # The workspace holds contradictory bindings for this numeric customer.
        return CANDIDATE_IDENTITY_AMBIGUOUS
    if known is not None:
        return None if known == observed_customer_uuid else SOURCE_BOOKING_OWNER_CHANGED
    # An older card the bridge has not reached. The one thing that can still be
    # decided is whether our own records already give this UUID to somebody
    # else; if they do, the booking has moved and this row must not follow it.
    if await uuid_numeric_conflict(session, customer_uuid=observed_customer_uuid, customer_id=numeric_customer_id):
        return SOURCE_BOOKING_OWNER_CHANGED
    return None


async def owner_refusal_for_client(
    session: AsyncSession,
    *,
    client: Client,
    observed_customer_uuid: uuid.UUID,
) -> str | None:
    """:func:`owner_refusal` for a loaded ``Client`` row."""
    return await owner_refusal(
        session,
        stored_customer_uuid=client.easyweek_customer_uuid,
        numeric_customer_id=client.altegio_client_id,
        observed_customer_uuid=observed_customer_uuid,
    )


__all__ = ["owner_refusal", "owner_refusal_for_client"]
