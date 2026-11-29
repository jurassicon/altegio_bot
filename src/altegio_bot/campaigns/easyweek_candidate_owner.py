"""Is the booking's CURRENT owner provably the client whose row we publish?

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

A positive link, not the absence of a known conflict
----------------------------------------------------
The first version of this module refused the cases it could recognise and
accepted everything else. For a card with no stored UUID, no workspace binding
and no contradicting binding it returned "this is the same person" — and that is
exactly the A → Б transfer between two cards neither of which the UUID bridge has
reached yet. Nothing was known about either, and "nothing is known" was read as
a clearance.

It is the other way round now. Inclusion requires evidence that *this* local
client and the customer EasyWeek just named are one person, and there are only
three things that count as that evidence, all of them §44.2's own:

* the card states its identity — ``easyweek_customer_uuid`` equals the observed
  UUID;
* the workspace states it — the numeric↔UUID correspondence
  (:func:`known_numeric_uuid_binding`) resolves this card's numeric customer id
  to the observed UUID;
* the contact states it — §44.2's second route: the number this workspace
  captured *at the source booking* is the number the observed card carries now,
  and no local card on that number claims another owner
  (:func:`phone_identity_conflict`).

Everything else is "identity not confirmed", and that is a refusal before
anybody's history is read.

Both directions, always
-----------------------
A stored UUID that matches is not the end of the question. §44.2's contradictions
are symmetric: two different UUIDs against one numeric id, and two different
numeric ids against one UUID, each mean the workspace is describing two people as
one. Both are checked whenever the card has a numeric id — including when its
UUID is filled in and agrees — because a card that agrees with the provider while
the workspace around it contradicts itself proves nothing.

Ambiguity is a refusal
----------------------
None of these states can be resolved by reading harder, and none of them is
permission to continue. The row is left out with its own reason, which an
operator can tell apart from "this person came twice".
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.campaigns.easyweek_customer_history import (
    CANDIDATE_IDENTITY_AMBIGUOUS,
    SOURCE_BOOKING_OWNER_CHANGED,
)
from altegio_bot.campaigns.easyweek_manual_identity import (
    known_numeric_uuid_binding,
    phone_identity_conflict,
    uuid_numeric_conflict,
)
from altegio_bot.models.models import Client
from altegio_bot.webhooks.common import normalize_phone_candidate


@dataclass(frozen=True)
class OwnerVerdict:
    """What the local database alone says about who owns this booking.

    Three states, and the third is the one a boolean could not carry:

    * ``refusal`` set — decided NO, with the reason an operator reads;
    * ``proven`` — decided YES, on evidence that needs nothing further;
    * neither — **undecided**. The card binds nothing yet and the workspace
      holds no contradiction either, so §44.2's contact route is the only thing
      that can still settle it. Undecided is never inclusion.
    """

    refusal: str | None = None
    proven: bool = False

    @property
    def settled(self) -> bool:
        return self.refusal is not None or self.proven


async def owner_binding_verdict(
    session: AsyncSession,
    *,
    stored_customer_uuid: uuid.UUID | None,
    numeric_customer_id: int | None,
    observed_customer_uuid: uuid.UUID,
) -> OwnerVerdict:
    """The identity question as far as stored bindings can answer it.

    Read-only, and deliberately only a handful of rows: both lookups are keyed
    by the existing identity columns, never by a scan. No HTTP, no lock, and no
    write — this runs between two provider requests.
    """
    if stored_customer_uuid is None and numeric_customer_id is None:
        # The card binds nothing at all, so nothing connects it to the person
        # the provider just named, and there is no contact route either: the
        # captured contact proves an identity only against a numeric customer.
        return OwnerVerdict(refusal=CANDIDATE_IDENTITY_AMBIGUOUS)
    if stored_customer_uuid is not None and stored_customer_uuid != observed_customer_uuid:
        # The card names its own identity and the provider names another. A
        # reassignment or a mix-up; in neither case may this history decide this
        # row, and no further evidence can overrule the card's own statement.
        return OwnerVerdict(refusal=SOURCE_BOOKING_OWNER_CHANGED)

    known: uuid.UUID | None = None
    if numeric_customer_id is not None:
        known, conflict = await known_numeric_uuid_binding(session, numeric_customer_id)
        if conflict:
            # Two different UUIDs stored against one numeric id.
            return OwnerVerdict(refusal=CANDIDATE_IDENTITY_AMBIGUOUS)
        if known is not None and known != observed_customer_uuid:
            return OwnerVerdict(refusal=SOURCE_BOOKING_OWNER_CHANGED)
        # The mirror image, asked even when the card's own UUID agrees: our
        # records giving this UUID to a different numeric customer means the
        # workspace describes two people as one, and nothing can prefer either.
        if await uuid_numeric_conflict(session, customer_uuid=observed_customer_uuid, customer_id=numeric_customer_id):
            return OwnerVerdict(refusal=SOURCE_BOOKING_OWNER_CHANGED)

    if stored_customer_uuid == observed_customer_uuid:
        return OwnerVerdict(proven=True)
    if known is not None and known == observed_customer_uuid:
        return OwnerVerdict(proven=True)
    # An older card the bridge has not reached, with nothing contradicting it.
    # Undecided — see :func:`owner_contact_refusal`.
    return OwnerVerdict()


async def owner_contact_refusal(
    session: AsyncSession,
    *,
    numeric_customer_id: int | None,
    observed_customer_uuid: uuid.UUID,
    captured_contact: str | None,
    observed_contact: str | None,
) -> str | None:
    """§44.2's contact route: the last way an old card can prove itself.

    ``captured_contact`` is the number this workspace captured *at the source
    booking* — the webhook's own normalisation of the delivery this candidate was
    proven from, never a number read back from the booking's current owner and
    never one typed into a browser. ``observed_contact`` is what the live card
    reports now.

    Both are normalised through the one project-wide phone contract before they
    are compared, so a card whose number cannot be read under that contract
    proves nothing instead of matching loosely. A missing number on either side
    is "not confirmed", never a match.

    Returns ``None`` only when the two numbers agree AND no local card on that
    number claims another owner. That second half is the local arm of §44.2's
    contact route, and it is why a number two numeric customers share identifies
    neither of them.
    """
    if numeric_customer_id is None:
        return CANDIDATE_IDENTITY_AMBIGUOUS
    contact = normalize_phone_candidate(captured_contact)
    observed = normalize_phone_candidate(observed_contact)
    if contact is None or observed is None or contact != observed:
        return CANDIDATE_IDENTITY_AMBIGUOUS
    if await phone_identity_conflict(
        session,
        phone=contact,
        customer_id=numeric_customer_id,
        customer_uuid=observed_customer_uuid,
    ):
        return CANDIDATE_IDENTITY_AMBIGUOUS
    return None


async def owner_refusal(
    session: AsyncSession,
    *,
    stored_customer_uuid: uuid.UUID | None,
    numeric_customer_id: int | None,
    observed_customer_uuid: uuid.UUID,
    captured_contact: str | None = None,
    observed_contact: str | None = None,
) -> str | None:
    """``None`` when *observed* is provably this client, else why it is not.

    The whole question in one call, for a caller that already holds both the
    captured contact and the live card's number. A caller that reads the card
    only after the bindings have been consulted — the preview phase does, so a
    booking already known to have moved costs no card read — uses the two halves
    instead.
    """
    verdict = await owner_binding_verdict(
        session,
        stored_customer_uuid=stored_customer_uuid,
        numeric_customer_id=numeric_customer_id,
        observed_customer_uuid=observed_customer_uuid,
    )
    if verdict.refusal is not None:
        return verdict.refusal
    if verdict.proven:
        return None
    return await owner_contact_refusal(
        session,
        numeric_customer_id=numeric_customer_id,
        observed_customer_uuid=observed_customer_uuid,
        captured_contact=captured_contact,
        observed_contact=observed_contact,
    )


async def owner_refusal_for_client(
    session: AsyncSession,
    *,
    client: Client,
    observed_customer_uuid: uuid.UUID,
    captured_contact: str | None = None,
    observed_contact: str | None = None,
) -> str | None:
    """:func:`owner_refusal` for a loaded ``Client`` row."""
    return await owner_refusal(
        session,
        stored_customer_uuid=client.easyweek_customer_uuid,
        numeric_customer_id=client.altegio_client_id,
        observed_customer_uuid=observed_customer_uuid,
        captured_contact=captured_contact,
        observed_contact=observed_contact,
    )


__all__ = [
    "OwnerVerdict",
    "owner_binding_verdict",
    "owner_contact_refusal",
    "owner_refusal",
    "owner_refusal_for_client",
]
