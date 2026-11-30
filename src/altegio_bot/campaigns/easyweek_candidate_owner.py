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
* the contact states it — §44.2's second route **in full**: the number this
  workspace captured *at the source booking*, resolved against the whole
  workspace by the same unique lookup the migration uses
  (:func:`lookup_customer_by_phone` — exactly one customer, a complete page
  walk), confirmed to be the customer the booking names, matched by the card's
  own direct read, and with no local card on that number claiming another
  owner (:func:`phone_identity_conflict`).

  The workspace lookup is not optional padding. The plan says the route needs
  "an independently captured phone with a full unique lookup/direct GET", and
  without the lookup the route answers yes to the case it exists to refuse: A
  and B share a number, only A has a local card, and the booking has been moved
  to B. The captured number matches the number B's card reports — it is the same
  number — and no local card contradicts it, because B has none here. Only
  asking the workspace who holds that number reveals two customers and refuses.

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
from typing import Awaitable, Callable

from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.campaigns.easyweek_customer_history import (
    API_CONFIGURATION_UNAVAILABLE,
    API_RETRYABLE_UNCERTAINTY,
    CANDIDATE_CONTACT_NOT_CONFIRMED,
    CANDIDATE_IDENTITY_AMBIGUOUS,
    CANDIDATE_IDENTITY_LISTING_INCOMPLETE,
    FACT_SOURCE_LOCAL,
    SOURCE_BOOKING_OWNER_CHANGED,
    ContactVerdict,
    CustomerHistoryReader,
    LiveProofDisposition,
)
from altegio_bot.campaigns.easyweek_manual_identity import (
    known_numeric_uuid_binding,
    phone_identity_conflict,
    uuid_numeric_conflict,
)
from altegio_bot.campaigns.easyweek_zero_visit_lookup import DiagnosticLookupRefused, DiagnosticReader
from altegio_bot.easyweek_migration.customer_api import (
    DETAIL_ACCESS_DENIED,
    DETAIL_PAGINATION_INCOMPLETE,
    DETAIL_TRANSPORT,
    LOOKUP_FIRST_NAME_MISSING,
    LOOKUP_FOUND,
    LOOKUP_PHONE_UNUSABLE,
    LOOKUP_UNDETERMINED,
    CustomerLookup,
    lookup_customer_by_phone,
)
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
    # No local binding. The caller must still prove the contact route.
    return OwnerVerdict()


WorkspaceLookup = Callable[[str], Awaitable[CustomerLookup]]


async def lookup_workspace_contact(reader: CustomerHistoryReader, phone: str) -> CustomerLookup:
    """Read every distinct workspace card, preserving the provider's typed failure."""
    checked = DiagnosticReader(reader, phone=phone)
    try:
        result = await lookup_customer_by_phone(checked, phone)
    except DiagnosticLookupRefused:
        return CustomerLookup(phone=phone, outcome=LOOKUP_UNDETERMINED, detail=DETAIL_PAGINATION_INCOMPLETE)
    if checked.failure is not None:
        # The migration lookup returns a generic transport outcome. An audience
        # check needs the original 429, auth refusal or exhausted read budget.
        raise checked.failure
    return result


def destination_refusal(row_contact: str | None, observed_contact: str | None) -> ContactVerdict | None:
    """Compare the actual outgoing address with the current, UUID-verified card."""
    intended = normalize_phone_candidate(row_contact)
    if intended is None or intended != normalize_phone_candidate(observed_contact):
        return ContactVerdict(CANDIDATE_CONTACT_NOT_CONFIRMED)
    return None


# Outcomes that identify exactly one customer. A card with no usable first name
# is one of them: the name is what the voucher MESSAGE needs, and the send path
# checks it — identity does not depend on it, and refusing here would reject a
# customer the workspace identified perfectly well.
_IDENTIFYING_LOOKUP_OUTCOMES: frozenset[str] = frozenset({LOOKUP_FOUND, LOOKUP_FIRST_NAME_MISSING})


async def contact_route_local_refusal(
    session: AsyncSession,
    *,
    numeric_customer_id: int | None,
    observed_customer_uuid: uuid.UUID,
    captured_contact: str | None,
) -> ContactVerdict | None:
    """Check local conflicts before the caller closes its short read transaction."""
    if numeric_customer_id is None:
        return ContactVerdict(CANDIDATE_IDENTITY_AMBIGUOUS, fact_source=FACT_SOURCE_LOCAL)
    contact = normalize_phone_candidate(captured_contact)
    if contact is None:
        # Nothing was independently captured, so there is no second route.
        return ContactVerdict(CANDIDATE_IDENTITY_AMBIGUOUS, fact_source=FACT_SOURCE_LOCAL)
    if await phone_identity_conflict(
        session,
        phone=contact,
        customer_id=numeric_customer_id,
        customer_uuid=observed_customer_uuid,
    ):
        # A number two numeric customers share identifies neither of them.
        return ContactVerdict(CANDIDATE_IDENTITY_AMBIGUOUS, fact_source=FACT_SOURCE_LOCAL)
    return None


def contact_route_lookup_refusal(
    lookup: CustomerLookup,
    *,
    observed_customer_uuid: uuid.UUID,
    observed_contact: str | None,
    row_contact: str | None,
) -> ContactVerdict | None:
    """Bind the unique workspace listing, direct card and published address."""
    if lookup.outcome == LOOKUP_PHONE_UNUSABLE:
        # The lookup validated its input and never called list_customers.
        return ContactVerdict(LOOKUP_PHONE_UNUSABLE, fact_source=FACT_SOURCE_LOCAL)
    if lookup.outcome == LOOKUP_UNDETERMINED:
        if lookup.detail == DETAIL_ACCESS_DENIED:
            return ContactVerdict(API_CONFIGURATION_UNAVAILABLE)
        if lookup.detail == DETAIL_TRANSPORT:
            # EasyWeek did not answer. A temporary inability to read, which is a
            # different thing to report and a different thing to do next.
            return ContactVerdict(
                API_RETRYABLE_UNCERTAINTY, LiveProofDisposition.RETRYABLE_UNCERTAINTY, fact_source=None
            )
        return ContactVerdict(CANDIDATE_IDENTITY_LISTING_INCOMPLETE, LiveProofDisposition.RETRYABLE_UNCERTAINTY)
    if lookup.outcome not in _IDENTIFYING_LOOKUP_OUTCOMES or lookup.match_count != 1 or lookup.uuid is None:
        # Ambiguous or absent after reading the workspace.
        return ContactVerdict(CANDIDATE_IDENTITY_AMBIGUOUS)
    # Canonical lowercase text on both sides, compared as text on purpose: a
    # non-canonical spelling fails to match rather than being normalised into one.
    if lookup.uuid != str(observed_customer_uuid):
        return ContactVerdict(CANDIDATE_IDENTITY_AMBIGUOUS)
    if normalize_phone_candidate(lookup.phone) != normalize_phone_candidate(observed_contact):
        return ContactVerdict(CANDIDATE_CONTACT_NOT_CONFIRMED)
    return destination_refusal(row_contact, observed_contact)


__all__ = [
    "OwnerVerdict",
    "WorkspaceLookup",
    "contact_route_local_refusal",
    "contact_route_lookup_refusal",
    "destination_refusal",
    "lookup_workspace_contact",
    "owner_binding_verdict",
]
