"""Did a recipient of one voucher mailing book again afterwards?

What this answers, and what it refuses to answer
------------------------------------------------
One observable fact per recipient: a NEW booking was created somewhere in this
EasyWeek workspace after a send this application can PROVE left it. That is the
whole claim. It is not evidence that the message caused the booking, that the
person came to the salon, that anything was paid, or that the voucher was used,
and no field here is ever phrased as though it were.

Read-only, and separate from execution
--------------------------------------
Nothing in this module writes. No row of the mailing, the preview, the
recipients, the approvals, the ledger, the entitlement or the bindings is
touched, and no external service is contacted — not EasyWeek, not Meta. The
booking state computed here lives beside the execution statuses and never
replaces them: ``sent``, ``paid`` and ``delivered`` keep meaning what they
meant, and ``booked`` is a separate answer to a separate question.

Where the window starts, and why it is not the callback
-------------------------------------------------------
The anchor is the slot's own durable ``send_attempted_at`` — the instant this
process attempted the send — and it is used ONLY when the same send carries
positive acceptance evidence: Meta's acceptance, or a delivered/read webhook,
which the schema already requires to imply acceptance. An attempt with no
acceptance proves nothing about whether a message left, so it yields no
positive attribution at all.

``provider_accepted_at`` is deliberately NOT the anchor. A callback can land
long after the attempt — and it is what first records acceptance when the
callback beats the commit — so anchoring on it would silently move the start of
the window forward and retroactively disqualify bookings already inside it.

Reproducibility
---------------
The POLICY is a code constant, printed next to the report. It is not read from
settings and cannot be changed by an environment variable, because a mailing's
report has to keep meaning the same thing tomorrow.

The WINDOW is not a constant and never was one: it belongs to the campaign.
Every run stores its own ``attribution_window_days``, written once when the run
is created and never updated afterwards, so a report of an old mailing keeps
the window that mailing was created with however the current default moves.
Thirty days is what the campaign API uses when an operator states nothing — the
default of today's mailings, not the contract. A stored value outside the bounds
the campaign API itself enforces is reported as unusable; it is never replaced
by a convenient number, because that would make the report state something
nobody decided.

The report names the window, its source and the policy version beside the
numbers, and nothing here rewrites a signed batch fact or an HMAC binding.

Identity, from proofs that already exist
----------------------------------------
A frozen slot carries the customer UUID that was proven when the batch was
frozen. EasyWeek's booking webhooks, however, name a customer by NUMERIC id, so
the two have to be bridged. This module reuses bridges that were already
proven and stores none of its own:

* the local card the freeze itself re-proved for that slot
  (``CampaignRecipient.client_id``, re-checked under lock by ``local_identity``
  during the freeze) and the EasyWeek numeric id on it;
* any EasyWeek ``Client`` row whose ``easyweek_customer_uuid`` equals the
  slot's proven UUID — the independent binding the inbox worker establishes.

A name or a phone that merely looks the same is never a bridge. Two different
numeric ids for one proven UUID, or a numeric id that another card binds to a
different UUID, is a CONFLICT: the row is reported as unknown and nobody is
credited. Opening the report fills no UUID, merges no cards and writes nothing.

One person may hold a card in several branches of the workspace. That is one
recipient, not several conversions, and the cards are left exactly as they are.
"""

from __future__ import annotations

import hashlib
import json
import uuid as uuid_module
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Collection, Final

from sqlalchemy import func, or_, select, true
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.campaigns.easyweek_campaign_period import campaign_period_label
from altegio_bot.easyweek_locations import EasyWeekLocationRegistry, configured_easyweek_locations
from altegio_bot.easyweek_normalizer import (
    PG_BIGINT_MAX,
    PG_INT_MAX,
    NormalizationError,
    canonical_booking_uuid,
    parse_iso_utc,
)
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    VOUCHER_PRODUCTION_ITEM_AMBIGUOUS,
    VOUCHER_PRODUCTION_ITEM_CREATE_REJECTED,
    VOUCHER_PRODUCTION_ITEM_CREATE_UNKNOWN,
    VOUCHER_PRODUCTION_ITEM_PAY_REJECTED,
    VOUCHER_PRODUCTION_ITEM_PAY_UNKNOWN,
    VOUCHER_PRODUCTION_ITEM_REFUND_REJECTED,
    VOUCHER_PRODUCTION_ITEM_REFUND_UNKNOWN,
    VOUCHER_PRODUCTION_ITEM_REFUNDED,
    VOUCHER_PRODUCTION_ITEM_SEND_REJECTED,
    VOUCHER_PRODUCTION_ITEM_SEND_UNKNOWN,
    CampaignRecipient,
    CampaignRun,
    Client,
    EasyWeekEvent,
    EasyWeekVoucherProductionBatch,
    EasyWeekVoucherProductionBatchItem,
)
from altegio_bot.utils import utcnow

# ---------------------------------------------------------------------------
# The policy, as constants a report can name
# ---------------------------------------------------------------------------
# Printed beside every answer, and never read from a setting: see
# "Reproducibility" above. The POLICY is a code constant; the WINDOW is not,
# because it belongs to the campaign rather than to the application.
ATTRIBUTION_POLICY_VERSION: Final = "easyweek-booking-report-v1"

# Where the window comes from. ``CampaignRun.attribution_window_days`` is
# written once, when the run is created, and nothing in this project ever
# updates it, so a frozen batch keeps the window its own campaign was created
# with however the global default moves afterwards. The report names this
# source beside the number.
WINDOW_SOURCE_CAMPAIGN_RUN: Final = "campaign_run"

# The bounds the stored value has to fall inside to be usable at all. They are
# the same bounds the campaign API enforces when a run is created; a row that
# got its value some other way and sits outside them is reported as unusable
# rather than quietly replaced by a convenient number.
MIN_ATTRIBUTION_WINDOW_DAYS: Final = 1
MAX_ATTRIBUTION_WINDOW_DAYS: Final = 365

# What the campaign API uses when an operator states nothing, and therefore
# what today's mailings carry. It is the DEFAULT, never a fallback this module
# applies: a missing or unusable stored window is an answer ("недостаточно
# данных"), not an invitation to assume thirty days.
DEFAULT_ATTRIBUTION_WINDOW_DAYS: Final = 30

# How far BEFORE the earliest anchor the capture scan starts. A webhook is
# received after the booking it describes was created, but not instantly, and
# this margin keeps a delivery that straddles the anchor inside the scan. It
# never widens the attribution window itself, which is checked on
# ``booking_created_at`` alone.
LATE_CAPTURE_SLACK: Final = timedelta(days=1)

# A hard ceiling on one scan. The scan is already bounded below by the earliest
# proven send, so this only matters for a mailing read very long afterwards —
# and when it bites, the report SAYS the coverage was truncated rather than
# presenting a short answer as a complete one.
MAX_SCANNED_EVENTS: Final = 50_000

# ---------------------------------------------------------------------------
# The five real lifecycle triggers
# ---------------------------------------------------------------------------
CREATED_HINT: Final = "booking-created"
CANCELLED_HINT: Final = "booking-canceled"
SUCCEEDED_HINT: Final = "booking-succeeded"
UPDATED_HINTS: Final = ("booking-updated", "booking-rescheduled")
LIFECYCLE_HINTS: Final = (CREATED_HINT, *UPDATED_HINTS, CANCELLED_HINT, SUCCEEDED_HINT)

# ---------------------------------------------------------------------------
# Vocabularies. Every one of these is a stable code the interface translates.
# ---------------------------------------------------------------------------
SEND_NOT_ATTEMPTED: Final = "send_not_attempted"
SEND_ATTEMPT_UNCONFIRMED: Final = "send_attempt_unconfirmed"
SEND_CONFIRMED: Final = "send_confirmed"

IDENTITY_PROVEN: Final = "identity_proven"
IDENTITY_NUMERIC_MISSING: Final = "identity_numeric_missing"
IDENTITY_CONFLICT: Final = "identity_conflict"

# Where the numeric id came from. Provenance, kept because "we matched a
# number" is not a finding an operator can check without it.
SOURCE_FROZEN_LOCAL_CARD: Final = "frozen_local_card"
SOURCE_CLIENT_UUID_BINDING: Final = "client_uuid_binding"

BOOKING_FOUND: Final = "booking_found"
BOOKING_NOT_OBSERVED: Final = "booking_not_observed"
INSUFFICIENT_DATA: Final = "insufficient_data"

MESSAGE_NOT_SENT: Final = "not_sent"
MESSAGE_ATTEMPT_UNCONFIRMED: Final = "attempt_unconfirmed"
MESSAGE_ACCEPTED: Final = "provider_accepted"
MESSAGE_DELIVERED: Final = "delivered_confirmed"
MESSAGE_READ: Final = "read_confirmed"
MESSAGE_REFUNDED: Final = "refunded"

BOOKING_ACTIVE: Final = "active"
BOOKING_CANCELLED: Final = "cancelled"
BOOKING_COMPLETED: Final = "completed"
BOOKING_STATE_UNKNOWN: Final = "unknown"
# Both a cancellation and a completion were observed for one booking and
# nothing in the captured data orders them. Reported instead of a guess.
STATE_ORDER_UNPROVEN: Final = "lifecycle_order_unproven"

# Why a captured delivery could not be used as a positive fact. Aggregated into
# counts; never attached to a person.
REJECT_TRUNCATED: Final = "truncated_payload"
REJECT_INVALID_PAYLOAD: Final = "invalid_payload"
REJECT_FOREIGN_LOCATION: Final = "foreign_location"
REJECT_LOCATION_MISMATCH: Final = "location_identity_mismatch"
REJECT_BOOKING_UUID: Final = "booking_identity_unusable"
REJECT_CUSTOMER_ID: Final = "customer_identity_unusable"
REJECT_CREATED_AT: Final = "booking_created_at_unusable"
REJECT_CONFLICTING_CREATION: Final = "conflicting_creation_events"

REGISTRY_UNAVAILABLE: Final = "easyweek_location_registry_unavailable"
# The campaign stores no usable attribution window, so there is no window to
# check a booking against. Never replaced by a default.
WINDOW_UNUSABLE: Final = "attribution_window_unusable"
BATCH_UNKNOWN: Final = "voucher_production_batch_unknown"

# The item statuses that are an execution FAILURE rather than a stage not yet
# reached. A row in one of these is shown as an error whatever else is true of
# it, because an operator deciding what to do next needs to see it.
_ERROR_ITEM_STATUSES: Final = frozenset(
    {
        VOUCHER_PRODUCTION_ITEM_CREATE_UNKNOWN,
        VOUCHER_PRODUCTION_ITEM_CREATE_REJECTED,
        VOUCHER_PRODUCTION_ITEM_PAY_UNKNOWN,
        VOUCHER_PRODUCTION_ITEM_PAY_REJECTED,
        VOUCHER_PRODUCTION_ITEM_SEND_UNKNOWN,
        VOUCHER_PRODUCTION_ITEM_SEND_REJECTED,
        VOUCHER_PRODUCTION_ITEM_REFUND_UNKNOWN,
        VOUCHER_PRODUCTION_ITEM_REFUND_REJECTED,
        VOUCHER_PRODUCTION_ITEM_AMBIGUOUS,
    }
)


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _strict_positive_int(value: Any, *, maximum: int) -> int | None:
    """A JSON number that is really an id, or ``None``.

    ``bool`` is excluded on purpose: ``True`` is an ``int`` in Python and would
    otherwise be read as customer 1.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 0 < value <= maximum else None


# ---------------------------------------------------------------------------
# One captured booking, as this report is allowed to see it
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ObservedBooking:
    """One booking of this workspace, deduplicated by its own identity.

    ``booking_uuid`` is the dedupe key and is deliberately never serialised: a
    report does not need an external identifier to say "a booking was created
    in Durlach on the 3rd", and printing one would put a provider id on screen
    for no operator benefit.
    """

    booking_uuid: uuid_module.UUID
    company_id: int
    branch_name: str
    customer_id: int
    booking_created_at: datetime
    state: str = BOOKING_ACTIVE
    # Why the state is what it is, when that needs saying. Empty for the
    # ordinary cases; set when the state is ``unknown`` because two terminal
    # facts were observed and nothing proves which of them is the later one.
    state_reason: str | None = None
    # Another delivery of THIS booking names a different customer than its
    # creation did. The creation stays attributed to the customer its own
    # creation delivery named — that is the historical fact — but the booking
    # has been moved, and a report that hid that would invite a wrong
    # conclusion. Deliberately not phrased as "later": webhook arrival order is
    # not proof of business order, so all this says is that the deliveries
    # disagree.
    customer_reassigned: bool = False
    # A delivery of this booking named no customer at all. That is weaker than
    # a reassignment and is not the same fact: nobody is proven to have taken
    # the booking over, and nothing proves it stayed either. No pair is
    # invented from it — a branch alone names no customer record, because a
    # numeric customer id is unique WITHIN a branch and a branch therefore
    # holds many of them, so "somewhere in the branch that created it" is not
    # "the same customer". Not serialised: the report prints what it can
    # prove.
    custody_unproven: bool = False
    # The earliest moment any delivery of this booking was received. A lower
    # bound on when the booking EXISTED and never its creation date.
    #
    # Deliberately not serialised below: the report publishes what it can prove
    # about a booking, and a capture timestamp is an internal fact for a caller
    # that holds a send anchor to compare it against. §46.5's follow-up does —
    # a booking some delivery named before the attempt, whose creation claims
    # it appeared after it, is making two claims that cannot both be true.
    first_observed_at: datetime | None = None

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "branch_name": self.branch_name,
            "branch_company_id": self.company_id,
            "booking_created_at": _iso(self.booking_created_at),
            "state": self.state,
            "state_reason": self.state_reason,
            "customer_reassigned": self.customer_reassigned,
        }


@dataclass
class _BookingDraft:
    """Accumulator for one booking UUID while the capture is being read.

    Creation evidence and lifecycle evidence are kept APART on purpose. A
    delivery order is not a business order: EasyWeek may deliver a cancellation
    before the creation it cancels, and the earlier version of this code read
    the creation as "and now it is active again", which silently turned a
    cancelled booking into a live one.

    So the creation half only ever answers "was this booking created, by whom,
    where and when", and the state half is derived at the end from the SET of
    distinct lifecycle facts observed — never from whichever delivery happened
    to be read last.
    """

    booking_uuid: uuid_module.UUID
    # -- the creation, as its own delivery stated it ------------------------
    company_id: int | None = None
    branch_name: str = ""
    customer_id: int | None = None
    booking_created_at: datetime | None = None
    seen_creation: bool = False
    conflicting: bool = False
    # Every customer and every instant a CREATION delivery of this booking
    # named, including the ones a disagreeing second creation named. The first
    # creation still decides the attribution above; these exist so a disputed
    # booking can be reported with enough detail to refuse on.
    creation_customer_ids: set[int] = field(default_factory=set)
    creation_times: set[datetime] = field(default_factory=set)
    # A creation delivery whose branch, booking and customer were proven and
    # whose instant was not. It names an owner and dates nothing.
    undated_creation: bool = False
    # Two creation deliveries of this booking named DIFFERENT customers. Read
    # from the set of owners above rather than from a comparison against
    # whichever of them happened to carry a date, and counted once per booking.
    owner_conflict: bool = False
    # Every branch a CREATION delivery of this booking named, and whether two
    # of them disagreed. A numeric customer id is unique per branch rather than
    # per workspace, so two creations of one booking in two branches naming the
    # same number are not one person twice — they are a contradiction about
    # where the booking was made and about whose it is.
    creation_company_ids: set[int] = field(default_factory=set)
    branch_conflict: bool = False
    # The earliest moment any delivery of this booking was received. A lower
    # bound on when the booking existed; never its creation date.
    first_observed_at: datetime | None = None
    # -- lifecycle facts, as a set of DISTINCT deliveries -------------------
    # Keyed by the capture's own content identity (``payload_hash``), so an
    # identical Resend of a delivery already seen adds nothing. A row whose
    # body was not JSON has no hash; such a delivery is keyed by its own id
    # instead, which is the honest answer — it cannot be proven identical to
    # anything.
    cancelled_signals: set[str] = field(default_factory=set)
    completed_signals: set[str] = field(default_factory=set)
    # Every customer id any delivery of this booking named, creation included.
    customer_ids: set[int] = field(default_factory=set)
    # And the same evidence as PAIRS. ``customer_ids`` stays, because the
    # report's own questions are asked per branch already; these answer "did
    # the deliveries about this booking name one customer record or two",
    # which bare numbers cannot.
    customer_pairs: set[tuple[int, int]] = field(default_factory=set)
    creation_pairs: set[tuple[int, int]] = field(default_factory=set)
    # Branches a delivery of this booking named while naming NO customer. The
    # branch is proven and the pair cannot be formed, so this is kept apart
    # from both sets above: it says something happened to this booking there,
    # which is neither a proven change of person nor a proof that nothing
    # changed.
    unnamed_company_ids: set[int] = field(default_factory=set)
    # The branches of the creation deliveries of this booking that named NO
    # customer. Their instants are kept above, and whose creation each one was
    # is not established by itself. The BRANCH is kept because it is what says
    # whether another delivery could be speaking about the same creation: one
    # booking is made in one branch, so a delivery from the branch an owned
    # creation named may be that creation again, and one from any other branch
    # cannot be.
    ownerless_creation_company_ids: set[int] = field(default_factory=set)
    # Two creation deliveries of this booking stated two DIFFERENT instants.
    # Read from the set of instants rather than from a comparison against
    # whichever of them was complete, and counted once per booking — a
    # delivery that named no customer still states when, and a creation that
    # disagrees with it disagrees with this booking's own record.
    date_conflict: bool = False
    # Was anything beyond the branch and the booking identity ever proven about
    # this booking? A creation delivery that named no customer proves that this
    # booking exists in this branch and nothing else — no owner to credit, no
    # instant to believe, and nothing for anybody to dispute. Such a delivery
    # must date the booking it names without becoming evidence of its own, so a
    # draft that has only ever seen those leaves the scan entirely.
    proved_more_than_identity: bool = False

    def resolved_state(self) -> tuple[str, str | None]:
        """The current state, or ``unknown`` with the reason there is none.

        One kind of terminal fact decides the state whenever the creation it
        belongs to was also observed, because a booking is always created
        before it can be cancelled or completed — that ordering is a property
        of the business, not of the delivery sequence, so it holds however the
        two arrived.

        Both kinds at once cannot be ordered from anything this report can see:
        the confirmed payload shape carries no per-change timestamp, and the
        arrival order proves nothing. That is reported as unknown with a
        reason rather than resolved by guessing.
        """
        if self.cancelled_signals and self.completed_signals:
            return BOOKING_STATE_UNKNOWN, STATE_ORDER_UNPROVEN
        if self.cancelled_signals:
            return BOOKING_CANCELLED, None
        if self.completed_signals:
            return BOOKING_COMPLETED, None
        return BOOKING_ACTIVE, None


# Why a booking the capture saw is not a booking it can speak about. Both are
# shapes that used to leave the scan silently, counted in ``rejected`` and
# otherwise gone — which is correct for a conversion report, and dangerous for a
# caller that has to decide about a PERSON: an empty answer about a disputed
# booking reads as "nothing happened".
DISPUTE_CONFLICTING_CREATION: Final = "conflicting_creation"
DISPUTE_CREATION_NOT_OBSERVED: Final = "creation_not_observed"
# A creation delivery whose branch, booking identity and customer were all
# proven and whose own instant was missing or unreadable. It names an owner and
# dates nothing, which is a different gap from never having seen a creation.
DISPUTE_CREATION_UNDATED: Final = "creation_undated"


@dataclass(frozen=True)
class DisputedBooking:
    """A booking the report cannot attribute, kept so a caller can refuse.

    The report itself does not use these — a conversion needs a proven creation,
    and `rejected` already counts the shapes for diagnostics. PR-22.2's
    follow-up does: §46.5 asks whether a PERSON booked, and a booking whose
    owner or creation is in dispute is exactly the case where neither answer may
    be given. Dropping it meant an empty live history came out as "nothing
    since the mailing".

    ``customer_ids`` is every customer ANY delivery of this booking named, and
    ``creation_customer_ids`` the subset that a creation delivery named. Their
    disagreement is the dispute, and it needs no separate move delivery.
    """

    booking_uuid: uuid_module.UUID
    reason: str
    customer_ids: frozenset[int] = frozenset()
    creation_customer_ids: frozenset[int] = frozenset()
    # Every creation instant any creation delivery of it stated. Empty when no
    # creation was observed at all, and empty for an undated one.
    created_at: tuple[datetime, ...] = ()
    # The (branch, customer id) pairs the deliveries really named: the creation
    # ones, and every one. A caller that has to decide whose dispute this is
    # must read these rather than combine the branches and the numbers below,
    # because a product of the two invents customer records nothing observed.
    creation_pairs: frozenset[tuple[int, int]] = frozenset()
    customer_pairs: frozenset[tuple[int, int]] = frozenset()
    # The branches of the creation deliveries of this booking that named no
    # customer. Each is a claim about who made the booking that was never
    # stated; whether another delivery already stated it is a question about
    # the branch, and is the caller's to ask.
    ownerless_creation_branches: frozenset[int] = frozenset()
    # A delivery of this booking named no customer, so who holds it now is not
    # established either — the same fact :class:`ObservedBooking` carries, and
    # needed here for the same reason: the permissive rule for a card with no
    # numeric bridge asks whether anything moved this booking.
    custody_unproven: bool = False
    # Every branch a creation delivery of it named. One entry is what makes the
    # numeric ids above readable at all, because such an id means one person in
    # one branch and somebody else in the next; two entries are a contradiction
    # about where the booking was made, whatever the dates say.
    creation_company_ids: frozenset[int] = frozenset()
    # The earliest moment any delivery of this booking was received. A delivery
    # about a booking proves the booking existed when it was made, so this is a
    # lower bound on its existence — and never a creation date: §46.5's rule is
    # about when a booking was MADE, and a late delivery says nothing about it.
    first_observed_at: datetime | None = None

    @property
    def contradictory(self) -> bool:
        """Do this booking's own creation deliveries disagree with each other?

        A dispute that is merely INCOMPLETE — no creation was captured, or the
        one that was states no usable instant — can still be settled by other
        evidence about the same booking. One that is self-contradictory cannot:
        two creations naming two owners, or two different instants, are claims
        that cannot both be true, and no amount of surrounding proof decides
        which of them to believe. So an early sighting answers the first kind
        and is never allowed to paper over the second.
        """
        return (
            self.reason == DISPUTE_CONFLICTING_CREATION
            or len(self.creation_customer_ids) > 1
            or len(self.creation_company_ids) > 1
            or len(self.created_at) > 1
        )

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "reason": self.reason,
            "owners_named": len(self.customer_ids),
            "creations_observed": len(self.created_at),
            "first_observed_at": _iso(self.first_observed_at) if self.first_observed_at else None,
        }


@dataclass(frozen=True)
class CaptureScan:
    """Every booking the bounded scan could prove, plus what it could not."""

    bookings: tuple[ObservedBooking, ...] = ()
    scanned_events: int = 0
    truncated: bool = False
    scan_from: datetime | None = None
    scan_to: datetime | None = None
    rejected: dict[str, int] = field(default_factory=dict)
    # Per configured branch: how many usable creations were observed inside the
    # scanned range. Zero is a real answer — "nothing was observed here" — and
    # is NOT the same as "this branch has no bookings", which this report has
    # no way to establish.
    branch_observed: dict[int, int] = field(default_factory=dict)
    # Bookings this scan saw and cannot attribute. Additive: the report reads
    # ``bookings`` and ``rejected`` exactly as before.
    disputed: tuple[DisputedBooking, ...] = ()
    # In-memory freshness evidence for callers that read a live booking list.
    # Canonical duplicates have one fact identity; payloads are never carried here.
    delivery_fingerprints: dict[uuid_module.UUID, frozenset[tuple[str, str]]] | None = field(default=None, repr=False)
    unattributed_fingerprints: frozenset[tuple[str, str]] | None = field(default=None, repr=False)
    # Who each delivery names, distinct from the original creator. Keeping the
    # fingerprint lets a caller judge only facts added since its live read.
    delivery_customers: dict[uuid_module.UUID, dict[tuple[str, str], tuple[int, int | None]]] | None = field(
        default=None, repr=False
    )
    # A fresh lifecycle receipt can repeat an old state without being the same
    # occurrence. Keep every visible local ID, not a watermark: transactions
    # may commit out of ID order. None cannot be attributed or proven foreign.
    # Only an identified creation can be deduplicated by its canonical facts.
    lifecycle_deliveries: dict[int, tuple[uuid_module.UUID, int, int | None] | None] | None = field(
        default=None, repr=False
    )

    def by_customer(self) -> dict[int, list[ObservedBooking]]:
        grouped: dict[int, list[ObservedBooking]] = {}
        for booking in self.bookings:
            grouped.setdefault(booking.customer_id, []).append(booking)
        return grouped

    def by_booking_uuid(self) -> dict[uuid_module.UUID, ObservedBooking]:
        """The same bookings keyed by their own identity.

        For a caller that already knows WHICH bookings it is asking about — a
        live read keyed on a proven customer uuid returns their booking ids —
        and therefore needs no numeric customer id to find their creations.
        Dedupe is by booking uuid, so this is one row per booking.
        """
        return {booking.booking_uuid: booking for booking in self.bookings}


# ---------------------------------------------------------------------------
# The send anchor
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SendAnchor:
    """When this slot's message left, when that is provable at all."""

    state: str
    anchor: datetime | None = None
    evidence: tuple[str, ...] = ()

    @property
    def confirmed(self) -> bool:
        return self.state == SEND_CONFIRMED and self.anchor is not None

    def window(self, window_days: int | None) -> tuple[datetime, datetime] | None:
        """The attribution window of ONE slot, or ``None``.

        Takes the campaign's own window rather than reading a module constant:
        a thirty-day default is what today's mailings happen to carry, not the
        contract. ``None`` here means the window could not be established, and
        no window is the same answer as no anchor — nothing is attributed.

        A duration from an instant, not a calendar step. A DST change inside
        the window therefore moves no boundary, while the LOCAL rendering of
        both ends shifts exactly as the clock did.
        """
        if not self.confirmed or self.anchor is None or window_days is None:
            return None
        return self.anchor, self.anchor + timedelta(days=window_days)


def resolve_send_anchor(item: EasyWeekVoucherProductionBatchItem) -> SendAnchor:
    """The durable attempt, used only with positive acceptance evidence.

    The three kinds of evidence are listed rather than collapsed, so the report
    can say WHY it believes a message left. ``delivered``/``read`` are listed
    even though the schema makes them imply acceptance: a callback landing
    beside the commit that records acceptance is a real case, and an operator
    reading the row should see which fact carried it.
    """
    if item.send_attempted_at is None:
        return SendAnchor(SEND_NOT_ATTEMPTED)
    evidence: list[str] = []
    if item.provider_accepted_at is not None:
        evidence.append("provider_accepted")
    if item.delivered_at is not None:
        evidence.append("webhook_delivered")
    if item.read_at is not None:
        evidence.append("webhook_read")
    if not evidence:
        # One attempt, no acceptance. The message may or may not have left, and
        # a report must not resolve that ambiguity by guessing.
        return SendAnchor(SEND_ATTEMPT_UNCONFIRMED)
    return SendAnchor(SEND_CONFIRMED, item.send_attempted_at, tuple(evidence))


def message_state(item: EasyWeekVoucherProductionBatchItem) -> str:
    """The furthest delivery fact that is actually CONFIRMED for this slot.

    Five separate things, never merged: no send yet, an attempt with no
    acceptance, acceptance without a delivery confirmation, a delivery
    confirmation, a read confirmation. The absence of a read callback is not
    evidence that nobody read the message, and the interface says so.
    """
    if item.status == VOUCHER_PRODUCTION_ITEM_REFUNDED:
        return MESSAGE_REFUNDED
    if item.read_at is not None:
        return MESSAGE_READ
    if item.delivered_at is not None:
        return MESSAGE_DELIVERED
    if item.provider_accepted_at is not None:
        return MESSAGE_ACCEPTED
    if item.send_attempted_at is not None:
        return MESSAGE_ATTEMPT_UNCONFIRMED
    return MESSAGE_NOT_SENT


def has_execution_error(item: EasyWeekVoucherProductionBatchItem) -> bool:
    return item.status in _ERROR_ITEM_STATUSES


# ---------------------------------------------------------------------------
# Identity: the proven UUID, bridged to the numeric id the webhooks use
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RecipientIdentity:
    state: str
    customer_id: int | None = None
    sources: tuple[str, ...] = ()
    # Which branches hold a card for this one person. Informational: one
    # recipient with three cards is still one recipient.
    card_company_ids: tuple[int, ...] = ()
    # Which of those branches hold a card carrying the proven NUMBER above. A
    # numeric customer id is unique per branch rather than per workspace, so
    # the same digits in a branch this person has no card in are a different
    # customer record — and a caller comparing a captured creation's customer
    # id against this one needs to know where the comparison is valid.
    numeric_company_ids: tuple[int, ...] = ()

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "identity_state": self.state,
            "identity_sources": list(self.sources),
            "identity_card_branches": list(self.card_company_ids),
        }


async def resolve_identities(
    session: AsyncSession,
    *,
    items: list[EasyWeekVoucherProductionBatchItem],
    registry: EasyWeekLocationRegistry | None = None,
) -> dict[int, RecipientIdentity]:
    """One numeric id per slot, or a named reason there is none.

    Three bounded queries for the whole batch rather than three per slot: the
    frozen recipients, the cards that either the freeze bound or a UUID binding
    claims, and the reverse check that no candidate number belongs to anybody
    else.

    ``registry`` limits every card this reads to the CONFIGURED branches, for a
    caller whose question is about those branches. A card of a branch nobody
    configured then neither supplies a numeric bridge nor contradicts one: it
    is another workspace's row, or an Altegio-era one, and letting it do either
    means an unrelated tenant's numbering decides this mailing's answers. The
    §PR-17 report passes nothing and keeps the workspace-wide scope it was
    written with, because its own question — which cards speak for one
    recipient — is not branch-limited.
    """
    if not items:
        return {}
    branch_scope = sorted(registry.locations) if registry is not None and registry.ready else None

    recipient_ids = {int(item.campaign_recipient_id) for item in items}
    uuids = {item.easyweek_customer_uuid for item in items if item.easyweek_customer_uuid is not None}

    frozen_client_id: dict[int, int | None] = {}
    for recipient_id, client_id in (
        await session.execute(
            select(CampaignRecipient.id, CampaignRecipient.client_id).where(CampaignRecipient.id.in_(recipient_ids))
        )
    ).all():
        frozen_client_id[int(recipient_id)] = int(client_id) if client_id is not None else None

    wanted_client_ids = {value for value in frozen_client_id.values() if value is not None}
    cards: dict[int, tuple[int, int | None, uuid_module.UUID | None]] = {}
    uuid_cards: dict[uuid_module.UUID, list[tuple[int, int | None]]] = {}
    if wanted_client_ids or uuids:
        conditions = []
        if wanted_client_ids:
            conditions.append(Client.id.in_(wanted_client_ids))
        if uuids:
            conditions.append(Client.easyweek_customer_uuid.in_(uuids))
        rows = (
            await session.execute(
                select(
                    Client.id,
                    Client.company_id,
                    Client.altegio_client_id,
                    Client.easyweek_customer_uuid,
                ).where(
                    Client.provider == PROVIDER_EASYWEEK,
                    Client.company_id.in_(branch_scope) if branch_scope is not None else true(),
                    or_(*conditions),
                )
            )
        ).all()
        for client_id, company_id, numeric, bound_uuid in rows:
            cards[int(client_id)] = (
                int(company_id),
                int(numeric) if numeric is not None else None,
                bound_uuid,
            )
            if bound_uuid is not None:
                uuid_cards.setdefault(bound_uuid, []).append(
                    (int(company_id), int(numeric) if numeric is not None else None)
                )

    candidate_numbers = {numeric for _company, numeric, _bound in cards.values() if numeric is not None}

    # The reverse direction. A number that another card binds to a different
    # UUID is not this person's number, whatever the first direction suggested.
    #
    # Read per (branch, number), because that is what a numeric customer id
    # identifies: the same digits are one person in Karlsruhe and somebody else
    # in Ettlingen. How the claims are then COMBINED depends on the question
    # being asked, and the two callers ask different ones — see below.
    numeric_bindings: dict[tuple[int, int], set[uuid_module.UUID]] = {}
    if candidate_numbers:
        for company_id, numeric, bound_uuid in (
            await session.execute(
                select(Client.company_id, Client.altegio_client_id, Client.easyweek_customer_uuid).where(
                    Client.provider == PROVIDER_EASYWEEK,
                    Client.company_id.in_(branch_scope) if branch_scope is not None else true(),
                    Client.altegio_client_id.in_(candidate_numbers),
                    Client.easyweek_customer_uuid.is_not(None),
                )
            )
        ).all():
            numeric_bindings.setdefault((int(company_id), int(numeric)), set()).add(bound_uuid)

    def _claims_on(number: int, *, branches: Collection[int]) -> set[uuid_module.UUID]:
        """Who else binds *number*, in the branches the question is about.

        A branch-scoped caller — §46.5's follow-up, which judges deliveries
        from configured branches — asks only about the branches this person's
        own card proves the number in. Another branch's card carrying the same
        digits is a different customer record and contradicts nothing: it used
        to read as «two people claim this number» and refuse the whole booking
        question with a completely empty history.

        The §PR-17 report passes no scope and keeps the workspace-wide reading
        it was written with, where any card binding those digits to somebody
        else is a reason to credit nobody.
        """
        if branch_scope is None:
            return {
                owner
                for (_company_id, numeric), owners in numeric_bindings.items()
                if numeric == int(number)
                for owner in owners
            }
        claims: set[uuid_module.UUID] = set()
        for company_id in branches:
            claims |= numeric_bindings.get((int(company_id), int(number)), set())
        return claims

    resolved: dict[int, RecipientIdentity] = {}
    for item in items:
        slot = int(item.slot)
        proven_uuid = item.easyweek_customer_uuid
        numbers: dict[int, set[str]] = {}
        number_branches: dict[int, set[int]] = {}
        branches: set[int] = set()
        conflict = False

        card_id = frozen_client_id.get(int(item.campaign_recipient_id))
        card = cards.get(card_id) if card_id is not None else None
        if card is not None:
            company_id, numeric, bound_uuid = card
            if bound_uuid is not None and proven_uuid is not None and bound_uuid != proven_uuid:
                # The card the freeze bound now claims a different person.
                conflict = True
            branches.add(company_id)
            if numeric is not None:
                numbers.setdefault(numeric, set()).add(SOURCE_FROZEN_LOCAL_CARD)
                number_branches.setdefault(numeric, set()).add(company_id)

        for company_id, numeric in uuid_cards.get(proven_uuid, []) if proven_uuid is not None else ():
            branches.add(company_id)
            if numeric is not None:
                numbers.setdefault(numeric, set()).add(SOURCE_CLIENT_UUID_BINDING)
                number_branches.setdefault(numeric, set()).add(company_id)

        if conflict or len(numbers) > 1:
            resolved[slot] = RecipientIdentity(IDENTITY_CONFLICT, card_company_ids=tuple(sorted(branches)))
            continue
        if not numbers:
            resolved[slot] = RecipientIdentity(IDENTITY_NUMERIC_MISSING, card_company_ids=tuple(sorted(branches)))
            continue

        chosen = next(iter(numbers))
        bound = _claims_on(chosen, branches=number_branches.get(chosen, set()))
        if proven_uuid is not None and any(value != proven_uuid for value in bound):
            resolved[slot] = RecipientIdentity(IDENTITY_CONFLICT, card_company_ids=tuple(sorted(branches)))
            continue
        resolved[slot] = RecipientIdentity(
            IDENTITY_PROVEN,
            customer_id=chosen,
            sources=tuple(sorted(numbers[chosen])),
            card_company_ids=tuple(sorted(branches)),
            numeric_company_ids=tuple(sorted(number_branches.get(chosen, set()))),
        )
    return resolved


# ---------------------------------------------------------------------------
# The bounded capture scan
# ---------------------------------------------------------------------------


def _validate_delivery(
    *,
    event_hint: str | None,
    payload: Any,
    body_truncated: bool,
    registry: EasyWeekLocationRegistry,
) -> tuple[dict[str, Any] | None, str | None]:
    """One captured delivery, validated narrowly for THIS report's purpose.

    Deliberately not the inbox worker's normalizer and deliberately not its
    ``status``. ``processed`` says a delivery was consumed by a pipeline with
    its own requirements; ``failed`` may mean a notification or a service the
    mailing does not handle, and neither answers "is this a booking of this
    workspace, by this customer, created at this instant". So the facts this
    report needs are proven here, from the captured payload, and a delivery
    that cannot prove them becomes a counted gap rather than a positive fact.
    """
    if body_truncated:
        return None, REJECT_TRUNCATED
    if not isinstance(payload, dict) or not payload:
        return None, REJECT_INVALID_PAYLOAD

    location_id = _strict_positive_int(payload.get("location_id"), maximum=PG_INT_MAX)
    if location_id is None:
        return None, REJECT_INVALID_PAYLOAD
    location = registry.locations.get(location_id)
    if location is None:
        # Another workspace, an unconfigured branch, or an Altegio-era row.
        return None, REJECT_FOREIGN_LOCATION
    raw_location_uuid = payload.get("location_uuid")
    try:
        payload_location_uuid = str(uuid_module.UUID(raw_location_uuid)) if isinstance(raw_location_uuid, str) else None
    except (ValueError, AttributeError, TypeError):
        payload_location_uuid = None
    if payload_location_uuid != location.location_uuid:
        return None, REJECT_LOCATION_MISMATCH

    booking_uuid = canonical_booking_uuid(payload)
    if booking_uuid is None:
        return None, REJECT_BOOKING_UUID

    facts: dict[str, Any] = {
        "booking_uuid": booking_uuid,
        "company_id": location_id,
        "branch_name": location.name,
        "customer_id": _strict_positive_int(payload.get("customer_id"), maximum=PG_BIGINT_MAX),
    }

    if event_hint == CREATED_HINT:
        # The instant is read BEFORE the owner is checked, because a creation
        # delivery that named no customer can still state when and where — and
        # those are facts a second creation of the same booking has to agree
        # with. Which reason is reported does not change: a missing customer is
        # reported as such, whatever the instant turned out to be.
        try:
            created_at = parse_iso_utc(payload.get("booking_created_at"), required=True)
        except NormalizationError:
            created_at = None
        except OverflowError:
            # A syntactically valid instant that cannot be expressed in UTC at
            # all: the first day of year one east of Greenwich, the last second
            # of year 9999 west of it. The conversion overflows, and the
            # exception used to leave this module, cross the whole preview and
            # reach the operator as a 500 for the entire batch — no rows, no
            # reasons, nothing to act on. It is an unusable creation time,
            # exactly like an unreadable one, and it is one booking's problem.
            created_at = None
        if created_at is not None and created_at.tzinfo is not None:
            facts["booking_created_at"] = created_at
        if facts["customer_id"] is None:
            # The branch and the booking identity are proven and the OWNER is
            # not. Returning nothing at all threw those away with the missing
            # one, so the scan never learned that this booking existed when
            # the delivery was stored — and a later creation of the same
            # booking claiming a much newer instant then looked like a new
            # booking rather than a contradiction.
            #
            # So the proven half comes back WITH the rejection, which is still
            # counted. It names nobody, so it credits nobody and is no
            # conversion.
            return facts, REJECT_CUSTOMER_ID
        if facts.get("booking_created_at") is None:
            # The branch, the booking identity and the customer are all proven
            # and only the INSTANT is missing, unreadable or unrepresentable.
            # Returning nothing at all threw the proven half away with the
            # unproven one, so the scan never learned that a creation of this
            # booking named this customer — and a caller asking about that
            # person saw silence.
            #
            # So the facts come back WITH the rejection: the reason is still
            # counted, ``booking_created_at`` stays absent, and nothing here
            # substitutes ``received_at`` for it.
            return facts, REJECT_CREATED_AT
    return facts, None


async def scan_capture(
    session: AsyncSession,
    *,
    anchors: list[datetime],
    now: datetime,
    registry: EasyWeekLocationRegistry,
    lookback: timedelta | None = LATE_CAPTURE_SLACK,
) -> CaptureScan:
    """Every booking of this workspace that could matter, once.

    Bounded below by the earliest proven send and above by a hard row cap, and
    ordered by the capture's own primary key so a later delivery is applied
    after an earlier one. With no proven send there is no window, so there is
    nothing to scan and nothing is read.

    Deduplication is by booking identity, which is what makes a retried
    webhook, a Resend and a rescheduled appointment one booking rather than
    three conversions.

    ``lookback`` is how far before the earliest anchor the scan reaches, and the
    attribution report keeps the one-day slack it was written with: a conversion
    is a booking CREATED after the send, so a creation delivered more than a day
    before it cannot be one, and reading further back would only cost rows.

    ``lookback=None`` removes the lower bound for a caller that needs creations
    older than the anchor — §46.5's follow-up asks when a booking the live read
    can see was MADE, and that may be long before the mailing. It is still
    bounded in both rows and work: the newest :data:`MAX_SCANNED_EVENTS`
    lifecycle deliveries are read, newest-first through the primary key, and are
    then applied in their own order. More stored than that reports ``truncated``
    rather than a short answer, so nothing here becomes an unbounded full scan
    and no caller can mistake a partial pass for a complete one.
    """
    if not anchors or not registry.ready:
        return CaptureScan(branch_observed={location_id: 0 for location_id in registry.locations})

    floor = min(anchors) - lookback if lookback is not None else None
    rows = (
        await session.execute(
            select(
                EasyWeekEvent.id,
                EasyWeekEvent.event_hint,
                EasyWeekEvent.payload,
                EasyWeekEvent.received_at,
                EasyWeekEvent.body_truncated,
                # The capture's own content identity: the sha256 of the
                # canonicalised JSON body. This is what makes an identical
                # Resend recognisable as the same content without replaying
                # anything.
                EasyWeekEvent.payload_hash,
            )
            .where(EasyWeekEvent.event_hint.in_(LIFECYCLE_HINTS))
            .where(EasyWeekEvent.received_at >= floor if floor is not None else true())
            .where(EasyWeekEvent.received_at <= now)
            # Newest-first only when there is no floor, so the cap keeps the
            # deliveries nearest the question instead of the oldest ones in the
            # table. The rows are put back into primary-key order below, which
            # is what makes a later delivery apply after an earlier one.
            .order_by(EasyWeekEvent.id.asc() if floor is not None else EasyWeekEvent.id.desc())
            .limit(MAX_SCANNED_EVENTS + 1)
        )
    ).all()

    truncated = len(rows) > MAX_SCANNED_EVENTS
    rows = rows[:MAX_SCANNED_EVENTS]
    if floor is None:
        rows = list(reversed(rows))

    rejected: dict[str, int] = {}
    drafts: dict[uuid_module.UUID, _BookingDraft] = {}
    delivery_fingerprints: dict[uuid_module.UUID, set[tuple[str, str]]] = {}
    unattributed_fingerprints: set[tuple[str, str]] = set()
    delivery_customers: dict[uuid_module.UUID, dict[tuple[str, str], tuple[int, int | None]]] = {}
    lifecycle_deliveries: dict[int, tuple[uuid_module.UUID, int, int | None] | None] = {}
    branch_observed: dict[int, int] = {location_id: 0 for location_id in registry.locations}

    def _note_branch_conflict(draft: _BookingDraft) -> None:
        """Two creation deliveries of one booking naming two branches.

        Counted once per booking, and read from the SET of branches: a
        creation delivery that could not state the customer or the instant
        still states where the booking was made, and a missing field must not
        dissolve a disagreement about that.
        """
        if len(draft.creation_company_ids) > 1 and not draft.branch_conflict:
            draft.branch_conflict = True
            draft.conflicting = True
            rejected[REJECT_CONFLICTING_CREATION] = rejected.get(REJECT_CONFLICTING_CREATION, 0) + 1

    def _note_date_conflict(draft: _BookingDraft) -> None:
        """Two creation deliveries of one booking naming two instants.

        Also once per booking and also from the set, for the same reason: the
        comparison used to be made against whichever delivery was COMPLETE, so
        an instant stated beside a missing customer disagreed with nothing and
        the complete delivery decided alone — `included` or `excluded`
        according to the date it happened to carry.
        """
        if len(draft.creation_times) > 1 and not draft.date_conflict:
            draft.date_conflict = True
            draft.conflicting = True
            rejected[REJECT_CONFLICTING_CREATION] = rejected.get(REJECT_CONFLICTING_CREATION, 0) + 1

    for event_id, event_hint, payload, received_at, body_truncated, payload_hash in rows:
        digest = hashlib.sha256(
            json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        fingerprint = (f"{event_hint}|truncated={int(bool(body_truncated))}", digest)
        facts, reason = _validate_delivery(
            event_hint=event_hint,
            payload=payload,
            body_truncated=bool(body_truncated),
            registry=registry,
        )
        if reason is not None:
            # Counted exactly as before, whether or not anything was proven.
            rejected[reason] = rejected.get(reason, 0) + 1
        if facts is None:
            if reason != REJECT_FOREIGN_LOCATION:
                unattributed_fingerprints.add(fingerprint)
                # Distinct creations can share the empty payload left by capture
                # when their bodies cannot be stored as JSON. Only the receipt
                # ID proves that another unknown delivery has become visible.
                lifecycle_deliveries[event_id] = None
            continue

        booking_uuid = facts["booking_uuid"]
        delivery_fingerprints.setdefault(booking_uuid, set()).add(fingerprint)
        delivery_customers.setdefault(booking_uuid, {})[fingerprint] = (facts["company_id"], facts["customer_id"])
        if event_hint != CREATED_HINT:
            lifecycle_deliveries[event_id] = (booking_uuid, facts["company_id"], facts["customer_id"])
        draft = drafts.setdefault(booking_uuid, _BookingDraft(booking_uuid=booking_uuid))
        # When this booking was first HEARD OF. A delivery about a booking
        # proves the booking existed when that delivery was made, which is a
        # lower bound on its existence and never a creation date.
        if received_at is not None and (draft.first_observed_at is None or received_at < draft.first_observed_at):
            draft.first_observed_at = received_at
        if event_hint == CREATED_HINT and facts["customer_id"] is None:
            # A creation delivery that named no customer. It credits nobody and
            # is no conversion — but it has proven WHERE this booking was made
            # and, when the payload carried a usable one, WHEN, and a second
            # creation of the same booking has to agree with both. Those two
            # facts are recorded here with no owner invented.
            #
            # It is still not evidence of its own: it does not set
            # ``proved_more_than_identity``, so a booking nothing else was ever
            # delivered about leaves the scan entirely rather than holding a
            # whole batch open on a row whose owner nobody ever claimed.
            draft.ownerless_creation_company_ids.add(int(facts["company_id"]))
            draft.creation_company_ids.add(int(facts["company_id"]))
            _note_branch_conflict(draft)
            partial_created_at = facts.get("booking_created_at")
            if partial_created_at is not None:
                draft.creation_times.add(partial_created_at)
                _note_date_conflict(draft)
            continue
        draft.proved_more_than_identity = True
        # Every delivery of this booking contributes whatever customer it named,
        # whether it arrived before or after the creation. The earlier version
        # compared against the creation's customer at read time and therefore
        # lost the evidence entirely whenever the lifecycle delivery came first.
        if facts["customer_id"] is not None:
            draft.customer_ids.add(int(facts["customer_id"]))
            draft.customer_pairs.add((int(facts["company_id"]), int(facts["customer_id"])))

        if event_hint == CREATED_HINT:
            created_at = facts.get("booking_created_at")
            draft.creation_customer_ids.add(int(facts["customer_id"]))
            draft.creation_pairs.add((int(facts["company_id"]), int(facts["customer_id"])))
            if created_at is not None:
                draft.creation_times.add(created_at)
                _note_date_conflict(draft)
            # WHO created a booking is a fact its creation delivery states even
            # when it could not state WHEN, so the owners' disagreement is read
            # from the SET of customers the creations named. The undated
            # delivery used to leave this block before any comparison was made,
            # and the booking then came out cleanly attributed to whichever
            # creation happened to carry a date — in either delivery order. A
            # missing instant on one of two creations is a second gap, not a
            # resolution of the first.
            if len(draft.creation_customer_ids) > 1 and not draft.owner_conflict:
                draft.owner_conflict = True
                draft.conflicting = True
                rejected[REJECT_CONFLICTING_CREATION] = rejected.get(REJECT_CONFLICTING_CREATION, 0) + 1
            # WHERE it was created is a fact of the same kind, and it is read
            # from the set of branches for the same reason: a creation delivery
            # that could not state the instant still states the branch, and a
            # missing date must not dissolve a disagreement about it. The
            # branches also decide what the numeric id in each delivery MEANS,
            # since that id is unique per branch.
            draft.creation_company_ids.add(int(facts["company_id"]))
            _note_branch_conflict(draft)
            if created_at is None:
                # Proven owner, unproven instant. It contributes the owner and
                # the conflict above, and does NOT count as a usable creation,
                # so neither this report's conversions nor its per-branch
                # observations move.
                draft.undated_creation = True
                continue
            if not draft.seen_creation:
                draft.seen_creation = True
                draft.company_id = facts["company_id"]
                draft.branch_name = facts["branch_name"]
                draft.customer_id = facts["customer_id"]
                draft.booking_created_at = created_at
                branch_observed[facts["company_id"]] = branch_observed.get(facts["company_id"], 0) + 1
            # A disagreement about the instant is counted above, from the set,
            # so one conflicting pair is still one counted conflict however the
            # two deliveries arrived. A repeated delivery of the SAME creation —
            # including one that merely adds the instant an earlier delivery
            # omitted — adds nothing to any set and is the ordinary case.
            #
            # A creation states WHAT WAS CREATED. It is never also a statement
            # that the booking is live now: a cancellation of it may already
            # have been delivered, and reading the creation as "active" is
            # exactly how a cancelled booking used to turn back into a live one.
            continue

        # A lifecycle change. It never creates a booking — a rescheduled or
        # updated appointment is the same appointment — and it contributes one
        # FACT to the set the state is derived from at the end.
        #
        if facts["customer_id"] is None:
            # A lifecycle delivery whose branch and booking are proven and whose
            # customer is missing. The branch is kept: something happened to
            # this booking in that branch. No pair is invented from it, so
            # nobody is credited and no change of person is declared proven —
            # and the delivery no longer disappears, which is what let a
            # booking that may have left somebody's list read as a booking that
            # never moved.
            draft.unnamed_company_ids.add(int(facts["company_id"]))
        # Keyed by content identity so an identical Resend is not a second
        # fact. A delivery whose body was not JSON has no hash and is keyed by
        # its own row id, because nothing proves it identical to another.
        signal = payload_hash or f"event:{event_id}"
        if event_hint == CANCELLED_HINT:
            draft.cancelled_signals.add(signal)
        elif event_hint == SUCCEEDED_HINT:
            draft.completed_signals.add(signal)
        # An ordinary edit or a reschedule says nothing about cancellation or
        # completion, so it contributes no state fact at all. It does NOT
        # revive a cancellation and does not undo a completed visit: neither
        # transition has been proven for this provider, and inventing one
        # would turn an edit into a claim about the salon's day.

    bookings: list[ObservedBooking] = []
    disputed: list[DisputedBooking] = []
    for draft in drafts.values():
        if not draft.proved_more_than_identity:
            # Every delivery about this booking proved its branch and its
            # identity and nothing more. There is no owner in doubt and no
            # instant to disbelieve, so this is neither a booking the report
            # can speak about nor a dispute a caller could refuse on. It
            # leaves the scan exactly as it did before its early sighting was
            # kept — and it has dated the booking for a caller holding the
            # same uuid, which is the whole point of keeping it.
            continue
        # A booking with no proven creation is not a booking this report can
        # speak about, however many lifecycle deliveries it has. It is RECORDED
        # as disputed rather than forgotten, so a caller asking about a person
        # cannot mistake the silence for "nothing happened".
        if (
            not draft.seen_creation
            or draft.conflicting
            or draft.customer_id is None
            or draft.booking_created_at is None
        ):
            disputed.append(
                DisputedBooking(
                    booking_uuid=draft.booking_uuid,
                    reason=(
                        DISPUTE_CONFLICTING_CREATION
                        if draft.conflicting
                        else DISPUTE_CREATION_UNDATED
                        if draft.undated_creation
                        else DISPUTE_CREATION_NOT_OBSERVED
                    ),
                    customer_ids=frozenset(draft.customer_ids),
                    creation_customer_ids=frozenset(draft.creation_customer_ids),
                    created_at=tuple(sorted(draft.creation_times)),
                    creation_company_ids=frozenset(draft.creation_company_ids),
                    creation_pairs=frozenset(draft.creation_pairs),
                    customer_pairs=frozenset(draft.customer_pairs),
                    ownerless_creation_branches=frozenset(draft.ownerless_creation_company_ids),
                    custody_unproven=bool(draft.unnamed_company_ids),
                    first_observed_at=draft.first_observed_at,
                )
            )
            continue
        state, state_reason = draft.resolved_state()
        bookings.append(
            ObservedBooking(
                booking_uuid=draft.booking_uuid,
                company_id=int(draft.company_id or 0),
                branch_name=draft.branch_name,
                customer_id=int(draft.customer_id),
                booking_created_at=draft.booking_created_at,
                state=state,
                state_reason=state_reason,
                # Any delivery of this booking naming a customer RECORD other
                # than the one its creation named — the pair, because the same
                # digits in another branch are somebody else. Comparing
                # bare numbers reported no reassignment at all for a booking
                # that had moved between two branches, and a caller whose only
                # view of a person is their current list then had nothing
                # saying a booking might have left it.
                customer_reassigned=bool(draft.customer_pairs - {(int(draft.company_id or 0), int(draft.customer_id))}),
                # And the weaker fact, kept apart from it: a delivery about
                # this booking named nobody. Its branch does not narrow that —
                # the branch that created a booking holds every other customer
                # of that branch too.
                custody_unproven=bool(draft.unnamed_company_ids),
                first_observed_at=draft.first_observed_at,
            )
        )
    return CaptureScan(
        bookings=tuple(bookings),
        scanned_events=len(rows),
        truncated=truncated,
        scan_from=floor,
        scan_to=now,
        rejected=rejected,
        branch_observed=branch_observed,
        disputed=tuple(disputed),
        delivery_fingerprints={key: frozenset(values) for key, values in delivery_fingerprints.items()},
        unattributed_fingerprints=frozenset(unattributed_fingerprints),
        delivery_customers=delivery_customers,
        lifecycle_deliveries=lifecycle_deliveries,
    )


# ---------------------------------------------------------------------------
# One row of the report
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RecipientRow:
    slot: int
    campaign_recipient_id: int
    recipient_basis: str
    item_status: str
    reason_code: str | None
    message_state: str
    execution_error: bool
    send_anchor: SendAnchor
    identity: RecipientIdentity
    attribution_state: str
    reasons: tuple[str, ...] = ()
    bookings: tuple[ObservedBooking, ...] = ()
    reconciliation_required: bool = False
    manual_cleanup_required: bool = False
    send_attempt_count: int = 0
    # The campaign's own window, as this row was judged against it. Carried per
    # row rather than read from a constant so the window a report SHOWS and the
    # window it USED cannot drift apart.
    attribution_window_days: int | None = None

    @property
    def booked(self) -> bool:
        return self.attribution_state == BOOKING_FOUND

    @property
    def nearest(self) -> ObservedBooking | None:
        return self.bookings[0] if self.bookings else None

    def as_safe_dict(self) -> dict[str, Any]:
        """Slot, codes, states and dates. Never a name, a phone or a UUID."""
        window = self.send_anchor.window(self.attribution_window_days)
        return {
            "slot": self.slot,
            "campaign_recipient_id": self.campaign_recipient_id,
            "recipient_basis": self.recipient_basis,
            "item_status": self.item_status,
            "reason_code": self.reason_code,
            "message_state": self.message_state,
            "execution_error": self.execution_error,
            "send_state": self.send_anchor.state,
            "send_attempted_at": _iso(self.send_anchor.anchor),
            "send_evidence": list(self.send_anchor.evidence),
            "send_attempt_count": self.send_attempt_count,
            "attribution_window_days": self.attribution_window_days,
            "window_start": _iso(window[0]) if window else None,
            "window_end": _iso(window[1]) if window else None,
            "attribution_state": self.attribution_state,
            "reasons": list(self.reasons),
            "booking_count": len(self.bookings),
            "bookings": [booking.as_safe_dict() for booking in self.bookings],
            "reconciliation_required": self.reconciliation_required,
            "manual_cleanup_required": self.manual_cleanup_required,
            **self.identity.as_safe_dict(),
        }


@dataclass(frozen=True)
class BookingReport:
    """The whole answer for one mailing, or the reason there is none."""

    report_known: bool
    batch_id: int | None = None
    preview_run_id: int | None = None
    batch_exists: bool = False
    batch_status: str | None = None
    schema_version: str | None = None
    campaign_period: str | None = None
    recipient_count: int = 0
    preview_active_count: int = 0
    rows: tuple[RecipientRow, ...] = ()
    scan: CaptureScan = field(default_factory=CaptureScan)
    registry_ready: bool = False
    branches: tuple[dict[str, Any], ...] = ()
    generated_at: datetime | None = None
    reasons: tuple[str, ...] = ()
    # The campaign's stored window, when it is usable, and where it came from.
    # ``None`` means the campaign has no usable window: that is an answer, and
    # the rows say "insufficient data" rather than being judged against a
    # number nobody stored.
    attribution_window_days: int | None = None
    attribution_window_source: str | None = None

    @property
    def any_send_confirmed(self) -> bool:
        return any(row.send_anchor.confirmed for row in self.rows)

    def summary(self) -> dict[str, Any]:
        """The six numbers at the top, each one its own independent fact.

        Acceptance, delivery and reading OVERLAP by nature — a read message was
        also delivered and also accepted — so they are never presented as parts
        of a whole. The interface repeats that in words next to them.
        """
        return {
            "recipients": self.recipient_count,
            "provider_accepted": sum(
                1 for row in self.rows if row.message_state in (MESSAGE_ACCEPTED, MESSAGE_DELIVERED, MESSAGE_READ)
            ),
            "delivered_confirmed": sum(
                1 for row in self.rows if row.message_state in (MESSAGE_DELIVERED, MESSAGE_READ)
            ),
            "read_confirmed": sum(1 for row in self.rows if row.message_state == MESSAGE_READ),
            "booked_after_send": sum(1 for row in self.rows if row.booked),
            "attention": sum(
                1 for row in self.rows if row.execution_error or row.attribution_state == INSUFFICIENT_DATA
            ),
            "counters_overlap": True,
        }

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "report_known": self.report_known,
            "reasons": list(self.reasons),
            "policy_version": ATTRIBUTION_POLICY_VERSION,
            "attribution_window_days": self.attribution_window_days,
            "attribution_window_source": self.attribution_window_source,
            "batch_id": self.batch_id,
            "preview_run_id": self.preview_run_id,
            "batch_exists": self.batch_exists,
            "batch_status": self.batch_status,
            "schema_version": self.schema_version,
            "campaign_period": self.campaign_period,
            "recipient_count": self.recipient_count,
            "preview_active_count": self.preview_active_count,
            "any_send_confirmed": self.any_send_confirmed,
            "generated_at": _iso(self.generated_at),
            "summary": self.summary(),
            "rows": [row.as_safe_dict() for row in self.rows],
            "coverage": {
                "registry_ready": self.registry_ready,
                "branches": list(self.branches),
                "scanned_events": self.scan.scanned_events,
                "scan_truncated": self.scan.truncated,
                "scan_from": _iso(self.scan.scan_from),
                "scan_to": _iso(self.scan.scan_to),
                "rejected": dict(self.scan.rejected),
            },
        }


def _attribute(
    *,
    anchor: SendAnchor,
    identity: RecipientIdentity,
    by_customer: dict[int, list[ObservedBooking]],
    window_days: int | None,
) -> tuple[str, tuple[str, ...], tuple[ObservedBooking, ...]]:
    """The four answers section D asks to be told apart, and never a fifth."""
    if anchor.state == SEND_NOT_ATTEMPTED:
        return SEND_NOT_ATTEMPTED, (), ()
    if anchor.state == SEND_ATTEMPT_UNCONFIRMED:
        # One attempt, nothing proving it was accepted. Not a window, and not a
        # negative answer either.
        return INSUFFICIENT_DATA, (SEND_ATTEMPT_UNCONFIRMED,), ()
    if identity.state != IDENTITY_PROVEN or identity.customer_id is None:
        return INSUFFICIENT_DATA, (identity.state,), ()

    window = anchor.window(window_days)
    if window is None:
        # A proven send and a proven person, and still no window to judge them
        # against. Answered as missing data, never as "no booking".
        return INSUFFICIENT_DATA, (WINDOW_UNUSABLE,), ()
    start, end = window
    matched = tuple(
        sorted(
            (
                booking
                for booking in by_customer.get(identity.customer_id, [])
                # Strictly after the send, up to and including the end of the
                # window. A booking created before the send is not a booking
                # after it, however late its webhook arrived.
                if start < booking.booking_created_at <= end
            ),
            key=lambda booking: booking.booking_created_at,
        )
    )
    if matched:
        return BOOKING_FOUND, (), matched
    # Nothing was OBSERVED. That is weaker than "there was no booking", and the
    # code says so: the absence of a webhook is not proof of absence.
    return BOOKING_NOT_OBSERVED, (), ()


def resolve_attribution_window(run: CampaignRun | None) -> int | None:
    """The campaign's own stored window, when it is usable.

    Read from the run the batch was frozen from. That column is written once,
    when the run is created, and nothing in this project updates it afterwards,
    so it is a durable per-campaign fact: a report of an old mailing keeps the
    window that mailing was created with, whatever the current default is.

    ``None`` for a value outside the bounds the campaign API itself enforces.
    A row that got there another way is reported as unusable rather than
    silently replaced by the default, because a convenient number would make
    the report say something nobody decided.
    """
    if run is None:
        return None
    stored = getattr(run, "attribution_window_days", None)
    if isinstance(stored, bool) or not isinstance(stored, int):
        return None
    if not (MIN_ATTRIBUTION_WINDOW_DAYS <= stored <= MAX_ATTRIBUTION_WINDOW_DAYS):
        return None
    return stored


def _branch_rows(registry: EasyWeekLocationRegistry, scan: CaptureScan) -> tuple[dict[str, Any], ...]:
    """Which branches are in scope, and what was actually observed in each.

    The scope is the configured EasyWeek registry — every branch of the
    workspace — and deliberately NOT the mailing's own company. A zero here
    means "nothing observed in the scanned range", which is a gap in the data
    and not a proven absence of bookings.
    """
    return tuple(
        {
            "name": location.name,
            "company_id": location.location_id,
            "bookings_observed": int(scan.branch_observed.get(location_id, 0)),
        }
        for location_id, location in sorted(registry.locations.items())
    )


async def build_report(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    batch_id: int | None = None,
    preview_run_id: int | None = None,
    now: datetime | None = None,
) -> BookingReport:
    """The whole report, read in one session, or an exception.

    Every read is inside this function so a database that dies halfway reaches
    the caller as a failure rather than as a believable but partial answer —
    the same rule this phase's status snapshot already follows.
    """
    moment = now or utcnow()
    registry = configured_easyweek_locations()
    registry_reasons: tuple[str, ...] = () if registry.ready else (REGISTRY_UNAVAILABLE,)

    async with session_maker() as session:
        header = None
        if batch_id is not None:
            header = await session.get(EasyWeekVoucherProductionBatch, batch_id)
        elif preview_run_id is not None:
            header = (
                await session.execute(
                    select(EasyWeekVoucherProductionBatch).where(
                        EasyWeekVoucherProductionBatch.campaign_run_id == preview_run_id
                    )
                )
            ).scalar_one_or_none()

        if header is None:
            # No batch. Either a preview nobody has frozen yet, or an id that
            # names nothing — reported as exactly that, and never as a mailing
            # that happens to be empty.
            preview_active = 0
            preview_run = None
            if preview_run_id is not None:
                preview_run = await session.get(CampaignRun, preview_run_id)
                preview_active = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(CampaignRecipient)
                        .where(
                            CampaignRecipient.campaign_run_id == preview_run_id,
                            CampaignRecipient.provider == PROVIDER_EASYWEEK,
                            CampaignRecipient.status == "candidate",
                        )
                    )
                    or 0
                )
            window_days = resolve_attribution_window(preview_run)
            return BookingReport(
                report_known=True,
                preview_run_id=preview_run_id,
                batch_exists=False,
                # The preview's real size. The summary shows THIS as the
                # recipient count while there is no batch, so a curated list of
                # thirty-three people is not drawn as a mailing of nobody.
                recipient_count=preview_active,
                preview_active_count=preview_active,
                registry_ready=registry.ready,
                branches=_branch_rows(registry, CaptureScan()),
                generated_at=moment,
                reasons=registry_reasons
                + ((BATCH_UNKNOWN,) if batch_id is not None else ())
                + ((WINDOW_UNUSABLE,) if preview_run is not None and window_days is None else ()),
                attribution_window_days=window_days,
                attribution_window_source=WINDOW_SOURCE_CAMPAIGN_RUN if window_days is not None else None,
            )

        items = list(
            (
                await session.scalars(
                    select(EasyWeekVoucherProductionBatchItem)
                    .where(EasyWeekVoucherProductionBatchItem.batch_id == int(header.id))
                    .order_by(EasyWeekVoucherProductionBatchItem.slot.asc())
                )
            ).all()
        )
        # The campaign this batch was frozen from owns the window. Read here,
        # inside the same session as everything else, so a report is one
        # consistent answer or a failure.
        run = await session.get(CampaignRun, int(header.campaign_run_id))
        window_days = resolve_attribution_window(run)
        anchors = [resolved.anchor for item in items if (resolved := resolve_send_anchor(item)).confirmed]
        identities = await resolve_identities(session, items=items)
        scan = await scan_capture(
            session,
            anchors=[value for value in anchors if value is not None],
            now=moment,
            registry=registry,
        )

    by_customer = scan.by_customer()
    rows: list[RecipientRow] = []
    for item in items:
        anchor = resolve_send_anchor(item)
        identity = identities.get(int(item.slot), RecipientIdentity(IDENTITY_NUMERIC_MISSING))
        state, reasons, matched = _attribute(
            anchor=anchor, identity=identity, by_customer=by_customer, window_days=window_days
        )
        if not registry.ready and state in (BOOKING_NOT_OBSERVED, BOOKING_FOUND):
            # Without a proven branch registry there is no workspace to look
            # in, so neither a positive nor a negative answer is available.
            state, reasons, matched = INSUFFICIENT_DATA, (REGISTRY_UNAVAILABLE,), ()
        rows.append(
            RecipientRow(
                slot=int(item.slot),
                campaign_recipient_id=int(item.campaign_recipient_id),
                recipient_basis=str(item.recipient_basis),
                item_status=str(item.status),
                reason_code=item.reason_code,
                message_state=message_state(item),
                execution_error=has_execution_error(item),
                send_anchor=anchor,
                identity=identity,
                attribution_state=state,
                reasons=reasons,
                bookings=matched,
                reconciliation_required=bool(item.reconciliation_required),
                manual_cleanup_required=bool(item.manual_cleanup_required),
                send_attempt_count=int(item.send_attempt_count or 0),
                attribution_window_days=window_days,
            )
        )

    period = None
    if header.campaign_period_start is not None and header.campaign_period_end is not None:
        period = campaign_period_label(header.campaign_period_start, header.campaign_period_end)

    return BookingReport(
        report_known=True,
        batch_id=int(header.id),
        preview_run_id=int(header.campaign_run_id),
        batch_exists=True,
        batch_status=str(header.status),
        schema_version=str(header.request_schema_version),
        campaign_period=period,
        # A frozen batch is its own composition: the preview may have been
        # edited since, and the mailing is what was frozen.
        recipient_count=len(items),
        preview_active_count=len(items),
        rows=tuple(rows),
        scan=scan,
        registry_ready=registry.ready,
        branches=_branch_rows(registry, scan),
        generated_at=moment,
        reasons=registry_reasons + ((WINDOW_UNUSABLE,) if window_days is None else ()),
        attribution_window_days=window_days,
        attribution_window_source=WINDOW_SOURCE_CAMPAIGN_RUN if window_days is not None else None,
    )


__all__ = [
    "ATTRIBUTION_POLICY_VERSION",
    "DEFAULT_ATTRIBUTION_WINDOW_DAYS",
    "MAX_ATTRIBUTION_WINDOW_DAYS",
    "MIN_ATTRIBUTION_WINDOW_DAYS",
    "BATCH_UNKNOWN",
    "BOOKING_ACTIVE",
    "BOOKING_CANCELLED",
    "BOOKING_COMPLETED",
    "BOOKING_FOUND",
    "BOOKING_NOT_OBSERVED",
    "BOOKING_STATE_UNKNOWN",
    "IDENTITY_CONFLICT",
    "IDENTITY_NUMERIC_MISSING",
    "IDENTITY_PROVEN",
    "INSUFFICIENT_DATA",
    "LIFECYCLE_HINTS",
    "DISPUTE_CONFLICTING_CREATION",
    "DISPUTE_CREATION_NOT_OBSERVED",
    "DISPUTE_CREATION_UNDATED",
    "DisputedBooking",
    "MAX_SCANNED_EVENTS",
    "MESSAGE_ACCEPTED",
    "MESSAGE_ATTEMPT_UNCONFIRMED",
    "MESSAGE_DELIVERED",
    "MESSAGE_NOT_SENT",
    "MESSAGE_READ",
    "MESSAGE_REFUNDED",
    "REGISTRY_UNAVAILABLE",
    "WINDOW_SOURCE_CAMPAIGN_RUN",
    "WINDOW_UNUSABLE",
    "REJECT_CONFLICTING_CREATION",
    "REJECT_CREATED_AT",
    "REJECT_CUSTOMER_ID",
    "REJECT_FOREIGN_LOCATION",
    "REJECT_INVALID_PAYLOAD",
    "REJECT_LOCATION_MISMATCH",
    "REJECT_TRUNCATED",
    "STATE_ORDER_UNPROVEN",
    "SEND_ATTEMPT_UNCONFIRMED",
    "SEND_CONFIRMED",
    "SEND_NOT_ATTEMPTED",
    "SOURCE_CLIENT_UUID_BINDING",
    "SOURCE_FROZEN_LOCAL_CARD",
    "BookingReport",
    "CaptureScan",
    "ObservedBooking",
    "RecipientIdentity",
    "RecipientRow",
    "SendAnchor",
    "build_report",
    "resolve_attribution_window",
    "has_execution_error",
    "message_state",
    "resolve_identities",
    "resolve_send_anchor",
    "scan_capture",
]
