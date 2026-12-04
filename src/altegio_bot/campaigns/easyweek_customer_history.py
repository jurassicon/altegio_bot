"""Strict read-only EasyWeek customer booking-history proof for PR-15."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Awaitable, Callable, Final, Iterable, Protocol

from altegio_bot.campaigns.easyweek_read_quota import QuotaExhausted, WorkspacePaused
from altegio_bot.easyweek_client import (
    CUSTOMER_BOOKINGS_PER_PAGE,
    EasyWeekAuthError,
    EasyWeekConfigError,
    EasyWeekError,
    EasyWeekNotFoundError,
    EasyWeekProtocolError,
    EasyWeekRetryableError,
    EasyWeekThrottledError,
    count_read_attempts,
)
from altegio_bot.easyweek_locations import EasyWeekLocation
from altegio_bot.easyweek_migration.customer_api import CustomerLookupUndetermined, read_customer_card

MAX_CUSTOMER_HISTORY_PAGES: Final = 50

SOURCE_BOOKING_MALFORMED: Final = "easyweek_campaign_source_booking_malformed"
SOURCE_BOOKING_NOT_COMPLETED: Final = "easyweek_campaign_source_booking_not_completed"
SOURCE_CUSTOMER_UUID_UNPROVEN: Final = "easyweek_campaign_source_customer_uuid_unproven"
# The booking is real, readable and in the right branch, but the customer it
# names now is not the customer whose row is about to be published. A booking
# is mutable: EasyWeek can move it to another card, and the local proof that
# selected this candidate was written when it still pointed at this person.
SOURCE_BOOKING_OWNER_CHANGED: Final = "easyweek_campaign_source_booking_owner_changed"
SOURCE_BOOKING_CHANGED_DURING_CHECK: Final = "easyweek_campaign_source_booking_changed_during_check"
# Nothing proves the two are the same person, and nothing proves they are not.
# Not an accusation and not a clearance: an identity that cannot be decided
# gives no right to read a history or to publish a row.
CANDIDATE_IDENTITY_AMBIGUOUS: Final = "easyweek_campaign_candidate_identity_ambiguous"
# The workspace's answer about who holds a number could not be trusted: an
# envelope that changed its mind about how much there was, a malformed page, a
# page cap. Its own code because it is not a statement about the candidate at
# all — it says the read was unfinished, and an unfinished read is neither an
# absence nor a unique match.
CANDIDATE_IDENTITY_LISTING_INCOMPLETE: Final = "easyweek_campaign_candidate_identity_listing_incomplete"
# The number that would be written on the published row is not the number the
# provider confirms for the identity we proved. Its own code: nobody came twice
# and nothing is ambiguous — the address is simply not the confirmed one, and
# sending to it would be sending to somebody we never verified.
CANDIDATE_CONTACT_NOT_CONFIRMED: Final = "easyweek_campaign_candidate_contact_not_confirmed"
BOOKING_UUID_MISMATCH: Final = "easyweek_campaign_booking_uuid_mismatch"
BOOKING_LOCATION_MISMATCH: Final = "easyweek_campaign_booking_location_mismatch"
BOOKING_CANCELED: Final = "easyweek_campaign_booking_canceled"
BOOKING_SERVICE_COUNT_UNPROVEN: Final = "easyweek_campaign_booking_service_count_unproven"
BOOKING_NOT_FOUND: Final = "easyweek_campaign_booking_not_found"
CUSTOMER_NOT_FOUND: Final = "easyweek_campaign_customer_not_found"
CUSTOMER_UUID_MISMATCH: Final = "easyweek_campaign_customer_uuid_mismatch"
CUSTOMER_RESPONSE_MALFORMED: Final = "easyweek_campaign_customer_response_malformed"
HISTORY_UNREADABLE: Final = "easyweek_campaign_customer_history_unreadable"
HISTORY_PAGINATION_INCOMPLETE: Final = "easyweek_campaign_history_pagination_incomplete"
HISTORY_PAGINATION_INCONSISTENT: Final = "easyweek_campaign_history_pagination_inconsistent"
HISTORY_PAGINATION_UNBOUNDED: Final = "easyweek_campaign_history_pagination_unbounded"
HISTORY_ROW_MALFORMED: Final = "easyweek_campaign_history_row_malformed"
HISTORY_IDENTITY_MISMATCH: Final = "easyweek_campaign_history_identity_mismatch"
HISTORY_DUPLICATE_BOOKING_UUID: Final = "easyweek_campaign_history_duplicate_booking_uuid"
HISTORY_SOURCE_BOOKING_ABSENT: Final = "easyweek_campaign_source_booking_absent_from_history"
HISTORY_SOURCE_BOOKING_STATE_MISMATCH: Final = "easyweek_campaign_source_booking_state_mismatch"
HISTORY_COMPLETED_VISITS_NOT_ONE: Final = "easyweek_campaign_completed_visits_not_one"
HISTORY_SOURCE_VISIT_OUTSIDE_PERIOD: Final = "easyweek_campaign_source_visit_outside_period"
HISTORY_ACTIVE_FUTURE_BOOKING: Final = "easyweek_campaign_active_future_booking"
API_CONFIGURATION_UNAVAILABLE: Final = "easyweek_campaign_api_configuration_unavailable"
API_RETRYABLE_UNCERTAINTY: Final = "easyweek_campaign_api_retryable_uncertainty"
# The workspace's own read allowance is spent and the next permit is further
# away than this read may wait. Its own code rather than the generic retryable
# one, because the two lead an operator to different actions: this one says the
# key is saturated and the answer is a minute away, not that EasyWeek faltered.
API_QUOTA_EXHAUSTED: Final = "easyweek_campaign_api_quota_exhausted"
# EasyWeek answered 429 with a ``Retry-After`` longer than this client waits, so
# the attempt was abandoned rather than repeated before the delay elapsed. Its
# own code for the same reason the one above has one: the key is being throttled
# by the provider, which is a different thing to look at than a failed request.
API_THROTTLED: Final = "easyweek_campaign_api_throttled"

# WHERE the fact that decided a row came from. §47 review item 6: an operator
# acts differently on "our own records show a booking ahead" and "EasyWeek says
# so", and the two used to arrive at the screen as the same sentence.
FACT_SOURCE_EASYWEEK: Final = "easyweek"
FACT_SOURCE_LOCAL: Final = "local"
FACT_SOURCE_UNCHECKED: Final = "unchecked"


class LiveProofDisposition(str, Enum):
    READY = "ready"
    BUSINESS_EXCLUSION = "business_exclusion"
    PERMANENT_REFUSAL = "permanent_refusal"
    RETRYABLE_UNCERTAINTY = "retryable_uncertainty"


class FutureBookingState(str, Enum):
    """Three answers, because a boolean only has two and one of them is a lie.

    ``UNCHECKED`` is the one a single boolean cannot express: the history was
    never read to the end, so nothing is known about what this customer has
    booked ahead. Reported as ``False`` it became "there is an active future
    booking" on every surface downstream — a refusal reason invented out of a
    default value, which is exactly what §47 names as the defect.

    ``ABSENT`` is a positive finding and requires a complete history. ``PRESENT``
    names at least one booking that is not cancelled and starts after the moment
    the check was taken against.
    """

    PRESENT = "present"
    ABSENT = "absent"
    UNCHECKED = "unchecked"


# Does the customer this booking names NOW belong to the candidate whose row is
# about to be published? Returns ``None`` when the two are the same person, and a
# stable reason code when they are not or when it cannot be told.
#
# A callable rather than a rule written here on purpose. The answer needs the
# local database — the card's stored customer UUID, and for an older card the
# workspace-wide numeric correspondence — and this module is strictly HTTP: it
# opens no session and takes no lock. So the caller, which has a session and is
# not holding a transaction across these reads, supplies the judgement, and the
# identity rule stays the one the webhook bridge already proved rather than a
# second implementation of it.
OwnerCheck = Callable[[uuid.UUID], Awaitable[str | None]]

# The second half of the same question, asked once the customer card has been
# read and before a single history page is requested. §44.2's contact route is
# the only evidence an older card — no stored UUID, no workspace binding — can
# still offer, and that evidence is the number the live card reports held against
# the number this workspace captured at the source booking. It therefore cannot
# be answered before the card exists, and it must be answered before the history
# does: reading one card of the customer a booking names is unavoidable, reading
# a stranger's entire booking list is not.
#
# Takes the proven customer UUID and the card's contact exactly as the provider
# sent it, unnormalised; the judgement normalises both sides through one
# contract. ``None`` means the link is proven.
ContactCheck = Callable[[uuid.UUID, str | None], Awaitable["ContactVerdict | None"]]


@dataclass(frozen=True)
class ContactVerdict:
    """Why §44.2's contact route did not confirm this identity.

    Carries the DISPOSITION as well as the reason, because the three ways this
    route fails are three different things to do next: an ambiguous identity and
    an unconfirmed address are decided and permanent, an unfinished listing or a
    provider that faltered is worth asking again. Collapsing them into one
    permanent refusal told an operator that a customer could not be identified
    when in fact the workspace had not answered.
    """

    reason: str
    disposition: LiveProofDisposition = LiveProofDisposition.PERMANENT_REFUSAL
    fact_source: str | None = FACT_SOURCE_EASYWEEK
    http_status: int | None = None

    @classmethod
    def from_read_error(cls, exc: Exception, *, stage: str) -> ContactVerdict:
        reason, disposition = classify_read_failure(exc, stage=stage)
        return cls(reason, disposition, read_error_fact_source(exc), read_error_http_status(exc))


class CustomerHistoryReader(Protocol):
    async def list_customers(self, *, params: dict[str, Any]) -> dict[str, Any]: ...

    async def get_booking(self, booking_uuid: str) -> dict[str, Any]: ...

    async def get_customer(self, customer_uuid: str) -> dict[str, Any]:
        """Return the customer object after the HTTP client unwraps the response."""
        ...

    async def list_customer_bookings(
        self, customer_uuid: str, page: int, per_page: int = CUSTOMER_BOOKINGS_PER_PAGE
    ) -> dict[str, Any]: ...


@dataclass(frozen=True)
class CustomerLiveProof:
    source_booking_current: bool = False
    customer_identity_current: bool = False
    history_complete: bool = False
    completed_visit_count: int | None = None
    first_visit_current: bool = False
    # Tri-state, and the stored field: ``no_active_future_booking`` below is
    # derived from it. Once a complete history is in hand this is a FINDING —
    # computed before any business rule refuses, so a refusal about the number
    # of completed visits no longer carries a default that reads as "there is a
    # future booking".
    future_booking: FutureBookingState = FutureBookingState.UNCHECKED
    live_guard_ready: bool = False
    retryable_uncertainty: bool = False
    reason: str | None = None
    disposition: LiveProofDisposition = LiveProofDisposition.PERMANENT_REFUSAL
    pages_read: int = 0
    # The same PII-free findings §47.1 publishes on a preview row — the counters
    # per period segment, the source visit's place in it, the future-booking
    # state and the moment of the read — carried through the verdict so the
    # "check the composition" screen can say WHY a row did not pass instead of
    # printing a code. ``None`` only where no classification was produced.
    history_facts: dict[str, Any] | None = None

    @property
    def no_active_future_booking(self) -> bool:
        """Proven absence only. ``UNCHECKED`` is not absence and not presence."""
        return self.future_booking is FutureBookingState.ABSENT


@dataclass(frozen=True)
class _Booking:
    booking_uuid: uuid.UUID
    customer_uuid: uuid.UUID
    is_canceled: bool
    is_completed: bool
    start_time: datetime


def _canonical_uuid(value: object) -> uuid.UUID | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError, TypeError):
        return None
    return parsed if value == str(parsed) else None


def _aware_datetime(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None and parsed.utcoffset() is not None else None


def _refusal(
    reason: str,
    *,
    disposition: LiveProofDisposition = LiveProofDisposition.PERMANENT_REFUSAL,
    source_booking_current: bool = False,
    customer_identity_current: bool = False,
    history_complete: bool = False,
    completed_visit_count: int | None = None,
    first_visit_current: bool = False,
    future_booking: FutureBookingState = FutureBookingState.UNCHECKED,
    pages_read: int = 0,
) -> CustomerLiveProof:
    return CustomerLiveProof(
        source_booking_current=source_booking_current,
        customer_identity_current=customer_identity_current,
        history_complete=history_complete,
        completed_visit_count=completed_visit_count,
        first_visit_current=first_visit_current,
        future_booking=future_booking,
        retryable_uncertainty=disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY,
        reason=reason,
        disposition=disposition,
        pages_read=pages_read,
    )


def _api_refusal(exc: Exception, *, stage: str, pages_read: int = 0) -> CustomerLiveProof:
    if isinstance(exc, WorkspacePaused):
        # Checked before the exhausted-window case it subclasses: the key being
        # told to wait and this process having spent its own allowance send an
        # operator to two different places.
        return _refusal(
            API_THROTTLED,
            disposition=LiveProofDisposition.RETRYABLE_UNCERTAINTY,
            source_booking_current=stage in ("customer", "history"),
            customer_identity_current=stage == "history",
            pages_read=pages_read,
        )
    if isinstance(exc, QuotaExhausted):
        # Recognised here, for every stage at once: running out of permits is a
        # temporary inability to read, and must not be reported as a malformed
        # response — which is what the generic fall-through below would have
        # called it — nor as a fact about the customer.
        return _refusal(
            API_QUOTA_EXHAUSTED,
            disposition=LiveProofDisposition.RETRYABLE_UNCERTAINTY,
            source_booking_current=stage in ("customer", "history"),
            customer_identity_current=stage == "history",
            pages_read=pages_read,
        )
    if isinstance(exc, EasyWeekThrottledError):
        # Checked before the general retryable case it subclasses: "the workspace
        # told us to wait a minute" and "the request failed" lead an operator to
        # different places, and the first one has a known answer.
        return _refusal(
            API_THROTTLED,
            disposition=LiveProofDisposition.RETRYABLE_UNCERTAINTY,
            source_booking_current=stage in ("customer", "history"),
            customer_identity_current=stage == "history",
            pages_read=pages_read,
        )
    if isinstance(exc, EasyWeekRetryableError):
        return _refusal(
            API_RETRYABLE_UNCERTAINTY,
            disposition=LiveProofDisposition.RETRYABLE_UNCERTAINTY,
            pages_read=pages_read,
        )
    if isinstance(exc, (EasyWeekConfigError, EasyWeekAuthError)):
        return _refusal(API_CONFIGURATION_UNAVAILABLE, pages_read=pages_read)
    if stage == "lookup":
        # A refused or malformed listing cannot establish which card owns the
        # number, even when the card itself answered the preceding GET.
        return _refusal(
            CANDIDATE_IDENTITY_LISTING_INCOMPLETE,
            disposition=LiveProofDisposition.RETRYABLE_UNCERTAINTY,
            pages_read=pages_read,
        )
    if stage == "customer" and isinstance(exc, EasyWeekNotFoundError):
        return _refusal(CUSTOMER_NOT_FOUND, source_booking_current=True, pages_read=pages_read)
    if stage == "customer":
        return _refusal(CUSTOMER_RESPONSE_MALFORMED, source_booking_current=True, pages_read=pages_read)
    if stage == "history":
        return _refusal(
            HISTORY_UNREADABLE,
            source_booking_current=True,
            customer_identity_current=True,
            pages_read=pages_read,
        )
    if isinstance(exc, EasyWeekNotFoundError):
        return _refusal(BOOKING_NOT_FOUND, pages_read=pages_read)
    return _refusal(SOURCE_BOOKING_MALFORMED, pages_read=pages_read)


def classify_read_failure(exc: Exception, *, stage: str) -> tuple[str, LiveProofDisposition]:
    """One read's failure as a stable code plus whether retrying could help.

    The same classification the PR-15 proof uses, exposed for callers that need
    the DISPOSITION rather than the whole verdict. A 429, a 5xx, a timeout and
    an exhausted retry chain are a temporary inability to check; a 404, an auth
    refusal and a malformed body are not, and telling an operator "try again"
    for one of those would be advice that can never work.
    """
    result = _api_refusal(exc, stage=stage)
    return result.reason or SOURCE_BOOKING_MALFORMED, result.disposition


def _source_booking(
    payload: object,
    *,
    expected_booking_uuid: uuid.UUID,
    location: EasyWeekLocation,
) -> tuple[_Booking | None, str | None, LiveProofDisposition]:
    if not isinstance(payload, dict):
        return None, SOURCE_BOOKING_MALFORMED, LiveProofDisposition.PERMANENT_REFUSAL
    booking_uuid = _canonical_uuid(payload.get("uuid"))
    if booking_uuid is None:
        return None, SOURCE_BOOKING_MALFORMED, LiveProofDisposition.PERMANENT_REFUSAL
    if booking_uuid != expected_booking_uuid:
        return None, BOOKING_UUID_MISMATCH, LiveProofDisposition.PERMANENT_REFUSAL
    if payload.get("location_uuid") != location.location_uuid:
        return None, BOOKING_LOCATION_MISMATCH, LiveProofDisposition.PERMANENT_REFUSAL
    canceled = payload.get("is_canceled")
    completed = payload.get("is_completed")
    if type(canceled) is not bool or type(completed) is not bool:
        return None, SOURCE_BOOKING_MALFORMED, LiveProofDisposition.PERMANENT_REFUSAL
    if canceled:
        return None, BOOKING_CANCELED, LiveProofDisposition.BUSINESS_EXCLUSION
    if not completed:
        return None, SOURCE_BOOKING_NOT_COMPLETED, LiveProofDisposition.BUSINESS_EXCLUSION
    services = payload.get("ordered_services")
    if not isinstance(services, list) or len(services) != 1:
        return None, BOOKING_SERVICE_COUNT_UNPROVEN, LiveProofDisposition.PERMANENT_REFUSAL
    customer = payload.get("customer")
    customer_uuid = _canonical_uuid(customer.get("uuid")) if isinstance(customer, dict) else None
    if customer_uuid is None:
        return None, SOURCE_CUSTOMER_UUID_UNPROVEN, LiveProofDisposition.PERMANENT_REFUSAL
    start_time = _aware_datetime(payload.get("start_time"))
    if start_time is None:
        return None, SOURCE_BOOKING_MALFORMED, LiveProofDisposition.PERMANENT_REFUSAL
    return _Booking(booking_uuid, customer_uuid, canceled, completed, start_time), None, LiveProofDisposition.READY


@dataclass(frozen=True)
class BookingBinding:
    """Only the identity a booking response carries. Canonical text or nothing.

    Deliberately NOT a verdict. :func:`_source_booking` answers PR-15's question
    and refuses a booking that is not a completed single-service visit, which is
    eligibility policy. A caller that has to decide whether an OLD delivery and a
    CURRENT booking are about the same customer needs the identity and must not
    inherit that policy, so the projection is shared and the judgement is not.
    """

    booking_uuid: uuid.UUID | None
    customer_uuid: uuid.UUID | None
    location_uuid: str | None


def read_booking_binding(payload: object) -> BookingBinding:
    """Project one booking response's booking/customer/location identity."""
    if not isinstance(payload, dict):
        return BookingBinding(None, None, None)
    customer = payload.get("customer")
    location_uuid = payload.get("location_uuid")
    return BookingBinding(
        booking_uuid=_canonical_uuid(payload.get("uuid")),
        customer_uuid=_canonical_uuid(customer.get("uuid")) if isinstance(customer, dict) else None,
        location_uuid=location_uuid if isinstance(location_uuid, str) else None,
    )


def _customer_uuid(payload: object) -> uuid.UUID | None:
    return _canonical_uuid(payload.get("uuid")) if isinstance(payload, dict) else None


def _customer_contact(payload: object) -> str | None:
    """Read the card's own phone. The identity check normalises it."""
    if not isinstance(payload, dict):
        return None
    raw = payload.get("phone")
    return raw if isinstance(raw, str) else None


def _history_row(payload: object, *, customer_uuid: uuid.UUID) -> tuple[_Booking | None, str | None]:
    if not isinstance(payload, dict):
        return None, HISTORY_ROW_MALFORMED
    booking_uuid = _canonical_uuid(payload.get("uuid"))
    customer = payload.get("customer")
    observed_customer_uuid = _canonical_uuid(customer.get("uuid")) if isinstance(customer, dict) else None
    canceled = payload.get("is_canceled")
    completed = payload.get("is_completed")
    start_time = _aware_datetime(payload.get("start_time"))
    if booking_uuid is None or observed_customer_uuid is None:
        return None, HISTORY_ROW_MALFORMED
    if observed_customer_uuid != customer_uuid:
        return None, HISTORY_IDENTITY_MISMATCH
    if type(canceled) is not bool or type(completed) is not bool or start_time is None:
        return None, HISTORY_ROW_MALFORMED
    return _Booking(booking_uuid, observed_customer_uuid, canceled, completed, start_time), None


def _meta_value(meta: dict[str, Any], key: str) -> int | None:
    value = meta.get(key)
    return value if type(value) is int else None


@dataclass(frozen=True)
class _HistoryPages:
    rows: dict[uuid.UUID, _Booking] | None
    reason: str | None
    disposition: LiveProofDisposition
    pages_read: int
    fact_source: str | None = FACT_SOURCE_EASYWEEK
    http_status: int | None = None


async def _collect_customer_history(
    reader: CustomerHistoryReader,
    *,
    customer_uuid: uuid.UUID,
    paced: Callable[[], Awaitable[None]],
    guard: Callable[[], Awaitable[str | None]] | None = None,
) -> _HistoryPages:
    """Every booking of one customer card, or why the set could not be trusted.

    Lifted out of :func:`prove_customer_booking_history` unchanged, so a second
    caller with a different POLICY can reuse the same READ. The strictness is
    the valuable part and must not be reimplemented anywhere else: the page
    index, the page size, ``last_page`` against ``total``, every page's row
    count, a page cap, a total that stays the same across pages, per-row
    identity, duplicate booking uuids, and finally the collected count against
    the declared total. Any one of them failing makes the whole set unusable,
    which is why this returns ``None`` instead of a short list.

    ``None`` is NEVER "this customer has no bookings". An empty history is an
    empty dict, behind a complete and structurally valid zero-row response.

    ``guard`` is an optional question asked before EVERY page request, after the
    pace delay: "is what we are about to read still about the right person?" A
    caller that holds local evidence a concurrent writer can invalidate — the
    zero-counter diagnostic does — passes one, and its refusal code is returned
    instead of a page being requested. The order matters: the delay is where a
    writer gets its time, so asking before sleeping would prove something about
    a moment that has passed. Callers that pass none behave exactly as before:
    no extra call, no database read, and no early stop.
    """
    rows: dict[uuid.UUID, _Booking] = {}
    expected_total: int | None = None
    expected_last: int | None = None
    pages_read = 0
    page = 1

    def invalid_response(reason: str) -> _HistoryPages:
        return _HistoryPages(None, reason, LiveProofDisposition.PERMANENT_REFUSAL, pages_read)

    while True:
        await paced()
        if guard is not None:
            refused = await guard()
            if refused is not None:
                # Asked AFTER the pace delay and immediately before the request,
                # because the delay is exactly where a concurrent writer gets
                # time to act: asking first and sleeping afterwards left a
                # window in which the answer became stale before it was asked
                # for. The page is then not fetched at all — an answer already
                # known to be about somebody else is not worth somebody's rate
                # budget, let alone an operator's screen.
                return _HistoryPages(
                    None, refused, LiveProofDisposition.PERMANENT_REFUSAL, pages_read, FACT_SOURCE_LOCAL
                )
        try:
            payload = await reader.list_customer_bookings(
                str(customer_uuid), page=page, per_page=CUSTOMER_BOOKINGS_PER_PAGE
            )
        except GuardFailed:
            # The caller's guard ran inside this read — the client asks it
            # between a retry delay and the repeat request — and could not
            # answer. That is not EasyWeek failing to answer, so it is not
            # classified here as though it were.
            raise
        except Exception as exc:  # noqa: BLE001 - only typed classes are inspected
            result = _api_refusal(exc, stage="history", pages_read=pages_read)
            return _HistoryPages(
                None,
                result.reason,
                result.disposition,
                pages_read,
                read_error_fact_source(exc),
                read_error_http_status(exc),
            )
        pages_read += 1
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("data"), list)
            or not isinstance(payload.get("meta"), dict)
        ):
            return invalid_response(HISTORY_PAGINATION_INCOMPLETE)
        data = payload["data"]
        meta = payload["meta"]
        current = _meta_value(meta, "current_page")
        last = _meta_value(meta, "last_page")
        per_page = _meta_value(meta, "per_page")
        total = _meta_value(meta, "total")
        if (
            current != page
            or last is None
            or last < 1
            or per_page != CUSTOMER_BOOKINGS_PER_PAGE
            or total is None
            or total < 0
            or last != max(1, (total + CUSTOMER_BOOKINGS_PER_PAGE - 1) // CUSTOMER_BOOKINGS_PER_PAGE)
        ):
            return invalid_response(HISTORY_PAGINATION_INCONSISTENT)
        if last > MAX_CUSTOMER_HISTORY_PAGES:
            return invalid_response(HISTORY_PAGINATION_UNBOUNDED)
        if expected_total is None:
            expected_total, expected_last = total, last
        elif total != expected_total or last != expected_last:
            return invalid_response(HISTORY_PAGINATION_INCONSISTENT)
        expected_count = 0 if total == 0 else min(CUSTOMER_BOOKINGS_PER_PAGE, total - (page - 1) * per_page)
        if expected_count < 0 or len(data) != expected_count:
            return invalid_response(HISTORY_PAGINATION_INCOMPLETE)
        for raw_row in data:
            row, row_reason = _history_row(raw_row, customer_uuid=customer_uuid)
            if row is None:
                return invalid_response(row_reason or HISTORY_ROW_MALFORMED)
            if row.booking_uuid in rows:
                return invalid_response(HISTORY_DUPLICATE_BOOKING_UUID)
            rows[row.booking_uuid] = row
        if page == last:
            break
        page += 1

    if expected_total is None or len(rows) != expected_total:
        return invalid_response(HISTORY_PAGINATION_INCOMPLETE)
    return _HistoryPages(rows, None, LiveProofDisposition.READY, pages_read)


class GuardFailed(Exception):
    """A caller's guard could not answer, and its failure is the caller's to report.

    Not an API failure, and deliberately not classified as one. Every other
    exception out of a read here is EasyWeek's answer — a timeout, a 4xx, a body
    that does not keep its contract — and is turned into a stable reason that
    says so. A guard, however, may read a database, and a database that is
    unavailable has nothing to do with EasyWeek: reporting it as "incomplete
    history" or "the card could not be read" sends an operator to look at the
    wrong system entirely.

    So the read sites re-raise this unchanged and let the caller unwrap
    :attr:`cause`, which is the failure that actually happened.
    """

    def __init__(self, cause: BaseException) -> None:
        super().__init__("history read guard failed")
        self.cause = cause


@dataclass(frozen=True)
class CustomerBookingSet:
    """One customer's complete booking set, for a caller with its own policy.

    ``complete`` is the only licence to draw a negative conclusion from
    ``bookings``. While it is ``False`` the caller knows nothing about this
    customer's bookings — not "none", not "some" — and ``reason`` says which
    part of the read could not be trusted.
    """

    complete: bool
    identity_current: bool
    bookings: tuple[_Booking, ...] = ()
    reason: str | None = None
    disposition: LiveProofDisposition = LiveProofDisposition.PERMANENT_REFUSAL
    pages_read: int = 0

    @property
    def retryable_uncertainty(self) -> bool:
        return self.disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY


async def read_customer_bookings(
    reader: CustomerHistoryReader,
    *,
    customer_uuid: uuid.UUID,
    pause: Callable[[float], Awaitable[None]] | None = None,
    pause_sec: float = 0.0,
    expected_phone: str | None = None,
    guard: Callable[[], Awaitable[str | None]] | None = None,
) -> CustomerBookingSet:
    """Prove one customer card's identity, then read every booking it has.

    Why this exists beside :func:`prove_customer_booking_history`
    ------------------------------------------------------------
    That function answers PR-15's question — "is this person still a first-time
    visitor, with exactly one completed visit and nothing booked ahead?" — and
    its ``completed_visits_not_one`` refusal is part of that answer rather than
    a fault in the data. A §46.2 follow-up audience asks something different
    about people who already earned and were sent a voucher: they may well have
    come back since, and a second completed visit must not read as a failed
    proof. Reusing the PR-15 verdict would have excluded exactly the recipients
    a follow-up is about, for a reason belonging to another campaign's
    eligibility rule.

    So the READ is shared and the POLICY is not. This returns the facts; the
    caller decides what they mean.

    Keyed on the customer uuid alone, with no ``location`` argument, and
    deliberately: EasyWeek's customer booking list is workspace-wide, so a
    booking at any configured branch of the same workspace is visible here.
    That is what §46.5 asks of the booking question, which spans branches even
    though the send audience does not.

    Strictly read-only — ``get_customer`` and ``list_customer_bookings``, no
    mutation, no database access and no lock. The caller must not hold a row
    lock or an advisory lock across this call.

    ``guard`` is optional and, when given, is asked before every page request —
    including the first, which is the moment after this function's own card
    proof. That gap matters to a caller whose local evidence a concurrent
    writer can invalidate: the card read is a network call like any other, and
    a conflict written during it must not be followed by a page request. The
    guard's own refusal code comes back as ``reason``; it may read a database,
    and it must not hold a lock either. Without it nothing changes for the
    callers that have no such evidence to lose.
    """

    async def paced() -> None:
        if pause is not None:
            await pause(pause_sec)

    try:
        customer_payload = await reader.get_customer(str(customer_uuid))
    except GuardFailed:
        # The card read retries too, so the guard runs inside this call as well.
        # Its own failure is the caller's to report, not a card that could not
        # be read.
        raise
    except Exception as exc:  # noqa: BLE001 - only typed classes are inspected
        result = _api_refusal(exc, stage="customer")
        return CustomerBookingSet(
            complete=False,
            identity_current=False,
            reason=result.reason,
            disposition=result.disposition,
        )
    observed = _customer_uuid(customer_payload)
    if observed is None:
        return CustomerBookingSet(complete=False, identity_current=False, reason=CUSTOMER_RESPONSE_MALFORMED)
    if observed != customer_uuid:
        # The card this uuid resolves to belongs to somebody else. Never
        # silently followed: §46.1 forbids substituting the addressee.
        return CustomerBookingSet(complete=False, identity_current=False, reason=CUSTOMER_UUID_MISMATCH)

    if expected_phone is not None:
        # Use the very card read above to prove the frozen WhatsApp destination.
        try:
            card = read_customer_card(customer_payload)
        except CustomerLookupUndetermined:
            return CustomerBookingSet(complete=False, identity_current=False, reason=CUSTOMER_RESPONSE_MALFORMED)
        if card.phone != expected_phone:
            return CustomerBookingSet(complete=False, identity_current=False, reason=CANDIDATE_CONTACT_NOT_CONFIRMED)

    pages = await _collect_customer_history(reader, customer_uuid=customer_uuid, paced=paced, guard=guard)
    if pages.rows is None:
        return CustomerBookingSet(
            complete=False,
            identity_current=True,
            reason=pages.reason,
            disposition=pages.disposition,
            pages_read=pages.pages_read,
        )
    return CustomerBookingSet(
        complete=True,
        identity_current=True,
        bookings=tuple(pages.rows.values()),
        disposition=LiveProofDisposition.READY,
        pages_read=pages.pages_read,
    )


def _as_utc(value: datetime) -> datetime:
    return value.astimezone(timezone.utc) if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def _future_booking_state(rows: Iterable[_Booking], *, cutoff: datetime) -> FutureBookingState:
    """Is anything booked ahead of *cutoff*? Only ever called on a COMPLETE history.

    A cancelled booking is not booked ahead, and a start time that has merely
    passed is not a visit — §47.1 says both in as many words. Nothing else is
    consulted: a status name, a "completed" flag on a future row or the absence
    of one prove nothing about whether a slot is still held.
    """
    moment = _as_utc(cutoff)
    for row in rows:
        if not row.is_canceled and _as_utc(row.start_time) > moment:
            return FutureBookingState.PRESENT
    return FutureBookingState.ABSENT


async def prove_customer_booking_history(
    reader: CustomerHistoryReader,
    *,
    expected_booking_uuid: uuid.UUID,
    location: EasyWeekLocation,
    period_start: datetime,
    period_end: datetime,
    now: datetime,
    owner_check: OwnerCheck | None = None,
    contact_check: ContactCheck | None = None,
    pause: Callable[[float], Awaitable[None]] | None = None,
    pause_sec: float = 0.0,
) -> CustomerLiveProof:
    """Re-prove one automatic recipient's composition live, as a send verdict.

    ONE rule, not two. This used to carry its own copy of the history
    arithmetic: it counted completed visits over the whole history, never asked
    whether the single visit was the SOURCE visit, and never asked whether that
    visit fell inside the campaign's calendar period. A preview could therefore
    refuse a row that this function would then pass, and the operator had no way
    to tell which of the two answers was the real one.

    So the rule now lives in exactly one place —
    :func:`prove_first_visit_composition` — and this is its projection onto the
    verdict shape §33/§44.4 consume. The counting, the cutoff, the period
    boundaries, the identity chain and the order the refusals are reported in
    are therefore identical at creation and at re-check by construction, and a
    change to either can no longer change only one of them.

    ``now`` is this re-check's own moment: §44.4 asks what is true NOW, not what
    was true when the preview was created, so it is both the cutoff the rule is
    applied against and the moment the read is recorded at.
    """
    with count_read_attempts() as attempts:
        facts = await prove_first_visit_composition(
            reader,
            expected_booking_uuid=expected_booking_uuid,
            location=location,
            period_start=period_start,
            period_end=period_end,
            cutoff=now,
            checked_at=now,
            owner_check=owner_check,
            contact_check=contact_check,
            pause=pause,
            pause_sec=pause_sec,
        )
    # Injected readers may not use the native transport. Their call count by
    # itself cannot distinguish a real attempt from a pre-wire refusal.
    if attempts():
        facts = replace(facts, requests_started=attempts())
    return CustomerLiveProof(
        source_booking_current=facts.source_booking_current,
        customer_identity_current=facts.customer_identity_current,
        history_complete=facts.history_complete,
        completed_visit_count=facts.completed_visits_total,
        # The positive finding, stated only when the complete history actually
        # supports it: exactly one completed visit as of the cutoff, and it is
        # the source visit inside the campaign's period.
        first_visit_current=(
            facts.history_complete and facts.completed_visits_total == 1 and facts.source_visit_in_period is True
        ),
        future_booking=facts.future_booking,
        live_guard_ready=facts.ready,
        retryable_uncertainty=facts.retryable_uncertainty,
        reason=facts.reason,
        disposition=facts.disposition,
        pages_read=facts.pages_read,
        history_facts=facts.as_safe_dict(),
    )


# ---------------------------------------------------------------------------
# §47.1 — the facts a new preview's automatic audience is decided on
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FirstVisitHistoryFacts:
    """One candidate's live history, as findings rather than a verdict alone.

    Why this exists beside :func:`prove_customer_booking_history`
    ------------------------------------------------------------
    That function answers "may this recipient still be sent the voucher?" and
    stops at the first business rule that says no. §47.1 asks something an
    operator has to be able to read off the screen: how many completed visits
    fell inside the campaign's period, how many happened after it and before the
    cutoff, and whether anything is booked ahead — and it asks for all of that
    *even when the answer is no*. A verdict with one reason code cannot
    distinguish "two visits in October" from "one in October and a return in
    November", and those are two different conversations with the customer.

    So the READ is shared — the same strict booking projection, the same card
    proof, the same page-by-page pagination contract — and this adds the
    classification. Nothing here relaxes a check; a refusal is still a refusal.

    What a ``None`` count means
    ---------------------------
    "Not known", never zero. Every count stays ``None`` unless
    ``history_complete`` is true, because a partial read cannot support a
    negative conclusion: the whole point of §47 is that an unverified row must
    not be shown as a verified one.

    Period boundaries
    -----------------
    The half-open ``[period_start, period_end)`` the run was created with, used
    as absolute instants — the same two values the local pre-selection matched
    ``Record.starts_at`` against, so the two phases cannot disagree about what
    "this month" means. Nothing is re-derived from a wall clock or a branch
    offset here, which is also what makes a daylight-saving change harmless: an
    instant is on one side of an instant.
    """

    disposition: LiveProofDisposition
    reason: str | None
    source_booking_current: bool = False
    customer_identity_current: bool = False
    history_complete: bool = False
    completed_visits_total: int | None = None
    completed_visits_before_period: int | None = None
    completed_visits_in_period: int | None = None
    completed_visits_after_period: int | None = None
    # Was the source booking itself a completed, non-cancelled visit inside the
    # period? ``None`` while the history is not complete.
    source_visit_in_period: bool | None = None
    future_booking: FutureBookingState = FutureBookingState.UNCHECKED
    pages_read: int = 0
    # When the live read was taken. Deliberately separate from the preview's
    # cutoff: §47.1 requires both, because one is the moment the rule is applied
    # at and the other is the moment the data was observed.
    checked_at: datetime | None = None
    # How many requests for this row were actually handed to the transport, the
    # client's own repeats included. The one honest answer to "was this row
    # checked?", and the reason it is counted rather than inferred from the
    # reason code: a row refused because the client could not be constructed, or
    # because its branch left the registry, has a perfectly definite reason and
    # nobody ever asked EasyWeek anything about it, while a row that timed out on
    # its third page was very much asked.
    #
    # ``None`` is "nobody counted", which is NOT zero. Only a caller that
    # actually watches the transport reports a number here.
    requests_started: int | None = None
    # Source of the deciding evidence, independent of earlier successful GETs.
    fact_source: str | None = FACT_SOURCE_EASYWEEK
    # Did the provider answer the deciding stage (rather than a prior GET)?
    response_received: bool = True
    http_status: int | None = None

    @property
    def ready(self) -> bool:
        return self.disposition is LiveProofDisposition.READY

    @property
    def retryable_uncertainty(self) -> bool:
        return self.disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY

    @property
    def proven_business_exclusion(self) -> bool:
        """A decided NO about this person, as opposed to a failure to decide."""
        return self.disposition is LiveProofDisposition.BUSINESS_EXCLUSION

    def as_safe_dict(self) -> dict[str, Any]:
        """PII-free facts for storage and for the operator's screen.

        No UUID, no phone, no name, no booking id and no response body — ids and
        counters only, exactly as every other durable diagnostic in this phase.
        """
        return {
            "disposition": self.disposition.value,
            "reason": self.reason,
            "source_booking_current": self.source_booking_current,
            "customer_identity_current": self.customer_identity_current,
            "history_complete": self.history_complete,
            "completed_visits_total": self.completed_visits_total,
            "completed_visits_before_period": self.completed_visits_before_period,
            "completed_visits_in_period": self.completed_visits_in_period,
            "completed_visits_after_period": self.completed_visits_after_period,
            "source_visit_in_period": self.source_visit_in_period,
            "future_booking": self.future_booking.value,
            "pages_read": self.pages_read,
            "requests_started": self.requests_started,
            "fact_source": self.fact_source,
            "response_received": self.response_received,
            "http_status": self.http_status,
            "checked_at": self.checked_at.isoformat() if self.checked_at is not None else None,
        }


def local_refusal_facts(
    reason: str,
    *,
    disposition: LiveProofDisposition,
    checked_at: datetime,
) -> FirstVisitHistoryFacts:
    """A refusal the LOCAL chain reached, as facts, with nothing read.

    §47 review item 6. A row the local evidence excludes — a booking this
    workspace already knows about, a durable proof that no longer reconciles —
    never reaches the live read at all, and used to arrive at the operator's
    screen carrying no facts whatsoever. The screen then said there were no
    historical check data, which is true and useless: the row HAS a reason, it is
    a definite one, and it came from here rather than from EasyWeek.
    """
    return FirstVisitHistoryFacts(
        disposition=disposition,
        reason=reason,
        history_complete=False,
        future_booking=FutureBookingState.UNCHECKED,
        requests_started=0,
        fact_source=FACT_SOURCE_LOCAL,
        response_received=False,
        checked_at=checked_at,
    )


def read_error_http_status(exc: BaseException) -> int | None:
    """Status of an actual HTTP response, including a refused retry wait."""
    return exc.status_code if isinstance(exc, (EasyWeekError, WorkspacePaused)) else None


def read_error_fact_source(exc: BaseException) -> str | None:
    """Where this failure was decided, regardless of earlier successful reads."""
    if isinstance(exc, EasyWeekProtocolError) or read_error_http_status(exc) is not None:
        return FACT_SOURCE_EASYWEEK
    if isinstance(exc, (EasyWeekConfigError, QuotaExhausted)):
        return FACT_SOURCE_UNCHECKED
    return None


def _facts_from_read_error(exc: Exception, *, stage: str, checked_at: datetime) -> FirstVisitHistoryFacts:
    proof = _api_refusal(exc, stage=stage)
    source = read_error_fact_source(exc)
    return FirstVisitHistoryFacts(
        disposition=proof.disposition,
        reason=proof.reason,
        source_booking_current=stage == "customer" or proof.source_booking_current,
        customer_identity_current=proof.customer_identity_current,
        history_complete=False,
        future_booking=FutureBookingState.UNCHECKED,
        pages_read=proof.pages_read,
        # The first call's transport attempts cover the whole check so far.
        # On a later call its own count would omit the earlier booking read.
        requests_started=exc.attempts if stage == "source" and isinstance(exc, EasyWeekError) else None,
        fact_source=source,
        response_received=source == FACT_SOURCE_EASYWEEK,
        http_status=read_error_http_status(exc),
        checked_at=checked_at,
    )


async def prove_first_visit_composition(
    reader: CustomerHistoryReader,
    *,
    expected_booking_uuid: uuid.UUID,
    location: EasyWeekLocation,
    period_start: datetime,
    period_end: datetime,
    cutoff: datetime,
    checked_at: datetime,
    owner_check: OwnerCheck | None = None,
    contact_check: ContactCheck | None = None,
    pause: Callable[[float], Awaitable[None]] | None = None,
    pause_sec: float = 0.0,
) -> FirstVisitHistoryFacts:
    """Read one candidate's live history and classify it against §47.1.

    Strictly read-only: ``get_booking``, ``get_customer`` and the paginated
    ``list_customer_bookings``. No database access, no lock, no mutation — the
    caller must not hold either across this call.

    The identity chain is the one §47.1 names and nothing weaker: the source
    booking is bound by its exact UUID and the registry's ``location_uuid``, the
    customer comes from that booking's own ``customer.uuid`` and is re-read
    directly, and the history is the workspace-wide list of that one card. A
    name, a phone number or a numeric collision never joins two people here.
    """
    try:
        direct_payload = await reader.get_booking(str(expected_booking_uuid))
    except Exception as exc:  # noqa: BLE001 - only typed classes are inspected
        return _facts_from_read_error(exc, stage="source", checked_at=checked_at)
    source, reason, disposition = _source_booking(
        direct_payload,
        expected_booking_uuid=expected_booking_uuid,
        location=location,
    )
    if source is None:
        return FirstVisitHistoryFacts(
            disposition=disposition,
            reason=reason or SOURCE_BOOKING_MALFORMED,
            checked_at=checked_at,
        )

    if owner_check is not None:
        # Stage one of two, and BEFORE the card and the history are read. The
        # booking has just named its current owner; if the local database already
        # knows that is somebody else, then reading their card and their whole
        # booking list would be reading one person's history to decide another
        # person's row — the wrong answer and a request nobody is entitled to
        # make. A caller whose bindings settle nothing answers ``None`` here and
        # finishes the question in ``contact_check`` below, once the card exists.
        owner_reason = await owner_check(source.customer_uuid)
        if owner_reason is not None:
            return FirstVisitHistoryFacts(
                disposition=LiveProofDisposition.PERMANENT_REFUSAL,
                reason=owner_reason,
                fact_source=FACT_SOURCE_LOCAL,
                response_received=False,
                source_booking_current=True,
                checked_at=checked_at,
            )

    async def paced() -> None:
        if pause is not None:
            await pause(pause_sec)

    await paced()
    try:
        customer_payload = await reader.get_customer(str(source.customer_uuid))
    except Exception as exc:  # noqa: BLE001
        return _facts_from_read_error(exc, stage="customer", checked_at=checked_at)
    observed_customer_uuid = _customer_uuid(customer_payload)
    if observed_customer_uuid is None:
        return FirstVisitHistoryFacts(
            disposition=LiveProofDisposition.PERMANENT_REFUSAL,
            reason=CUSTOMER_RESPONSE_MALFORMED,
            source_booking_current=True,
            checked_at=checked_at,
        )
    if observed_customer_uuid != source.customer_uuid:
        # The card this booking names resolves to somebody else. Never followed:
        # an ambiguous identity gives no right to include the row.
        return FirstVisitHistoryFacts(
            disposition=LiveProofDisposition.PERMANENT_REFUSAL,
            reason=CUSTOMER_UUID_MISMATCH,
            source_booking_current=True,
            checked_at=checked_at,
        )

    if contact_check is not None:
        # The card is read and proven; the history is not read yet. This is the
        # only moment §44.2's contact route can be applied — it needs the card's
        # number — and the last moment at which applying it still saves a
        # stranger's booking list from being walked.
        try:
            contact_verdict = await contact_check(source.customer_uuid, _customer_contact(customer_payload))
        except (EasyWeekError, QuotaExhausted, WorkspacePaused) as exc:
            contact_verdict = ContactVerdict.from_read_error(exc, stage="lookup")
        if contact_verdict is not None:
            return FirstVisitHistoryFacts(
                disposition=contact_verdict.disposition,
                reason=contact_verdict.reason,
                fact_source=contact_verdict.fact_source,
                response_received=contact_verdict.fact_source == FACT_SOURCE_EASYWEEK,
                http_status=contact_verdict.http_status,
                source_booking_current=True,
                # The card read back as the customer the booking names — but
                # whether that customer is THIS row's is precisely what could not
                # be established, and that is what this field says. Reporting it
                # as current because the card's own uuid matched itself would
                # leave every surface downstream describing an unprovable
                # identity as an unreadable history.
                customer_identity_current=False,
                checked_at=checked_at,
            )

    pages = await _collect_customer_history(reader, customer_uuid=source.customer_uuid, paced=paced)
    if pages.rows is None:
        return FirstVisitHistoryFacts(
            disposition=pages.disposition,
            reason=pages.reason or HISTORY_PAGINATION_INCOMPLETE,
            source_booking_current=True,
            customer_identity_current=True,
            history_complete=False,
            pages_read=pages.pages_read,
            fact_source=pages.fact_source,
            response_received=pages.fact_source == FACT_SOURCE_EASYWEEK,
            http_status=pages.http_status,
            checked_at=checked_at,
        )

    rows = pages.rows
    start = _as_utc(period_start)
    end = _as_utc(period_end)
    moment = _as_utc(cutoff)
    # Completed AS OF THE CUTOFF, and that qualification is the point. A row
    # whose visit has not started yet cannot be a visit that happened, whatever
    # flag it carries: the provider may answer this request a minute, or an hour,
    # after the cutoff was taken, and by then a booking for tomorrow may already
    # read as completed. Counting it would make the snapshot depend on how long
    # the read queued, and two rows of one preview would be judged against two
    # different "nows". Such a row is not lost — it still starts after the
    # cutoff, so it is an active future booking, and that is what it is reported
    # as.
    completed = [
        row for row in rows.values() if row.is_completed and not row.is_canceled and _as_utc(row.start_time) <= moment
    ]
    before = sum(1 for row in completed if _as_utc(row.start_time) < start)
    inside = sum(1 for row in completed if start <= _as_utc(row.start_time) < end)
    # Returns after the campaign's month and up to the cutoff. Bounded above by
    # the cutoff because `completed` already is.
    after = sum(1 for row in completed if _as_utc(row.start_time) >= end)
    future_booking = _future_booking_state(rows.values(), cutoff=cutoff)
    history_source = rows.get(source.booking_uuid)
    source_in_period = (
        history_source is not None
        and history_source.is_completed
        and not history_source.is_canceled
        and _as_utc(history_source.start_time) <= moment
        and start <= _as_utc(history_source.start_time) < end
    )

    def facts(
        *,
        disposition: LiveProofDisposition,
        reason: str | None,
    ) -> FirstVisitHistoryFacts:
        return FirstVisitHistoryFacts(
            disposition=disposition,
            reason=reason,
            source_booking_current=True,
            customer_identity_current=True,
            history_complete=True,
            completed_visits_total=len(completed),
            completed_visits_before_period=before,
            completed_visits_in_period=inside,
            completed_visits_after_period=after,
            source_visit_in_period=source_in_period,
            future_booking=future_booking,
            pages_read=pages.pages_read,
            checked_at=checked_at,
        )

    if history_source is None:
        return facts(disposition=LiveProofDisposition.PERMANENT_REFUSAL, reason=HISTORY_SOURCE_BOOKING_ABSENT)
    state_matches = (history_source.is_canceled, history_source.is_completed) == (
        source.is_canceled,
        source.is_completed,
    )
    if not state_matches or _as_utc(history_source.start_time) != _as_utc(source.start_time):
        # The two answers about one booking disagree. Not resolved by preferring
        # either: §47.1 requires the source record and its state to reconcile.
        return facts(
            disposition=LiveProofDisposition.PERMANENT_REFUSAL,
            reason=HISTORY_SOURCE_BOOKING_STATE_MISMATCH,
        )
    # The order below is the operator's order, not an implementation accident.
    # "How many visits were there" is the first question, and it is the one that
    # separates the control case — two different October bookings, counters 0
    # and 1 — from a return after the month and from a slot booked ahead.
    if len(completed) != 1:
        return facts(
            disposition=LiveProofDisposition.BUSINESS_EXCLUSION,
            reason=HISTORY_COMPLETED_VISITS_NOT_ONE,
        )
    if not source_in_period:
        return facts(
            disposition=LiveProofDisposition.BUSINESS_EXCLUSION,
            reason=HISTORY_SOURCE_VISIT_OUTSIDE_PERIOD,
        )
    if future_booking is not FutureBookingState.ABSENT:
        return facts(
            disposition=LiveProofDisposition.BUSINESS_EXCLUSION,
            reason=HISTORY_ACTIVE_FUTURE_BOOKING,
        )
    return facts(disposition=LiveProofDisposition.READY, reason=None)
