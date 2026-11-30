"""Read-only EasyWeek campaign evidence and PR-15 customer-history guard."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Final, Protocol

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.campaigns.easyweek_candidate_owner import (
    contact_route_local_refusal,
    contact_route_lookup_refusal,
    destination_refusal,
    lookup_workspace_contact,
    owner_binding_verdict,
)
from altegio_bot.campaigns.easyweek_customer_history import (
    CANDIDATE_IDENTITY_AMBIGUOUS,
    FACT_SOURCE_LOCAL,
    FACT_SOURCE_UNCHECKED,
    ContactVerdict,
    CustomerHistoryReader,
    FutureBookingState,
    LiveProofDisposition,
    local_refusal_facts,
    prove_customer_booking_history,
)
from altegio_bot.campaigns.easyweek_zero_visit import captured_contact_phone
from altegio_bot.campaigns.provider import CAMPAIGN_LIVE_GUARD_UNPROVEN
from altegio_bot.easyweek_client import (
    EasyWeekAuthError,
    EasyWeekConfigError,
    EasyWeekNotFoundError,
    EasyWeekPermanentError,
    EasyWeekProtocolError,
    EasyWeekRetryableError,
)
from altegio_bot.easyweek_locations import EasyWeekLocation, EasyWeekLocationRegistry
from altegio_bot.easyweek_normalizer import NormalizationError, SucceededVisit, normalize_succeeded_visit_event
from altegio_bot.easyweek_service_category import evaluate_service_category
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    CampaignRecipient,
    CampaignRun,
    Client,
    EasyWeekEvent,
    Record,
)
from altegio_bot.webhooks.common import normalize_phone_candidate

EVENT_NOT_PROCESSED: Final = "easyweek_campaign_event_not_processed"
MISSING_RECORD: Final = "easyweek_campaign_record_missing"
MISSING_CLIENT: Final = "easyweek_campaign_client_missing"
PROVIDER_MISMATCH: Final = "easyweek_campaign_provider_mismatch"
COMPANY_MISMATCH: Final = "easyweek_campaign_company_mismatch"
BOOKING_IDENTITY_MISMATCH: Final = "easyweek_campaign_booking_identity_mismatch"
CUSTOMER_IDENTITY_MISMATCH: Final = "easyweek_campaign_customer_identity_mismatch"
RECORD_START_UNPROVEN: Final = "easyweek_campaign_record_start_unproven"
OUTSIDE_PERIOD: Final = "easyweek_campaign_outside_period"
SOURCE_VISITS_NOT_ONE: Final = "easyweek_campaign_source_visits_total_not_one"
CURRENT_VISITS_MISSING: Final = "easyweek_campaign_current_visits_total_missing"
CURRENT_VISITS_NOT_ONE: Final = "easyweek_campaign_current_visits_total_not_one"
CURRENT_VISITS_UNSTAMPED: Final = "easyweek_campaign_current_visits_total_unstamped"
DELETED_RECORD: Final = "easyweek_campaign_record_deleted"
INVALID_PHONE: Final = "easyweek_campaign_phone_unproven"
OPTED_OUT: Final = "easyweek_campaign_opted_out"
FUTURE_BOOKING: Final = "easyweek_campaign_future_booking_known_locally"
DUPLICATE_EVIDENCE: Final = "easyweek_campaign_duplicate_evidence"
CONFLICTING_FIRST_VISIT_EVIDENCE: Final = "easyweek_campaign_conflicting_first_visit_evidence"
DURABLE_SOURCE_PROOF_UNPROVEN: Final = "easyweek_campaign_durable_source_proof_unproven"
REGISTRY_UNAVAILABLE: Final = "easyweek_campaign_location_registry_unavailable"
SEGMENT_CONTRACT_UNAVAILABLE: Final = "easyweek_campaign_segment_contract_unavailable"

BOOKING_RESPONSE_MALFORMED: Final = "easyweek_campaign_booking_response_malformed"
BOOKING_UUID_MISMATCH: Final = "easyweek_campaign_booking_uuid_mismatch"
BOOKING_LOCATION_MISMATCH: Final = "easyweek_campaign_booking_location_mismatch"
BOOKING_CANCELED: Final = "easyweek_campaign_booking_canceled"
BOOKING_SERVICE_COUNT_UNPROVEN: Final = "easyweek_campaign_booking_service_count_unproven"
BOOKING_NOT_FOUND: Final = "easyweek_campaign_booking_not_found"
BOOKING_RETRYABLE_UNAVAILABLE: Final = "easyweek_campaign_booking_retryable_unavailable"
BOOKING_CONFIGURATION_UNAVAILABLE: Final = "easyweek_campaign_booking_configuration_unavailable"
BOOKING_PERMANENT_ERROR: Final = "easyweek_campaign_booking_permanent_error"


BookingReader = CustomerHistoryReader


# Local reasons that are a decided NO about this person, as opposed to a failure
# to establish something. The distinction is the one every screen draws between a
# proven exclusion and an unfinished check, and it does not stop applying just
# because the decision was reached without HTTP.
_LOCAL_BUSINESS_EXCLUSIONS: Final = frozenset(
    {
        FUTURE_BOOKING,
        OPTED_OUT,
        SOURCE_VISITS_NOT_ONE,
        CURRENT_VISITS_NOT_ONE,
    }
)


@dataclass(frozen=True)
class LocalEligibility:
    eligible: bool
    reason: str | None
    normalized_phone: str | None


@dataclass(frozen=True)
class SourceBookingProof:
    current: bool
    reason: str | None
    retryable: bool = False


@dataclass(frozen=True)
class CampaignEligibilityResult:
    local_eligible: bool
    source_booking_current: bool
    send_ready: bool
    reasons: tuple[str, ...]
    retryable_uncertainty: bool
    customer_identity_current: bool = False
    history_complete: bool = False
    completed_visit_count: int | None = None
    first_visit_current: bool = False
    # Tri-state. ``no_active_future_booking`` is derived, never stored: a read
    # that never reached the end of the history knows nothing about what is
    # booked ahead, and reporting that as ``False`` is what produced a refusal
    # reason nobody had evidence for.
    future_booking: FutureBookingState = FutureBookingState.UNCHECKED
    live_guard_ready: bool = False
    pages_read: int = 0
    # §47 item 3: the live findings behind this verdict, PII-free and already
    # serialised, for the screen that has to explain one row. ``None`` when the
    # live guard did not run at all — which is itself the distinction between
    # "not proven" and "not checked".
    history_facts: dict[str, Any] | None = None
    # §47 review item 6: the reason in the vocabulary it was DECIDED in, and
    # where the deciding fact came from. The `reasons` tuple above is this
    # phase's own vocabulary and the voucher phases translate it again, so by the
    # time an operator reads a row the original code — the one in the runbook,
    # the one a ticket quotes — has been replaced twice. These two carry it
    # through unchanged.
    origin_reason: str | None = None
    origin_source: str | None = None
    # Only in memory, to bind the final provider read to the verified recipient.
    proven_customer_uuid: uuid.UUID | None = None

    @property
    def no_active_future_booking(self) -> bool:
        return self.future_booking is FutureBookingState.ABSENT

    @property
    def delivery_authorized(self) -> bool:
        return False


def _as_utc(value: datetime) -> datetime:
    return value.astimezone(timezone.utc) if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def _canonical_uuid(value: object, *, require_canonical_text: bool = False) -> uuid.UUID | None:
    if isinstance(value, uuid.UUID):
        return value
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError, TypeError):
        return None
    if require_canonical_text and value != str(parsed):
        return None
    return parsed


class BookingIdentity(Protocol):
    """The four identity fields a proven ``booking-succeeded`` names.

    A protocol rather than :class:`SucceededVisit` so the one caller that must
    not carry a ``visits_total`` at all — the zero-counter diagnostic — can
    reuse :func:`prove_event_record_client_link` instead of restating it. The
    linking rule is the valuable part and must have exactly one definition:
    restating it for a second caller is how two paths come to disagree about
    whose visit an event was.
    """

    company_id: int
    booking_uuid: uuid.UUID
    booking_id: int
    customer_id: int


def prove_event_record_client_link(
    *,
    booking: BookingIdentity,
    record: Record,
    client: Client,
    company_id: int,
    period_start: datetime,
    period_end: datetime,
) -> str | None:
    """Prove Event -> Record -> Client inside one provider/company, in the period.

    ``None`` means the chain holds: both rows are EasyWeek rows of this branch,
    the Record is the very booking the delivery named (UUID *and* numeric id),
    the Client is the one the Record points at, both agree with the external
    customer id the delivery named, and ``Record.starts_at`` falls inside the
    campaign's half-open period.

    Says nothing about the visit counter, the service, the phone, the opt-out or
    a future booking. Those are policy; this is identity.
    """
    if record.provider != PROVIDER_EASYWEEK or client.provider != PROVIDER_EASYWEEK:
        return PROVIDER_MISMATCH
    if record.company_id != company_id or client.company_id != company_id or booking.company_id != company_id:
        return COMPANY_MISMATCH
    if record.easyweek_booking_uuid != booking.booking_uuid or record.altegio_record_id != booking.booking_id:
        return BOOKING_IDENTITY_MISMATCH
    if record.client_id != client.id:
        return CUSTOMER_IDENTITY_MISMATCH
    if record.altegio_client_id != booking.customer_id or client.altegio_client_id != booking.customer_id:
        return CUSTOMER_IDENTITY_MISMATCH
    if record.starts_at is None:
        return RECORD_START_UNPROVEN
    starts_at = _as_utc(record.starts_at)
    if not (_as_utc(period_start) <= starts_at < _as_utc(period_end)):
        return OUTSIDE_PERIOD
    return None


def evaluate_local_evidence(
    *,
    visit: SucceededVisit,
    record: Record,
    client: Client,
    company_id: int,
    period_start: datetime,
    period_end: datetime,
    allowed_categories_raw: object,
    has_future_booking: bool,
) -> LocalEligibility:
    """Apply the exact local proven-subset contract in one stable order."""
    link_reason = prove_event_record_client_link(
        booking=visit,
        record=record,
        client=client,
        company_id=company_id,
        period_start=period_start,
        period_end=period_end,
    )
    if link_reason is not None:
        return LocalEligibility(False, link_reason, None)
    if type(visit.visits_total) is not int or visit.visits_total != 1:
        return LocalEligibility(False, SOURCE_VISITS_NOT_ONE, None)
    current = client.easyweek_visits_total
    if current is None:
        return LocalEligibility(False, CURRENT_VISITS_MISSING, None)
    if type(current) is not int or current != 1:
        return LocalEligibility(False, CURRENT_VISITS_NOT_ONE, None)
    if client.easyweek_visits_total_updated_at is None:
        return LocalEligibility(False, CURRENT_VISITS_UNSTAMPED, None)
    if record.is_deleted is not False:
        return LocalEligibility(False, DELETED_RECORD, None)
    category = evaluate_service_category(
        record_raw=record.raw,
        allowed_categories_raw=allowed_categories_raw,
    )
    if not category.allowed:
        return LocalEligibility(False, category.reason, None)
    phone = normalize_phone_candidate(client.phone_e164)
    if phone is None:
        return LocalEligibility(False, INVALID_PHONE, None)
    if client.wa_opted_out is not False:
        return LocalEligibility(False, OPTED_OUT, phone)
    if has_future_booking:
        return LocalEligibility(False, FUTURE_BOOKING, phone)
    return LocalEligibility(True, None, phone)


def evaluate_booking_response(
    payload: object,
    *,
    expected_booking_uuid: uuid.UUID,
    location: EasyWeekLocation,
) -> SourceBookingProof:
    """Project only the fields confirmed by the real GET booking response."""
    if not isinstance(payload, dict):
        return SourceBookingProof(False, BOOKING_RESPONSE_MALFORMED)
    observed_uuid = _canonical_uuid(payload.get("uuid"), require_canonical_text=True)
    if observed_uuid is None:
        return SourceBookingProof(False, BOOKING_RESPONSE_MALFORMED)
    if observed_uuid != expected_booking_uuid:
        return SourceBookingProof(False, BOOKING_UUID_MISMATCH)
    if payload.get("location_uuid") != location.location_uuid:
        return SourceBookingProof(False, BOOKING_LOCATION_MISMATCH)
    canceled = payload.get("is_canceled")
    if type(canceled) is not bool:
        return SourceBookingProof(False, BOOKING_RESPONSE_MALFORMED)
    if canceled:
        return SourceBookingProof(False, BOOKING_CANCELED)
    services = payload.get("ordered_services")
    if not isinstance(services, list) or len(services) != 1:
        return SourceBookingProof(False, BOOKING_SERVICE_COUNT_UNPROVEN)
    return SourceBookingProof(True, None)


def classify_booking_error(exc: Exception) -> SourceBookingProof:
    """Classify typed client errors without retaining their possibly sensitive text."""
    if isinstance(exc, EasyWeekRetryableError):
        return SourceBookingProof(False, BOOKING_RETRYABLE_UNAVAILABLE, retryable=True)
    if isinstance(exc, (EasyWeekConfigError, EasyWeekAuthError)):
        return SourceBookingProof(False, BOOKING_CONFIGURATION_UNAVAILABLE)
    if isinstance(exc, EasyWeekNotFoundError):
        return SourceBookingProof(False, BOOKING_NOT_FOUND)
    if isinstance(exc, EasyWeekProtocolError):
        return SourceBookingProof(False, BOOKING_RESPONSE_MALFORMED)
    if isinstance(exc, EasyWeekPermanentError):
        return SourceBookingProof(False, BOOKING_PERMANENT_ERROR)
    return SourceBookingProof(False, BOOKING_PERMANENT_ERROR)


async def _has_future_booking(
    session: AsyncSession,
    *,
    client_id: int,
    customer_id: int,
    company_id: int,
    now: datetime,
) -> bool:
    stmt = (
        select(Record.id)
        .where(Record.provider == PROVIDER_EASYWEEK)
        .where(Record.company_id == company_id)
        .where(or_(Record.client_id == client_id, Record.altegio_client_id == customer_id))
        .where(Record.is_deleted.is_(False))
        .where(Record.starts_at.is_not(None))
        .where(Record.starts_at > _as_utc(now))
        .order_by(Record.starts_at.asc(), Record.id.asc())
        .limit(1)
    )
    return (await session.scalar(stmt)) is not None


async def evaluate_recipient(
    session: AsyncSession,
    *,
    run: CampaignRun,
    recipient: CampaignRecipient,
    registry: EasyWeekLocationRegistry,
    allowed_categories_raw: object,
    client_reader: BookingReader | None,
    now: datetime,
    pause: Callable[[float], Awaitable[None]] | None = None,
    pause_sec: float = 0.0,
) -> CampaignEligibilityResult:
    """Re-prove one durable recipient locally, then reconcile its live history."""
    local_reason: str | None = None
    location = registry.locations.get(recipient.company_id) if registry.ready else None
    if location is None:
        local_reason = REGISTRY_UNAVAILABLE
    elif run.provider != PROVIDER_EASYWEEK or recipient.provider != PROVIDER_EASYWEEK:
        local_reason = PROVIDER_MISMATCH
    elif recipient.campaign_run_id != run.id or recipient.company_id not in (run.company_ids or []):
        local_reason = COMPANY_MISMATCH

    proof_values = (
        recipient.source_easyweek_event_id,
        recipient.source_record_id,
        recipient.source_booking_uuid,
        recipient.source_visits_total,
        recipient.source_visits_total_updated_at,
    )
    if local_reason is None and any(value is None for value in proof_values):
        local_reason = DURABLE_SOURCE_PROOF_UNPROVEN

    event = record = client = None
    visit: SucceededVisit | None = None
    if local_reason is None:
        event = await session.get(EasyWeekEvent, recipient.source_easyweek_event_id)
        record = await session.get(Record, recipient.source_record_id)
        client = await session.get(Client, recipient.client_id) if recipient.client_id is not None else None
        if event is None or record is None:
            local_reason = MISSING_RECORD if record is None else DURABLE_SOURCE_PROOF_UNPROVEN
        elif client is None:
            local_reason = MISSING_CLIENT

    if local_reason is None and event is not None:
        if event.status != "processed":
            local_reason = EVENT_NOT_PROCESSED
        else:
            try:
                visit = normalize_succeeded_visit_event(
                    event_hint=event.event_hint,
                    payload=event.payload,
                    body_truncated=bool(event.body_truncated),
                    location_registry=registry.locations,
                )
            except NormalizationError as exc:
                local_reason = exc.code

    if local_reason is None and visit is not None and record is not None and client is not None:
        if (
            recipient.source_easyweek_event_id != event.id
            or recipient.source_record_id != record.id
            or recipient.source_booking_uuid != visit.booking_uuid
            or recipient.source_visits_total != visit.visits_total
            or recipient.source_visits_total_updated_at != client.easyweek_visits_total_updated_at
            or recipient.client_id != client.id
        ):
            local_reason = DURABLE_SOURCE_PROOF_UNPROVEN
        else:
            future = await _has_future_booking(
                session,
                client_id=client.id,
                customer_id=visit.customer_id,
                company_id=recipient.company_id,
                now=now,
            )
            local = evaluate_local_evidence(
                visit=visit,
                record=record,
                client=client,
                company_id=recipient.company_id,
                period_start=run.period_start,
                period_end=run.period_end,
                allowed_categories_raw=allowed_categories_raw,
                has_future_booking=future,
            )
            local_reason = local.reason

    if local_reason is not None:
        # Decided here, with no request made. The facts are carried anyway, so
        # the screen can name this reason and say it came from local data —
        # rather than showing a row with no history data at all, which reads as
        # "nobody looked" for a row nobody needed to look for.
        return CampaignEligibilityResult(
            local_eligible=False,
            source_booking_current=False,
            send_ready=False,
            reasons=(local_reason,),
            retryable_uncertainty=False,
            history_facts=local_refusal_facts(
                local_reason,
                disposition=LiveProofDisposition.BUSINESS_EXCLUSION
                if local_reason in _LOCAL_BUSINESS_EXCLUSIONS
                else LiveProofDisposition.PERMANENT_REFUSAL,
                checked_at=now,
            ).as_safe_dict(),
            origin_reason=local_reason,
            origin_source=FACT_SOURCE_LOCAL,
        )

    assert visit is not None and location is not None
    identity_proven = False
    booking_owner: uuid.UUID | None = None
    if client_reader is None:
        return CampaignEligibilityResult(
            local_eligible=True,
            source_booking_current=False,
            send_ready=False,
            reasons=(CAMPAIGN_LIVE_GUARD_UNPROVEN,),
            retryable_uncertainty=False,
        )

    # §47 item 2: the re-check applies the SAME rule as preview creation, which
    # means it needs the same two things the creation phase had — the campaign's
    # calendar period, so "the single visit is the source visit of this month"
    # can be asked at all, and the identity of the client this row belongs to,
    # so a booking that has since moved to another card cannot be answered with
    # that other person's history.
    # §44.2's contact route needs the number THIS booking's delivery captured.
    # Read here, from the very delivery the durable proof names and which the
    # local chain above has already matched against this recipient — never from
    # the card's current number and never from the booking's current owner.
    assert event is not None  # the local chain above proved it
    captured = captured_contact_phone(
        event_hint=event.event_hint,
        payload=event.payload,
        body_truncated=bool(event.body_truncated),
        location_registry=registry.locations,
        company_id=recipient.company_id,
        booking_uuid=visit.booking_uuid,
        booking_id=visit.booking_id,
        customer_id=visit.customer_id,
    )

    async def owner_check(observed: uuid.UUID) -> str | None:
        assert client is not None  # the local chain above proved it
        verdict = await owner_binding_verdict(
            session,
            stored_customer_uuid=client.easyweek_customer_uuid,
            numeric_customer_id=client.altegio_client_id,
            observed_customer_uuid=observed,
        )
        nonlocal identity_proven, booking_owner
        booking_owner = observed
        identity_proven = verdict.proven
        return verdict.refusal

    async def contact_check(observed: uuid.UUID, observed_contact: str | None) -> ContactVerdict | None:
        if identity_proven:
            return destination_refusal(recipient.phone_e164, observed_contact)
        assert client is not None
        # The local half first and on its own, so the database question is
        # finished before anything external is asked — the same ordering the
        # preview phase uses, and the same reason: the external half may queue
        # for a permit or sit out a pause the workspace ordered.
        local = await contact_route_local_refusal(
            session,
            numeric_customer_id=client.altegio_client_id,
            observed_customer_uuid=observed,
            captured_contact=captured,
        )
        if local is not None:
            return local
        if not hasattr(client_reader, "list_customers"):
            # §44.2's route needs the workspace's own answer about who holds the
            # captured number. A reader that cannot ask is not a licence to skip
            # the question: the route then simply does not succeed.
            return ContactVerdict(CANDIDATE_IDENTITY_AMBIGUOUS, fact_source=FACT_SOURCE_UNCHECKED)
        contact = normalize_phone_candidate(captured)
        assert contact is not None  # the local half refuses an unusable number
        return contact_route_lookup_refusal(
            await lookup_workspace_contact(client_reader, contact),
            observed_customer_uuid=observed,
            observed_contact=observed_contact,
            # The number this recipient row carries, which is where a message
            # would really go.
            row_contact=recipient.phone_e164,
        )

    proof = await prove_customer_booking_history(
        client_reader,
        expected_booking_uuid=visit.booking_uuid,
        location=location,
        period_start=run.period_start,
        period_end=run.period_end,
        now=now,
        owner_check=owner_check,
        contact_check=contact_check,
        pause=pause,
        pause_sec=pause_sec,
    )
    return CampaignEligibilityResult(
        local_eligible=True,
        source_booking_current=proof.source_booking_current,
        send_ready=False,
        reasons=(proof.reason,) if proof.reason is not None else (),
        retryable_uncertainty=proof.retryable_uncertainty,
        customer_identity_current=proof.customer_identity_current,
        history_complete=proof.history_complete,
        completed_visit_count=proof.completed_visit_count,
        first_visit_current=proof.first_visit_current,
        future_booking=proof.future_booking,
        live_guard_ready=proof.live_guard_ready,
        pages_read=proof.pages_read,
        origin_reason=proof.reason,
        origin_source=proof.history_facts.get("fact_source") if proof.history_facts else None,
        history_facts=proof.history_facts,
        proven_customer_uuid=booking_owner if proof.live_guard_ready else None,
    )


__all__ = [
    "BOOKING_CANCELED",
    "BOOKING_NOT_FOUND",
    "BOOKING_RESPONSE_MALFORMED",
    "BOOKING_RETRYABLE_UNAVAILABLE",
    "BOOKING_SERVICE_COUNT_UNPROVEN",
    "BOOKING_UUID_MISMATCH",
    "BOOKING_LOCATION_MISMATCH",
    "BookingIdentity",
    "CampaignEligibilityResult",
    "FutureBookingState",
    "LocalEligibility",
    "SourceBookingProof",
    "classify_booking_error",
    "evaluate_booking_response",
    "evaluate_local_evidence",
    "evaluate_recipient",
    "prove_event_record_client_link",
]
