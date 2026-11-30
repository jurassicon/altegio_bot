"""Proving that this exact person may still be given this voucher (§36).

Run twice, not once
-------------------
The same proof runs before the first EasyWeek mutation and again immediately
before the Meta send. That is not belt-and-braces: between paying for a voucher
and delivering it, the customer can book again, opt out, change their number, or
have the source booking cancelled — and every one of those turns a welcome gift
into an unwelcome message. The second proof is what the database means by
``live_guard_reproven_at``, and a send whose guard is older than its payment is
refused by a CHECK constraint.

Reused, not reimplemented
-------------------------
The eligibility contract itself is §33/§34 code: ``evaluate_recipient`` reads
the durable proof, re-normalises the source event, re-reads the booking and
walks the customer's whole history. This module adds only what a DELIVERY needs
on top of it: that the run and the recipient are the exact ones the operator
named, that the campaign is the one the entitlement belongs to, that the
addressee is the number the preview recorded, and which EasyWeek customer the
voucher must be issued to.

Nothing here decides anything by itself. Every refusal is one of §36's closed
reason codes, and a refusal means zero external calls.
"""

from __future__ import annotations

import uuid as uuid_module
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.campaigns.easyweek_customer_history import (
    BOOKING_UUID_MISMATCH,
    FACT_SOURCE_EASYWEEK,
    SOURCE_BOOKING_MALFORMED,
    SOURCE_BOOKING_OWNER_CHANGED,
    SOURCE_CUSTOMER_UUID_UNPROVEN,
    ContactVerdict,
    read_booking_binding,
)
from altegio_bot.campaigns.easyweek_eligibility import BookingReader, FutureBookingState, evaluate_recipient
from altegio_bot.campaigns.easyweek_voucher_delivery.identity import (
    ACTIVE_FUTURE_BOOKING_PRESENT,
    CUSTOMER_HISTORY_INCOMPLETE,
    CUSTOMER_IDENTITY_NOT_CURRENT,
    FIRST_VISIT_NOT_CURRENT,
    LIVE_GUARD_UNCERTAIN,
    NEW_CLIENT_CAMPAIGN_CODE,
    RECIPIENT_BASIS_UNSUPPORTED,
    RECIPIENT_IDENTITY_UNPROVEN,
    SOURCE_BOOKING_NOT_CURRENT,
    TEST_BINDING_MISMATCH,
    TEST_CUSTOMER_UNCONFIGURED,
    TEST_CUSTOMER_UNPROVEN,
    TEST_RECIPIENT_DISABLED,
)
from altegio_bot.campaigns.easyweek_voucher_delivery.ledger import (
    FIRST_VISIT_EARNED,
    FIRST_VISIT_NOT_APPLICABLE,
    FIRST_VISIT_NOT_AVAILABLE,
)
from altegio_bot.easyweek_client import count_read_attempts
from altegio_bot.easyweek_locations import configured_easyweek_locations
from altegio_bot.easyweek_migration.customer_api import read_customer_card
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    RECIPIENT_BASIS_EARNED,
    RECIPIENT_BASIS_MANUAL,
    VOUCHER_DELIVERY_BASIS_EARNED,
    VOUCHER_DELIVERY_BASIS_TEST,
    CampaignRecipient,
    CampaignRun,
    Client,
)
from altegio_bot.settings import settings
from altegio_bot.webhooks.common import normalize_phone_candidate


@dataclass(frozen=True)
class RecipientProof:
    """One recipient, re-proven live. Booleans and reason codes only."""

    proven: bool
    reasons: tuple[str, ...]
    # Which contract this recipient is under: an earned first visit, or the
    # owner's approved test account. Printed, because a report that hides it
    # would let a test run read exactly like an entitlement somebody earned —
    # and that must hold for REFUSALS too, not only for the happy path. An
    # opted-out test recipient is still a test recipient.
    #
    # ``None`` only before the recipient row has been read at all: at that point
    # there is nothing to be right or wrong about, and naming a basis would be
    # inventing one.
    recipient_basis: str | None = None
    proven_at: datetime | None = None
    # Needed to act, never printed: the CREATE request and the ledger binding.
    easyweek_customer_uuid: str | None = None
    source_booking_uuid: str | None = None
    company_id: int | None = None
    # The addressee, held in memory for one send and never stored by this canary.
    destination_phone: str | None = None
    client_display_name: str | None = None
    # Per-check booleans, safe to print.
    checks: dict[str, bool] | None = None
    # §47 item 3: the live history findings behind this verdict — the counters,
    # the source visit's place in the period, the three-valued future-booking
    # state and the moment of the read. PII-free, and deliberately NOT part of
    # `as_safe_dict`: that dict is signed into the stage digest and has to hash
    # identically when the same plan is rebuilt seconds later, which a read
    # timestamp would make impossible. For the screen only.
    history_facts: dict[str, Any] | None = None
    # §47 review item 6. The reason as it was DECIDED, and the system that
    # decided it. This phase translates every reason into its own vocabulary —
    # twice, counting the production phase — so by the time a row reaches an
    # operator the code in the runbook has been replaced by a local synonym and
    # "our own records" has become indistinguishable from "EasyWeek says so".
    # Carried, not re-derived: a screen cannot work this out from a translated
    # code, and guessing it is how the two became one sentence.
    origin_reason: str | None = None
    origin_source: str | None = None

    def with_additional_attempts(self, count: int) -> RecipientProof:
        facts = self.history_facts
        if facts is None or facts.get("requests_started") is None:
            return self
        return replace(self, history_facts={**facts, "requests_started": facts["requests_started"] + count})

    def refuse_after_history(self, compatibility_reason: str, verdict: ContactVerdict) -> RecipientProof:
        """Keep the earlier visit counts and attribute the refusal to the deciding read."""
        facts = self.history_facts
        if facts is not None:
            facts = {
                **facts,
                "reason": verdict.reason,
                "disposition": verdict.disposition.value,
                "fact_source": verdict.fact_source,
                "response_received": verdict.fact_source == FACT_SOURCE_EASYWEEK,
                "http_status": verdict.http_status,
            }
        return replace(
            self,
            proven=False,
            reasons=(compatibility_reason,),
            history_facts=facts,
            origin_reason=verdict.reason,
            origin_source=verdict.fact_source,
        )

    def as_safe_dict(self) -> dict[str, Any]:
        # Deliberately without ``proven_at``. This dict is signed into the stage
        # digest, and the digest has to be reproducible when the apply command
        # rebuilds the same plan seconds later. WHEN the proof was taken is
        # already recorded — and already signed — as the plan's own
        # ``plan_issued_at``; repeating it here would make every plan hash
        # differently from itself.
        return {
            "recipient_proven": self.proven,
            "reasons": list(self.reasons),
            "recipient_basis": self.recipient_basis,
            # The same three answers the ledger report gives, for the same
            # reason: not proven is not the same as proven false, and neither
            # is the same as "this contract does not apply here".
            "first_visit_proof": first_visit_proof_for(self.recipient_basis),
            "company_id": self.company_id,
            "checks": dict(self.checks or {}),
            # Presence, never the value.
            "destination_recorded": self.destination_phone is not None,
            "easyweek_customer_recorded": self.easyweek_customer_uuid is not None,
        }


def first_visit_proof_for(basis: str | None) -> str:
    """What a report may say about the first-visit contract for this basis."""
    if basis == VOUCHER_DELIVERY_BASIS_TEST:
        return FIRST_VISIT_NOT_APPLICABLE
    if basis == VOUCHER_DELIVERY_BASIS_EARNED:
        return FIRST_VISIT_EARNED
    # No basis, or one this code does not know. Nothing was proven either way.
    return FIRST_VISIT_NOT_AVAILABLE


def _canonical(value: object) -> str | None:
    if isinstance(value, uuid_module.UUID):
        return str(value)
    if not isinstance(value, str) or not value:
        return None
    try:
        return str(uuid_module.UUID(value))
    except (ValueError, AttributeError, TypeError):
        return None


def _booking_customer_uuid(payload: object, *, expected_booking_uuid: uuid_module.UUID) -> str | None:
    """Return the normalized owner UUID for the webhook identity lookup."""
    if not isinstance(payload, dict):
        return None
    inner = payload.get("data")
    booking = inner if isinstance(inner, dict) else payload
    if _canonical(booking.get("uuid")) != str(expected_booking_uuid):
        return None
    customer = booking.get("customer")
    if not isinstance(customer, dict):
        return None
    return _canonical(customer.get("uuid"))


@dataclass(frozen=True)
class TestCustomerProof:
    """The one configured test account, read live and compared, or a refusal."""

    proven: bool
    reason: str | None = None
    # Needed to act, never printed.
    customer_uuid: str | None = None
    phone: str | None = None
    first_name: str | None = None


def configured_test_customer_uuid() -> str | None:
    """The canonical UUID of the approved test account, or ``None``.

    Read from the server's own configuration and nowhere else. The Ops UI sends
    a phone number; a screen that could name any customer UUID would be a way to
    point a real €15 voucher at any real person.
    """
    return _canonical((settings.easyweek_voucher_delivery_test_customer_uuid or "").strip())


def test_recipient_fences_reason(*, enabled: bool | None = None) -> str | None:
    """Why the test-recipient path is closed, or ``None`` if it is open.

    TWO fences, both of which must be open. The canary fence says a canary may
    run at all; this one says the owner's test account may stand in for an
    earned entitlement. Neither implies the other, and turning on the canary
    must never be what turns on the substitution.
    """
    canary_open = settings.easyweek_voucher_delivery_canary_enabled if enabled is None else enabled
    if not canary_open or not settings.easyweek_voucher_delivery_test_recipient_enabled:
        return TEST_RECIPIENT_DISABLED
    if configured_test_customer_uuid() is None:
        # Empty, or something that is not a UUID. Either way there is no account
        # to prove, and guessing one is not an option.
        return TEST_CUSTOMER_UNCONFIGURED
    return None


async def prove_test_customer(
    client_reader: BookingReader,
    *,
    expected_phone: str,
    enabled: bool | None = None,
) -> TestCustomerProof:
    """Read the ONE configured customer and prove it is still that customer.

    Read-only, and strict in both directions: the answer must carry the exact
    UUID we asked about, and the number on that card must be the number the
    operator typed. A 200 is not proof that the row belongs to this account, and
    a card whose number has moved on belongs to a different phone, whoever
    answers it.

    Every failure — 404, auth, timeout, 429, 5xx, a malformed body, a mismatch —
    lands on the same fail-closed answer with a stable reason. None of them are
    "probably fine".
    """
    fence_reason = test_recipient_fences_reason(enabled=enabled)
    if fence_reason is not None:
        return TestCustomerProof(False, fence_reason)
    configured = configured_test_customer_uuid()
    assert configured is not None  # the fence check proved it

    try:
        payload = await client_reader.get_customer(configured)
        card = read_customer_card(payload, expected_phone=expected_phone)
    except Exception:  # noqa: BLE001 - every read failure is the same refusal
        return TestCustomerProof(False, TEST_CUSTOMER_UNPROVEN)

    if card.uuid != configured or card.phone != expected_phone:
        return TestCustomerProof(False, TEST_CUSTOMER_UNPROVEN)
    return TestCustomerProof(
        proven=True,
        customer_uuid=card.uuid,
        phone=card.phone,
        first_name=card.first_name,
    )


async def prove_recipient(
    session: AsyncSession,
    *,
    preview_run_id: int,
    campaign_recipient_id: int,
    expected_company_id: int,
    client_reader: BookingReader,
    now: datetime,
    enabled: bool | None = None,
) -> RecipientProof:
    """Re-prove one exact recipient, live, from durable evidence outwards.

    The order is deliberate: everything answerable locally is answered before a
    single EasyWeek request is made, so a mistyped id or a foreign run costs
    nothing and proves nothing.
    """
    checks: dict[str, bool] = {}

    run = await session.get(CampaignRun, preview_run_id)
    recipient = await session.get(CampaignRecipient, campaign_recipient_id)
    if run is None or recipient is None:
        # No row was read, so no basis can be claimed for it.
        return RecipientProof(False, (RECIPIENT_IDENTITY_UNPROVEN,), checks=checks)

    # Which contract this recipient is under is decided by the durable typed
    # binding, not by a flag a caller passes in: the column's presence IS the
    # basis, and a CHECK constraint keeps it from coexisting with earned proof.
    #
    # Decided ONCE, here, and carried by every answer below. An earlier version
    # let the early refusals fall back to the dataclass default, so an opted-out
    # test recipient reported itself as `earned_first_visit` — a refusal that
    # misdescribed what it was refusing.
    # §37.1 made the basis a typed column, so it is read rather than inferred.
    # Three bases exist; this canary serves two of them.
    basis = recipient.recipient_basis or RECIPIENT_BASIS_EARNED
    if basis == RECIPIENT_BASIS_MANUAL:
        # An operator put this person in the preview by hand. That is a decision
        # about who to message, not a proven entitlement to a €15 voucher, and
        # delivering one on that basis is a separate approval nobody has given.
        # Refused HERE — before any live EasyWeek read, before the ledger and
        # before any mutator exists — and reported honestly as manual.
        checks["recipient_basis_supported"] = False
        return RecipientProof(
            False,
            (RECIPIENT_BASIS_UNSUPPORTED,),
            recipient_basis=RECIPIENT_BASIS_MANUAL,
            checks=checks,
        )
    checks["recipient_basis_supported"] = True
    test_binding = _canonical(recipient.easyweek_test_customer_uuid)
    is_test = basis == VOUCHER_DELIVERY_BASIS_TEST

    # -- the run, the recipient and their relationship ----------------------
    identity_ok = (
        run.provider == PROVIDER_EASYWEEK
        and recipient.provider == PROVIDER_EASYWEEK
        and run.mode == "preview"
        and run.status == "completed"
        and run.campaign_code == NEW_CLIENT_CAMPAIGN_CODE
        and recipient.campaign_run_id == run.id
        and recipient.company_id == expected_company_id
        and expected_company_id in (run.company_ids or [])
        and recipient.status == "candidate"
        and not recipient.is_opted_out
        # An earned row names the visit it was earned by; a test row names none.
        # Reading the column as "optional" in both directions is what would let
        # one basis quietly borrow the other's evidence.
        and (recipient.source_booking_uuid is None if is_test else recipient.source_booking_uuid is not None)
        and (test_binding is not None if is_test else True)
        and recipient.client_id is not None
    )
    checks["recipient_identity"] = identity_ok
    if not identity_ok:
        return RecipientProof(False, (RECIPIENT_IDENTITY_UNPROVEN,), recipient_basis=basis, checks=checks)

    client = await session.get(Client, recipient.client_id)
    if client is None or client.provider != PROVIDER_EASYWEEK:
        checks["recipient_identity"] = False
        return RecipientProof(False, (RECIPIENT_IDENTITY_UNPROVEN,), recipient_basis=basis, checks=checks)

    # The addressee is the number the preview recorded AND the number the client
    # has now. A number that changed between preview and send belongs to a
    # different phone, whoever answers it.
    destination = normalize_phone_candidate(client.phone_e164)
    snapshot_phone = normalize_phone_candidate(recipient.phone_e164)
    phone_ok = bool(destination) and destination == snapshot_phone and client.wa_opted_out is False
    checks["destination_current"] = phone_ok
    if not phone_ok:
        return RecipientProof(False, (RECIPIENT_IDENTITY_UNPROVEN,), recipient_basis=basis, checks=checks)

    if is_test:
        # The owner's test account. Its history is not evidence of anything —
        # it cannot be cleared, which is the whole reason this basis exists — so
        # the first-visit contract is NOT run here and NOT reported as passed.
        # What is proven instead is that this is still the exact configured
        # account, reachable at the exact number the preview recorded, with both
        # fences still open. That proof is re-taken on every stage, including
        # the one immediately before the Meta send.
        checks["first_visit_proof_applicable"] = False
        assert test_binding is not None  # identity_ok proved it
        proof = await prove_test_customer(client_reader, enabled=enabled, expected_phone=destination)
        checks["test_customer_proven"] = proof.proven
        if not proof.proven:
            return RecipientProof(
                False,
                (proof.reason or TEST_CUSTOMER_UNPROVEN,),
                recipient_basis=VOUCHER_DELIVERY_BASIS_TEST,
                checks=checks,
            )
        # A configured UUID that no longer matches the binding this recipient
        # was added under is a rotation, not a match. Refusing here is what
        # makes a rotated environment stop the canary instead of quietly
        # pointing it at a different account.
        if proof.customer_uuid != test_binding:
            checks["test_binding_current"] = False
            return RecipientProof(
                False,
                (TEST_BINDING_MISMATCH,),
                recipient_basis=VOUCHER_DELIVERY_BASIS_TEST,
                checks=checks,
            )
        checks["test_binding_current"] = True
        return RecipientProof(
            proven=True,
            reasons=(),
            recipient_basis=VOUCHER_DELIVERY_BASIS_TEST,
            proven_at=now,
            easyweek_customer_uuid=proof.customer_uuid,
            # No booking, deliberately. There is no visit to name, and naming
            # one would be the lie this whole basis exists to avoid.
            source_booking_uuid=None,
            company_id=recipient.company_id,
            destination_phone=destination,
            client_display_name=(
                (client.display_name or recipient.display_name or proof.first_name or "").strip() or None
            ),
            checks=checks,
        )

    # -- the live guard, unchanged from the campaign contract ---------------
    registry = configured_easyweek_locations()
    result = await evaluate_recipient(
        session,
        run=run,
        recipient=recipient,
        registry=registry,
        allowed_categories_raw=settings.easyweek_allowed_service_categories,
        client_reader=client_reader,
        now=now,
    )
    checks["local_eligible"] = result.local_eligible
    checks["source_booking_current"] = result.source_booking_current
    checks["customer_identity_current"] = result.customer_identity_current
    checks["history_complete"] = result.history_complete
    checks["first_visit_current"] = result.first_visit_current
    # Three values, not two. The boolean stays for the surfaces that read it, but
    # it now means "proven absent" and nothing else; `future_booking` is what
    # distinguishes that from a history nobody finished reading.
    checks["no_active_future_booking"] = result.no_active_future_booking
    checks["future_booking"] = result.future_booking.value
    checks["live_guard_ready"] = result.live_guard_ready
    history_facts = result.history_facts

    if not result.local_eligible:
        return RecipientProof(
            False,
            result.reasons,
            recipient_basis=basis,
            checks=checks,
            history_facts=history_facts,
            origin_reason=result.origin_reason,
            origin_source=result.origin_source,
        )

    reasons: list[str] = []
    if result.retryable_uncertainty:
        # Uncertainty is not permission to proceed and not proof of refusal.
        reasons.append(LIVE_GUARD_UNCERTAIN)
    if not result.source_booking_current:
        reasons.append(SOURCE_BOOKING_NOT_CURRENT)
    if not result.customer_identity_current:
        reasons.append(CUSTOMER_IDENTITY_NOT_CURRENT)
    if not result.history_complete:
        reasons.append(CUSTOMER_HISTORY_INCOMPLETE)
    if not result.first_visit_current:
        reasons.append(FIRST_VISIT_NOT_CURRENT)
    if result.future_booking is FutureBookingState.PRESENT:
        # Claimed only when a complete history actually showed one. An unread or
        # partially read history is already refused above — by
        # `customer_history_incomplete` or `live_guard_uncertain` — and must not
        # also be reported as a booking this customer never made.
        reasons.append(ACTIVE_FUTURE_BOOKING_PRESENT)
    if not result.live_guard_ready and not reasons:
        reasons.append(LIVE_GUARD_UNCERTAIN)
    if reasons:
        return RecipientProof(
            False,
            tuple(dict.fromkeys(reasons)),
            recipient_basis=basis,
            checks=checks,
            history_facts=history_facts,
            origin_reason=result.origin_reason,
            origin_source=result.origin_source,
        )

    # -- which EasyWeek customer the voucher belongs to ---------------------
    booking_uuid = recipient.source_booking_uuid
    assert booking_uuid is not None
    earlier = RecipientProof(False, (), recipient_basis=basis, checks=checks, history_facts=history_facts)
    with count_read_attempts() as final_attempts:
        try:
            payload = await client_reader.get_booking(str(booking_uuid))
        except Exception as exc:  # noqa: BLE001 - classify only typed failures
            checks["customer_uuid_proven"] = False
            return earlier.with_additional_attempts(final_attempts()).refuse_after_history(
                LIVE_GUARD_UNCERTAIN, ContactVerdict.from_read_error(exc, stage="source")
            )

    proof = earlier.with_additional_attempts(final_attempts())
    binding = read_booking_binding(payload.get("data", payload) if isinstance(payload, dict) else payload)
    if binding.booking_uuid != booking_uuid:
        checks["source_booking_current"] = False
        checks["customer_uuid_proven"] = False
        reason = SOURCE_BOOKING_MALFORMED if binding.booking_uuid is None else BOOKING_UUID_MISMATCH
        return proof.refuse_after_history(SOURCE_BOOKING_NOT_CURRENT, ContactVerdict(reason))
    customer_uuid = binding.customer_uuid
    same_owner = customer_uuid is not None and customer_uuid == result.proven_customer_uuid
    checks["customer_uuid_proven"] = same_owner
    if not same_owner:
        return proof.refuse_after_history(
            CUSTOMER_IDENTITY_NOT_CURRENT,
            ContactVerdict(SOURCE_CUSTOMER_UUID_UNPROVEN if customer_uuid is None else SOURCE_BOOKING_OWNER_CHANGED),
        )

    return replace(
        proof,
        proven=True,
        recipient_basis=VOUCHER_DELIVERY_BASIS_EARNED,
        proven_at=now,
        easyweek_customer_uuid=str(customer_uuid),
        source_booking_uuid=str(booking_uuid),
        company_id=recipient.company_id,
        destination_phone=destination,
        client_display_name=(client.display_name or recipient.display_name or "").strip() or None,
    )


__all__ = [
    "RecipientProof",
    "TestCustomerProof",
    "configured_test_customer_uuid",
    "prove_recipient",
    "prove_test_customer",
    "test_recipient_fences_reason",
]
