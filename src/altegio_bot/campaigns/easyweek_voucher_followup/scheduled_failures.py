"""Delivery restrictions for an automatically authorized follow-up.

Look at failures of this workspace customer on this frozen sender/recipient
route, including earlier voucher mailings. We have no address-independent
classifier for sender/template errors: their *current* state is checked by
the sender binding and the live APPROVED template proof. An error about a
different person must not become a global switch for the branch.
"""

from __future__ import annotations

from itertools import chain
from uuid import UUID

from sqlalchemy import and_, case, false, literal, null, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from altegio_bot.campaigns.easyweek_voucher_followup.callbacks import CONFLICT_AFTER_SUCCESS
from altegio_bot.campaigns.easyweek_voucher_followup.historical_primary_failures import verified_primary_failures
from altegio_bot.campaigns.easyweek_voucher_followup.send_identity import SCHEDULED_RECEIPT_RECHECK
from altegio_bot.models.models import (
    DELIVERY_FAILURE_MATCH_CONFIRMED,
    DELIVERY_FAILURE_MATCH_CONFLICTING,
    DELIVERY_FAILURE_MATCH_UNPROVEN,
    DELIVERY_FAILURE_SOURCE_CALLBACK,
    DELIVERY_FAILURE_SOURCE_META_API,
    FOLLOWUP_CALLBACK_DELIVERED,
    FOLLOWUP_CALLBACK_FAILED,
    FOLLOWUP_CALLBACK_READ,
    FOLLOWUP_SEND_REJECTED,
    INBOUND_AUTHENTICITY_SIGNED,
    INBOUND_AUTHENTICITY_UNVERIFIED,
    PROVIDER_EASYWEEK,
    EasyWeekVoucherFollowupCallback,
    EasyWeekVoucherFollowupSend,
    EasyWeekVoucherProductionBatchAttempt,
    EasyWeekVoucherProductionBatchItem,
    EasyWeekVoucherProductionDeliveryFailure,
)
from altegio_bot.services.meta_error_classifier import (
    DELIVERY_CLASS_PERMANENT,
    DELIVERY_TRANSIENT_ERROR_CODES,
    classify_delivery_error_code,
)

SERIOUS_DELIVERY_FAILURE = "followup_serious_delivery_failure"
FAILURE_EVIDENCE_UNCERTAIN = "followup_delivery_failure_uncertain"


async def scheduled_failure_blocker(
    session: AsyncSession, *, customer_uuid: UUID, company_id: int, sender_digest: str, recipient_digest: str | None
) -> str | None:
    """A proven permanent failure vetoes; an attributable contradiction holds.

    A callback must name the exact message and be signed. A local observation
    of a Meta API rejection is identified by the pre-POST intent instead. A
    signed failure missing part of its route, on this exact message/attempt,
    is uncertain; an explicitly different route is unrelated. For old unsigned
    projections the retained signed inbox can prove a matching fact. Only a
    specific classified code proves a transient failure.
    """
    if not recipient_digest:
        return FAILURE_EVIDENCE_UNCERTAIN
    item = EasyWeekVoucherProductionBatchItem
    attempt = EasyWeekVoucherProductionBatchAttempt
    failure = EasyWeekVoucherProductionDeliveryFailure
    primary = (
        select(failure.match_state, failure.route_proven, failure.meta_error_code)
        .select_from(item)
        .join(attempt, and_(attempt.item_id == item.id, attempt.batch_id == item.batch_id, attempt.slot == item.slot))
        .join(
            failure,
            and_(
                failure.attempt_id == attempt.id,
                failure.item_id == item.id,
                failure.batch_id == item.batch_id,
                failure.slot == item.slot,
            ),
        )
        .where(
            item.company_id == company_id,
            item.provider == PROVIDER_EASYWEEK,
            item.easyweek_customer_uuid == customer_uuid,
            attempt.sender_phone_number_id_digest == sender_digest,
            attempt.recipient_digest == recipient_digest,
            or_(failure.observed_sender_digest.is_(None), failure.observed_sender_digest == sender_digest),
            or_(failure.observed_recipient_digest.is_(None), failure.observed_recipient_digest == recipient_digest),
            or_(
                and_(
                    failure.source == DELIVERY_FAILURE_SOURCE_CALLBACK,
                    failure.provider_message_id == item.provider_message_id,
                    failure.provider_message_id == attempt.provider_message_id,
                ),
                and_(
                    failure.source == DELIVERY_FAILURE_SOURCE_META_API,
                    failure.intent_uuid == attempt.intent_uuid,
                    failure.intent_uuid == item.outbound_intent_uuid,
                ),
            ),
        )
    )
    unsigned_primary = primary.with_only_columns(
        failure.provider_message_id,
        failure.event_at,
        failure.meta_error_code,
        failure.observed_sender_digest,
        failure.observed_recipient_digest,
        failure.route_proven,
        or_(item.delivered_at.is_not(None), item.read_at.is_not(None)),
    ).where(failure.source == DELIVERY_FAILURE_SOURCE_CALLBACK, failure.authenticity == INBOUND_AUTHENTICITY_UNVERIFIED)
    primary = primary.where(
        or_(failure.source == DELIVERY_FAILURE_SOURCE_META_API, failure.authenticity == INBOUND_AUTHENTICITY_SIGNED)
    )
    send = EasyWeekVoucherFollowupSend
    callback = EasyWeekVoucherFollowupCallback
    same_recipient = (
        send.easyweek_customer_uuid == customer_uuid,
        send.sender_digest == sender_digest,
        send.recipient_digest == recipient_digest,
        item.company_id == company_id,
        item.provider == PROVIDER_EASYWEEK,
        item.easyweek_customer_uuid == customer_uuid,
    )
    # Older workers could confirm a failure before processing an earlier
    # success for the same send. Consult the original signed facts on read.
    success = aliased(callback)
    signed_success = (
        select(1)
        .where(
            success.send_id == callback.send_id,
            success.provider_message_id == callback.provider_message_id,
            success.kind.in_((FOLLOWUP_CALLBACK_DELIVERED, FOLLOWUP_CALLBACK_READ)),
            success.match_state == DELIVERY_FAILURE_MATCH_CONFIRMED,
            success.authenticity == INBOUND_AUTHENTICITY_SIGNED,
            success.route_proven.is_(True),
            success.observed_sender_digest == sender_digest,
            success.observed_recipient_digest == recipient_digest,
        )
        .correlate(callback)
    )
    contradicts_failure = signed_success.where(
        or_(success.event_at <= callback.event_at, success.event_at.is_(None), callback.event_at.is_(None))
    ).exists()
    # Older workers set route_proven=false on every conflicting row, even
    # when both frozen digests matched. Only reverse this specific conflict
    # when every signed success is provably later than the failure.
    historical_earlier_failure = and_(
        callback.match_state == DELIVERY_FAILURE_MATCH_CONFLICTING,
        callback.reason_code == CONFLICT_AFTER_SUCCESS,
        callback.observed_sender_digest == sender_digest,
        callback.observed_recipient_digest == recipient_digest,
        callback.event_at.is_not(None),
        signed_success.exists(),
        ~contradicts_failure,
    )
    effective_match = case(
        (
            and_(callback.match_state == DELIVERY_FAILURE_MATCH_CONFIRMED, contradicts_failure),
            DELIVERY_FAILURE_MATCH_UNPROVEN,
        ),
        (historical_earlier_failure, DELIVERY_FAILURE_MATCH_CONFIRMED),
        else_=callback.match_state,
    )
    prior_followups = (
        select(effective_match, or_(callback.route_proven, historical_earlier_failure), callback.meta_error_code)
        .select_from(send)
        .join(item, send.source_item_id == item.id)
        .join(callback, and_(callback.send_id == send.id, callback.provider_message_id == send.provider_message_id))
        .where(
            *same_recipient,
            callback.kind == FOLLOWUP_CALLBACK_FAILED,
            callback.authenticity == INBOUND_AUTHENTICITY_SIGNED,
            or_(callback.observed_sender_digest.is_(None), callback.observed_sender_digest == sender_digest),
            or_(callback.observed_recipient_digest.is_(None), callback.observed_recipient_digest == recipient_digest),
        )
    )
    # An exact POST result can be committed before the callback journal is
    # available. Read the marker and the classified facts in one snapshot:
    # after recovery clears the marker, its callback is already committed.
    # A direct HTTP rejection also has no classified Meta failure code.
    unresolved = (
        select(literal(DELIVERY_FAILURE_MATCH_UNPROVEN), false(), null())
        .select_from(send)
        .join(item, send.source_item_id == item.id)
        .where(
            *same_recipient,
            or_(
                and_(
                    send.schedule_item_id.is_not(None),
                    send.provider_message_id.is_not(None),
                    send.evidence.contains({SCHEDULED_RECEIPT_RECHECK: True}),
                ),
                and_(
                    send.status == FOLLOWUP_SEND_REJECTED,
                    send.attempt_count == 1,
                    send.intent_uuid.is_not(None),
                    send.http_status.is_not(None),
                ),
            ),
        )
    )
    uncertain = False
    historical = await verified_primary_failures(session, unsigned_primary)
    current = await session.execute(primary.union(prior_followups, unresolved))
    for state, route_proven, code in chain(historical, current):
        if state != DELIVERY_FAILURE_MATCH_CONFIRMED or not route_proven:
            uncertain = True
        elif classify_delivery_error_code(code) == DELIVERY_CLASS_PERMANENT:
            return SERIOUS_DELIVERY_FAILURE
        elif not code or code not in DELIVERY_TRANSIENT_ERROR_CODES:
            uncertain = True

    return FAILURE_EVIDENCE_UNCERTAIN if uncertain else None
