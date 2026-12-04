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

from altegio_bot.campaigns.easyweek_voucher_followup.callbacks import (
    CONFLICT_AFTER_SUCCESS,
    CONFLICT_ORDER_UNKNOWN,
    CONFLICT_SIGNATURE_UNPROVEN,
)
from altegio_bot.campaigns.easyweek_voucher_followup.historical_primary_failures import (
    historical_callback_ids,
    primary_success_columns,
    receipt_columns,
    verified_primary_failures,
)
from altegio_bot.campaigns.easyweek_voucher_followup.send_identity import SCHEDULED_RECEIPT_RECHECK
from altegio_bot.campaigns.easyweek_voucher_production.delivery_evidence import (
    CONFLICT_AFTER_SUCCESS as PRIMARY_CONFLICT_AFTER_SUCCESS,
)
from altegio_bot.models.models import (
    DELIVERY_FAILURE_MATCH_CONFIRMED,
    DELIVERY_FAILURE_MATCH_CONFLICTING,
    DELIVERY_FAILURE_MATCH_UNPROVEN,
    DELIVERY_FAILURE_SOURCE_CALLBACK,
    DELIVERY_FAILURE_SOURCE_META_API,
    FOLLOWUP_CALLBACK_DELIVERED,
    FOLLOWUP_CALLBACK_FAILED,
    FOLLOWUP_CALLBACK_READ,
    FOLLOWUP_SEND_DELIVERED,
    FOLLOWUP_SEND_FAILED,
    FOLLOWUP_SEND_READ,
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


def _accounts_for_stamp(fact, projected_at, answered_at):
    # A receipt received before the POST answer can be projected at bind
    # time. Identify that write by its durable facts. Only the provider's
    # own timestamp can order different receipts against one another.
    return or_(
        projected_at.is_(None),
        fact.event_at == projected_at,
        and_(fact.event_at.is_(None), fact.observed_at == projected_at),
        and_(
            fact.event_at.is_(None),
            fact.authenticity == INBOUND_AUTHENTICITY_SIGNED,
            fact.match_state == DELIVERY_FAILURE_MATCH_CONFIRMED,
            fact.route_proven.is_(True),
            fact.evidence.contains({"source": "status_callback", "awaiting_binding": True}),
            # The binding is a LOCAL write and the answer it bound is the
            # provider's own moment: the first cannot precede the second, nor
            # precede the arrival of the event it wrote about.
            fact.updated_at == projected_at,
            answered_at.is_not(None),
            projected_at >= answered_at,
            or_(
                # An older release stamped the answer's own moment here, so
                # this is no local write at all and the event it bound can
                # have arrived after it — which is exactly the shape it left
                # behind: one instant answering, projecting and updating. Those
                # rows stay identifiable, and nothing rewrites them.
                projected_at == answered_at,
                # A local write cannot precede the arrival of its own event.
                fact.observed_at <= projected_at,
            ),
        ),
    )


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
    primary_messages = (
        select(attempt.provider_message_id.label("message_id"))
        .select_from(item)
        .join(attempt, and_(attempt.item_id == item.id, attempt.batch_id == item.batch_id, attempt.slot == item.slot))
        .where(
            item.company_id == company_id,
            item.provider == PROVIDER_EASYWEEK,
            item.easyweek_customer_uuid == customer_uuid,
            attempt.sender_phone_number_id_digest == sender_digest,
            attempt.recipient_digest == recipient_digest,
        )
    )
    primary = (
        primary_messages.with_only_columns(failure.match_state, failure.route_proven, failure.meta_error_code)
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
    signed_callback = and_(
        failure.source == DELIVERY_FAILURE_SOURCE_CALLBACK, failure.authenticity == INBOUND_AUTHENTICITY_SIGNED
    )
    # A counter set by an unsigned or explicitly foreign callback can precede
    # or follow a signed failure. A promotion of an old unsigned row can also
    # encounter the counter. Apply the same provenance check in each order.
    # Demotion on a proven positive receipt carries its own durable evidence.
    check_counters = and_(
        signed_callback,
        failure.route_proven.is_(True),
        failure.observed_sender_digest == sender_digest,
        failure.observed_recipient_digest == recipient_digest,
        or_(item.delivered_at.is_not(None), item.read_at.is_not(None)),
        or_(
            failure.match_state == DELIVERY_FAILURE_MATCH_CONFIRMED,
            and_(
                failure.match_state == DELIVERY_FAILURE_MATCH_CONFLICTING,
                failure.evidence.contains({"conflict": PRIMARY_CONFLICT_AFTER_SUCCESS}),
                failure.evidence["superseded_by_status"].astext.is_(None),
            ),
        ),
    )
    success_columns = primary_success_columns(item, attempt)
    inspect_primary = primary.with_only_columns(
        *receipt_columns(failure),
        failure.id,
        signed_callback,
        failure.route_proven,
        *success_columns,
    ).where(
        or_(
            check_counters,
            and_(
                failure.source == DELIVERY_FAILURE_SOURCE_CALLBACK,
                failure.authenticity == INBOUND_AUTHENTICITY_UNVERIFIED,
            ),
        )
    )
    primary = primary.where(
        or_(failure.source == DELIVERY_FAILURE_SOURCE_META_API, signed_callback),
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
    # Only sends with an attributable failure need a historical success lookup.
    same_send_failure = aliased(callback)
    has_failure = (
        select(1)
        .where(
            same_send_failure.send_id == callback.send_id,
            same_send_failure.provider_message_id == callback.provider_message_id,
            same_send_failure.kind == FOLLOWUP_CALLBACK_FAILED,
            or_(
                same_send_failure.observed_sender_digest.is_(None),
                same_send_failure.observed_sender_digest == sender_digest,
            ),
            or_(
                same_send_failure.observed_recipient_digest.is_(None),
                same_send_failure.observed_recipient_digest == recipient_digest,
            ),
        )
        .exists()
    )
    followup_messages = (
        select(send.provider_message_id.label("message_id"))
        .select_from(send)
        .join(item, send.source_item_id == item.id)
        .where(*same_recipient, send.provider_message_id.is_not(None))
    )
    callback_rows = (
        followup_messages.with_only_columns(callback.id)
        .join(callback, and_(callback.send_id == send.id, callback.provider_message_id == send.provider_message_id))
        .where(
            or_(callback.observed_sender_digest.is_(None), callback.observed_sender_digest == sender_digest),
            or_(callback.observed_recipient_digest.is_(None), callback.observed_recipient_digest == recipient_digest),
        )
    )
    unsigned = callback_rows.with_only_columns(*receipt_columns(callback), callback.id).where(
        callback.authenticity == INBOUND_AUTHENTICITY_UNVERIFIED,
        or_(callback.kind == FOLLOWUP_CALLBACK_FAILED, has_failure),
    )
    recovered = await historical_callback_ids(session, unsigned, followup_messages)
    recovered_ids, ambiguous_ids = recovered.exact, recovered.ambiguous
    # Older workers could confirm a failure before processing an earlier
    # success for the same send. Consult the original signed facts on read.
    success = aliased(callback)
    signed_success = (
        select(1)
        .where(
            success.send_id == callback.send_id,
            success.provider_message_id == callback.provider_message_id,
            success.kind.in_((FOLLOWUP_CALLBACK_DELIVERED, FOLLOWUP_CALLBACK_READ)),
            or_(
                and_(
                    success.match_state == DELIVERY_FAILURE_MATCH_CONFIRMED,
                    success.authenticity == INBOUND_AUTHENTICITY_SIGNED,
                    success.route_proven.is_(True),
                ),
                success.id.in_(recovered_ids | ambiguous_ids),
            ),
            success.observed_sender_digest == sender_digest,
            success.observed_recipient_digest == recipient_digest,
        )
        .correlate(callback, send)
    )

    # The old inbox could advance the send on a verified repeat without
    # upgrading the unsigned callback row. Match each projected success
    # separately; a later delivery cannot account for a missing earlier read.
    def missing_success(kind, projected_at, status):
        return and_(
            or_(projected_at.is_not(None), send.status == status),
            ~signed_success.where(
                success.kind == kind, _accounts_for_stamp(success, projected_at, send.answered_at)
            ).exists(),
        )

    incomplete_order = or_(
        missing_success(FOLLOWUP_CALLBACK_READ, send.read_at, FOLLOWUP_SEND_READ),
        missing_success(FOLLOWUP_CALLBACK_DELIVERED, send.delivered_at, FOLLOWUP_SEND_DELIVERED),
    )
    if recovered.incomplete:
        # The bounded read did not resolve the unsigned successes. Only a
        # failure on their own message can be contradicted by these facts.
        incomplete_order = or_(
            incomplete_order,
            select(1)
            .where(
                success.send_id == callback.send_id,
                success.provider_message_id == callback.provider_message_id,
                success.provider_message_id.not_in(recovered.complete_messages),
                success.kind.in_((FOLLOWUP_CALLBACK_READ, FOLLOWUP_CALLBACK_DELIVERED)),
                success.observed_sender_digest == sender_digest,
                success.observed_recipient_digest == recipient_digest,
                success.authenticity == INBOUND_AUTHENTICITY_UNVERIFIED,
            )
            .correlate(callback)
            .exists(),
        )
    contradicts_failure = signed_success.where(
        or_(
            success.event_at <= callback.event_at,
            success.event_at.is_(None),
            callback.event_at.is_(None),
            success.id.in_(ambiguous_ids),
        )
    ).exists()
    # Older workers set route_proven=false on every conflicting row, even
    # when both frozen digests matched. The retained receipts can resolve a
    # timing conflict, including a later worker's unknown order, only when
    # every proven success came strictly after the failure.
    historical_earlier_failure = and_(
        callback.match_state == DELIVERY_FAILURE_MATCH_CONFLICTING,
        callback.reason_code.in_((CONFLICT_AFTER_SUCCESS, CONFLICT_ORDER_UNKNOWN)),
        callback.observed_sender_digest == sender_digest,
        callback.observed_recipient_digest == recipient_digest,
        callback.event_at.is_not(None),
        signed_success.exists(),
        ~contradicts_failure,
    )
    # A signature lost to old deduplication can replace only signature uncertainty.
    # A partial route, an ambiguous historical timestamp, or an unordered positive
    # receipt remains insufficient. A stored conflict after success requires the
    # actual positive evidence before its order can be resolved.
    recovered_failure = and_(
        callback.id.in_(recovered_ids),
        callback.observed_sender_digest == sender_digest,
        callback.observed_recipient_digest == recipient_digest,
        ~contradicts_failure,
        or_(
            callback.reason_code == CONFLICT_SIGNATURE_UNPROVEN,
            and_(callback.reason_code.in_((CONFLICT_AFTER_SUCCESS, CONFLICT_ORDER_UNKNOWN)), signed_success.exists()),
        ),
    )
    effective_match = case(
        (incomplete_order, DELIVERY_FAILURE_MATCH_UNPROVEN),
        (
            and_(callback.match_state == DELIVERY_FAILURE_MATCH_CONFIRMED, contradicts_failure),
            DELIVERY_FAILURE_MATCH_UNPROVEN,
        ),
        (callback.id.in_(ambiguous_ids), DELIVERY_FAILURE_MATCH_UNPROVEN),
        (or_(historical_earlier_failure, recovered_failure), DELIVERY_FAILURE_MATCH_CONFIRMED),
        else_=callback.match_state,
    )
    prior_followups = callback_rows.with_only_columns(
        effective_match,
        or_(callback.route_proven, historical_earlier_failure, recovered_failure),
        callback.meta_error_code,
    ).where(
        callback.kind == FOLLOWUP_CALLBACK_FAILED,
        or_(
            callback.authenticity == INBOUND_AUTHENTICITY_SIGNED,
            callback.id.in_(recovered_ids | ambiguous_ids),
        ),
    )
    # An exact POST result can be committed before the callback journal is
    # available. Read the marker and the classified facts in one snapshot:
    # after recovery clears the marker, its callback is already committed.
    # A direct HTTP rejection also has no classified Meta failure code.
    failure_accounts_for_send = (
        select(1)
        .where(
            same_send_failure.send_id == send.id,
            same_send_failure.provider_message_id == send.provider_message_id,
            same_send_failure.kind == FOLLOWUP_CALLBACK_FAILED,
            same_send_failure.observed_sender_digest == sender_digest,
            same_send_failure.observed_recipient_digest == recipient_digest,
            or_(
                same_send_failure.authenticity == INBOUND_AUTHENTICITY_SIGNED,
                same_send_failure.id.in_(recovered_ids | ambiguous_ids),
            ),
            _accounts_for_stamp(same_send_failure, send.failed_at, send.answered_at),
        )
        .correlate(send)
        .exists()
    )
    unresolved = (
        select(literal(DELIVERY_FAILURE_MATCH_UNPROVEN), false(), null())
        .select_from(send)
        .join(item, send.source_item_id == item.id)
        .where(
            *same_recipient,
            or_(
                and_(or_(send.failed_at.is_not(None), send.status == FOLLOWUP_SEND_FAILED), ~failure_accounts_for_send),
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
    uncertain = recovered.incomplete
    historical, inspected_signed_ids = await verified_primary_failures(
        session,
        inspect_primary,
        primary_messages.where(attempt.provider_message_id == item.provider_message_id),
        # Which of these stored failures a signed repeat could still confirm:
        # its own route has to be proven, and an already proven positive
        # receipt on this very message and route leaves nothing to confirm.
        and_(failure.route_proven.is_(True), ~success_columns[0]),
    )
    # Under READ COMMITTED an unverified delivery can advance the original
    # counter between these reads. A signed failure newly requiring a check
    # must remain visible until the next proof can account for that counter.
    primary = primary.with_only_columns(
        case((check_counters, DELIVERY_FAILURE_MATCH_UNPROVEN), else_=failure.match_state),
        failure.route_proven,
        failure.meta_error_code,
    ).where(or_(check_counters.is_not(True), failure.id.not_in(inspected_signed_ids)))
    current = await session.execute(primary.union(prior_followups, unresolved))
    for state, route_proven, code in chain(historical, current):
        if state != DELIVERY_FAILURE_MATCH_CONFIRMED or not route_proven:
            uncertain = True
        elif classify_delivery_error_code(code) == DELIVERY_CLASS_PERMANENT:
            return SERIOUS_DELIVERY_FAILURE
        elif not code or code not in DELIVERY_TRANSIENT_ERROR_CODES:
            uncertain = True

    return FAILURE_EVIDENCE_UNCERTAIN if uncertain else None
