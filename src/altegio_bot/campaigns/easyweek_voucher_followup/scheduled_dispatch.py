"""Evaluate one durable DELIVER-authorized slot inside its own follow-up window."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.campaigns.easyweek_voucher_followup import followup_template_contract as template
from altegio_bot.campaigns.easyweek_voucher_followup import identity as ids
from altegio_bot.campaigns.easyweek_voucher_followup import (
    late_receipts,
    preview,
    send_dispatch,
    send_eligibility,
    send_ledger,
)
from altegio_bot.campaigns.easyweek_voucher_followup import send_identity as send_ids
from altegio_bot.campaigns.easyweek_voucher_followup.eligibility import source_entitlement_digest
from altegio_bot.campaigns.easyweek_voucher_followup.failure_policy import CURRENT_FAILURE_POLICY
from altegio_bot.campaigns.easyweek_voucher_production import ledger as primary
from altegio_bot.campaigns.easyweek_voucher_production.identity import KARLSRUHE_COMPANY_ID
from altegio_bot.models.models import (
    FOLLOWUP_SEND_CLAIMED,
    FOLLOWUP_SEND_UNKNOWN,
    VOUCHER_PRODUCTION_OPERATION_TERMINAL,
)
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupSchedule as Schedule,
)
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupScheduleItem as Position,
)
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupSend as Send,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatch as Batch,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatchAttempt as Attempt,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatchItem as Source,
)
from altegio_bot.models.models import EasyWeekVoucherProductionOperation as Operation
from altegio_bot.models.models import EasyWeekVoucherProductionStopRequest as PrimaryStop
from altegio_bot.provider_read_admission import guard_provider_reads
from altegio_bot.utils import utcnow
from altegio_bot.whatsapp_consent import recheck_consent_boundary

from . import schedule_cooldown
from .schedule import SCHEDULE_POLICY_VERSION, source_schedule_stopped_at
from .schedule_authorisation import PRIMARY_NOT_SENT, authorizes_item, enabled

# A token fences stale readers. Their only retryable work is a GET before a claim.
CHECK_LEASE = timedelta(minutes=3)
MAX_PROOF_AGE = timedelta(minutes=2)
RECHECK_INTERVAL = schedule_cooldown.RECHECK_INTERVAL
EXPIRED = "followup_window_expired"
AUTH_CHANGED = "followup_schedule_authorization_unproven"
CHECK_TIMEOUT = "followup_check_timed_out"
PROVIDER_PAUSE = "followup_provider_retry_after"


class _ReadDeferred(Exception):
    """Admission refused before a scheduled provider GET reached the transport."""


@dataclass(frozen=True)
class Work:
    position: int
    schedule: int
    source: int
    batch: int
    token: uuid.UUID
    anchor: datetime
    until: datetime
    gate: preview.BatchGate
    contract: send_eligibility.SendContract


def _contract(rule: Schedule) -> send_eligibility.SendContract:
    groups = (ids.FOLLOWUP_GROUP_DELIVERED,)
    if rule.audience_mode == "delivered_unread_or_read":
        groups += (ids.FOLLOWUP_GROUP_READ,)
    return send_eligibility.SendContract(
        template_code=template.FOLLOWUP_TEMPLATE_CODE,
        meta_template_name=template.FOLLOWUP_META_TEMPLATE_NAME,
        template_language=template.FOLLOWUP_TEMPLATE_LANGUAGE,
        template_category=template.FOLLOWUP_TEMPLATE_CATEGORY,
        template_parameter_order=template.FOLLOWUP_TEMPLATE_FIELDS,
        template_body_digest=rule.template_body_digest,
        sender_digest=rule.sender_digest,
        selected_groups=groups,
        min_interval_seconds=rule.start_days * 86400,
        failure_policy_version=CURRENT_FAILURE_POLICY.version,
        scheduled=True,
    )


def _finish(
    position: Position, state: str, reason: str | None, moment: datetime, next_check: datetime | None = None
) -> None:
    position.status = state
    position.reason_code = reason
    position.checked_at = moment
    position.lease_token = None
    position.next_check_at = next_check


async def _lease(session: AsyncSession, moment: datetime) -> tuple[bool, Work | None]:
    # Epoch seconds keep a "day" exactly 24 hours even if PostgreSQL's session
    # timezone observes DST. A partial source operation can have distinct anchors.
    due = func.extract("epoch", Source.send_attempted_at) + Schedule.start_days * 86400
    source_seen = Source.send_attempted_at.is_not(None)
    source_stopped = (
        select(PrimaryStop.id)
        .where(PrimaryStop.batch_id == Schedule.source_batch_id, PrimaryStop.cleared_at.is_(None))
        .exists()
    )
    stopped_sources = (
        select(Position.source_item_id)
        .join(Schedule, Schedule.id == Position.schedule_id)
        .where(Schedule.stopped_at.is_not(None))
        .correlate(None)
    )
    sel = (
        select(Position, Schedule, Source, Attempt)
        .join(Schedule, Schedule.id == Position.schedule_id)
        .join(Batch, Batch.id == Schedule.source_batch_id)
        .join(Source, Source.id == Position.source_item_id)
        .join(Operation, Operation.approval_id == Schedule.production_approval_id)
        .outerjoin(Attempt, and_(Attempt.item_id == Source.id, Attempt.intent_uuid == Source.outbound_intent_uuid))
        .where(
            Position.status.in_(("waiting", "checking")),
            Schedule.stopped_at.is_(None),
            or_(
                source_stopped,
                # Older APIs could leave another approval's lease on the same
                # voucher. Retire it even if its next check is still in the future.
                and_(Position.status == "checking", Position.source_item_id.in_(stopped_sources)),
                and_(
                    or_(Position.next_check_at.is_(None), Position.next_check_at <= moment),
                    or_(
                        and_(source_seen, due <= moment.timestamp()),
                        and_(~source_seen, Operation.status.in_(VOUCHER_PRODUCTION_OPERATION_TERMINAL)),
                        and_(
                            source_seen,
                            Operation.status.in_(VOUCHER_PRODUCTION_OPERATION_TERMINAL),
                            Attempt.production_approval_id.is_distinct_from(Schedule.production_approval_id),
                        ),
                    ),
                ),
            ),
        )
        .order_by(Position.next_check_at.asc().nullsfirst(), Position.id)
        .limit(1)
        # Older APIs take the batch lock but update only their own approval's slots.
        .with_for_update(of=(Batch, Position), skip_locked=True)
    )
    found = (await session.execute(sel)).one_or_none()
    if found is None:
        # An empty queue is still the pass that carries an orphaned
        # registration's recovery forward. A process that died on the last
        # position of all must not leave one outstanding for ever, with nobody
        # left to read it and a schema that cannot be rolled back because of it.
        await schedule_cooldown.recover_idle_publications(session, moment)
        return False, None
    position, rule, source, attempt = found
    stopped_at = await source_schedule_stopped_at(session, source_item_id=source.id)
    if stopped_at is not None:
        _finish(position, "stopped", send_ids.TERMINALLY_STOPPED, stopped_at)
        return True, None
    gate = await preview.batch_gate(session, batch_id=rule.source_batch_id)
    if gate.terminal_stop:
        _finish(position, "stopped", send_ids.SOURCE_TERMINAL_STOP, moment)
        return True, None
    anchor = source.send_attempted_at
    if not anchor:
        _finish(position, "excluded", PRIMARY_NOT_SENT, moment)
        return True, None
    if anchor < rule.authorized_at or attempt is None or attempt.production_approval_id != rule.production_approval_id:
        _finish(position, "unknown", AUTH_CHANGED, moment)
        return True, None
    until = anchor + timedelta(days=rule.end_days)
    if moment >= until:
        _finish(position, "expired", position.reason_code or EXPIRED, moment)
        return True, None
    if (
        not gate.allowed
        or not await authorizes_item(session, rule, source.id)
        or not (
            source.batch_id == rule.source_batch_id
            and gate.company_id == KARLSRUHE_COMPANY_ID
            and rule.policy_version == SCHEDULE_POLICY_VERSION
            and gate.frozen_digest == rule.source_frozen_digest
            and gate.sender_digest == rule.sender_digest
        )
    ):
        _finish(position, "unknown", gate.reason or AUTH_CHANGED, moment)
        return True, None
    # Positive delivery evidence can arrive after the primary POST. A pending
    # provider ID may be reconciled inside the window; missing route cannot be invented.
    if source.send_attempt_count != 1 or not (
        attempt.sender_phone_number_id_digest == rule.sender_digest
        and attempt.recipient_digest
        and attempt.batch_id == source.batch_id
        and attempt.slot == source.slot
    ):
        _finish(position, "unknown", ids.SOURCE_ATTEMPT_UNPROVEN, moment)
        return True, None
    receipts = await send_eligibility.proven_receipt_kinds(session, item=source, attempt=attempt, scheduled=True)
    required = "read" if source.read_at is not None else "delivered"
    if required not in receipts:
        _finish(position, "waiting", ids.STATUS_EVIDENCE_UNPROVEN, moment, min(until, moment + RECHECK_INTERVAL))
        return True, None
    # All authorized schedules use the same Karlsruhe workspace/WABA. Serialize
    # admission to the GET phase across workers so another position cannot start
    # a new proof while a throttling response is still being recorded. A crashed
    # reader releases its place at lease expiry. No transaction spans the GET.
    if not await schedule_cooldown.try_lock_admission(session, moment):
        return False, None
    cooldown = await schedule_cooldown.active_until(session, moment)
    if cooldown is not None:
        if cooldown.until is None:
            # Admission is closed and no provider has named a deadline yet.
            # Leave this position exactly as due as it was, so the instruction
            # that lands is honoured from its own moment.
            return False, None
        _finish(position, "waiting", PROVIDER_PAUSE, moment, min(until, cooldown.until))
        return True, None
    if await session.scalar(
        select(Position.id)
        .where(
            Position.status == "checking",
            Position.next_check_at > moment,
            Position.source_item_id.not_in(stopped_sources),
        )
        .limit(1)
    ):
        return False, None
    token = uuid.uuid4()
    position.status = "checking"
    position.lease_token = token
    position.next_check_at = min(until, moment + CHECK_LEASE)
    return True, Work(position.id, rule.id, source.id, source.batch_id, token, anchor, until, gate, _contract(rule))


async def _resolve(
    session_maker: async_sessionmaker[AsyncSession],
    work: Work,
    state: str,
    reason: str,
    moment: datetime,
    *,
    cooldown_until: datetime | None = None,
    resume_at: datetime | None = None,
    unresolved_pause: bool = False,
) -> None:
    # A cancelled reader can still establish a provider-wide pause. Commit it
    # independently, before taking the batch lock shared with operator STOP.
    if cooldown_until is not None and cooldown_until > moment:

        async def save_pause() -> None:
            async with session_maker.begin() as session:
                await schedule_cooldown.extend(session, work.schedule, cooldown_until)

        await schedule_cooldown.persist_response(save_pause)
    async with session_maker.begin() as session:
        await session.scalar(select(Batch.id).where(Batch.id == work.batch).with_for_update())
        position = await session.get(Position, work.position, with_for_update=True)
        if position.lease_token != work.token or position.status != "checking":
            return
        stopped_at = await source_schedule_stopped_at(session, source_item_id=work.source)
        if stopped_at is not None:
            _finish(position, "stopped", send_ids.TERMINALLY_STOPPED, stopped_at)
        elif moment >= work.until:
            _finish(position, "expired", reason, moment)
        elif state == "waiting":
            # A deadline that has already passed is not an absence of one. The
            # reader can be finished with it — closing a throttled client takes
            # as long as it takes — and then this position is checkable again
            # at once, inside its original window. Only when nothing names a
            # moment at all, and no outstanding publication will, is a recheck
            # interval the honest answer.
            known = [moment for moment in (resume_at, cooldown_until) if moment is not None]
            next_check = max(known) if known else None
            if next_check is None and not unresolved_pause:
                next_check = moment + RECHECK_INTERVAL
            _finish(position, state, reason, moment, min(work.until, max(next_check or moment, moment)))
        else:
            _finish(position, state, reason, moment)


async def _claim(
    session_maker: async_sessionmaker[AsyncSession],
    work: Work,
    verdict: send_eligibility.RowRecheck,
    started: datetime,
    clock: Callable[[], datetime],
) -> send_ledger.ClaimOutcome:
    async with session_maker.begin() as session:
        # Lock order for both readers and writers of the provider pause:
        # admission first, then row locks. The claim and a concurrent 429
        # therefore have a single durable order across different schedules.
        await schedule_cooldown.lock_admission(session)
        header = await session.get(Batch, work.batch, with_for_update=True)
        if not header or await primary.terminal_stop_active_in_session(session, batch_id=work.batch):
            return send_ledger.ClaimOutcome(False, send_ids.SOURCE_TERMINAL_STOP, stopped=True)
        consent = await recheck_consent_boundary(
            session,
            phone=verdict.address,
            expected_fingerprint=verdict.consent_fingerprint,
            easyweek_customer_uuid=verdict.customer_uuid,
        )
        if not consent.allowed:
            if consent.decision.suppressed:
                return send_ledger.ClaimOutcome(False, ids.CONSENT_REFUSED)
            if consent.decision.pending_inbound:
                return send_ledger.ClaimOutcome(False, ids.CONSENT_PENDING_INBOUND)
            return send_ledger.ClaimOutcome(False, send_ids.CONSENT_MOVED)

        rule = await session.get(Schedule, work.schedule, with_for_update=True)
        position = await session.get(Position, work.position, with_for_update=True)
        if rule.stopped_at is not None or position.status == "stopped":
            return send_ledger.ClaimOutcome(False, send_ids.RUN_STOPPED, stopped=True)
        if await source_schedule_stopped_at(session, source_item_id=work.source) is not None:
            return send_ledger.ClaimOutcome(False, send_ids.TERMINALLY_STOPPED, stopped=True)
        if position.status != "checking" or position.lease_token != work.token:
            return send_ledger.ClaimOutcome(False, send_ids.CLAIM_LEASE_LOST)
        source = await session.get(Source, work.source, with_for_update=True)
        if not await authorizes_item(session, rule, source.id) or not (
            rule.source_frozen_digest == header.frozen_digest
            and rule.source_batch_id == source.batch_id
            and rule.id == position.schedule_id
            and source.id == position.source_item_id
            and work.anchor == source.send_attempted_at
            and work.contract == _contract(rule)
        ):
            return send_ledger.ClaimOutcome(False, AUTH_CHANGED)
        guard = send_eligibility.claim_time_guard(
            gate=work.gate,
            source_item_id=work.source,
            contract=work.contract,
            expected=verdict,
            policy=CURRENT_FAILURE_POLICY,
            now=clock,
        )
        checked = await guard(session)
        if not checked.eligible:
            return send_ledger.ClaimOutcome(False, checked.reason, unknown=checked.unknown)

        row = Send(
            schedule_item_id=position.id,
            source_batch_id=work.batch,
            source_item_id=source.id,
            source_slot=source.slot,
            campaign_recipient_id=source.campaign_recipient_id,
            easyweek_customer_uuid=source.easyweek_customer_uuid,
            source_attempted_at=work.anchor,
            source_entitlement_digest=source_entitlement_digest(
                batch_id=work.batch,
                slot=source.slot,
                voucher_code_hmac=source.voucher_code_hmac,
                hmac_key_id=source.hmac_key_id,
                target_order_uuid=source.target_order_uuid,
            ),
            group_code=checked.group_code or verdict.group_code,
            template_code=work.contract.template_code,
            meta_template_name=work.contract.meta_template_name,
            template_language=work.contract.template_language,
            template_body_digest=work.contract.template_body_digest,
        )
        moment = clock()
        if not enabled():
            return send_ledger.ClaimOutcome(False, send_ids.SEND_DISABLED)
        if not (work.anchor + timedelta(days=rule.start_days) <= moment < work.until):
            return send_ledger.ClaimOutcome(False, EXPIRED)
        if moment - started > MAX_PROOF_AGE:
            return send_ledger.ClaimOutcome(False, CHECK_TIMEOUT)
        pause = await schedule_cooldown.active_until(session, moment)
        if pause is not None:
            # A deadline a provider sent is when this position resumes. One
            # that is merely not readable yet leaves it due, so the instruction
            # which lands a moment later is honoured from its own moment.
            next_check = min(work.until, pause.until) if pause.until is not None else moment
            _finish(position, "waiting", PROVIDER_PAUSE, moment, next_check)
            return send_ledger.ClaimOutcome(False, PROVIDER_PAUSE)
        outcome = await send_ledger.spend_attempt(
            session,
            row,
            moment=moment,
            sender_digest=verdict.sender_digest,
            recipient_digest=verdict.recipient_digest,
            consent_fingerprint=consent.fingerprint,
        )
        if outcome.granted:
            _finish(position, "attempted", None, moment)
        return outcome


async def run_due_once(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    transports: send_dispatch.Transports | None = None,
    now: Callable[[], datetime] = utcnow,
) -> bool:
    """Process at most one position. True means the worker made progress."""
    if not enabled():
        return False
    started = now()
    async with session_maker.begin() as session:
        progressed, work = await _lease(session, started)
    if work is None:
        return progressed
    async with schedule_cooldown.reserve_publication(session_maker, work.schedule, started) as publication:
        return await _run_work(session_maker, work, transports or send_dispatch.Transports(), started, now, publication)


async def _run_work(
    session_maker: async_sessionmaker[AsyncSession],
    work: Work,
    carrier: send_dispatch.Transports,
    started: datetime,
    now: Callable[[], datetime],
    publication: schedule_cooldown.ResponsePublication,
) -> bool:
    cooldown: datetime | None = None
    deferred = False
    shared_pause: schedule_cooldown.ProviderPause | None = None

    def remember_retry(delay: float) -> datetime:
        nonlocal cooldown
        deadline = schedule_cooldown.until(now(), delay)
        cooldown = max(cooldown, deadline) if cooldown else deadline
        return cooldown

    async def persist_retry(delay: float | None) -> None:
        deadline = remember_retry(RECHECK_INTERVAL.total_seconds() if delay is None else delay)

        await publication.publish(deadline)

    async def before_get() -> None:
        nonlocal deferred, shared_pause
        if not deferred:
            try:
                await publication.begin_request()
            except schedule_cooldown.PublicationExpired:
                deferred = True
                raise _ReadDeferred from None
            async with session_maker.begin() as session:
                await schedule_cooldown.lock_admission(session)
                # The admission read is also this generation's maintenance: it
                # can retire an orphaned registration, including this reader's
                # own. So ownership is decided after it, on the state the same
                # transaction commits, and never on the state before it.
                shared_pause = await schedule_cooldown.active_until(session, now())
                retired = not await publication.owns_request(session)
            if retired:
                deferred = True
                raise _ReadDeferred
            moment = now()
            deferred = moment >= work.until or (shared_pause is not None and shared_pause.blocks_at(moment))
        if deferred:
            raise _ReadDeferred

    try:
        duration = min(MAX_PROOF_AGE, work.until - started).total_seconds()
        async with asyncio.timeout(duration), carrier.reader() as reader:
            with guard_provider_reads(before_get, on_retry_after=persist_retry, on_response=publication.finish_request):
                verdict = await send_eligibility.prepare_row(
                    session_maker,
                    gate=work.gate,
                    source_item_id=work.source,
                    contract=work.contract,
                    booking_reader=reader,
                    template_reader=carrier.template_reader(),
                    now=started,
                )
                # Some proof stages translate a refused read to "unproven".
                # Preserve the scheduling decision made at the actual GET.
                if deferred:
                    raise _ReadDeferred
    except _ReadDeferred:
        moment = now()
        await _resolve(
            session_maker,
            work,
            "waiting",
            EXPIRED if moment >= work.until else PROVIDER_PAUSE,
            moment,
            cooldown_until=cooldown,
            resume_at=shared_pause.until if shared_pause is not None else None,
            unresolved_pause=shared_pause is not None and shared_pause.until is None,
        )
        return True
    except TimeoutError:
        await _resolve(session_maker, work, "waiting", CHECK_TIMEOUT, now(), cooldown_until=cooldown)
        return True
    if not verdict.eligible:
        reason = verdict.reason or ids.EVIDENCE_UNPROVEN
        if verdict.rate_limited:
            if verdict.retry_after_seconds is None:
                state = "unknown"
                if cooldown is None:
                    remember_retry(RECHECK_INTERVAL.total_seconds())
            else:
                state = "waiting"
                if cooldown is None and verdict.retry_after_seconds > 0:
                    # A non-positive delay names no future moment, so it is not
                    # a deadline this position can resume from.
                    remember_retry(verdict.retry_after_seconds)
        elif verdict.unknown or cooldown or reason in {ids.CONSENT_PENDING_INBOUND, ids.TEMPLATE_UNPROVEN}:
            state = "waiting"
        else:
            state = "excluded"
        await _resolve(session_maker, work, state, reason, now(), cooldown_until=cooldown)
        return True
    if cooldown is not None and cooldown > now():
        await _resolve(session_maker, work, "waiting", PROVIDER_PAUSE, now(), cooldown_until=cooldown)
        return True

    claim = await _claim(session_maker, work, verdict, started, now)
    if not claim.granted:
        if claim.reason == PROVIDER_PAUSE:
            # The claim transaction already released the lease and recorded the next check.
            return True
        reason = claim.reason or ids.EVIDENCE_UNPROVEN
        state = "stopped" if claim.stopped else "excluded"
        if claim.unknown or reason in {ids.CONSENT_PENDING_INBOUND, CHECK_TIMEOUT, send_ids.SEND_DISABLED}:
            state = "waiting"
        elif reason == AUTH_CHANGED:
            state = "unknown"
        await _resolve(session_maker, work, state, reason, now())
        return True

    await send_dispatch.deliver_claimed(
        session_maker,
        carrier=carrier,
        company_id=KARLSRUHE_COMPANY_ID,
        contract=work.contract,
        verdict=verdict,
        send_id=claim.send_id,
        now=now,
        expires_at=work.until,
        publication=publication,
    )
    return True


async def recover_stale_claims(session_maker: async_sessionmaker[AsyncSession], *, now: datetime) -> None:
    """Reconcile one batch of stale, unanswered POSTs without ever resending."""
    async with session_maker.begin() as session:
        # Its own transaction, ahead of any row lock, so this reads nothing
        # under the admission locks and keeps the documented order. A pass that
        # finds no stale claim and no due position still observes an orphaned
        # registration, which is the only way one gets retired at all.
        await schedule_cooldown.recover_idle_publications(session, now)
    async with session_maker.begin() as session:
        rows = await session.scalars(
            select(Send)
            .where(
                Send.schedule_item_id.is_not(None),
                Send.status == FOLLOWUP_SEND_CLAIMED,
                Send.claimed_at <= now - send_ids.LEASE,
            )
            .order_by(Send.id)
            .limit(32)
            .with_for_update(skip_locked=True)
        )
        for row in rows:
            row.status = FOLLOWUP_SEND_UNKNOWN
            row.reason_code = send_ids.META_UNKNOWN
            row.updated_at = now
    await late_receipts.reconcile(session_maker, now=now)
