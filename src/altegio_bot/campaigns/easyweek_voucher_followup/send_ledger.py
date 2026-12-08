"""The durable follow-up send ledger: approvals, runs, claims, stop (§46.7–46.8).

What this module is responsible for, and nothing else
-----------------------------------------------------
1. **What did the server offer?** An approval row — immutable, single-use, with
   its own expiry and a keyed signature over its own material. It pins the
   operator, the action, the preview version and its composition digest, the
   groups, the interval, the whole message contract, the branch sender, the
   source stop generation and the count.
2. **Was the offer spent?** A run row. ``approval_id`` is UNIQUE, so one offer
   becomes at most one run however many times the POST arrives.
3. **Who may be messaged, once?** A send row per original recipient. Its three
   partial unique indexes are the one-attempt rule, and this module's claim is
   the transaction that occupies them.
4. **When must everything stop?** A terminal stop on the run, which tombstones
   every remaining row in the same key space — so the decision survives a new
   run, a new preview, a new group selection and a new template.

Where the one extra attempt is consumed
---------------------------------------
:func:`claim_send`'s commit, and nowhere else. It writes ``claimed``,
``attempt_count = 1``, a durable intent and the frozen route, and it commits
BEFORE the external POST. After that commit this original recipient's extra
message is spent whatever happens next: a crash, a timeout, a restart, a second
confirmation and a new run all find the row occupied and none of them gives the
attempt back. :data:`...send_identity.ATTEMPT_BOUNDARY` says it in one sentence
for the runbook and the tests to point at.

The lock order, and why it cannot deadlock with what already exists
-------------------------------------------------------------------
The order was derived from the paths that already exist rather than chosen for
this phase. Two of them matter:

* the primary mailing takes the production batch HEADER first and then the item,
  in every claim and in ``request_stop``;
* the WhatsApp status/inbound unit of work takes the message-identifier advisory
  locks, then the production headers behind those identifiers, and only then —
  when the same transaction goes on to process the delivery's inbound messages —
  the consent ADDRESS advisory locks.

So the existing global order is
``message id → production header → production item → consent address``, and this
phase extends it to the right rather than inserting anything to the left:

**production batch header → consent address → follow-up approval → follow-up run
→ follow-up send.**

* a CONFIRM takes the original batch header, then the approval row, then inserts
  the run and its rows. The header is what makes two different approvals of one
  source batch resolve against each other, and what makes the batch's terminal
  stop and generation read atomic with the admission;
* a CLAIM takes the original batch header (reading that batch's stop under it),
  then the consent address locks, then the run row, then the send row;
* a terminal STOP of a follow-up run takes the run row, then its send rows. It
  takes no header and no consent lock;
* a CALLBACK takes the message-identifier advisory lock — the one
  ``lock_callback_scope`` already holds for every identifier in a delivery — and
  then the send row.

Header-before-consent is the direction the status/inbound path already uses, so
nothing here can be the reverse half of a cycle. No HTTP happens under any of
these locks: the external proofs run before the claim opens its transaction.

No HTTP under a lock
--------------------
Every function here either holds no transaction or holds one that makes no
network call. The POST happens between :func:`claim_send` and
:func:`record_send_outcome`, with nothing open.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import secrets
import uuid as uuid_module
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Final, Sequence

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.campaigns.easyweek_voucher_followup import preview as preview_module
from altegio_bot.campaigns.easyweek_voucher_followup import schedule_cooldown
from altegio_bot.campaigns.easyweek_voucher_followup import send_identity as ids
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import source_schedule_stopped_at
from altegio_bot.campaigns.easyweek_voucher_followup.send_eligibility import SendContract
from altegio_bot.campaigns.easyweek_voucher_production import ledger as production_ledger
from altegio_bot.campaigns.easyweek_voucher_production.operations import (
    IDENTIFICATION_LIMIT_SHARED,
    OpsPrincipal,
)
from altegio_bot.models.models import (
    FOLLOWUP_ACTION_SEND,
    FOLLOWUP_APPROVAL_CONSUMED,
    FOLLOWUP_APPROVAL_PENDING,
    FOLLOWUP_ROW_INCLUDED,
    FOLLOWUP_RUN_INTERRUPTED,
    FOLLOWUP_RUN_QUEUED,
    FOLLOWUP_RUN_RUNNING,
    FOLLOWUP_RUN_STOPPED,
    FOLLOWUP_RUN_TERMINAL,
    FOLLOWUP_SEND_ACCEPTED,
    FOLLOWUP_SEND_BLOCKING_STATUSES,
    FOLLOWUP_SEND_CLAIMED,
    FOLLOWUP_SEND_PLANNED,
    FOLLOWUP_SEND_SKIPPED,
    FOLLOWUP_SEND_STOPPED,
    FOLLOWUP_SEND_UNKNOWN,
    EasyWeekVoucherFollowupApproval,
    EasyWeekVoucherFollowupPreviewRow,
    EasyWeekVoucherFollowupRun,
    EasyWeekVoucherFollowupSchedule,
    EasyWeekVoucherFollowupScheduleItem,
    EasyWeekVoucherFollowupSend,
    EasyWeekVoucherProductionBatch,
)
from altegio_bot.utils import utcnow
from altegio_bot.whatsapp_consent import recheck_consent_boundary

logger = logging.getLogger("easyweek_voucher_followup_send")

__all__ = [
    "ClaimOutcome",
    "ConfirmOutcome",
    "GuardVerdict",
    "PlanOffer",
    "SendRowView",
    "StoredApproval",
    "StoredRun",
    "claim_next_run",
    "claim_send",
    "confirm_approval",
    "finish_run",
    "interrupt_abandoned_runs",
    "latest_run_for_batch",
    "load_approval",
    "load_run",
    "plan_signature",
    "recipient_digest_for_rows",
    "reconcile_confirmation",
    "record_send_outcome",
    "renew_lease",
    "request_terminal_stop",
    "resolve_claimed_as_unknown",
    "run_for_approval",
    "send_rows",
    "store_approval",
    "unsendable_source_items",
]

_SIGNATURE_DOMAIN: Final = "altegio_bot/easyweek_voucher_followup/send_plan/v1"
_RECIPIENT_DIGEST_DOMAIN: Final = "altegio_bot/easyweek_voucher_followup/recipient_set/v1"


# ---------------------------------------------------------------------------
# The signed plan material
# ---------------------------------------------------------------------------


def _signing_key() -> bytes:
    """The key the plan signature is taken with.

    The same secret the Ops session cookie and its CSRF token are derived from,
    because the signature's job is the same: to prove that THIS server issued
    this offer. It is never sent anywhere and never logged.
    """
    from altegio_bot.settings import settings

    return (settings.ops_secret or settings.ops_pass or "").encode("utf-8")


def recipient_digest_for_rows(rows: Sequence[tuple[int, str]]) -> str:
    """A deterministic handle over WHICH people an offer covers.

    Slots and entitlement digests only — never a phone number, a name, a uuid or
    a MAC — so the value is safe to show, log and compare. It exists because a
    count is not an audience: one member swapped for another leaves the count
    identical, and §46.8 requires the confirmation to be about an exact
    composition.
    """
    material = json.dumps(
        [[int(slot), str(digest)] for slot, digest in sorted(rows)],
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(f"{_RECIPIENT_DIGEST_DOMAIN}\x1f{material}".encode("utf-8")).hexdigest()


def plan_signature(material: dict[str, Any]) -> str:
    """A keyed digest over the plan this server is offering.

    Keyed rather than a plain hash, so an approval row whose values were edited
    outside this code no longer verifies, and so a client cannot compute one for
    a plan the server never made.
    """
    encoded = json.dumps(material, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hmac.new(_signing_key(), f"{_SIGNATURE_DOMAIN}\x1f{encoded}".encode("utf-8"), hashlib.sha256).hexdigest()


def _approval_material(row: EasyWeekVoucherFollowupApproval) -> dict[str, Any]:
    """Exactly the facts the signature covers, read back off the stored row."""
    return {
        "action": str(row.action),
        "preview_id": int(row.preview_id),
        "preview_version": int(row.preview_version),
        "source_batch_id": int(row.source_batch_id),
        "campaign_run_id": int(row.campaign_run_id),
        "company_id": int(row.company_id),
        "source_request_schema_version": str(row.source_request_schema_version),
        "source_frozen_digest": str(row.source_frozen_digest),
        "source_stop_generation": int(row.source_stop_generation),
        "composition_digest": str(row.composition_digest),
        "selected_groups": list(row.selected_groups or ()),
        "min_interval_seconds": int(row.min_interval_seconds),
        "approved_recipient_count": int(row.approved_recipient_count),
        "recipient_digest": str(row.recipient_digest),
        # The pinned identities are part of what the signature covers, so an
        # offered set edited in the database no longer verifies.
        "offered_source_item_ids": (
            None if row.offered_source_item_ids is None else sorted(int(value) for value in row.offered_source_item_ids)
        ),
        "template_code": str(row.template_code),
        "meta_template_name": str(row.meta_template_name),
        "template_language": str(row.template_language),
        "template_category": str(row.template_category),
        "template_parameter_order": list(row.template_parameter_order or ()),
        "template_body_digest": str(row.template_body_digest),
        "contract_version": str(row.contract_version),
        "failure_policy_version": str(row.failure_policy_version),
        "sender_digest": str(row.sender_digest),
        "principal": str(row.principal),
        "session_fingerprint": str(row.session_fingerprint),
        "nonce": str(row.nonce),
        "issued_at": row.issued_at.isoformat(),
        "expires_at": row.expires_at.isoformat(),
    }


# ---------------------------------------------------------------------------
# Read-only views
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class StoredApproval:
    """One offer as a reader needs it. PII-free; no signing key, no address."""

    id: int
    action: str
    preview_id: int
    preview_version: int
    source_batch_id: int
    campaign_run_id: int
    company_id: int
    composition_digest: str
    selected_groups: tuple[str, ...]
    min_interval_seconds: int
    approved_recipient_count: int
    recipient_digest: str
    # The exact rows the offer covered. ``None`` for an approval written before
    # the column existed, which cannot be confirmed at all.
    offered_source_item_ids: tuple[int, ...] | None
    source_frozen_digest: str
    source_request_schema_version: str
    source_stop_generation: int
    template_code: str
    meta_template_name: str
    template_language: str
    template_category: str
    template_parameter_order: tuple[str, ...]
    template_body_digest: str
    contract_version: str
    failure_policy_version: str
    sender_digest: str
    principal: str
    session_fingerprint: str
    nonce: str
    plan_signature: str
    issued_at: datetime
    expires_at: datetime
    status: str

    @property
    def pending(self) -> bool:
        return self.status == FOLLOWUP_APPROVAL_PENDING

    def expired_at(self, now: datetime) -> bool:
        return now >= self.expires_at

    def contract(self) -> SendContract:
        return SendContract(
            template_code=self.template_code,
            meta_template_name=self.meta_template_name,
            template_language=self.template_language,
            template_category=self.template_category,
            template_parameter_order=tuple(self.template_parameter_order),
            template_body_digest=self.template_body_digest,
            sender_digest=self.sender_digest,
            selected_groups=tuple(self.selected_groups),
            min_interval_seconds=int(self.min_interval_seconds),
            failure_policy_version=self.failure_policy_version,
        )

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "approval_id": self.id,
            "action": self.action,
            "status": self.status,
            "preview_id": self.preview_id,
            "preview_version": self.preview_version,
            "source_batch_id": self.source_batch_id,
            "composition_digest": self.composition_digest,
            "selected_groups": list(self.selected_groups),
            "min_interval_seconds": self.min_interval_seconds,
            "approved_recipient_count": self.approved_recipient_count,
            "recipient_digest": self.recipient_digest,
            "template_code": self.template_code,
            "meta_template_name": self.meta_template_name,
            "template_language": self.template_language,
            "template_body_digest": self.template_body_digest,
            "contract_version": self.contract_version,
            "failure_policy_version": self.failure_policy_version,
            "issued_at": self.issued_at.isoformat(),
            "expires_at": self.expires_at.isoformat(),
            "principal": self.principal,
            "session": self.session_fingerprint[:12],
            "identification_limit": IDENTIFICATION_LIMIT_SHARED,
        }


@dataclass(frozen=True)
class StoredRun:
    """One confirmed run as a page or the executor needs it."""

    id: int
    approval_id: int
    preview_id: int
    preview_version: int
    source_batch_id: int
    campaign_run_id: int
    company_id: int
    composition_digest: str
    principal: str
    status: str
    planned_count: int
    attempts: int
    lease_owner: str | None
    lease_expires_at: datetime | None
    stop_requested_at: datetime | None
    stop_requested_by: str | None
    queued_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    outcome_code: str | None
    reason_codes: tuple[str, ...] = ()
    result: dict[str, Any] = field(default_factory=dict)

    @property
    def finished(self) -> bool:
        return self.status in FOLLOWUP_RUN_TERMINAL

    @property
    def stopped(self) -> bool:
        return self.stop_requested_at is not None

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.id,
            "approval_id": self.approval_id,
            "preview_id": self.preview_id,
            "preview_version": self.preview_version,
            "source_batch_id": self.source_batch_id,
            # queued / running / completed / stopped / interrupted / refused.
            # Not one of them is "delivered": what reached a person is the
            # per-row status, never this field.
            "status": self.status,
            "planned_count": self.planned_count,
            "attempts": self.attempts,
            "stop_requested": self.stopped,
            "stop_requested_at": self.stop_requested_at.isoformat() if self.stop_requested_at else None,
            "queued_at": self.queued_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "outcome_code": self.outcome_code,
            "reason_codes": list(self.reason_codes),
            "finished": self.finished,
            "report": dict(self.result),
        }


@dataclass(frozen=True)
class SendRowView:
    """One recipient's follow-up row, as a page may print it.

    Slot, state, reason and the follow-up's own statuses. No phone, no name, no
    code, no uuid, no message id and no digest an operator would have to copy.
    """

    slot: int
    group: str
    status: str
    reason: str | None
    attempt_count: int
    claimed_at: datetime | None
    answered_at: datetime | None
    delivered_at: datetime | None
    read_at: datetime | None
    failed_at: datetime | None
    contradiction_count: int

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "slot": self.slot,
            "group": self.group,
            "status": self.status,
            "reason": self.reason,
            "attempt_spent": bool(self.attempt_count),
            "claimed_at": self.claimed_at.isoformat() if self.claimed_at else None,
            "answered_at": self.answered_at.isoformat() if self.answered_at else None,
            "delivered_at": self.delivered_at.isoformat() if self.delivered_at else None,
            "read_at": self.read_at.isoformat() if self.read_at else None,
            "failed_at": self.failed_at.isoformat() if self.failed_at else None,
            "contradictions": self.contradiction_count,
        }


def _approval(row: EasyWeekVoucherFollowupApproval) -> StoredApproval:
    return StoredApproval(
        id=int(row.id),
        action=str(row.action),
        preview_id=int(row.preview_id),
        preview_version=int(row.preview_version),
        source_batch_id=int(row.source_batch_id),
        campaign_run_id=int(row.campaign_run_id),
        company_id=int(row.company_id),
        composition_digest=str(row.composition_digest),
        selected_groups=tuple(row.selected_groups or ()),
        min_interval_seconds=int(row.min_interval_seconds),
        approved_recipient_count=int(row.approved_recipient_count),
        recipient_digest=str(row.recipient_digest),
        offered_source_item_ids=(
            None
            if row.offered_source_item_ids is None
            else tuple(sorted(int(value) for value in row.offered_source_item_ids))
        ),
        source_frozen_digest=str(row.source_frozen_digest),
        source_request_schema_version=str(row.source_request_schema_version),
        source_stop_generation=int(row.source_stop_generation or 0),
        template_code=str(row.template_code),
        meta_template_name=str(row.meta_template_name),
        template_language=str(row.template_language),
        template_category=str(row.template_category),
        template_parameter_order=tuple(row.template_parameter_order or ()),
        template_body_digest=str(row.template_body_digest),
        contract_version=str(row.contract_version),
        failure_policy_version=str(row.failure_policy_version),
        sender_digest=str(row.sender_digest),
        principal=str(row.principal),
        session_fingerprint=str(row.session_fingerprint),
        nonce=str(row.nonce),
        plan_signature=str(row.plan_signature),
        issued_at=row.issued_at,
        expires_at=row.expires_at,
        status=str(row.status),
    )


def _run(row: EasyWeekVoucherFollowupRun) -> StoredRun:
    return StoredRun(
        id=int(row.id),
        approval_id=int(row.approval_id),
        preview_id=int(row.preview_id),
        preview_version=int(row.preview_version),
        source_batch_id=int(row.source_batch_id),
        campaign_run_id=int(row.campaign_run_id),
        company_id=int(row.company_id),
        composition_digest=str(row.composition_digest),
        principal=str(row.principal),
        status=str(row.status),
        planned_count=int(row.planned_count or 0),
        attempts=int(row.attempts or 0),
        lease_owner=row.lease_owner,
        lease_expires_at=row.lease_expires_at,
        stop_requested_at=row.stop_requested_at,
        stop_requested_by=row.stop_requested_by,
        queued_at=row.queued_at,
        started_at=row.started_at,
        finished_at=row.finished_at,
        outcome_code=row.outcome_code,
        reason_codes=tuple(str(value) for value in (row.reason_codes or ())),
        result=dict(row.result or {}),
    )


def _send_view(row: EasyWeekVoucherFollowupSend) -> SendRowView:
    return SendRowView(
        slot=int(row.source_slot),
        group=str(row.group_code),
        status=str(row.status),
        reason=row.reason_code,
        attempt_count=int(row.attempt_count or 0),
        claimed_at=row.claimed_at,
        answered_at=row.answered_at,
        delivered_at=row.delivered_at,
        read_at=row.read_at,
        failed_at=row.failed_at,
        contradiction_count=int(row.contradiction_count or 0),
    )


# ---------------------------------------------------------------------------
# The offer
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PlanOffer:
    """What the server offers the browser, or the named reasons it offers nothing."""

    ready: bool
    reasons: tuple[str, ...] = ()
    approval: StoredApproval | None = None
    # The rows the offer covers, for the screen. Slots and reasons only.
    rows: tuple[tuple[int, str], ...] = ()

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "ready": self.ready,
            "reasons": list(self.reasons),
            "approval": self.approval.as_safe_dict() if self.approval is not None else None,
            "plan_signature": self.approval.plan_signature if self.approval is not None else None,
            "slots": [int(slot) for slot, _digest in self.rows],
        }


async def included_preview_rows(
    session: AsyncSession,
    *,
    preview_id: int,
) -> list[EasyWeekVoucherFollowupPreviewRow]:
    """Every INCLUDED row of one stored preview version, in slot order.

    The composition comes from the stored snapshot and from nothing a request
    can name: §46.8 is explicit that a browser may not supply a recipient list,
    a digest or a count that is then used.
    """
    return list(
        (
            await session.execute(
                select(EasyWeekVoucherFollowupPreviewRow)
                .where(EasyWeekVoucherFollowupPreviewRow.preview_id == int(preview_id))
                .where(EasyWeekVoucherFollowupPreviewRow.decision == FOLLOWUP_ROW_INCLUDED)
                .order_by(EasyWeekVoucherFollowupPreviewRow.source_slot.asc())
            )
        ).scalars()
    )


async def unsendable_source_items(
    session: AsyncSession,
    *,
    source_batch_id: int,
) -> dict[int, str]:
    """``{source_item_id: reason}`` for recipients whose attempt is accounted for.

    Read from the single-attempt key's own rows, so the answer is exactly what
    the database would refuse: a spent attempt, or a terminal tombstone. It is a
    courtesy for the screen and for the confirmation's row-by-row decision — the
    guarantee is the partial unique indexes, not this read.
    """
    rows = (
        await session.execute(
            select(EasyWeekVoucherFollowupSend.source_item_id, EasyWeekVoucherFollowupSend.status).where(
                EasyWeekVoucherFollowupSend.source_batch_id == int(source_batch_id)
            )
        )
    ).all()
    found: dict[int, str] = {}
    for item_id, status in rows:
        if not ids.blocks_further_attempt(str(status)):
            continue
        reason = ids.TERMINALLY_STOPPED if str(status) == FOLLOWUP_SEND_STOPPED else ids.ATTEMPT_ALREADY_USED
        # A tombstone is the stronger statement and must not be overwritten by a
        # spent attempt of another row of the same person.
        if found.get(int(item_id)) != ids.TERMINALLY_STOPPED:
            found[int(item_id)] = reason
    stopped = await session.scalars(
        select(EasyWeekVoucherFollowupScheduleItem.source_item_id)
        .join(
            EasyWeekVoucherFollowupSchedule,
            EasyWeekVoucherFollowupSchedule.id == EasyWeekVoucherFollowupScheduleItem.schedule_id,
        )
        .where(
            EasyWeekVoucherFollowupSchedule.source_batch_id == int(source_batch_id),
            EasyWeekVoucherFollowupSchedule.stopped_at.is_not(None),
        )
    )
    found.update((int(item_id), ids.TERMINALLY_STOPPED) for item_id in stopped)
    return found


async def store_approval(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    principal: OpsPrincipal,
    stored_preview: preview_module.StoredPreview,
    gate: preview_module.BatchGate,
    offered: Sequence[tuple[int, int, str]],
    now: datetime,
    ttl: timedelta = ids.PLAN_MAX_AGE,
) -> StoredApproval:
    """Write the immutable offer. Only ever called for a plan that was READY.

    ``offered`` is the SENDABLE subset — ``(source_item_id, slot,
    entitlement_digest)`` for each row this offer actually covers, with every
    row that could not be sent to when the plan was built left out. Three things
    are derived from it and all three are part of the signature:

    * ``approved_recipient_count`` — the number the operator confirms, because
      it is the number of messages pressing the button can produce;
    * ``recipient_digest`` — a digest over those rows' slots and entitlements, so
      the same number of DIFFERENT people is refused;
    * ``offered_source_item_ids`` — their identities, so a confirmation can only
      ever narrow the set rather than regain a row that became eligible since.

    Deriving all three from one argument is the point: the earlier version took
    the count from the sendable subset and the digest from every included row of
    the preview, and that mismatch is what let a confirmation widen.

    ``expires_at`` is derived from when the plan was ISSUED, so queueing or a
    slow browser cannot extend the window.
    """
    moment = now
    async with session_maker() as session:
        async with session.begin():
            row = EasyWeekVoucherFollowupApproval(
                action=FOLLOWUP_ACTION_SEND,
                preview_id=int(stored_preview.preview_id),
                preview_version=int(stored_preview.version),
                source_batch_id=int(stored_preview.batch_id),
                campaign_run_id=int(gate.campaign_run_id or 0),
                company_id=int(gate.company_id or 0),
                location_uuid=gate.location_uuid,
                source_request_schema_version=str(gate.schema_version),
                source_frozen_digest=str(gate.frozen_digest),
                source_stop_generation=int(gate.stop_generation),
                composition_digest=str(stored_preview.composition_digest),
                selected_groups=list(stored_preview.selected_groups),
                min_interval_seconds=int(stored_preview.min_interval_seconds),
                approved_recipient_count=len(offered),
                recipient_digest=recipient_digest_for_rows(
                    [(int(slot), str(digest)) for _item_id, slot, digest in offered]
                ),
                offered_source_item_ids=sorted(int(item_id) for item_id, _slot, _digest in offered),
                template_code=str(stored_preview.template_code),
                meta_template_name=str(stored_preview.meta_template_name),
                template_language=str(stored_preview.template_language),
                template_category=str(stored_preview.template_category),
                template_parameter_order=list(stored_preview.template_parameter_order),
                template_body_digest=str(stored_preview.template_body_digest),
                contract_version=ids.SEND_CONTRACT_VERSION,
                failure_policy_version=str(stored_preview.failure_policy_version),
                sender_digest=str(gate.sender_digest or ""),
                principal=principal.account,
                session_fingerprint=principal.session_fingerprint,
                identification_limit=principal.identification_limit,
                nonce=secrets.token_hex(16),
                # Filled in below: the signature covers the stored values, so it
                # is computed from the row rather than from the arguments.
                plan_signature="",
                issued_at=moment,
                expires_at=moment + ttl,
                status=FOLLOWUP_APPROVAL_PENDING,
            )
            session.add(row)
            await session.flush()
            row.plan_signature = plan_signature(_approval_material(row))
            await session.flush()
            return _approval(row)


async def load_approval(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    approval_id: int,
) -> StoredApproval | None:
    async with session_maker() as session:
        row = await session.get(EasyWeekVoucherFollowupApproval, int(approval_id))
        return _approval(row) if row is not None else None


# ---------------------------------------------------------------------------
# The confirmation
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ConfirmOutcome:
    """A created/existing run, a proven refusal, or an unresolved commit."""

    run: StoredRun | None
    reasons: tuple[str, ...] = ()
    created: bool = False
    # How many rows were written as planned and how many were refused on the
    # spot because their attempt is already accounted for. §46.5: the actual
    # result may be smaller than the confirmed count and nobody replaces them.
    planned: int = 0
    skipped: int = 0
    uncertain: bool = False

    @property
    def accepted(self) -> bool:
        return self.run is not None


async def confirm_approval(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    approval_id: int,
    presented_signature: str,
    principal: OpsPrincipal,
    confirmed_count: int | None,
    live_contract_matches: bool,
    row_refusals: dict[int, str] | None = None,
    now: datetime | None = None,
) -> ConfirmOutcome:
    """Consume ONE offer and create ONE run with its planned rows, atomically.

    Every refusal happens before any run exists, so a refused confirmation has
    provably started nothing.

    What is checked, and why each one:

    * the approval exists and its stored signature verifies, and the signature
      the client presented is that one. An id is not a capability;
    * it belongs to the account presenting it — another session's offer is not
      this one's to spend;
    * its action is this ledger's one action. An approval can never be spent on
      a different verb than the one the operator read;
    * it has not expired;
    * it is still pending — and if it is not, the run it already became is
      returned instead of an error, because a double click, a retried POST, a
      refresh and a second tab are one event from the operator's point of view;
    * the count the operator confirmed is the approval's own count. It is
      COMPARED, never used, so a browser cannot widen anything by sending it;
    * the message contract and the failure policy are still the ones the
      approval pinned, and the source batch has neither been terminally stopped
      nor stopped again since the plan was built;
    * no other run of this source batch is still in flight. That and the two
      stop reads above happen under the ORIGINAL batch header's row lock, so two
      different approvals racing on one batch resolve against each other instead
      of both passing and queueing two runs with the same recipients;
    * the offer pins the exact rows it covered, and all three of its facts — the
      count, the digest over those rows and their identities — must still agree
      with the stored preview. So the same number of different people is refused,
      and an approval with no pinned offer cannot be confirmed at all.

    Then the rows. Each included preview row becomes a ``planned`` reservation —
    which spends nothing — unless it is refused, in which case it is written as
    ``skipped`` with its reason and **nobody takes its place** (§46.5). Three
    kinds of refusal arrive here:

    * this original recipient's extra attempt is already accounted for — spent in
      an earlier run, or tombstoned by a terminal stop;
    * ``row_refusals``, the caller's local re-check of every condition at
      CONFIRMATION time: §46.5 asks for the eligibility to be proven again here
      and again before the send, and a row that lost consent, identity, its
      group, its interval or its entitlement since the preview is excluded now
      rather than discovered by the executor;
    * the offer did not cover this row at all, which is the one a recipient who
      regained eligibility after the plan was built lands on. They wait for the
      next offer rather than joining this run.

    The first two are pre-reads, and neither is the guarantee: the guarantee is
    the three partial unique indexes plus the locked consent boundary inside the
    claim. The third is not a pre-read at all — it is the offer itself.
    """
    async with session_maker() as session:
        async with session.begin():
            # Which source batch this approval belongs to, so the header can be
            # taken first. Deliberately a SCALAR read and not a whole row: an
            # ORM object loaded before the lock stays in the identity map, and
            # the locked SELECT below would then hand back those STALE
            # attributes rather than what the lock just made visible. That was a
            # real defect — see the comment on the locked read.
            source_batch_id = await session.scalar(
                select(EasyWeekVoucherFollowupApproval.source_batch_id).where(
                    EasyWeekVoucherFollowupApproval.id == int(approval_id)
                )
            )
            if source_batch_id is None:
                return ConfirmOutcome(None, (ids.APPROVAL_UNKNOWN,))
            source_batch_id = int(source_batch_id)

            # The ORIGINAL batch header, which is this phase's one serialiser
            # per source batch. It makes three things atomic that used to be
            # three separate reads: the batch's terminal stop, its stop
            # generation, and the admission of ONE active run. Two different
            # approvals racing here now resolve against each other instead of
            # both passing the busy check and creating two queued runs with the
            # same recipients.
            header = await session.get(EasyWeekVoucherProductionBatch, source_batch_id, with_for_update=True)
            if header is None:
                return ConfirmOutcome(None, (ids.APPROVAL_UNKNOWN,))

            # ``populate_existing`` is load-bearing, not a precaution. A SELECT
            # FOR UPDATE does not refresh an instance SQLAlchemy already holds,
            # so without it this read could return the state from before the
            # lock was granted — which is how a losing confirmation used to see
            # ``pending`` after the winner had consumed the approval, fall
            # through to the admission check and answer ``run=None`` with
            # ``followup_run_already_active`` instead of the run that exists.
            row = (
                await session.execute(
                    select(EasyWeekVoucherFollowupApproval)
                    .where(EasyWeekVoucherFollowupApproval.id == int(approval_id))
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if row is None:
                return ConfirmOutcome(None, (ids.APPROVAL_UNKNOWN,))

            stored = _approval(row)
            expected = plan_signature(_approval_material(row))
            if not stored.plan_signature or not hmac.compare_digest(stored.plan_signature, expected):
                # The row no longer describes the plan this server signed.
                return ConfirmOutcome(None, (ids.APPROVAL_SIGNATURE_INVALID,))
            if not presented_signature or not hmac.compare_digest(str(presented_signature), expected):
                return ConfirmOutcome(None, (ids.APPROVAL_SIGNATURE_INVALID,))
            if stored.action != FOLLOWUP_ACTION_SEND:
                return ConfirmOutcome(None, (ids.APPROVAL_UNKNOWN,))
            if stored.principal != principal.account:
                return ConfirmOutcome(None, (ids.APPROVAL_PRINCIPAL_MISMATCH,))

            if stored.status == FOLLOWUP_APPROVAL_CONSUMED:
                existing = (
                    await session.execute(
                        select(EasyWeekVoucherFollowupRun).where(
                            EasyWeekVoucherFollowupRun.approval_id == int(approval_id)
                        )
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    return ConfirmOutcome(_run(existing), (ids.APPROVAL_ALREADY_CONSUMED,))
                return ConfirmOutcome(None, (ids.APPROVAL_ALREADY_CONSUMED,))

            # Sample after the lock wait; a request's start time is not the
            # time its pending permission is consumed. Explicit ``now`` is
            # retained for deterministic callers/tests.
            moment = now or utcnow()
            if stored.expired_at(moment):
                return ConfirmOutcome(None, (ids.APPROVAL_EXPIRED,))
            if not live_contract_matches:
                return ConfirmOutcome(None, (ids.APPROVAL_CONTRACT_MOVED,))
            if confirmed_count != stored.approved_recipient_count:
                return ConfirmOutcome(None, (ids.APPROVAL_COUNT_UNCONFIRMED,))

            # The SOURCE batch's stop, read under the header lock this
            # transaction already holds. §45.4 makes it terminal on this
            # contract, and §46.5 extends that to the follow-up: nothing resumes
            # it, so a fresh plan is not a way back.
            if await production_ledger.terminal_stop_active_in_session(session, batch_id=stored.source_batch_id):
                return ConfirmOutcome(None, (ids.SOURCE_TERMINAL_STOP,))
            _active, generation = await production_ledger.stop_facts_in_session(
                session, batch_id=stored.source_batch_id
            )
            if int(generation) != stored.source_stop_generation:
                # The original mailing was stopped (or stopped again) after this
                # plan was built, so its author had not seen that stop.
                return ConfirmOutcome(None, (ids.APPROVAL_CONTRACT_MOVED,))

            # Read under the header lock, so two different approvals of this
            # batch cannot both find it free.
            busy = (
                await session.execute(
                    select(EasyWeekVoucherFollowupRun.id)
                    .where(EasyWeekVoucherFollowupRun.source_batch_id == stored.source_batch_id)
                    .where(EasyWeekVoucherFollowupRun.status.in_([FOLLOWUP_RUN_QUEUED, FOLLOWUP_RUN_RUNNING]))
                    .limit(1)
                )
            ).first()
            if busy is not None:
                return ConfirmOutcome(None, (ids.RUN_ALREADY_ACTIVE,))

            # The exact rows this offer covered, pinned on the approval. An
            # approval with no offered set cannot be confirmed: reconstructing
            # one from today's facts is the widening this is here to stop.
            offered_ids = [int(value) for value in (row.offered_source_item_ids or [])]
            if row.offered_source_item_ids is None:
                return ConfirmOutcome(None, (ids.OFFER_UNPROVEN,))

            preview_rows = await included_preview_rows(session, preview_id=stored.preview_id)
            offered_set = set(offered_ids)
            offered_rows = [item for item in preview_rows if int(item.source_item_id) in offered_set]
            if len(offered_rows) != len(offered_set):
                # The preview is immutable, so an offered row that is no longer
                # an included row of it cannot happen — and if it ever does, the
                # offer no longer describes a composition this server can prove.
                return ConfirmOutcome(None, (ids.APPROVAL_CONTRACT_MOVED,))
            if (
                recipient_digest_for_rows(
                    [(int(item.source_slot), str(item.source_entitlement_digest)) for item in offered_rows]
                )
                != stored.recipient_digest
            ):
                # Same count, different people, or the same people under a
                # different entitlement. Either way not the offer that was made.
                return ConfirmOutcome(None, (ids.APPROVAL_CONTRACT_MOVED,))
            if len(offered_rows) != stored.approved_recipient_count:
                return ConfirmOutcome(None, (ids.APPROVAL_CONTRACT_MOVED,))

            # The intervening validation can wait too. Check once more at the
            # mutation boundary, and use this instant for the durable audit.
            moment = now or utcnow()
            if stored.expired_at(moment):
                return ConfirmOutcome(None, (ids.APPROVAL_EXPIRED,))
            row.status = FOLLOWUP_APPROVAL_CONSUMED
            row.consumed_at = moment
            row.updated_at = moment

            run = EasyWeekVoucherFollowupRun(
                approval_id=int(approval_id),
                preview_id=stored.preview_id,
                preview_version=stored.preview_version,
                source_batch_id=stored.source_batch_id,
                campaign_run_id=stored.campaign_run_id,
                company_id=stored.company_id,
                composition_digest=stored.composition_digest,
                principal=principal.account,
                session_fingerprint=principal.session_fingerprint,
                identification_limit=principal.identification_limit,
                status=FOLLOWUP_RUN_QUEUED,
                planned_count=0,
                attempts=0,
                queued_at=moment,
                updated_at=moment,
            )
            # The UNIQUE on ``approval_id`` is what makes this the one run. A
            # second confirmation that got this far concurrently fails here, in
            # PostgreSQL, and its whole transaction rolls back — which is why the
            # approval and the run are written together rather than in two steps.
            session.add(run)
            await session.flush()

            blocked = await unsendable_source_items(session, source_batch_id=stored.source_batch_id)
            refused_now = dict(row_refusals or {})
            planned = 0
            skipped = 0
            for item in preview_rows:
                # A spent attempt or a tombstone is the stronger statement and
                # is reported as such; then this confirmation's own re-check;
                # and last, the offer itself. A row the offer did not cover is
                # written down with that reason rather than planned: §46.5 lets
                # a confirmation only ever NARROW what was offered, so a
                # recipient who regained eligibility after the offer waits for
                # the next one instead of being added to this run.
                refusal = (
                    blocked.get(int(item.source_item_id))
                    or refused_now.get(int(item.source_item_id))
                    or (None if int(item.source_item_id) in offered_set else ids.NOT_OFFERED)
                )
                session.add(
                    EasyWeekVoucherFollowupSend(
                        run_id=int(run.id),
                        source_batch_id=int(item.source_batch_id),
                        source_item_id=int(item.source_item_id),
                        source_slot=int(item.source_slot),
                        campaign_recipient_id=int(item.campaign_recipient_id),
                        easyweek_customer_uuid=item.easyweek_customer_uuid,
                        source_entitlement_digest=str(item.source_entitlement_digest),
                        source_attempted_at=item.source_attempted_at,
                        group_code=str(item.group_code),
                        status=FOLLOWUP_SEND_PLANNED if refusal is None else FOLLOWUP_SEND_SKIPPED,
                        attempt_count=0,
                        reason_code=refusal,
                        template_code=stored.template_code,
                        meta_template_name=stored.meta_template_name,
                        template_language=stored.template_language,
                        template_body_digest=stored.template_body_digest,
                        evidence={},
                        updated_at=moment,
                    )
                )
                if refusal is None:
                    planned += 1
                else:
                    skipped += 1
            run.planned_count = planned
            await session.flush()
            return ConfirmOutcome(_run(run), (), created=True, planned=planned, skipped=skipped)


async def reconcile_confirmation(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    approval_id: int,
    presented_signature: str,
    principal: OpsPrincipal,
    confirmed_count: int | None,
) -> ConfirmOutcome:
    """Read the outcome of an uncertain commit without consuming an approval.

    Absence in a read snapshot is not proof that an interrupted COMMIT failed.
    Only an authenticated, already committed run resolves the uncertainty.
    """
    async with session_maker() as session:
        pair = (
            await session.execute(
                select(EasyWeekVoucherFollowupApproval, EasyWeekVoucherFollowupRun)
                .outerjoin(
                    EasyWeekVoucherFollowupRun,
                    EasyWeekVoucherFollowupRun.approval_id == EasyWeekVoucherFollowupApproval.id,
                )
                .where(EasyWeekVoucherFollowupApproval.id == int(approval_id))
            )
        ).one_or_none()
        if pair is None:
            return ConfirmOutcome(None, (ids.DATABASE_UNAVAILABLE,), uncertain=True)
        row, run = pair
        stored = _approval(row)
        expected = plan_signature(_approval_material(row))
        if (
            not stored.plan_signature
            or not hmac.compare_digest(stored.plan_signature, expected)
            or not presented_signature
            or not hmac.compare_digest(str(presented_signature), expected)
        ):
            return ConfirmOutcome(None, (ids.APPROVAL_SIGNATURE_INVALID,))
        if stored.action != FOLLOWUP_ACTION_SEND:
            return ConfirmOutcome(None, (ids.APPROVAL_UNKNOWN,))
        if stored.principal != principal.account:
            return ConfirmOutcome(None, (ids.APPROVAL_PRINCIPAL_MISMATCH,))
        if confirmed_count != stored.approved_recipient_count:
            return ConfirmOutcome(None, (ids.APPROVAL_COUNT_UNCONFIRMED,))
        if stored.status != FOLLOWUP_APPROVAL_CONSUMED or run is None:
            return ConfirmOutcome(None, (ids.DATABASE_UNAVAILABLE,), uncertain=True)
        return ConfirmOutcome(_run(run), (ids.APPROVAL_ALREADY_CONSUMED,))


async def run_for_approval(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    approval_id: int,
) -> StoredRun | None:
    async with session_maker() as session:
        row = (
            await session.execute(
                select(EasyWeekVoucherFollowupRun).where(EasyWeekVoucherFollowupRun.approval_id == int(approval_id))
            )
        ).scalar_one_or_none()
        return _run(row) if row is not None else None


async def load_run(session_maker: async_sessionmaker[AsyncSession], *, run_id: int) -> StoredRun | None:
    async with session_maker() as session:
        row = await session.get(EasyWeekVoucherFollowupRun, int(run_id))
        return _run(row) if row is not None else None


async def latest_run_for_batch(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    source_batch_id: int,
) -> StoredRun | None:
    """The newest run of this original mailing, for the status screen."""
    async with session_maker() as session:
        row = (
            await session.execute(
                select(EasyWeekVoucherFollowupRun)
                .where(EasyWeekVoucherFollowupRun.source_batch_id == int(source_batch_id))
                .order_by(EasyWeekVoucherFollowupRun.id.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        return _run(row) if row is not None else None


async def send_rows(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    run_id: int,
) -> tuple[SendRowView, ...]:
    async with session_maker() as session:
        rows = (
            await session.execute(
                select(EasyWeekVoucherFollowupSend)
                .where(EasyWeekVoucherFollowupSend.run_id == int(run_id))
                .order_by(EasyWeekVoucherFollowupSend.source_slot.asc())
            )
        ).scalars()
        return tuple(_send_view(row) for row in rows)


# ---------------------------------------------------------------------------
# The executor's hold on a run
# ---------------------------------------------------------------------------


async def claim_next_run(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    owner: str,
    now: datetime | None = None,
    lease: timedelta = ids.LEASE,
) -> StoredRun | None:
    """Take ownership of the oldest queued run, or answer ``None``.

    ``FOR UPDATE SKIP LOCKED`` plus a compare-and-set on ``status``: two
    executors — which the supported topology does not have, and which a
    mis-deploy can still produce — cannot both take the same run, and the loser
    moves on rather than blocking.

    Only ``queued`` runs are eligible. An ``interrupted`` one is never picked up
    again.
    """
    moment = now or utcnow()
    async with session_maker() as session:
        async with session.begin():
            row = (
                await session.execute(
                    select(EasyWeekVoucherFollowupRun)
                    .where(EasyWeekVoucherFollowupRun.status == FOLLOWUP_RUN_QUEUED)
                    .order_by(EasyWeekVoucherFollowupRun.id.asc())
                    .limit(1)
                    .with_for_update(skip_locked=True)
                )
            ).scalar_one_or_none()
            if row is None:
                return None
            row.status = FOLLOWUP_RUN_RUNNING
            row.lease_owner = owner
            row.lease_expires_at = moment + lease
            row.started_at = row.started_at or moment
            row.attempts = int(row.attempts or 0) + 1
            row.updated_at = moment
            await session.flush()
            return _run(row)


async def renew_lease(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    run_id: int,
    owner: str,
    lease: timedelta = ids.LEASE,
    now: datetime | None = None,
) -> bool:
    moment = now or utcnow()
    async with session_maker() as session:
        async with session.begin():
            row = (
                await session.execute(
                    select(EasyWeekVoucherFollowupRun)
                    .where(EasyWeekVoucherFollowupRun.id == int(run_id))
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if row is None or row.status != FOLLOWUP_RUN_RUNNING or row.lease_owner != owner:
                return False
            row.lease_expires_at = moment + lease
            row.updated_at = moment
            await session.flush()
            return True


async def finish_run(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    run_id: int,
    owner: str | None,
    status: str,
    outcome_code: str | None,
    reason_codes: Sequence[str] = (),
    result: dict[str, Any] | None = None,
    now: datetime | None = None,
) -> StoredRun | None:
    """Record a terminal outcome, once.

    Refuses to move a run that is already finished: a late writer must not
    overwrite what an earlier one proved, and in particular must not replace an
    ``interrupted`` row — whose whole meaning is "a human has to look" — with a
    tidier-looking one. A run an operator stopped stays ``stopped``.
    """
    moment = now or utcnow()
    async with session_maker() as session:
        async with session.begin():
            row = (
                await session.execute(
                    select(EasyWeekVoucherFollowupRun)
                    .where(EasyWeekVoucherFollowupRun.id == int(run_id))
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if row is None:
                return None
            if row.status in FOLLOWUP_RUN_TERMINAL:
                return _run(row)
            if owner is not None and row.lease_owner not in (None, owner):
                return _run(row)
            # An operator's stop outranks whatever the executor would have
            # called this run: the decision is theirs and it is terminal.
            row.status = FOLLOWUP_RUN_STOPPED if row.stop_requested_at is not None else status
            row.outcome_code = outcome_code
            row.reason_codes = list(dict.fromkeys(reason_codes))
            row.result = dict(result or {})
            row.finished_at = moment
            row.lease_owner = None
            row.lease_expires_at = None
            row.updated_at = moment
            await session.flush()
            return _run(row)


async def interrupt_abandoned_runs(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    now: datetime | None = None,
    include_all_running: bool = False,
) -> list[StoredRun]:
    """Mark runs whose executor is gone as ``interrupted``. Never ``queued``.

    Two callers, one transition: the executor at START-UP, where the supported
    topology (one API, one dedicated executor, no rolling deploy) means a
    ``running`` row belongs to a process that died; and the executor's own loop,
    for a lease that expired while it was up.

    Every ``claimed`` row of such a run becomes ``unknown`` in the same pass.
    That is the honest reading: the attempt was spent before the POST, so the
    message may be on its way to a real person and nothing may retry it.
    """
    moment = now or utcnow()
    interrupted: list[StoredRun] = []
    async with session_maker() as session:
        async with session.begin():
            rows = list(
                (
                    await session.execute(
                        select(EasyWeekVoucherFollowupRun)
                        .where(EasyWeekVoucherFollowupRun.status == FOLLOWUP_RUN_RUNNING)
                        .order_by(EasyWeekVoucherFollowupRun.id.asc())
                        .with_for_update(skip_locked=True)
                    )
                )
                .scalars()
                .all()
            )
            for row in rows:
                lease_over = row.lease_expires_at is not None and row.lease_expires_at <= moment
                if not include_all_running and not lease_over:
                    continue
                await _resolve_claimed_locked(session, run_id=int(row.id), now=moment)
                row.status = FOLLOWUP_RUN_INTERRUPTED
                row.outcome_code = ids.RUN_INTERRUPTED
                row.reason_codes = [ids.RUN_INTERRUPTED]
                row.finished_at = moment
                row.lease_owner = None
                row.lease_expires_at = None
                row.updated_at = moment
                await session.flush()
                interrupted.append(_run(row))
    return interrupted


async def _resolve_claimed_locked(session: AsyncSession, *, run_id: int, now: datetime) -> int:
    """Turn every still-``claimed`` row of this run into an honest ``unknown``.

    Inside a transaction that already holds the run row, which is the order
    every writer here uses. The attempt stays spent — that is the whole point —
    and the row keeps its intent, its route and its moment so a later
    reconciliation has something exact to work from.
    """
    rows = list(
        (
            await session.execute(
                select(EasyWeekVoucherFollowupSend)
                .where(EasyWeekVoucherFollowupSend.run_id == int(run_id))
                .where(EasyWeekVoucherFollowupSend.status == FOLLOWUP_SEND_CLAIMED)
                .order_by(EasyWeekVoucherFollowupSend.id.asc())
                .with_for_update()
            )
        )
        .scalars()
        .all()
    )
    for row in rows:
        row.status = FOLLOWUP_SEND_UNKNOWN
        row.reason_code = ids.META_UNKNOWN
        row.answered_at = now
        row.updated_at = now
        row.evidence = {**dict(row.evidence or {}), "unknown_cause": "executor_interrupted"}
    if rows:
        await session.flush()
    return len(rows)


async def resolve_claimed_as_unknown(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    run_id: int,
    now: datetime | None = None,
) -> int:
    """The same transition, for a caller that holds no transaction."""
    moment = now or utcnow()
    async with session_maker() as session:
        async with session.begin():
            await session.execute(
                select(EasyWeekVoucherFollowupRun).where(EasyWeekVoucherFollowupRun.id == int(run_id)).with_for_update()
            )
            return await _resolve_claimed_locked(session, run_id=int(run_id), now=moment)


# ---------------------------------------------------------------------------
# The terminal stop
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class StopOutcome:
    """What a terminal stop did. Always durable, even when it stopped nobody."""

    applied: bool
    reason: str | None = None
    run_id: int | None = None
    tombstoned: int = 0
    # Rows this stop did not have to tombstone because another run already
    # accounts for that recipient — a spent attempt or its own tombstone. Kept
    # apart from ``tombstoned`` so a report never overstates what this press did.
    already_accounted: int = 0
    already_stopped: bool = False

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "applied": self.applied,
            "reason": self.reason,
            "run_id": self.run_id,
            "tombstoned": self.tombstoned,
            "already_accounted": self.already_accounted,
            "already_stopped": self.already_stopped,
        }


async def request_terminal_stop(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    run_id: int,
    requested_by: str,
    now: datetime | None = None,
) -> StopOutcome:
    """Stop this run for good and tombstone every row it has not started.

    Terminal by contract. Nothing clears it: a new confirmation, a refresh, a
    restart and a recomputation all find the tombstones in the single-attempt
    key and are refused for exactly those recipients (§46.7). Rows that were
    already claimed keep their own state — an attempt that may have reached Meta
    is not something a stop can pretend to cancel.

    Allowed while the run is queued, running or already finished, and with the
    fence closed: those are exactly the moments an operator wants it. Pressing
    it twice is reported as such rather than as an error.

    Takes the ORIGINAL batch header, then the run row, then its send rows —
    this phase's one order, shared with the confirmation and the claim. The
    header is what makes the read below authoritative: no claim of this batch
    can commit while this stop holds it, so "which recipients does another run
    already account for" cannot change under this transaction.
    """
    moment = now or utcnow()
    async with session_maker() as session:
        async with session.begin():
            # A SCALAR read, for the same reason as in the confirmation: a whole
            # row loaded before the lock would be handed back unchanged by the
            # locked SELECT below. That was the defect this guards — the stop
            # read ``queued`` with no lease, an executor claimed the run and
            # made it ``running``, and the stop then wrote ``stopped`` over
            # it and violated ``ck_ew_followup_run_lease_only_while_running``,
            # rolling the whole stop back and leaving ``stop_requested_at`` NULL.
            source_batch_id = await session.scalar(
                select(EasyWeekVoucherFollowupRun.source_batch_id).where(EasyWeekVoucherFollowupRun.id == int(run_id))
            )
            if source_batch_id is None:
                return StopOutcome(False, ids.APPROVAL_UNKNOWN)
            header = await session.get(EasyWeekVoucherProductionBatch, int(source_batch_id), with_for_update=True)
            if header is None:
                return StopOutcome(False, ids.APPROVAL_UNKNOWN)

            run = (
                await session.execute(
                    select(EasyWeekVoucherFollowupRun)
                    .where(EasyWeekVoucherFollowupRun.id == int(run_id))
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if run is None:
                return StopOutcome(False, ids.APPROVAL_UNKNOWN)
            already = run.stop_requested_at is not None
            if not already:
                run.stop_requested_at = moment
                run.stop_requested_by = str(requested_by)[:128]
                run.updated_at = moment

            rows = list(
                (
                    await session.execute(
                        select(EasyWeekVoucherFollowupSend)
                        .where(EasyWeekVoucherFollowupSend.run_id == int(run_id))
                        .where(EasyWeekVoucherFollowupSend.status == FOLLOWUP_SEND_PLANNED)
                        .order_by(EasyWeekVoucherFollowupSend.id.asc())
                        .with_for_update()
                    )
                )
                .scalars()
                .all()
            )
            # Which of these recipients another run has already accounted for.
            # A tombstone and a spent attempt both occupy the single-attempt key,
            # so writing a SECOND tombstone for the same source identity would
            # violate a partial unique index — and that used to abort the whole
            # transaction, losing the stop itself. The stop is the operator's
            # decision and must survive, so such a row is recorded as already
            # accounted for instead: the recipient is just as unreachable, by
            # the other run's row.
            accounted = await unsendable_source_items(session, source_batch_id=int(run.source_batch_id))
            tombstoned = 0
            already_elsewhere = 0
            for row in rows:
                existing = accounted.get(int(row.source_item_id))
                if existing is not None:
                    row.status = FOLLOWUP_SEND_SKIPPED
                    row.reason_code = existing
                    row.updated_at = moment
                    already_elsewhere += 1
                    continue
                row.status = FOLLOWUP_SEND_STOPPED
                row.reason_code = ids.TERMINALLY_STOPPED
                row.stopped_at = moment
                row.updated_at = moment
                tombstoned += 1
            # A run that has nothing left to do is finished here, so a stopped
            # run never sits in ``queued`` waiting for an executor that would
            # only find tombstones. A RUNNING one is left to its executor, which
            # checks the stop before each claim and finishes the run itself.
            if run.status == FOLLOWUP_RUN_QUEUED:
                run.status = FOLLOWUP_RUN_STOPPED
                run.outcome_code = ids.RUN_STOPPED
                run.reason_codes = [ids.RUN_STOPPED]
                run.finished_at = moment
                run.lease_owner = None
                run.lease_expires_at = None
            await session.flush()
            return StopOutcome(
                True,
                None,
                run_id=int(run_id),
                tombstoned=tombstoned,
                already_accounted=already_elsewhere,
                already_stopped=already,
            )


# ---------------------------------------------------------------------------
# The claim — the attempt boundary
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GuardVerdict:
    """What the claim-time local re-check concluded. Eligible, or why not."""

    eligible: bool
    reason: str | None = None
    group_code: str | None = None
    unknown: bool = False


@dataclass(frozen=True)
class ClaimOutcome:
    """Whether this row's one attempt is now spent, or the reason it is not."""

    granted: bool
    reason: str | None = None
    send_id: int | None = None
    intent_uuid: str | None = None
    # True when the refusal is the run's terminal stop, which the executor reads
    # as "stop the whole run" rather than "skip this row".
    stopped: bool = False
    unknown: bool = False


async def occupied_reason(session: AsyncSession, row: EasyWeekVoucherFollowupSend) -> str | None:
    """Check all three one-attempt keys under the source batch lock."""
    status = await session.scalar(
        select(EasyWeekVoucherFollowupSend.status)
        .where(
            EasyWeekVoucherFollowupSend.status.in_(FOLLOWUP_SEND_BLOCKING_STATUSES),
            or_(
                and_(
                    EasyWeekVoucherFollowupSend.source_batch_id == row.source_batch_id,
                    or_(
                        EasyWeekVoucherFollowupSend.source_slot == row.source_slot,
                        EasyWeekVoucherFollowupSend.easyweek_customer_uuid == row.easyweek_customer_uuid,
                    ),
                ),
                EasyWeekVoucherFollowupSend.source_entitlement_digest == row.source_entitlement_digest,
            ),
        )
        .limit(1)
    )
    if status is None:
        return None
    return ids.TERMINALLY_STOPPED if status == FOLLOWUP_SEND_STOPPED else ids.ATTEMPT_ALREADY_USED


async def spend_attempt(
    session: AsyncSession,
    row: EasyWeekVoucherFollowupSend,
    *,
    moment: datetime,
    sender_digest: str,
    recipient_digest: str,
    consent_fingerprint: str,
) -> ClaimOutcome:
    """Shared durable attempt boundary. Caller owns header, consent and authorization locks."""
    reason = await occupied_reason(session, row)
    if reason:
        return ClaimOutcome(False, reason)
    intent = uuid_module.uuid4()
    row.status = FOLLOWUP_SEND_CLAIMED
    row.attempt_count = 1
    row.intent_uuid = intent
    row.claimed_at = moment
    row.reason_code = None
    row.sender_digest = sender_digest
    row.recipient_digest = recipient_digest
    row.consent_fingerprint = consent_fingerprint
    row.updated_at = moment
    session.add(row)
    await session.flush()
    return ClaimOutcome(True, None, send_id=int(row.id), intent_uuid=str(intent))


async def claim_send(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    run_id: int,
    send_id: int,
    owner: str,
    address: str,
    easyweek_customer_uuid: uuid_module.UUID | None,
    expected_consent_fingerprint: str,
    sender_digest: str,
    recipient_digest: str,
    source_batch_id: int,
    final_guard: Callable[[AsyncSession], Awaitable[GuardVerdict]] | None = None,
    now: datetime | None = None,
) -> ClaimOutcome:
    """Spend this original recipient's ONE extra attempt, before the POST.

    This is the attempt boundary. In one committed transaction it:

    1. takes the ORIGINAL batch header's row lock and reads that batch's
       terminal stop under it. This is the lock
       :func:`...easyweek_voucher_production.ledger.request_stop` takes first,
       so an operator stopping the original mailing and this claim are
       serialised by PostgreSQL rather than by two reads that can interleave:
       once ``request_stop`` has committed, this read sees it and the claim is
       refused; once this claim has committed, the stop waits for it and finds
       the attempt already spent. Reading the stop without this lock was the
       defect — a claim could prove "no stop", a stop could commit and be
       reported to the operator, and the attempt would then be spent anyway;
    2. re-proves the consent boundary under the consent ADDRESS locks, through
       :func:`...whatsapp_consent.recheck_consent_boundary` — so a durable
       refusal, a durable unresolved inbound message, an address set that moved
       or a consent decision that landed and was answered since the re-check all
       refuse here, and a STOP that commits before this point produces zero Meta
       requests;
    3. re-reads the run under its row lock and refuses if the operator stopped
       it or if this executor no longer holds the lease;
    4. re-proves the remaining LOCAL conditions through ``final_guard``, inside
       this transaction and after every lock has been granted. Waiting for a
       lock is waiting, and the caller's last local pass describes the world
       before that wait;
    5. moves this row to ``claimed`` with ``attempt_count = 1``, a durable
       intent and the frozen route.

    The three partial unique indexes make step 5 atomic against everything this
    function cannot see: a second executor, a second run, another preview
    version, another template, a duplicate card. One of the two transactions
    wins and the other's INSERT or UPDATE violates the index.

    No network call happens inside it, and the caller is expected to commit this
    and only then make its one request.
    """
    moment = now or utcnow()
    async with session_maker() as session:
        async with session.begin():
            # 1. The ORIGINAL batch header first, which is this phase's
            #    serialiser against the primary mailing's own stop and claims.
            #    Header-before-consent is the order the existing status/inbound
            #    path already uses, so adding it here introduces no inversion.
            header = await session.get(EasyWeekVoucherProductionBatch, int(source_batch_id), with_for_update=True)
            if header is None:
                return ClaimOutcome(False, ids.APPROVAL_UNKNOWN)
            if await production_ledger.terminal_stop_active_in_session(session, batch_id=int(source_batch_id)):
                return ClaimOutcome(False, ids.SOURCE_TERMINAL_STOP, stopped=True)

            # 2. The final consent boundary, with the address locks held.
            guard = await recheck_consent_boundary(
                session,
                phone=address,
                expected_fingerprint=expected_consent_fingerprint,
                easyweek_customer_uuid=easyweek_customer_uuid,
            )
            if not guard.allowed:
                return ClaimOutcome(False, ids.CONSENT_MOVED)

            # 3. The run, under its own row lock.
            run = (
                await session.execute(
                    select(EasyWeekVoucherFollowupRun)
                    .where(EasyWeekVoucherFollowupRun.id == int(run_id))
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if run is None:
                return ClaimOutcome(False, ids.APPROVAL_UNKNOWN)
            if run.stop_requested_at is not None:
                return ClaimOutcome(False, ids.RUN_STOPPED, stopped=True)
            if run.status != FOLLOWUP_RUN_RUNNING or run.lease_owner != owner:
                return ClaimOutcome(False, ids.CLAIM_LEASE_LOST)

            # 4. The row itself.
            row = (
                await session.execute(
                    select(EasyWeekVoucherFollowupSend)
                    .where(EasyWeekVoucherFollowupSend.id == int(send_id))
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if row is None or row.run_id != int(run_id):
                return ClaimOutcome(False, ids.APPROVAL_UNKNOWN)
            if row.status != FOLLOWUP_SEND_PLANNED:
                # Somebody else already accounted for this attempt: another
                # executor, a stop, or this very row in an earlier pass.
                return ClaimOutcome(False, ids.ATTEMPT_ALREADY_USED)

            # The remaining LOCAL conditions, re-proven inside this
            #    transaction, after every lock has been granted.
            #
            #    This is the fix for a confirmed defect, and it is the reason
            #    the guard runs here rather than before the claim. The caller's
            #    last local pass finishes before this transaction opens, and
            #    this transaction can then WAIT — on the batch header, on a
            #    consent address — for as long as another writer holds it.
            #    Everything local the caller had proven is a statement about a
            #    snapshot taken before that wait: a customer reply processed, a
            #    template switched off, a read receipt moving the row out of the
            #    selected groups, an identity reassigned. The consent
            #    fingerprint is a version of CONSENT and of nothing else, so it
            #    cannot stand in for any of them.
            #
            #    Local reads only, so nothing external runs under these locks,
            #    and bounded: it is the same per-row check the caller ran.
            if final_guard is not None:
                verdict = await final_guard(session)
                if not verdict.eligible:
                    return ClaimOutcome(False, verdict.reason or ids.CONSENT_MOVED)

            if await source_schedule_stopped_at(session, source_item_id=row.source_item_id) is not None:
                return ClaimOutcome(False, ids.TERMINALLY_STOPPED)
            return await spend_attempt(
                session,
                row,
                moment=moment,
                sender_digest=str(sender_digest),
                recipient_digest=str(recipient_digest),
                consent_fingerprint=guard.fingerprint,
            )


async def record_send_outcome(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    send_id: int,
    status: str,
    reason_code: str | None,
    provider_message_id: str | None = None,
    http_status: int | None = None,
    scheduled_cooldown_until: datetime | None = None,
    scheduled_post_started: bool = False,
    received_at: datetime | None = None,
    now: datetime | Callable[[], datetime] | None = None,
) -> str:
    """Write down what the one external request turned out to be.

    Separate from the claim, and deliberately so: the claim is the commit before
    the POST and this is the commit after it. A process that dies between them
    leaves a ``claimed`` row, which the next sweep turns into ``unknown`` —
    never back into something another pass could send.

    Takes the message identifier's advisory lock first when there is one, which
    is the same lock the callback path takes before it looks for the row. That
    is what lets a status callback that overtook this commit be bound to this
    row afterwards instead of being lost.

    Never downgrades. A row that a callback has already moved to ``delivered``
    or ``read`` keeps it: the answer to the POST is older news than a delivery
    receipt, and §46.3's precedence is that a success is not rolled back.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import callbacks as callbacks_module
    from altegio_bot.campaigns.easyweek_voucher_followup import late_receipts
    from altegio_bot.campaigns.easyweek_voucher_production import chatwoot_notes

    def reading() -> datetime:
        return now() if callable(now) else now or utcnow()

    # Two different facts, and conflating them stamped a local row as of a
    # moment before the event it was written about had even arrived.
    # ``answered`` is the provider's answer — when the transport read the status
    # line — and it belongs to the ledger and to the Ops response time.
    answered = received_at or reading()
    async with session_maker() as session:
        async with session.begin():
            if scheduled_cooldown_until is not None:
                schedule_id = await session.scalar(
                    select(EasyWeekVoucherFollowupScheduleItem.schedule_id)
                    .join(
                        EasyWeekVoucherFollowupSend,
                        EasyWeekVoucherFollowupSend.schedule_item_id == EasyWeekVoucherFollowupScheduleItem.id,
                    )
                    .where(EasyWeekVoucherFollowupSend.id == send_id)
                )
                if schedule_id is not None:
                    # Persist the instruction even if a callback or a recovery
                    # already superseded the outcome of this individual POST.
                    await schedule_cooldown.extend(session, schedule_id, scheduled_cooldown_until)
            if provider_message_id:
                await callbacks_module.lock_followup_message(session, str(provider_message_id))
            row = (
                await session.execute(
                    select(EasyWeekVoucherFollowupSend)
                    .where(EasyWeekVoucherFollowupSend.id == int(send_id))
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if row is None:
                return "missing"
            # ``local`` is when THIS process actually writes, and every local
            # projection, binding and reconciliation is stamped with it: a
            # signed callback can reach the inbox between the status line and
            # the body that finally supplies the message ID. It is read HERE,
            # after the pool has handed over a connection and after the locks
            # this transaction waited on, because the receipt grace below is a
            # statement about the write and not about the moment accounting
            # began. Read before the wait, a write that landed two seconds past
            # the grace decided the journal recheck as if it were still inside
            # it, and a signed failure that arrived meanwhile was never looked
            # for at all.
            local = reading()
            # Recovery can run while this very call is awaiting its answer.
            # Only a handoff this row actually granted can complete that
            # recovered attempt. Never reinterpret historical unknowns, replace
            # a previous response, overwrite another ID or demote a receipt.
            recovered_in_flight = (
                scheduled_post_started
                and row.schedule_item_id is not None
                and row.status == FOLLOWUP_SEND_UNKNOWN
                and row.answered_at is None
                and row.provider_message_id is None
                and row.evidence.get(ids.SCHEDULED_POST_ADMITTED) is True
            )
            if row.status != FOLLOWUP_SEND_CLAIMED and not recovered_in_flight:
                return "superseded"
            check_journal = (
                provider_message_id is not None
                and scheduled_post_started
                and row.schedule_item_id is not None
                and row.claimed_at is not None
                and local >= row.claimed_at + ids.SCHEDULED_RECEIPT_GRACE
            )
            if check_journal:
                row.evidence = {**row.evidence, ids.SCHEDULED_RECEIPT_RECHECK: True}
            row.status = status
            row.reason_code = reason_code
            row.provider_message_id = provider_message_id
            row.http_status = http_status
            row.answered_at = answered
            row.updated_at = local
            await session.flush()
            if provider_message_id:
                # §46.3's early-callback binding, under the identifier lock this
                # transaction already holds: a status that arrived before this
                # commit is bound now rather than dropped.
                await callbacks_module.bind_unmatched_locked(
                    session,
                    send_row=row,
                    provider_message_id=str(provider_message_id),
                    now=local,
                )
            if status == FOLLOWUP_SEND_ACCEPTED and provider_message_id:
                # §48.4, in the SAME transaction that records the proven
                # acceptance: there is no moment in which a follow-up of a
                # chain-launched mailing was accepted and nothing knows an
                # administrator is owed its context. It writes a copy STATE
                # only — nothing is posted here — and it adds nothing for a
                # batch no chain owns, so no historical mailing is retro-fitted.
                await chatwoot_notes.enqueue_followup_locked(
                    session,
                    send_row=row,
                    provider_message_id=str(provider_message_id),
                    accepted_at=answered,
                )
    if check_journal:
        await late_receipts.reconcile(session_maker, now=local, send_id=send_id)
    return "recorded"


async def run_counters(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    run_id: int,
) -> dict[str, int]:
    """How many rows of this run are in each state. Counts only, no identities."""
    async with session_maker() as session:
        rows = (
            await session.execute(
                select(EasyWeekVoucherFollowupSend.status, func.count())
                .where(EasyWeekVoucherFollowupSend.run_id == int(run_id))
                .group_by(EasyWeekVoucherFollowupSend.status)
            )
        ).all()
        return {str(status): int(count) for status, count in rows}
