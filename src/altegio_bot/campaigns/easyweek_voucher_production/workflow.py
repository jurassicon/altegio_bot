"""One operator confirmation for the whole FREEZE → CREATE → PAY → DELIVER chain (§48.2).

What changed, exactly
---------------------
Nothing about how a stage is authorised. A stage still runs only against an
immutable approval whose digest the executor rebuilds live and re-verifies
before the first claim, still claims per item, still writes per-item outcomes,
still honours STOP and still never retries an external call. What §48.2 replaces
is only WHO says yes to each of the four: for this one scenario the operator
says it once, to the whole chain, and the executor derives each stage's approval
from the row that recorded that single decision.

So the parent authority is a row, not a token
---------------------------------------------
:class:`StoredWorkflow` is what the operator confirmed, written durably before
the launch is acknowledged: the account and session, the branch, the preview,
the exact people by slot and provider UUID, the two sums kept apart, the
product, the issuer, the till, the sender line, the approved message, the
follow-up answer — and one expiry.

The link to a derived stage lives in its own table,
``easyweek_voucher_mailing_workflow_stages``, written in the SAME transaction as
the approval it names. So §48 adds only new tables: the historical approvals
table is not altered, and every code path that reads an approval keeps working
against a schema that predates this phase. A row there is also what stops a
derived approval from being spent by a browser — :func:`dispatch.confirm_stage`
asks first and refuses, because nobody confirmed that stage on its own.

The horizon is not extended, ever
---------------------------------
``expires_at`` is ``authorized_at`` plus the unchanged :data:`PLAN_MAX_AGE` of
§42/§43.4, and :func:`advance` checks it before deriving anything. A chain still
running when it passes stops with ``plan_expired``; continuing takes a readback
and a new explicit decision on the same batch. A long stage is not a reason to
widen it — it is a reason to look at what the stage actually did.

One executor, and what two would cost
-------------------------------------
The supported topology is one API and ONE dedicated executor. :func:`advance`
does not hold a transaction across the HTTP reads a stage plan needs. The
batch admission check inside :func:`operations.confirm_approval` refuses a
second operation on a batch that already has one. If an executor finds the
preview already frozen, it can yield to a concurrent FREEZE only when the
workflow, derived operation and frozen batch all prove the same commit.

A terminal status is not a success
----------------------------------
:func:`advance` moves to the next stage only when the previous one's operation
is ``completed`` with a FULL outcome and the ledger independently says every one
of the authorised slots reached the state the next stage reads from. ``partial``,
``unknown``, ``stopped``, ``refused``, ``expired`` and ``interrupted`` all halt
the chain with the stage and reason that produced them, and halting is terminal:
there is no transition back to ``running`` anywhere in this module.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, ProgrammingError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.campaigns.easyweek_voucher_followup import schedule_authorisation as scheduling
from altegio_bot.campaigns.easyweek_voucher_production import ledger as ledger_module
from altegio_bot.campaigns.easyweek_voucher_production import operations as operations_module
from altegio_bot.campaigns.easyweek_voucher_production import template_contract
from altegio_bot.campaigns.easyweek_voucher_production.authorisation import PLAN_MAX_AGE
from altegio_bot.campaigns.easyweek_voucher_production.identity import (
    APPROVAL_COUNT_UNCONFIRMED,
    APPROVAL_EXPOSURE_UNCONFIRMED,
    APPROVAL_NOT_READY,
    COMPOSITION_DRIFTED,
    COMPOSITION_EMPTY,
    DATABASE_UNAVAILABLE,
    EXECUTOR_UNAVAILABLE,
    KARLSRUHE_COMPANY_ID,
    PLAN_EXPIRED,
    PREVIEW_ALREADY_FROZEN,
    PRODUCTION_DISABLED,
    PRODUCTION_SCOPE,
    RUNTIME_IDENTITY_UNUSABLE,
    STAGE_CREATE,
    STAGE_DELIVER,
    STAGE_FREEZE,
    STAGE_PAY,
    STOP_ACTIVE,
    STOP_TERMINAL,
)
from altegio_bot.campaigns.easyweek_voucher_production.issuer import expected_issuer_fingerprint, pinned_issuer
from altegio_bot.easyweek_voucher_production_contract import NEW_MAILING_SCHEMA_VERSION, new_mailing_contract
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    VOUCHER_PRODUCTION_APPROVAL_CONSUMED,
    VOUCHER_PRODUCTION_OPERATION_COMPLETED,
    VOUCHER_PRODUCTION_OPERATION_QUEUED,
    VOUCHER_PRODUCTION_OPERATION_RUNNING,
    VOUCHER_PRODUCTION_OPERATION_TERMINAL,
    VOUCHER_WORKFLOW_COMPLETED,
    VOUCHER_WORKFLOW_EXPIRED,
    VOUCHER_WORKFLOW_FOLLOWUP_OFF,
    VOUCHER_WORKFLOW_HALTED,
    VOUCHER_WORKFLOW_RUNNING,
    CampaignRun,
    EasyWeekVoucherMailingWorkflow,
    EasyWeekVoucherMailingWorkflowStage,
    EasyWeekVoucherProductionApproval,
    EasyWeekVoucherProductionBatch,
    EasyWeekVoucherProductionOperation,
    WhatsAppSender,
)
from altegio_bot.settings import settings
from altegio_bot.utils import utcnow

logger = logging.getLogger(__name__)

# The chain, in the only order it may happen. The same tuple the manual API
# walks one button at a time; what differs here is who pressed the button.
CHAIN_STAGES: Final = (STAGE_FREEZE, STAGE_CREATE, STAGE_PAY, STAGE_DELIVER)

# Which stage reads the state the previous one leaves behind. Used to ask the
# LEDGER — not the operation's status — whether every authorised slot really
# got there.
_SUCCESSOR: Final[dict[str, str]] = {
    STAGE_FREEZE: STAGE_CREATE,
    STAGE_CREATE: STAGE_PAY,
    STAGE_PAY: STAGE_DELIVER,
}

# A stage report outcome that means "it did the whole of what it said". Anything
# else — ``partial``, ``unknown``, ``stopped``, ``nothing_to_do``, ``refused``,
# ``rejected`` — stops the chain, because none of them is a proven success for
# every authorised slot and §48.2 forbids starting the next stage without one.
_FULL_OUTCOMES: Final = frozenset({"frozen", "applied"})

# Refusals this module adds. Kept in this module rather than in ``identity``
# because they are about the CHAIN, not about a stage: an operator reading one
# needs to know their single confirmation was not accepted, or that the chain it
# started has stopped and will not continue on its own.
CHAIN_IN_FLIGHT: Final = "voucher_chain_already_running"
CHAIN_CONFIRMATION_CONFLICT: Final = "voucher_chain_confirmation_conflict"
CHAIN_PREVIEW_ALREADY_FROZEN: Final = "voucher_chain_preview_already_frozen"
CHAIN_COMPOSITION_UNPROVEN: Final = "voucher_chain_composition_unproven"
CHAIN_FOLLOWUP_UNCHOSEN: Final = "voucher_chain_followup_not_chosen"
CHAIN_FOLLOWUP_UNAVAILABLE: Final = "voucher_chain_followup_unavailable"
CHAIN_FOLLOWUP_TEMPLATE_UNPROVEN: Final = "voucher_chain_followup_template_unproven"
CHAIN_STAGE_NOT_PROVEN: Final = "voucher_chain_stage_not_proven"
CHAIN_DERIVED_STAGE: Final = "voucher_chain_derived_stage_not_operator_confirmed"
CHAIN_SCHEMA_UNSUPPORTED: Final = "voucher_chain_schema_unsupported"
CHAIN_UNKNOWN: Final = "voucher_chain_unknown"


class WorkflowRefused(Exception):
    """A stage cannot be derived from the persisted parent."""


class ChainFollowup(BaseModel):
    """The operator's explicit answer to the follow-up question (§48.3).

    ``off`` is a CHOICE, not the absence of one. There is no default and no
    implicit value: a launch whose body carries no follow-up object is refused,
    because "the page forgot to send it" and "the operator decided against it"
    must never arrive as the same request.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    mode: Literal["off", "delivered_unread", "delivered_unread_or_read"]
    start_days: int | None = Field(default=None, gt=0, lt=365)
    end_days: int | None = Field(default=None, gt=1, le=365)

    @model_validator(mode="after")
    def window_matches_mode(self) -> ChainFollowup:
        if self.mode == VOUCHER_WORKFLOW_FOLLOWUP_OFF:
            if self.start_days is not None or self.end_days is not None:
                raise ValueError("no follow-up carries no window")
            return self
        if self.start_days is None or self.end_days is None:
            raise ValueError("a chosen follow-up needs its window")
        if self.start_days >= self.end_days:
            raise ValueError("window must end after it starts")
        return self

    @property
    def chosen(self) -> bool:
        return self.mode != VOUCHER_WORKFLOW_FOLLOWUP_OFF

    def selection(self) -> scheduling.ScheduleSelection | None:
        """The existing scheduling contract's own object, or ``None`` for off.

        Deliberately built from this and validated by that model, so the two
        windows cannot drift: the audiences and the bounds are the existing
        ones of §46.5 and this adds none.
        """
        if not self.chosen:
            return None
        return scheduling.ScheduleSelection(
            audience_mode=self.mode,
            start_days=int(self.start_days or 0),
            end_days=int(self.end_days or 0),
        )

    def as_safe_dict(self) -> dict[str, Any]:
        return {"mode": self.mode, "start_days": self.start_days, "end_days": self.end_days}


def _digest_over(material: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(material, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def _fingerprint(domain: str, value: str) -> str:
    """A non-reversible pin of one configured value. Never the value itself."""
    return hashlib.sha256(f"{domain}:{value}".encode()).hexdigest()


def _message_digest(*, with_followup: bool) -> str:
    from altegio_bot.campaigns.easyweek_voucher_followup import failure_policy
    from altegio_bot.campaigns.easyweek_voucher_followup import followup_template_contract as followup_message
    from altegio_bot.campaigns.easyweek_voucher_followup.schedule import SCHEDULE_POLICY_VERSION

    message = template_contract.for_schema(NEW_MAILING_SCHEMA_VERSION)
    primary = [message.VOUCHER_META_TEMPLATE_NAME, message.VOUCHER_TEMPLATE_LANGUAGE, message.positional_body()]
    followup = (
        [
            followup_message.FOLLOWUP_META_TEMPLATE_NAME,
            followup_message.FOLLOWUP_TEMPLATE_LANGUAGE,
            followup_message.body_digest(),
            SCHEDULE_POLICY_VERSION,
            failure_policy.CURRENT_FAILURE_POLICY.version,
        ]
        if with_followup
        else None
    )
    return _digest_over({"primary": primary, "followup": followup})


async def _sender_digest(session: AsyncSession) -> str | None:
    from altegio_bot.whatsapp_consent import sender_route_digest

    from .dispatch import SENDER_CODE

    phone_number_id = await session.scalar(
        select(WhatsAppSender.phone_number_id).where(
            WhatsAppSender.provider == PROVIDER_EASYWEEK,
            WhatsAppSender.company_id == KARLSRUHE_COMPANY_ID,
            WhatsAppSender.sender_code == SENDER_CODE,
            WhatsAppSender.is_active,
        ),
    )
    return sender_route_digest((phone_number_id or "").strip())


async def lock_preview(session: AsyncSession, *, preview_run_id: int) -> CampaignRun | None:
    return await session.scalar(select(CampaignRun).where(CampaignRun.id == preview_run_id).with_for_update())


async def _workflow_tables_exist(session: AsyncSession) -> bool:
    return await session.scalar(func.to_regclass(EasyWeekVoucherMailingWorkflow.__tablename__)) is not None


async def stopped_before_freeze(session: AsyncSession, *, preview_run_id: int) -> bool:
    """Read the terminal STOP recorded before any batch existed under the preview lock."""
    return (
        await session.scalar(
            select(EasyWeekVoucherMailingWorkflow.id)
            .where(
                EasyWeekVoucherMailingWorkflow.campaign_run_id == preview_run_id,
                EasyWeekVoucherMailingWorkflow.batch_id.is_(None),
                EasyWeekVoucherMailingWorkflow.halted_reason == STOP_TERMINAL,
            )
            .limit(1)
        )
        is not None
    )


async def lock_freeze_authority(
    session: AsyncSession,
    *,
    claim: ledger_module.WorkflowFreezeClaim | None,
    preview_run_id: int,
    frozen_digest: str,
    plan_digest: str,
) -> tuple[EasyWeekVoucherMailingWorkflow | None, EasyWeekVoucherProductionOperation | None, str | None]:
    """Use the preview lock to serialize STOP and the batch's first durable write."""
    if claim is None:
        if not await _workflow_tables_exist(session):
            return None, None, None
        if await stopped_before_freeze(session, preview_run_id=preview_run_id):
            return None, None, STOP_TERMINAL
        active = await session.scalar(
            select(EasyWeekVoucherMailingWorkflow.id).where(
                EasyWeekVoucherMailingWorkflow.campaign_run_id == preview_run_id,
                EasyWeekVoucherMailingWorkflow.status == VOUCHER_WORKFLOW_RUNNING,
            )
        )
        return None, None, CHAIN_IN_FLIGHT if active is not None else None

    parent = await session.get(EasyWeekVoucherMailingWorkflow, claim.workflow_id, with_for_update=True)
    if parent is None or parent.campaign_run_id != preview_run_id:
        return None, None, CHAIN_STAGE_NOT_PROVEN
    if parent.halted_reason == STOP_TERMINAL:
        return None, None, STOP_TERMINAL
    approval = await session.scalar(
        select(EasyWeekVoucherProductionApproval)
        .select_from(EasyWeekVoucherMailingWorkflowStage)
        .join(
            EasyWeekVoucherProductionApproval,
            EasyWeekVoucherMailingWorkflowStage.approval_id == EasyWeekVoucherProductionApproval.id,
        )
        .join(
            EasyWeekVoucherProductionOperation,
            EasyWeekVoucherProductionOperation.approval_id == EasyWeekVoucherProductionApproval.id,
        )
        .where(
            EasyWeekVoucherMailingWorkflowStage.workflow_id == parent.id,
            EasyWeekVoucherMailingWorkflowStage.stage == STAGE_FREEZE,
            EasyWeekVoucherProductionOperation.id == claim.operation_id,
        )
    )
    if (
        approval is None
        or approval.stage != STAGE_FREEZE
        or approval.plan_digest != plan_digest
        or approval.frozen_digest != frozen_digest
    ):
        return None, None, CHAIN_STAGE_NOT_PROVEN
    refusal = await authorization_reason(session, parent=parent, approval=approval, now=utcnow())
    if refusal is not None:
        return None, None, refusal
    operation = await session.get(EasyWeekVoucherProductionOperation, claim.operation_id, with_for_update=True)
    if (
        operation is None
        or operation.batch_id is not None
        or operation.status != VOUCHER_PRODUCTION_OPERATION_RUNNING
        or operation.lease_owner != claim.owner
        or operation.lease_expires_at is None
        or operation.lease_expires_at <= utcnow()
    ):
        return None, None, CHAIN_STAGE_NOT_PROVEN
    return parent, operation, None


async def authorization_reason(
    session: AsyncSession,
    *,
    parent: EasyWeekVoucherMailingWorkflow,
    approval: EasyWeekVoucherProductionApproval,
    now: datetime,
) -> str | None:
    """Derivation, consumption, and execution share the same parent checks."""
    if parent.status != VOUCHER_WORKFLOW_RUNNING:
        return STOP_TERMINAL if parent.halted_reason == STOP_TERMINAL else CHAIN_STAGE_NOT_PROVEN
    if now >= parent.expires_at:
        return PLAN_EXPIRED
    if not settings.easyweek_voucher_production_mailing_enabled:
        return PRODUCTION_DISABLED
    if (
        parent.principal != approval.principal
        or parent.session_fingerprint != approval.session_fingerprint
        or parent.campaign_run_id != approval.campaign_run_id
        or parent.batch_id != approval.batch_id
        or parent.company_id != approval.company_id
        or parent.provider != approval.provider
        or parent.batch_scope != approval.batch_scope
        or parent.request_schema_version != approval.request_schema_version
        or parent.product_contract_version != approval.product_contract_version
        or approval.stage not in CHAIN_STAGES
        or parent.campaign_period_start != approval.campaign_period_start
        or parent.campaign_period_end != approval.campaign_period_end
        or parent.composition_digest != approval.frozen_digest
        or parent.recipient_count != approval.stage_target_count
        or parent.recipient_count != approval.batch_recipient_count
        or parent.nominal_total_minor != approval.batch_exposure_minor
        or parent.issue_price_total_minor != approval.batch_issue_price_minor
        or tuple(approval.target_slots) != _workflow(parent).target_slots
    ):
        return COMPOSITION_DRIFTED

    account = (settings.easyweek_voucher_production_mailing_account_uuid or "").strip()
    issuer = pinned_issuer(settings.easyweek_voucher_production_mailing_staffer_uuid)
    if (
        not account
        or issuer.reason is not None
        or parent.issuer_fingerprint != expected_issuer_fingerprint()
        or parent.payment_account_digest != _fingerprint("easyweek-voucher-production-account-v1", account)
        or parent.sender_digest != await _sender_digest(session)
    ):
        return RUNTIME_IDENTITY_UNUSABLE

    selection = _workflow(parent).followup_selection()
    if parent.message_contract_digest != _message_digest(with_followup=selection is not None):
        return CHAIN_STAGE_NOT_PROVEN
    if selection is not None:
        ok, reason = await followup_available(session)
        if not ok:
            return reason or CHAIN_FOLLOWUP_UNAVAILABLE
    if approval.stage == STAGE_DELIVER:
        rule = approval.followup_rule
        if selection is None and rule is not None:
            return scheduling.UNCONFIRMED
        if selection is not None and (
            rule is None
            or any(rule.get(key) != value for key, value in selection.model_dump().items())
            or rule.get("sender_digest") != parent.sender_digest
        ):
            return scheduling.UNCONFIRMED
    return None


async def confirmation_reason(
    session: AsyncSession,
    *,
    approval: EasyWeekVoucherProductionApproval,
    workflow_id: int | None,
    now: datetime,
) -> str | None:
    """Protect old manual offers as well as newly derived offers."""
    if not await _workflow_tables_exist(session):
        return CHAIN_DERIVED_STAGE if workflow_id is not None else None
    await lock_preview(session, preview_run_id=approval.campaign_run_id)
    linked = await session.scalar(
        select(EasyWeekVoucherMailingWorkflowStage).where(
            EasyWeekVoucherMailingWorkflowStage.approval_id == approval.id
        )
    )
    if linked is None:
        if workflow_id is not None:
            return CHAIN_DERIVED_STAGE
        # A completed historical confirmation can still be replayed to retrieve
        # its operation. Pending manual offers cannot enter an active chain.
        if approval.status == "consumed":
            return None
        if approval.stage == STAGE_FREEZE and await stopped_before_freeze(
            session, preview_run_id=approval.campaign_run_id
        ):
            return STOP_TERMINAL
        active = await session.scalar(
            select(EasyWeekVoucherMailingWorkflow.id).where(
                EasyWeekVoucherMailingWorkflow.campaign_run_id == approval.campaign_run_id,
                EasyWeekVoucherMailingWorkflow.status == VOUCHER_WORKFLOW_RUNNING,
            )
        )
        return CHAIN_IN_FLIGHT if active is not None else None
    if linked.workflow_id != workflow_id or linked.stage != approval.stage:
        return CHAIN_DERIVED_STAGE
    if approval.status == "consumed":
        # The same rule the manual branch above already applies, and for the
        # same reason: RETRIEVING the operation this approval already became is
        # a statement about the past, not a new authorisation. A second
        # executor holding a stale snapshot asks for exactly that, and gating
        # it on the parent's PRESENT state is how a chain ended up halted over
        # a stage that had in fact succeeded — including over its own 30-minute
        # horizon, which had legitimately passed by then.
        #
        # Nothing is widened: a PENDING derived approval still goes through
        # every check below, so STOP, the expiry and the composition still
        # decide whether a stage may START.
        return None
    parent = await session.get(EasyWeekVoucherMailingWorkflow, workflow_id, with_for_update=True)
    if parent is None:
        return CHAIN_DERIVED_STAGE
    return await authorization_reason(session, parent=parent, approval=approval, now=now)


async def execution_authority(
    session_maker: async_sessionmaker[AsyncSession], *, approval_id: int, now: datetime
) -> tuple[int | None, datetime | None, str | None, str | None]:
    """Return the parent ID, deadline, sender binding and any refusal."""
    async with session_maker() as session:
        if not await _workflow_tables_exist(session):
            return None, None, None, None
        parent = await session.scalar(
            select(EasyWeekVoucherMailingWorkflow)
            .join(EasyWeekVoucherMailingWorkflowStage)
            .where(EasyWeekVoucherMailingWorkflowStage.approval_id == approval_id)
        )
        if parent is None:
            return None, None, None, None
        approval = await session.get(EasyWeekVoucherProductionApproval, approval_id)
        if approval is None:
            return None, None, None, CHAIN_STAGE_NOT_PROVEN
        refusal = await authorization_reason(session, parent=parent, approval=approval, now=now)
        return parent.id, parent.expires_at, parent.sender_digest, refusal


@dataclass(frozen=True)
class StoredWorkflow:
    """The parent authority as a page, an executor or an audit needs it."""

    id: int
    status: str
    principal: str
    session_fingerprint: str
    campaign_run_id: int
    batch_id: int | None
    recipient_count: int
    nominal_total_minor: int
    issue_price_total_minor: int
    composition_digest: str
    target_identities: tuple[dict[str, Any], ...]
    followup_choice: str
    followup_start_days: int | None
    followup_end_days: int | None
    authorized_at: datetime
    expires_at: datetime
    current_stage: str | None
    blocked_stage: str | None
    halted_reason: str | None
    finished_at: datetime | None
    authority_digest: str
    request_schema_version: str
    product_contract_version: str

    @property
    def running(self) -> bool:
        return self.status == VOUCHER_WORKFLOW_RUNNING

    @property
    def target_slots(self) -> tuple[int, ...]:
        return tuple(sorted(int(entry["slot"]) for entry in self.target_identities))

    def expired_at(self, now: datetime) -> bool:
        return now >= self.expires_at

    def followup_selection(self) -> scheduling.ScheduleSelection | None:
        if self.followup_choice == VOUCHER_WORKFLOW_FOLLOWUP_OFF:
            return None
        return scheduling.ScheduleSelection(
            audience_mode=self.followup_choice,  # type: ignore[arg-type]
            start_days=int(self.followup_start_days or 0),
            end_days=int(self.followup_end_days or 0),
        )

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "workflow_id": self.id,
            "status": self.status,
            "principal": self.principal,
            "session": self.session_fingerprint[:12],
            "campaign_run_id": self.campaign_run_id,
            "batch_id": self.batch_id,
            "recipient_count": self.recipient_count,
            # The two sums, apart, exactly as everywhere else in this phase.
            "nominal_total_minor": self.nominal_total_minor,
            "issue_price_total_minor": self.issue_price_total_minor,
            "free_issue": self.issue_price_total_minor == 0,
            "composition_digest": self.composition_digest,
            "target_slots": list(self.target_slots),
            # The chosen rule or "off", still visible after launch (§48.3).
            "followup": {
                "mode": self.followup_choice,
                "start_days": self.followup_start_days,
                "end_days": self.followup_end_days,
            },
            "authorized_at": self.authorized_at.isoformat(),
            "expires_at": self.expires_at.isoformat(),
            "current_stage": self.current_stage,
            "blocked_stage": self.blocked_stage,
            "halted_reason": self.halted_reason,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "stages": list(CHAIN_STAGES),
            # Repeated on every answer, as the stage plans do: one authorised
            # mailing is never a campaign permission.
            "campaign_send_authorized": False,
        }


def _workflow(row: EasyWeekVoucherMailingWorkflow) -> StoredWorkflow:
    return StoredWorkflow(
        id=int(row.id),
        status=str(row.status),
        principal=str(row.principal),
        session_fingerprint=str(row.session_fingerprint),
        campaign_run_id=int(row.campaign_run_id),
        batch_id=int(row.batch_id) if row.batch_id is not None else None,
        recipient_count=int(row.recipient_count),
        nominal_total_minor=int(row.nominal_total_minor),
        issue_price_total_minor=int(row.issue_price_total_minor),
        composition_digest=str(row.composition_digest),
        target_identities=tuple(dict(entry) for entry in (row.target_identities or [])),
        followup_choice=str(row.followup_choice),
        followup_start_days=int(row.followup_start_days) if row.followup_start_days is not None else None,
        followup_end_days=int(row.followup_end_days) if row.followup_end_days is not None else None,
        authorized_at=row.authorized_at,
        expires_at=row.expires_at,
        current_stage=row.current_stage,
        blocked_stage=row.blocked_stage,
        halted_reason=row.halted_reason,
        finished_at=row.finished_at,
        authority_digest=str(row.authority_digest),
        request_schema_version=str(row.request_schema_version),
        product_contract_version=str(row.product_contract_version),
    )


def authority_digest(
    *,
    principal: operations_module.OpsPrincipal,
    campaign_run_id: int,
    composition_digest: str,
    target_identities: list[dict[str, Any]],
    recipient_count: int,
    nominal_total_minor: int,
    issue_price_total_minor: int,
    followup: ChainFollowup,
    period_start: datetime,
    period_end: datetime,
    payment_account_digest: str,
    sender_digest: str,
    message_contract_digest: str,
    authorized_at: datetime,
) -> str:
    """The fingerprint of everything one press of the launch button agreed to.

    Signed over the moment as well, for the reason §42's stage digest is: an
    authorisation is a statement about a workspace AT a moment, and one that did
    not cover the moment could be paired with a fresh timestamp forever.
    """
    contract = new_mailing_contract()
    return _digest_over(
        {
            "batch_scope": PRODUCTION_SCOPE,
            "provider": PROVIDER_EASYWEEK,
            "company_id": KARLSRUHE_COMPANY_ID,
            "schema_version": contract.request_schema_version,
            "product_contract_version": contract.version,
            "product_facts": contract.template_facts(),
            "issuer_fingerprint": expected_issuer_fingerprint(),
            "payment_account_digest": payment_account_digest,
            "sender_digest": sender_digest,
            "message_contract_digest": message_contract_digest,
            "principal": principal.account,
            "session_fingerprint": principal.session_fingerprint,
            "campaign_run_id": campaign_run_id,
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
            "composition_digest": composition_digest,
            "target_identities": target_identities,
            "recipient_count": recipient_count,
            "nominal_total_minor": nominal_total_minor,
            "issue_price_total_minor": issue_price_total_minor,
            "followup": followup.as_safe_dict(),
            "authorized_at": authorized_at.isoformat(),
            "expires_at": (authorized_at + PLAN_MAX_AGE).isoformat(),
        }
    )


@dataclass(frozen=True)
class LaunchOutcome:
    """What one press of "Send to N recipients" did, or why it did nothing."""

    workflow: StoredWorkflow | None
    reasons: tuple[str, ...] = ()
    # True only for the call that created the chain. An exact confirmation
    # replay returns that chain with created=False, even after it finishes.
    created: bool = False

    @property
    def accepted(self) -> bool:
        return self.workflow is not None

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "created": self.created,
            "reasons": list(self.reasons),
            "workflow": self.workflow.as_safe_dict() if self.workflow is not None else None,
        }


# PostgreSQL's "undefined table". The ONE database error this module answers
# with "no chain", because it is the one that PROVES there is none: a relation
# that does not exist can hold no row. Every other error still propagates.
_UNDEFINED_TABLE: Final = "42P01"


def _table_absent(error: ProgrammingError) -> bool:
    return getattr(getattr(error, "orig", None), "sqlstate", None) == _UNDEFINED_TABLE


async def live_for_preview(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    preview_run_id: int,
) -> StoredWorkflow | None:
    """The running chain of this preview, if there is one.

    Answers ``None`` when the chain table itself does not exist, which is the
    state of a database that predates §48's migration — a schema the existing
    migration suites deliberately drive application code against. It is sound
    rather than lenient: a relation that is not there can hold no row, so this
    is a proof of absence and not a guess at one. Any other database error is
    left to the caller, which has many more reads to do and its own refusals.
    """
    try:
        async with session_maker() as session:
            row = (
                await session.execute(
                    select(EasyWeekVoucherMailingWorkflow).where(
                        EasyWeekVoucherMailingWorkflow.campaign_run_id == preview_run_id,
                        EasyWeekVoucherMailingWorkflow.status == VOUCHER_WORKFLOW_RUNNING,
                    )
                )
            ).scalar_one_or_none()
            return _workflow(row) if row is not None else None
    except ProgrammingError as error:
        if _table_absent(error):
            return None
        raise


async def latest_for_preview(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    preview_run_id: int,
) -> StoredWorkflow | None:
    """The newest chain of this preview, running or finished.

    What a reopened page shows: a refresh, a new tab and a fresh login all
    rediscover the same chain from the server rather than from anything the
    browser kept (§48.3).
    """
    try:
        async with session_maker() as session:
            row = (
                await session.execute(
                    select(EasyWeekVoucherMailingWorkflow)
                    .where(EasyWeekVoucherMailingWorkflow.campaign_run_id == preview_run_id)
                    .order_by(EasyWeekVoucherMailingWorkflow.id.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            return _workflow(row) if row is not None else None
    except ProgrammingError as error:
        # See ``live_for_preview``: a schema that predates §48 has no chain.
        if _table_absent(error):
            return None
        raise


async def for_batch(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    batch_id: int,
) -> StoredWorkflow | None:
    """The chain that produced this batch, if one did.

    What the numeric mailing page shows: a batch opened by its own URL has to be
    able to say whether a chain is driving it, since the manual stage buttons
    are refused while one is.
    """
    try:
        async with session_maker() as session:
            row = (
                await session.execute(
                    select(EasyWeekVoucherMailingWorkflow)
                    .where(EasyWeekVoucherMailingWorkflow.batch_id == batch_id)
                    .order_by(EasyWeekVoucherMailingWorkflow.id.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            return _workflow(row) if row is not None else None
    except ProgrammingError as error:
        if _table_absent(error):
            return None
        raise


async def load(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    workflow_id: int,
) -> StoredWorkflow | None:
    async with session_maker() as session:
        row = await session.get(EasyWeekVoucherMailingWorkflow, workflow_id)
        return _workflow(row) if row is not None else None


async def derived_stage_of(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    approval_id: int,
) -> int | None:
    """The chain that derived this stage approval, or ``None`` if nobody did.

    What makes a derived approval unspendable by a browser: the confirm
    endpoint asks this first and refuses when the answer is a chain. ``None``
    on a schema that predates §48, for the reason :func:`live_for_preview`
    gives — the table is not there, so nothing was derived.
    """
    try:
        async with session_maker() as session:
            return await session.scalar(
                select(EasyWeekVoucherMailingWorkflowStage.workflow_id).where(
                    EasyWeekVoucherMailingWorkflowStage.approval_id == approval_id
                )
            )
    except ProgrammingError as error:
        if _table_absent(error):
            return None
        raise


async def derived_approvals(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    workflow_id: int,
) -> tuple[tuple[str, int], ...]:
    """``(stage, approval_id)`` for everything this chain derived, oldest first."""
    async with session_maker() as session:
        rows = (
            await session.execute(
                select(EasyWeekVoucherMailingWorkflowStage.stage, EasyWeekVoucherMailingWorkflowStage.approval_id)
                .where(EasyWeekVoucherMailingWorkflowStage.workflow_id == workflow_id)
                .order_by(EasyWeekVoucherMailingWorkflowStage.id.asc())
            )
        ).all()
    return tuple((str(row[0]), int(row[1])) for row in rows)


async def followup_available(session: AsyncSession) -> tuple[bool, str | None]:
    """Can the chosen follow-up actually be scheduled? Checked BEFORE launch.

    §48.3 is explicit that a configuration refusal must be visible instead of a
    selected schedule being silently dropped. Both halves are read here — the
    three flags, and the local approved template row the schedule will need —
    so an operator sees the reason on the launch screen rather than discovering
    at DELIVER time that their choice was not honoured.

    It is a pre-check, not a guarantee: the full contract of §46.5 is proven
    again when the DELIVER approval is derived, and a refusal there halts the
    chain before the first Meta POST rather than sending without the follow-up.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import preview as followup_preview

    if not scheduling.enabled():
        return False, CHAIN_FOLLOWUP_UNAVAILABLE
    if not await followup_preview.local_template_row_proven(session, company_id=KARLSRUHE_COMPANY_ID):
        return False, CHAIN_FOLLOWUP_TEMPLATE_UNPROVEN
    return True, None


async def launch(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    principal: operations_module.OpsPrincipal,
    preview_run_id: int,
    followup: ChainFollowup,
    confirmed_count: int,
    confirmed_nominal_minor: int,
    confirmed_composition_digest: str,
    confirmation_id: UUID,
    transports: Any | None = None,
    now: datetime | None = None,
) -> LaunchOutcome:
    """Authorise the whole chain, once, and persist it before answering.

    The order is the point:

    1. exact replays, even after terminal states, binding the original account,
       session and decision to the ID submitted for that confirmation;
    2. the deployment's own fences — the production fence and a running
       executor — so a launch that could not be executed refuses with a reason
       rather than parking;
    3. the follow-up answer, including its configuration, so a chosen schedule
       that cannot be created stops the launch instead of disappearing;
    4. the audience, re-proven LIVE on the server, and then compared against the
       three values the operator was shown. The browser's numbers are COMPARED,
       never used: what they prove is that a human agreed to this list, this
       count and this sum, and an audience edited in another tab since the check
       produces a different digest and refuses here;
    5. the issuer pin and the till, locally;
    6. one transaction that writes the authority already ``running``.

    Nothing in it reaches a customer, creates a voucher or moves money. What it
    leaves behind is a row the executor will act on.
    """
    from altegio_bot.campaigns.easyweek_voucher_production import dispatch as dispatch_module

    moment = now or utcnow()

    async def replay(session: AsyncSession) -> LaunchOutcome | None:
        existing = await session.scalar(
            select(EasyWeekVoucherMailingWorkflow).where(
                EasyWeekVoucherMailingWorkflow.confirmation_id == confirmation_id
            )
        )
        if existing is None:
            return None
        if (
            existing.campaign_run_id != preview_run_id
            or existing.principal != principal.account
            or existing.session_fingerprint != principal.session_fingerprint
            or existing.identification_limit != principal.identification_limit
            or existing.composition_digest != confirmed_composition_digest
            or existing.recipient_count != confirmed_count
            or existing.nominal_total_minor != confirmed_nominal_minor
            or existing.followup_choice != followup.mode
            or existing.followup_start_days != followup.start_days
            or existing.followup_end_days != followup.end_days
        ):
            return LaunchOutcome(workflow=None, reasons=(CHAIN_CONFIRMATION_CONFLICT,))
        return LaunchOutcome(workflow=_workflow(existing))

    async def existing_decision(session: AsyncSession) -> LaunchOutcome | None:
        result = await replay(session)
        if result is not None:
            return result
        if await stopped_before_freeze(session, preview_run_id=preview_run_id):
            return LaunchOutcome(workflow=None, reasons=(STOP_TERMINAL,))
        active = await session.scalar(
            select(EasyWeekVoucherMailingWorkflow.id).where(
                EasyWeekVoucherMailingWorkflow.campaign_run_id == preview_run_id,
                EasyWeekVoucherMailingWorkflow.status == VOUCHER_WORKFLOW_RUNNING,
            )
        )
        if active is not None:
            return LaunchOutcome(workflow=None, reasons=(CHAIN_CONFIRMATION_CONFLICT,))
        if (
            await session.scalar(
                select(EasyWeekVoucherProductionBatch.id).where(
                    EasyWeekVoucherProductionBatch.campaign_run_id == preview_run_id
                )
            )
            is not None
        ):
            return LaunchOutcome(workflow=None, reasons=(CHAIN_PREVIEW_ALREADY_FROZEN,))
        return None

    try:
        async with session_maker() as session:
            if not await _workflow_tables_exist(session):
                return LaunchOutcome(workflow=None, reasons=(DATABASE_UNAVAILABLE,))
            await lock_preview(session, preview_run_id=preview_run_id)
            decision = await existing_decision(session)
            if decision is not None:
                return decision
            if not settings.easyweek_voucher_production_mailing_enabled:
                return LaunchOutcome(workflow=None, reasons=(PRODUCTION_DISABLED,))
            if not settings.easyweek_voucher_production_executor_enabled:
                return LaunchOutcome(workflow=None, reasons=(EXECUTOR_UNAVAILABLE,))
            if followup.chosen:
                ok, reason = await followup_available(session)
                if not ok:
                    return LaunchOutcome(workflow=None, reasons=(reason or CHAIN_FOLLOWUP_UNAVAILABLE,))
    except SQLAlchemyError:
        return LaunchOutcome(workflow=None, reasons=(DATABASE_UNAVAILABLE,))

    if followup.chosen:
        from altegio_bot.campaigns.easyweek_voucher_followup.preview import prove_meta_followup_template
        from altegio_bot.easyweek_client import EasyWeekConfigError, EasyWeekError

        try:
            async with (transports or dispatch_module.Transports()).reader() as reader:
                proof = await prove_meta_followup_template(reader)
        except (EasyWeekConfigError, EasyWeekError):
            return LaunchOutcome(workflow=None, reasons=(CHAIN_FOLLOWUP_TEMPLATE_UNPROVEN,))
        if not proof.proven or not proof.meta_verified:
            return LaunchOutcome(workflow=None, reasons=(CHAIN_FOLLOWUP_TEMPLATE_UNPROVEN,))

    view = await dispatch_module.inspect_composition(
        session_maker,
        preview_run_id=preview_run_id,
        transports=transports,
    )
    if not view.known:
        return LaunchOutcome(workflow=None, reasons=tuple(view.reasons) or (CHAIN_COMPOSITION_UNPROVEN,))
    if not view.proven or view.composition_digest is None:
        return LaunchOutcome(
            workflow=None,
            reasons=tuple(view.reasons) or tuple(view.blockers) or (CHAIN_COMPOSITION_UNPROVEN,),
        )
    if view.recipient_count < 1:
        return LaunchOutcome(workflow=None, reasons=(COMPOSITION_EMPTY,))
    if view.composition_digest != confirmed_composition_digest:
        return LaunchOutcome(workflow=None, reasons=(COMPOSITION_DRIFTED,))
    if view.recipient_count != confirmed_count:
        return LaunchOutcome(workflow=None, reasons=(APPROVAL_COUNT_UNCONFIRMED,))
    if view.total_exposure_minor != confirmed_nominal_minor:
        return LaunchOutcome(workflow=None, reasons=(APPROVAL_EXPOSURE_UNCONFIRMED,))

    contract = new_mailing_contract()
    issuer = pinned_issuer(settings.easyweek_voucher_production_mailing_staffer_uuid)
    account = (settings.easyweek_voucher_production_mailing_account_uuid or "").strip()
    if issuer.reason is not None or not account:
        return LaunchOutcome(workflow=None, reasons=(RUNTIME_IDENTITY_UNUSABLE,))

    # The digest also binds the customer UUIDs, without putting contact data
    # in the stage state exposed to Ops.
    identities = [
        {
            "slot": line.slot,
            "campaign_recipient_id": line.campaign_recipient_id,
            "recipient_basis": line.recipient_basis,
        }
        for line in sorted(view.lines, key=lambda entry: entry.slot)
        if line.state == dispatch_module.LINE_PROVEN
    ]
    if len(identities) != view.recipient_count:
        # The proven lines and the proven composition disagree. Refused rather
        # than reconciled here: an authority may only ever be built from a list
        # that two independent reads agree on.
        return LaunchOutcome(workflow=None, reasons=(COMPOSITION_DRIFTED,))

    period_start, period_end = await _preview_period(session_maker, preview_run_id=preview_run_id)
    if period_start is None or period_end is None or view.campaign_period is None:
        return LaunchOutcome(workflow=None, reasons=(APPROVAL_NOT_READY,))
    async with session_maker() as session:
        sender_digest = await _sender_digest(session)
    if sender_digest is None:
        return LaunchOutcome(workflow=None, reasons=(RUNTIME_IDENTITY_UNUSABLE,))
    payment_account_digest = _fingerprint("easyweek-voucher-production-account-v1", account)
    message_contract_digest = _message_digest(with_followup=followup.chosen)
    digest = authority_digest(
        principal=principal,
        campaign_run_id=preview_run_id,
        composition_digest=view.composition_digest,
        target_identities=identities,
        recipient_count=view.recipient_count,
        nominal_total_minor=view.total_exposure_minor,
        issue_price_total_minor=view.total_issue_price_minor,
        followup=followup,
        period_start=period_start,
        period_end=period_end,
        payment_account_digest=payment_account_digest,
        sender_digest=sender_digest,
        message_contract_digest=message_contract_digest,
        authorized_at=moment,
    )

    row = EasyWeekVoucherMailingWorkflow(
        batch_scope=PRODUCTION_SCOPE,
        provider=PROVIDER_EASYWEEK,
        company_id=KARLSRUHE_COMPANY_ID,
        request_schema_version=contract.request_schema_version,
        product_contract_version=contract.version,
        principal=principal.account,
        session_fingerprint=principal.session_fingerprint,
        identification_limit=principal.identification_limit,
        campaign_run_id=preview_run_id,
        batch_id=None,
        campaign_period_start=period_start,
        campaign_period_end=period_end,
        composition_digest=view.composition_digest,
        target_identities=identities,
        recipient_count=view.recipient_count,
        nominal_total_minor=view.total_exposure_minor,
        issue_price_total_minor=view.total_issue_price_minor,
        issuer_fingerprint=expected_issuer_fingerprint(),
        payment_account_digest=payment_account_digest,
        sender_digest=sender_digest,
        message_contract_digest=message_contract_digest,
        followup_choice=followup.mode,
        followup_start_days=followup.start_days,
        followup_end_days=followup.end_days,
        confirmation_id=confirmation_id,
        authority_digest=digest,
        authorized_at=moment,
        # The unchanged 30-minute horizon of §42/§43.4, measured from the
        # operator's own decision and never pushed out.
        expires_at=moment + PLAN_MAX_AGE,
        status=VOUCHER_WORKFLOW_RUNNING,
        current_stage=STAGE_FREEZE,
    )
    try:
        async with session_maker() as session:
            async with session.begin():
                run = await lock_preview(session, preview_run_id=preview_run_id)
                if run is None or (run.period_start, run.period_end) != (period_start, period_end):
                    return LaunchOutcome(workflow=None, reasons=(COMPOSITION_DRIFTED,))
                decision = await existing_decision(session)
                if decision is not None:
                    return decision
                # The manual FREEZE claim takes the same preview lock in its
                # confirmation transaction. A queued claim can predate a batch.
                if (
                    await session.scalar(
                        select(EasyWeekVoucherProductionOperation.id)
                        .where(
                            EasyWeekVoucherProductionOperation.campaign_run_id == preview_run_id,
                            EasyWeekVoucherProductionOperation.status.in_(
                                (VOUCHER_PRODUCTION_OPERATION_QUEUED, VOUCHER_PRODUCTION_OPERATION_RUNNING)
                            ),
                        )
                        .limit(1)
                    )
                    is not None
                ):
                    return LaunchOutcome(workflow=None, reasons=(CHAIN_IN_FLIGHT,))
                session.add(row)
                await session.flush()
                stored = _workflow(row)
    except IntegrityError:
        # One ID can race across different previews, which take different
        # locks. The persisted meaning of the confirmation wins.
        try:
            async with session_maker() as session:
                await lock_preview(session, preview_run_id=preview_run_id)
                decision = await existing_decision(session)
        except SQLAlchemyError:
            return LaunchOutcome(workflow=None, reasons=(DATABASE_UNAVAILABLE,))
        return decision or LaunchOutcome(workflow=None, reasons=(DATABASE_UNAVAILABLE,))
    except SQLAlchemyError:
        return LaunchOutcome(workflow=None, reasons=(DATABASE_UNAVAILABLE,))

    await operations_module.record_audit(
        session_maker,
        principal=principal,
        action="chain_launch",
        outcome="authorized",
        campaign_run_id=preview_run_id,
        detail={
            "workflow_id": stored.id,
            "recipient_count": stored.recipient_count,
            "nominal_total_minor": stored.nominal_total_minor,
            "issue_price_total_minor": stored.issue_price_total_minor,
            "followup": followup.as_safe_dict(),
            "stages": list(CHAIN_STAGES),
        },
    )
    return LaunchOutcome(workflow=stored, reasons=(), created=True)


async def stop_workflow(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    workflow_id: int,
    principal: operations_module.OpsPrincipal,
) -> LaunchOutcome:
    """Persist STOP on the preview or its batch, depending on which won the lock."""
    try:
        async with session_maker() as session:
            async with session.begin():
                preview_run_id = await session.scalar(
                    select(EasyWeekVoucherMailingWorkflow.campaign_run_id).where(
                        EasyWeekVoucherMailingWorkflow.id == workflow_id
                    )
                )
                if preview_run_id is None:
                    return LaunchOutcome(workflow=None, reasons=(CHAIN_UNKNOWN,))
                await lock_preview(session, preview_run_id=preview_run_id)
                parent = await session.get(EasyWeekVoucherMailingWorkflow, workflow_id, with_for_update=True)
                if parent is None:
                    return LaunchOutcome(workflow=None, reasons=(CHAIN_UNKNOWN,))
                if parent.batch_id is not None:
                    state = await ledger_module.request_stop_in_session(
                        session, batch_id=parent.batch_id, requested_by=principal.account
                    )
                    if not state.active or not state.terminal:
                        return LaunchOutcome(workflow=None, reasons=(CHAIN_STAGE_NOT_PROVEN,))
                    detail = state.as_safe_dict()
                else:
                    if parent.halted_reason == STOP_TERMINAL:
                        return LaunchOutcome(workflow=_workflow(parent))
                    if parent.status != VOUCHER_WORKFLOW_RUNNING:
                        return LaunchOutcome(workflow=None, reasons=(CHAIN_STAGE_NOT_PROVEN,))
                    now = utcnow()
                    parent.status = VOUCHER_WORKFLOW_HALTED
                    parent.halted_reason = STOP_TERMINAL
                    parent.blocked_stage = STAGE_FREEZE
                    parent.finished_at = parent.updated_at = now
                    detail = {"stop_active": True, "stop_terminal": True}
                    await session.flush()
                stored = _workflow(parent)
    except SQLAlchemyError:
        return LaunchOutcome(workflow=None, reasons=(DATABASE_UNAVAILABLE,))

    await operations_module.record_audit(
        session_maker,
        principal=principal,
        action="stop",
        outcome="stop_active",
        campaign_run_id=stored.campaign_run_id,
        batch_id=stored.batch_id,
        detail={"workflow_id": stored.id, **detail},
    )
    return LaunchOutcome(workflow=stored)


async def _preview_period(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    preview_run_id: int,
) -> tuple[datetime | None, datetime | None]:
    from altegio_bot.models.models import CampaignRun

    async with session_maker() as session:
        row = await session.get(CampaignRun, preview_run_id)
        if row is None:
            return None, None
        return row.period_start, row.period_end


async def _finish(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    workflow_id: int,
    status: str,
    reason: str | None,
    now: datetime,
    blocked_stage: str | None = None,
) -> StoredWorkflow | None:
    """Record a terminal state unless the locked row proves the FREEZE offer was stale."""
    async with session_maker() as session:
        async with session.begin():
            row = (
                await session.execute(
                    select(EasyWeekVoucherMailingWorkflow)
                    .where(EasyWeekVoucherMailingWorkflow.id == workflow_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if row is None:
                return None
            if row.status != VOUCHER_WORKFLOW_RUNNING:
                return _workflow(row)
            if (
                blocked_stage == STAGE_FREEZE
                and reason == PREVIEW_ALREADY_FROZEN
                and await _has_committed_freeze(session, row)
            ):
                # A different executor committed this chain's batch while the
                # offer was reading. The next pass decides from the actual
                # operation result and checks STOP, expiry and composition.
                return _workflow(row)
            row.status = status
            row.halted_reason = reason
            row.blocked_stage = blocked_stage
            row.finished_at = now
            row.updated_at = now
            await session.flush()
            return _workflow(row)


async def _has_committed_freeze(session: AsyncSession, workflow: EasyWeekVoucherMailingWorkflow) -> bool:
    """Prove the batch binding under the workflow lock also used by FREEZE."""
    if workflow.batch_id is None:
        return False
    stage = EasyWeekVoucherMailingWorkflowStage
    approval = EasyWeekVoucherProductionApproval
    operation = EasyWeekVoucherProductionOperation
    batch = EasyWeekVoucherProductionBatch
    bound = await session.scalar(
        select(operation.id)
        .select_from(stage)
        .join(approval, approval.id == stage.approval_id)
        .join(operation, operation.approval_id == approval.id)
        .join(batch, batch.id == operation.batch_id)
        .where(
            stage.workflow_id == workflow.id,
            stage.stage == STAGE_FREEZE,
            approval.stage == STAGE_FREEZE,
            approval.status == VOUCHER_PRODUCTION_APPROVAL_CONSUMED,
            approval.campaign_run_id == workflow.campaign_run_id,
            approval.frozen_digest == workflow.composition_digest,
            operation.stage == STAGE_FREEZE,
            operation.campaign_run_id == workflow.campaign_run_id,
            batch.id == workflow.batch_id,
            batch.campaign_run_id == workflow.campaign_run_id,
            batch.frozen_digest == workflow.composition_digest,
            batch.freeze_plan_digest == approval.plan_digest,
        )
    )
    return bound is not None


@dataclass(frozen=True)
class ChainStep:
    """What :func:`advance` did to one chain on one pass."""

    workflow_id: int
    action: str
    stage: str | None = None
    reasons: tuple[str, ...] = ()


async def _last_operation(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    workflow_id: int,
) -> tuple[EasyWeekVoucherProductionApproval | None, operations_module.StoredOperation | None]:
    """The newest approval this chain derived, and the operation it became."""
    async with session_maker() as session:
        approval = (
            await session.execute(
                select(EasyWeekVoucherProductionApproval)
                .join(
                    EasyWeekVoucherMailingWorkflowStage,
                    EasyWeekVoucherMailingWorkflowStage.approval_id == EasyWeekVoucherProductionApproval.id,
                )
                .where(EasyWeekVoucherMailingWorkflowStage.workflow_id == workflow_id)
                .order_by(EasyWeekVoucherProductionApproval.id.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        if approval is None:
            return None, None
        operation = (
            await session.execute(
                select(EasyWeekVoucherProductionOperation).where(
                    EasyWeekVoucherProductionOperation.approval_id == approval.id
                )
            )
        ).scalar_one_or_none()
    if operation is None:
        return approval, None
    stored = await operations_module.load_operation(session_maker, operation_id=int(operation.id))
    return approval, stored


def _ledger_proves(snapshot: ledger_module.BatchSnapshot, *, stage: str, slots: tuple[int, ...]) -> bool:
    """Is every one of *slots* in a state the NEXT stage reads from?

    Asked of the ledger rather than of the finished operation, because §48.2
    makes the two different questions: an operation can be ``completed`` with a
    partial, stopped or unknown report, and a terminal status is explicitly not
    proof of success. This is the independent answer — derived from the same
    per-item contract the manual buttons use, so the chain and a human looking
    at the same mailing cannot disagree about what is done.
    """
    from altegio_bot.campaigns.easyweek_voucher_production.runner import available_item_actions

    if not snapshot.exists:
        return False
    ready = {item.slot for item in snapshot.items if stage in available_item_actions(item)}
    return set(slots) <= ready and bool(slots)


async def advance(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    transports: Any | None = None,
    now: datetime | None = None,
) -> list[ChainStep]:
    """Move every running chain at most one stage. Called by the executor only.

    Durable by construction: everything it needs is in the database, so a crash
    between finishing a stage and deriving the next one costs nothing — the next
    pass reads the same state and reaches the same conclusion. It never runs a
    stage itself; it queues one operation, which the executor claims exactly as
    it claims a manually confirmed one.
    """
    moment = now or utcnow()
    steps: list[ChainStep] = []
    try:
        async with session_maker() as session:
            rows = list(
                (
                    await session.execute(
                        select(EasyWeekVoucherMailingWorkflow)
                        .where(EasyWeekVoucherMailingWorkflow.status == VOUCHER_WORKFLOW_RUNNING)
                        .order_by(EasyWeekVoucherMailingWorkflow.id.asc())
                    )
                )
                .scalars()
                .all()
            )
            chains = [_workflow(row) for row in rows]
    except SQLAlchemyError:
        logger.exception("voucher mailing chain: cannot read running workflows")
        return steps

    for chain in chains:
        try:
            steps.append(await _advance_one(session_maker, chain=chain, transports=transports, now=moment))
        except SQLAlchemyError:
            # The database, not a decision. Left running: the next pass reads
            # the same durable state, and nothing was derived.
            logger.exception("voucher mailing chain %s could not be advanced", chain.id)
            steps.append(ChainStep(workflow_id=chain.id, action="deferred", reasons=(DATABASE_UNAVAILABLE,)))
    return steps


async def _advance_one(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    chain: StoredWorkflow,
    transports: Any | None,
    now: datetime,
) -> ChainStep:
    from altegio_bot.campaigns.easyweek_voucher_production import dispatch as dispatch_module

    approval, operation = await _last_operation(session_maker, workflow_id=chain.id)

    if approval is not None and operation is None:
        # The approval was derived and its operation was not written: a crash
        # between the two commits. The decision is already recorded and is the
        # same one, so finishing it is not a new authorisation — and leaving it
        # would stall the chain on a stage nobody can act on. Every guard in
        # ``confirm_approval`` still applies, so an approval that expired or
        # whose batch acquired a stop in the meantime refuses here and halts
        # the chain instead.
        return await _consume(session_maker, chain=chain, approval=approval, now=now)

    if approval is not None and operation.status not in VOUCHER_PRODUCTION_OPERATION_TERMINAL:
        # A derived stage is queued or running. Nothing to decide yet, and
        # deliberately no timeout of our own: the operation's lease and the
        # executor's own sweep own that question.
        return ChainStep(workflow_id=chain.id, action="in_flight", stage=approval.stage)

    batch_id = chain.batch_id
    if approval is None:
        next_stage = STAGE_FREEZE
    else:
        assert operation is not None
        finished_stage = str(approval.stage)
        if batch_id is None and operation.batch_id is not None:
            # FREEZE may have committed after the executor read the parent.
            # Refresh that binding, which was written with the batch itself.
            refreshed = await load(session_maker, workflow_id=chain.id)
            batch_id = refreshed.batch_id if refreshed is not None else None
        if operation.status != VOUCHER_PRODUCTION_OPERATION_COMPLETED or (operation.outcome_code not in _FULL_OUTCOMES):
            # Not a proven success. ``partial``, ``unknown``, ``stopped``,
            # ``refused``, ``expired`` and ``interrupted`` all land here, and the
            # chain stops with the stage and the reason that produced them.
            reasons = tuple(operation.reason_codes) or (operation.outcome_code or CHAIN_STAGE_NOT_PROVEN,)
            expired = reasons[0] == PLAN_EXPIRED
            await _finish(
                session_maker,
                workflow_id=chain.id,
                status=VOUCHER_WORKFLOW_EXPIRED if expired else VOUCHER_WORKFLOW_HALTED,
                reason=reasons[0][:128],
                now=now,
            )
            return ChainStep(
                workflow_id=chain.id, action="expired" if expired else "halted", stage=finished_stage, reasons=reasons
            )

        if batch_id is None or batch_id != operation.batch_id:
            await _finish(
                session_maker,
                workflow_id=chain.id,
                status=VOUCHER_WORKFLOW_HALTED,
                reason=CHAIN_STAGE_NOT_PROVEN,
                now=now,
            )
            return ChainStep(
                workflow_id=chain.id, action="halted", stage=finished_stage, reasons=(CHAIN_STAGE_NOT_PROVEN,)
            )

        if finished_stage == STAGE_DELIVER:
            await _finish(session_maker, workflow_id=chain.id, status=VOUCHER_WORKFLOW_COMPLETED, reason=None, now=now)
            return ChainStep(workflow_id=chain.id, action="completed", stage=STAGE_DELIVER)

        next_stage = _SUCCESSOR[finished_stage]
        snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
        # The frozen audience must still be the one that was authorised, and the
        # ledger must independently say every authorised slot is ready for the
        # stage about to run.
        if snapshot.frozen_digest != chain.composition_digest or snapshot.recipient_count != chain.recipient_count:
            await _finish(
                session_maker,
                workflow_id=chain.id,
                status=VOUCHER_WORKFLOW_HALTED,
                reason=COMPOSITION_DRIFTED,
                now=now,
                blocked_stage=next_stage,
            )
            return ChainStep(workflow_id=chain.id, action="halted", stage=next_stage, reasons=(COMPOSITION_DRIFTED,))
        if not _ledger_proves(snapshot, stage=next_stage, slots=chain.target_slots):
            await _finish(
                session_maker,
                workflow_id=chain.id,
                status=VOUCHER_WORKFLOW_HALTED,
                reason=CHAIN_STAGE_NOT_PROVEN,
                now=now,
                blocked_stage=next_stage,
            )
            return ChainStep(workflow_id=chain.id, action="halted", stage=next_stage, reasons=(CHAIN_STAGE_NOT_PROVEN,))

    if batch_id is not None:
        stop = await ledger_module.stop_state(session_maker, batch_id=batch_id)
        safe_stop = stop.as_safe_dict()
        if safe_stop.get("stop_terminal") or safe_stop.get("stop_active"):
            reason = STOP_TERMINAL if safe_stop.get("stop_terminal") else STOP_ACTIVE
            await _finish(
                session_maker,
                workflow_id=chain.id,
                status=VOUCHER_WORKFLOW_HALTED,
                reason=reason,
                now=now,
                blocked_stage=next_stage,
            )
            return ChainStep(workflow_id=chain.id, action="halted", stage=next_stage, reasons=(reason,))

    moment = max(now, utcnow())
    if chain.expired_at(moment):
        await _finish(
            session_maker,
            workflow_id=chain.id,
            status=VOUCHER_WORKFLOW_EXPIRED,
            reason=PLAN_EXPIRED,
            now=moment,
            blocked_stage=next_stage,
        )
        return ChainStep(workflow_id=chain.id, action="expired", stage=next_stage, reasons=(PLAN_EXPIRED,))

    principal = operations_module.OpsPrincipal(
        account=chain.principal,
        session_fingerprint=chain.session_fingerprint,
    )
    offer = await dispatch_module.offer_stage(
        session_maker,
        stage=next_stage,
        principal=principal,
        preview_run_id=chain.campaign_run_id,
        batch_id=batch_id,
        expected_recipient_count=chain.recipient_count if next_stage == STAGE_FREEZE else None,
        approved_exposure_minor=chain.nominal_total_minor if next_stage == STAGE_FREEZE else None,
        # Bound at the ONE confirmation and created atomically with the
        # authorised DELIVER, before the first Meta POST (§48.3). A refusal
        # here refuses the DELIVER offer, so the chain halts rather than
        # sending the primary mailing without the chosen follow-up.
        schedule=chain.followup_selection() if next_stage == STAGE_DELIVER else None,
        transports=transports,
        workflow=(chain.id, next_stage),
    )
    if not offer.ready or offer.approval is None or offer.targets is None:
        reasons = tuple(offer.reasons) or (APPROVAL_NOT_READY,)
        if reasons == (CHAIN_IN_FLIGHT,):
            return ChainStep(workflow_id=chain.id, action="in_flight", stage=next_stage)
        expired = reasons == (PLAN_EXPIRED,)
        finished = await _finish(
            session_maker,
            workflow_id=chain.id,
            status=VOUCHER_WORKFLOW_EXPIRED if expired else VOUCHER_WORKFLOW_HALTED,
            reason=reasons[0][:128],
            now=max(now, utcnow()),
            blocked_stage=next_stage,
        )
        if finished is not None and finished.running:
            return ChainStep(workflow_id=chain.id, action="in_flight", stage=next_stage)
        return ChainStep(
            workflow_id=chain.id, action="expired" if expired else "halted", stage=next_stage, reasons=reasons
        )

    return await _consume(session_maker, chain=chain, approval=offer.approval, now=now)


async def _consume(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    chain: StoredWorkflow,
    approval: operations_module.StoredApproval,
    now: datetime,
) -> ChainStep:
    """Spend one derived approval into its durable operation, or halt the chain.

    Separate from the derivation so that a crash between the two commits is
    recoverable: the approval is already the decision, and this is the only
    thing left to do with it. Idempotent by the same mechanism the browser's
    confirm uses — one operation per approval, enforced by a unique constraint
    — so a second pass over the same approval returns the same operation.
    """
    principal = operations_module.OpsPrincipal(
        account=chain.principal,
        session_fingerprint=chain.session_fingerprint,
    )
    rule = approval.followup_rule
    now = max(now, utcnow())
    outcome = await operations_module.confirm_approval(
        session_maker,
        approval_id=approval.id,
        principal=principal,
        confirmed_count=approval.stage_target_count,
        confirmed_amount_minor=approval.stage_amount_minor,
        confirmed_followup_digest=str(rule["confirmation_digest"]) if rule else None,
        now=now,
        workflow_id=chain.id,
    )
    if not outcome.accepted or outcome.operation is None:
        reasons = tuple(outcome.reasons) or (APPROVAL_NOT_READY,)
        expired = reasons == (PLAN_EXPIRED,)
        await _finish(
            session_maker,
            workflow_id=chain.id,
            status=VOUCHER_WORKFLOW_EXPIRED if expired else VOUCHER_WORKFLOW_HALTED,
            reason=reasons[0][:128],
            now=now,
            blocked_stage=approval.stage,
        )
        return ChainStep(
            workflow_id=chain.id, action="expired" if expired else "halted", stage=approval.stage, reasons=reasons
        )

    await operations_module.record_audit(
        session_maker,
        principal=principal,
        action="chain_stage",
        outcome="queued" if outcome.created else "already_queued",
        stage=approval.stage,
        campaign_run_id=chain.campaign_run_id,
        batch_id=outcome.operation.batch_id,
        approval_id=approval.id,
        operation_id=outcome.operation.id,
        detail={"workflow_id": chain.id, "derived": True},
    )
    if not outcome.created:
        # Somebody else already spent this approval — the other executor, or
        # this one before a crash. What came back is THAT operation and the
        # batch bound atomically with it, which is the current truth and may
        # already be finished. So this pass states what it found and decides
        # nothing: the next pass reads the chain afresh and advances from the
        # real state instead of from the snapshot this one started with.
        logger.info(
            "voucher mailing chain %s found stage=%s already queued as operation=%s",
            chain.id,
            approval.stage,
            outcome.operation.id,
        )
        return ChainStep(
            workflow_id=chain.id,
            action="in_flight",
            stage=approval.stage,
            reasons=tuple(outcome.reasons),
        )
    logger.info(
        "voucher mailing chain %s derived stage=%s approval=%s operation=%s",
        chain.id,
        approval.stage,
        approval.id,
        outcome.operation.id,
    )
    return ChainStep(workflow_id=chain.id, action="derived", stage=approval.stage)


__all__ = [
    "CHAIN_COMPOSITION_UNPROVEN",
    "CHAIN_CONFIRMATION_CONFLICT",
    "CHAIN_DERIVED_STAGE",
    "CHAIN_FOLLOWUP_TEMPLATE_UNPROVEN",
    "CHAIN_FOLLOWUP_UNAVAILABLE",
    "CHAIN_FOLLOWUP_UNCHOSEN",
    "CHAIN_IN_FLIGHT",
    "CHAIN_PREVIEW_ALREADY_FROZEN",
    "CHAIN_STAGES",
    "CHAIN_STAGE_NOT_PROVEN",
    "ChainFollowup",
    "ChainStep",
    "LaunchOutcome",
    "StoredWorkflow",
    "advance",
    "authority_digest",
    "derived_approvals",
    "derived_stage_of",
    "followup_available",
    "for_batch",
    "latest_for_preview",
    "launch",
    "live_for_preview",
    "load",
    "stop_workflow",
]
