"""What a primary DELIVER confirmation authorises for a future repeat.

The existing primary plan digest still belongs to the primary executor. The
schedule has its own digest bound to that plan, its approval, actor and slots.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import and_, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.campaigns.easyweek_voucher_followup import failure_policy
from altegio_bot.campaigns.easyweek_voucher_followup import followup_template_contract as message
from altegio_bot.campaigns.easyweek_voucher_followup import schedule as scheduling
from altegio_bot.campaigns.easyweek_voucher_production.identity import KARLSRUHE_COMPANY_ID
from altegio_bot.models.models import (
    VOUCHER_PRODUCTION_OPERATION_TERMINAL,
    EasyWeekVoucherFollowupSchedule,
    EasyWeekVoucherFollowupScheduleItem,
    EasyWeekVoucherProductionApproval,
)
from altegio_bot.models.models import EasyWeekVoucherProductionBatchAttempt as PrimaryAttempt
from altegio_bot.models.models import EasyWeekVoucherProductionBatchItem as Source
from altegio_bot.models.models import EasyWeekVoucherProductionOperation as Operation
from altegio_bot.settings import settings


class ScheduleSelection(BaseModel):
    """The only scheduling decisions the browser can make."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    audience_mode: Literal["delivered_unread", "delivered_unread_or_read"]
    start_days: int = Field(gt=0, lt=365)
    end_days: int = Field(gt=1, le=365)

    @model_validator(mode="after")
    def ordered_window(self) -> ScheduleSelection:
        if self.start_days >= self.end_days:
            raise ValueError("window must end after it starts")
        return self


DISABLED = "followup_schedule_disabled"
UNCONFIRMED = "followup_schedule_rule_unconfirmed"
INVALID_SOURCE = "followup_schedule_source_unproven"
ALREADY_SCHEDULED = "followup_schedule_slot_already_authorized"
PRIMARY_NOT_SENT = "followup_primary_not_attempted"


def enabled() -> bool:
    return bool(
        settings.easyweek_voucher_followup_scheduler_enabled
        and settings.easyweek_voucher_followup_send_enabled
        and settings.easyweek_voucher_followup_executor_enabled
    )


class ScheduleRefused(Exception):
    """Refusal to include the requested schedule also refuses this DELIVER offer."""


def confirmation_digest(row: EasyWeekVoucherProductionApproval, rule: dict[str, Any]) -> str:
    material = [
        row.id,
        row.batch_id,
        row.plan_digest,
        row.frozen_digest,
        row.principal,
        row.session_fingerprint,
        row.target_slots,
        rule,
    ]
    return hashlib.sha256(json.dumps(material, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


async def prepare_rule(
    session: AsyncSession, row: EasyWeekVoucherProductionApproval, selection: ScheduleSelection
) -> dict[str, Any]:
    from altegio_bot.campaigns.easyweek_voucher_followup import preview, send_ledger

    if not enabled():
        raise ScheduleRefused(DISABLED)
    if row.stage != "deliver" or row.batch_id is None or row.company_id != KARLSRUHE_COMPANY_ID:
        raise ScheduleRefused(INVALID_SOURCE)
    gate = await preview.batch_gate(session, batch_id=row.batch_id)
    if (
        not gate.allowed
        or gate.company_id != row.company_id
        or not gate.sender_digest
        or gate.frozen_digest != row.frozen_digest
    ):
        raise ScheduleRefused(gate.reason or INVALID_SOURCE)
    if not await preview.local_template_row_proven(session, company_id=row.company_id):
        raise ScheduleRefused("followup_template_unproven")
    items = (
        await session.execute(
            select(Source.slot, Source.id)
            .where(
                Source.batch_id == row.batch_id,
                Source.slot.in_(row.target_slots),
                Source.send_attempt_count == 0,
                Source.send_attempted_at.is_(None),
                Source.outbound_intent_uuid.is_(None),
                ~select(PrimaryAttempt.id).where(PrimaryAttempt.item_id == Source.id).exists(),
            )
            .order_by(Source.slot)
        )
    ).all()
    if [slot for slot, _ in items] != sorted(row.target_slots) or len(items) != row.stage_target_count:
        raise ScheduleRefused(INVALID_SOURCE)
    item_ids = [item_id for _, item_id in items]
    blocked = await send_ledger.unsendable_source_items(session, source_batch_id=row.batch_id)
    for item_id in item_ids:
        if item_id in blocked:
            raise ScheduleRefused(blocked[item_id])
    position, schedule = EasyWeekVoucherFollowupScheduleItem, EasyWeekVoucherFollowupSchedule
    terminal_primary = (
        select(Operation.id)
        .where(
            Operation.approval_id == schedule.production_approval_id,
            Operation.batch_id == row.batch_id,
            Operation.company_id == row.company_id,
            Operation.stage == "deliver",
            Operation.status.in_(VOUCHER_PRODUCTION_OPERATION_TERMINAL),
        )
        .exists()
    )
    unused_position = or_(
        position.status == "waiting",
        and_(position.status == "excluded", position.reason_code.is_not_distinct_from(PRIMARY_NOT_SENT)),
    )
    if await session.scalar(
        select(position.id)
        .join(schedule, schedule.id == position.schedule_id)
        .where(
            position.source_item_id.in_(item_ids),
            or_(~terminal_primary, ~unused_position, schedule.source_batch_id != row.batch_id),
        )
        .limit(1)
    ):
        raise ScheduleRefused(ALREADY_SCHEDULED)
    rule = {
        **selection.model_dump(),
        "policy_version": scheduling.SCHEDULE_POLICY_VERSION,
        "failure_policy_version": failure_policy.CURRENT_FAILURE_POLICY.version,
        "sender_digest": gate.sender_digest,
        "template_body_digest": message.body_digest(),
        "source_item_ids": item_ids,
    }
    return {**rule, "confirmation_digest": confirmation_digest(row, rule)}


def public_offer(rule: dict[str, Any]) -> dict[str, Any]:
    return {
        "audience_mode": rule["audience_mode"],
        "start_days": rule["start_days"],
        "end_days": rule["end_days"],
        "authorized_count": len(rule["source_item_ids"]),
        "template_example": message.safe_example(),
        "confirmation_digest": rule["confirmation_digest"],
    }


async def authorize_schedule(session: AsyncSession, row: EasyWeekVoucherProductionApproval, *, now: datetime) -> None:
    """Caller holds the batch lock. Refuse drift before consuming the primary approval."""
    offered = row.followup_rule
    selection = ScheduleSelection.model_validate({key: offered[key] for key in ScheduleSelection.model_fields})
    if await prepare_rule(session, row, selection) != offered:
        raise ScheduleRefused(UNCONFIRMED)
    # All previous permissions on these slots have just been proved unused.
    # Close them under the primary header lock before reserving the slots for
    # this approval. An earlier scheduler tick may already have closed them.
    await session.execute(
        update(EasyWeekVoucherFollowupScheduleItem)
        .where(
            EasyWeekVoucherFollowupScheduleItem.source_item_id.in_(offered["source_item_ids"]),
            EasyWeekVoucherFollowupScheduleItem.status == "waiting",
        )
        .values(status="excluded", reason_code=PRIMARY_NOT_SENT, checked_at=now, next_check_at=None, lease_token=None)
    )
    schedule = EasyWeekVoucherFollowupSchedule(
        source_batch_id=row.batch_id,
        production_approval_id=row.id,
        **selection.model_dump(),
        authorized_count=len(offered["source_item_ids"]),
        principal=row.principal,
        sender_digest=offered["sender_digest"],
        template_body_digest=offered["template_body_digest"],
        policy_version=offered["policy_version"],
        source_frozen_digest=row.frozen_digest,
        authorized_at=now,
    )
    session.add(schedule)
    await session.flush()
    session.add_all(
        EasyWeekVoucherFollowupScheduleItem(schedule_id=schedule.id, source_item_id=item_id)
        for item_id in offered["source_item_ids"]
    )


async def authorizes_item(
    session: AsyncSession, schedule: EasyWeekVoucherFollowupSchedule, source_item_id: int
) -> bool:
    """Re-read the consumed primary permission, including the exact authorized source set."""
    row = await session.get(EasyWeekVoucherProductionApproval, schedule.production_approval_id)
    if row is None or row.status != "consumed" or row.stage != "deliver":
        return False
    # An earlier DELIVER may have expired or stopped before this slot's
    # primary POST. A later DELIVER does not inherit its automatic schedule.
    attempts = (
        (
            await session.execute(
                select(
                    and_(
                        PrimaryAttempt.production_approval_id == row.id,
                        PrimaryAttempt.batch_id == schedule.source_batch_id,
                        PrimaryAttempt.slot == Source.slot,
                        PrimaryAttempt.intent_uuid == Source.outbound_intent_uuid,
                        PrimaryAttempt.claimed_at == Source.send_attempted_at,
                    )
                )
                .join(Source, Source.id == PrimaryAttempt.item_id)
                .where(PrimaryAttempt.item_id == source_item_id)
                .limit(2)
            )
        )
        .scalars()
        .all()
    )
    if attempts != [True]:
        return False
    rule = dict(row.followup_rule or {})
    digest = rule.pop("confirmation_digest", None)
    items = rule.get("source_item_ids")
    return (
        digest == confirmation_digest(row, rule)
        and row.company_id == KARLSRUHE_COMPANY_ID
        and row.batch_id == schedule.source_batch_id
        and row.frozen_digest == schedule.source_frozen_digest
        and row.principal == schedule.principal
        and rule.get("sender_digest") == schedule.sender_digest
        and rule.get("template_body_digest") == schedule.template_body_digest
        and rule.get("policy_version") == schedule.policy_version == scheduling.SCHEDULE_POLICY_VERSION
        and rule.get("failure_policy_version") == failure_policy.CURRENT_FAILURE_POLICY.version
        and rule.get("audience_mode") == schedule.audience_mode
        and rule.get("start_days") == schedule.start_days
        and rule.get("end_days") == schedule.end_days
        and isinstance(items, list)
        and schedule.authorized_count == len(items) == row.stage_target_count
        and source_item_id in items
    )
