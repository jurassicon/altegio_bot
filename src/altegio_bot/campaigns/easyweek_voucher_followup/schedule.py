"""Operator access to the authorisation captured alongside a primary DELIVER."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any, Final
from zoneinfo import ZoneInfo

from sqlalchemy import and_, case, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from altegio_bot.campaigns.easyweek_voucher_followup.send_identity import TERMINALLY_STOPPED
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupSchedule as Schedule,
)
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupScheduleItem as Item,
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

SCHEDULE_POLICY_VERSION: Final = "scheduled-v1"
KARLSRUHE_ZONE: Final = ZoneInfo("Europe/Berlin")


async def source_schedule_stopped_at(session: AsyncSession, *, source_item_id: int) -> datetime | None:
    return await session.scalar(
        select(func.min(Schedule.stopped_at))
        .join(Item, Item.schedule_id == Schedule.id)
        .where(Item.source_item_id == source_item_id)
    )


async def stop_schedule(
    sessions: async_sessionmaker[AsyncSession], *, batch_id: int, schedule_id: int, principal: str
) -> bool:
    """Serialize cancellation and claims on the original batch. A spent POST keeps its outcome."""
    async with sessions.begin() as db:
        await db.scalar(select(Batch.id).where(Batch.id == batch_id).with_for_update())
        schedule = await db.scalar(
            select(Schedule).where(Schedule.id == schedule_id, Schedule.source_batch_id == batch_id).with_for_update()
        )
        if schedule is None:
            return False
        if schedule.stopped_at is None:
            now = datetime.now(UTC)
            schedule.stopped_at, schedule.stopped_by = now, principal
            # STOP owns the original vouchers across approvals. Lock and close
            # all their pending positions in this transaction so a returning
            # eligibility check cannot replace the operator's decision.
            sources = select(Item.source_item_id).where(Item.schedule_id == schedule_id)
            # An older API may already have stopped the source through a different
            # approval without updating this physical row. Keep that first decision.
            other_item = aliased(Item)
            previous_stop = (
                select(func.min(Schedule.stopped_at))
                .join(other_item, other_item.schedule_id == Schedule.id)
                .where(other_item.source_item_id == Item.source_item_id, Schedule.id != schedule_id)
                .correlate(Item)
                .scalar_subquery()
            )
            await db.execute(
                update(Item)
                .where(Item.source_item_id.in_(sources), Item.status.in_(("waiting", "checking")))
                .values(
                    status="stopped",
                    reason_code=case(
                        (and_(Item.schedule_id == schedule_id, previous_stop.is_(None)), "schedule_stopped"),
                        else_=TERMINALLY_STOPPED,
                    ),
                    next_check_at=None,
                    lease_token=None,
                    checked_at=func.coalesce(previous_stop, now),
                )
            )
        return True


async def schedule_reports(session: AsyncSession, *, batch_id: int) -> list[dict[str, Any]]:
    """Read one consistent statement; expose positions and proof outcomes without customer identifiers."""
    records = await session.execute(
        select(
            Schedule,
            Item,
            Source.slot,
            case((and_(Attempt.id.is_not(None), Source.send_attempt_count == 1), Source.send_attempted_at)),
            Send.status,
            Send.attempt_count,
            Send.reason_code,
            Send.http_status,
            # answered_at can also mark a locally recorded transport failure.
            # Only expose it as the time of an HTTP reply when a status was received.
            case((Send.http_status.is_not(None), Send.answered_at)),
            func.min(Schedule.stopped_at).over(partition_by=Item.source_item_id),
        )
        .join(Item, Item.schedule_id == Schedule.id)
        .join(Source, Source.id == Item.source_item_id)
        .outerjoin(
            Attempt,
            and_(
                Attempt.item_id == Source.id,
                Attempt.intent_uuid == Source.outbound_intent_uuid,
                Attempt.claimed_at == Source.send_attempted_at,
                Attempt.batch_id == Schedule.source_batch_id,
                Attempt.slot == Source.slot,
                Attempt.production_approval_id == Schedule.production_approval_id,
            ),
        )
        .outerjoin(Send, Send.schedule_item_id == Item.id)
        .where(Schedule.source_batch_id == batch_id)
        .order_by(Schedule.id, Source.slot)
    )
    reports: dict[int, dict[str, Any]] = {}
    for (
        schedule,
        item,
        slot,
        sent_at,
        outcome,
        attempts,
        send_reason,
        http_status,
        response_at,
        source_stopped_at,
    ) in records:
        if schedule.id not in reports:
            reports[schedule.id] = {
                "id": schedule.id,
                "audience_mode": schedule.audience_mode,
                "start_days": schedule.start_days,
                "end_days": schedule.end_days,
                "authorized_count": schedule.authorized_count,
                "authorized_at": schedule.authorized_at.isoformat(),
                "stopped_at": schedule.stopped_at.isoformat() if schedule.stopped_at else None,
                "counters": Counter(),
                "attempts": 0,
                "rows": [],
            }
        report = reports[schedule.id]
        status, reason, decided_at = item.status, item.reason_code or send_reason, item.checked_at
        # STOP covers the original position across DELIVER approvals. Report
        # its effective decision even before the next worker tick, while
        # preserving previously completed decisions and the actual send result.
        if source_stopped_at is not None and not attempts:
            # Two older APIs could each stop their own schedule. The later
            # header is authentic, but the shared voucher was already stopped.
            later_direct_stop = (
                status == "stopped"
                and reason == "schedule_stopped"
                and schedule.stopped_at is not None
                and schedule.stopped_at > source_stopped_at
            )
            # A pre-upgrade worker could finish its history check after a
            # different approval had already stopped this voucher.
            later_check = (
                decided_at is not None
                and decided_at > source_stopped_at
                and status
                in (
                    "excluded",
                    "expired",
                    "unknown",
                )
            )
            if status in ("waiting", "checking") or later_direct_stop or later_check:
                status, reason, decided_at = "stopped", TERMINALLY_STOPPED, source_stopped_at
        report["counters"][status] += 1
        report["attempts"] += attempts or 0
        report["rows"].append(
            {
                "slot": slot,
                "status": status,
                "reason_code": reason,
                "checked_at": decided_at.astimezone(KARLSRUHE_ZONE).isoformat() if decided_at else None,
                "opens_at": (sent_at + timedelta(days=schedule.start_days)).astimezone(KARLSRUHE_ZONE).isoformat()
                if sent_at
                else None,
                "closes_at": (sent_at + timedelta(days=schedule.end_days)).astimezone(KARLSRUHE_ZONE).isoformat()
                if sent_at
                else None,
                "attempts": attempts or 0,
                "outcome": outcome,
                "http_status": http_status,
                "http_response_at": response_at.astimezone(KARLSRUHE_ZONE).isoformat() if response_at else None,
            }
        )
    return list(reports.values())
