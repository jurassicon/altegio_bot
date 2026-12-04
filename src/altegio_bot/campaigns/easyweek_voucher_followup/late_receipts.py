"""Reconcile a late scheduled POST against the retained, signed Meta journal."""

from __future__ import annotations

import logging
from datetime import datetime

from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks
from altegio_bot.campaigns.easyweek_voucher_followup.send_identity import SCHEDULED_RECEIPT_RECHECK
from altegio_bot.models.models import (
    FOLLOWUP_CALLBACK_FAILED,
    FOLLOWUP_CALLBACK_KINDS,
    INBOUND_AUTHENTICITY_SIGNED,
    WhatsAppEvent,
)
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.webhooks.whatsapp_statuses import extract_statuses
from altegio_bot.whatsapp_consent import is_chatwoot_sourced, recipient_route_digest, sender_route_digest

logger = logging.getLogger(__name__)


async def reconcile(maker: async_sessionmaker[AsyncSession], *, now: datetime, send_id: int | None = None) -> None:
    """Recover one exact response; the durable marker makes interruption retryable.

    The normal inbox already knows the ID before this starts. Scan only the
    signed journal since this claim, without holding either the identifier lock
    or the send row lock. PostgreSQL filters candidate events by status ID;
    compare the unmodified identity and both route halves inside each change.
    """
    pending = select(Send).where(
        Send.run_id.is_(None),
        Send.provider_message_id.is_not(None),
        Send.evidence.contains({SCHEDULED_RECEIPT_RECHECK: True}),
    )
    if send_id is not None:
        pending = pending.where(Send.id == send_id)
    try:
        async with maker() as reader:
            send = await reader.scalar(pending.order_by(Send.updated_at, Send.id).limit(1))
            if send is None:
                return
            events = await reader.stream_scalars(
                select(WhatsAppEvent)
                .where(
                    WhatsAppEvent.received_at >= send.claimed_at,
                    WhatsAppEvent.status != "ignored",
                    WhatsAppEvent.inbound_authenticity == INBOUND_AUTHENTICITY_SIGNED,
                    text("wa_status_id_keys_v1(payload) && ARRAY[md5(:message_id)]"),
                )
                .order_by(WhatsAppEvent.received_at, WhatsAppEvent.id)
                .execution_options(yield_per=32),
                {"message_id": send.provider_message_id},
            )
            async for event in events:
                if is_chatwoot_sourced(event, event.payload):
                    continue
                for status in extract_statuses(event.payload, observed_at=event.received_at):
                    if (
                        status["provider_message_id"] != send.provider_message_id
                        or status["status"] not in FOLLOWUP_CALLBACK_KINDS
                    ):
                        continue
                    sender = sender_route_digest(status["phone_number_id"])
                    recipient = recipient_route_digest(status["recipient_id"])
                    # An exact signed failure with missing route evidence goes
                    # through the inbox's conflict verdict. An explicitly
                    # different route is unrelated even when its other half
                    # is missing. Success still requires both route halves.
                    if sender not in (None, send.sender_digest) or recipient not in (None, send.recipient_digest):
                        continue
                    if status["status"] != FOLLOWUP_CALLBACK_FAILED and (sender is None or recipient is None):
                        continue
                    async with maker.begin() as writer:
                        await callbacks.record_followup_callback(
                            writer,
                            status=status,
                            kind=status["status"],
                            whatsapp_event_id=event.id,
                            signature_verified=True,
                            observed_at=now,
                        )
            identity = send.id
        async with maker.begin() as writer:
            saved = await writer.get(Send, identity, with_for_update=True)
            if saved is not None and SCHEDULED_RECEIPT_RECHECK in saved.evidence:
                updated = dict(saved.evidence)
                del updated[SCHEDULED_RECEIPT_RECHECK]
                saved.evidence = updated
    except (SQLAlchemyError, OSError) as exc:
        # The exact POST result is already committed. A future sweep retries
        # the idempotent evidence lookup, with no authority to send.
        logger.warning("scheduled follow-up receipt reconciliation deferred (%s)", type(exc).__name__)
