"""Recovery and HTTP admission share a single spent attempt, including late replies."""

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
from sqlalchemy import select

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, send_ledger
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, person_phone, status_payload
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic


async def test_recovery_while_opening_sender_prevents_post(session_maker):
    _, carrier, sender = await authorize(session_maker)
    entered, release = asyncio.Event(), asyncio.Event()
    clock = [NOW]

    @asynccontextmanager
    async def open_sender():
        entered.set()
        await release.wait()
        yield sender

    carrier.sender = open_sender
    async with asyncio.timeout(8), asyncio.TaskGroup() as tasks:
        worker = tasks.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0]))
        await entered.wait()
        clock[0] += timedelta(minutes=11)
        await scheduler.recover_stale_claims(session_maker, now=clock[0])
        assert await reports(session_maker) == ([("attempted", None)], [("unknown", 1)])
        # A recovered row with no handoff has the same shape as a historical
        # unknown. Even a signed receipt on this route cannot supply its ID.
        async with session_maker.begin() as db:
            unowned = await callbacks.record_unmatched_followup_callback(
                db,
                status=status_payload(
                    provider_message_id="wamid.unowned", kind="read", recipient_phone=person_phone(1)
                ),
                kind="read",
                signature_verified=True,
                observed_at=clock[0],
            )
            assert not unowned.stored
        release.set()
    assert worker.result()
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    assert sender.count == 0
    assert await reports(session_maker) == ([("attempted", None)], [("unknown", 1)])


@pytest.mark.parametrize("receipt", ["before_recovery", "before_response", "after_response", "lost_response"])
async def test_recovery_while_post_is_in_flight_keeps_one_attempt_and_its_exact_result(session_maker, receipt):
    _, carrier, _ = await authorize(session_maker)
    entered, release = asyncio.Event(), asyncio.Event()
    clock = [NOW]
    message_id = "wamid.followup.1"

    class HeldSender(CountingSender):
        async def send_voucher_template(self, **kwargs):
            answer = await super().send_voucher_template(**kwargs)
            entered.set()
            await release.wait()
            if receipt == "lost_response":
                raise TimeoutError
            return answer

    def payload(kind, phone):
        return status_payload(provider_message_id=message_id, kind=kind, recipient_phone=phone, event_at=clock[0])

    async def early_delivery():
        async with session_maker.begin() as db:
            return await callbacks.record_unmatched_followup_callback(
                db,
                status=payload("delivered", person_phone(1)),
                kind="delivered",
                signature_verified=True,
                observed_at=clock[0],
            )

    carrier.sender_obj = sender = HeldSender()
    async with asyncio.timeout(8), asyncio.TaskGroup() as tasks:
        worker = tasks.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0]))
        await entered.wait()
        if receipt == "before_recovery":
            assert (await early_delivery()).stored
        clock[0] += timedelta(minutes=11)
        await scheduler.recover_stale_claims(session_maker, now=clock[0])
        assert await reports(session_maker) == ([("attempted", None)], [("unknown", 1)])
        if receipt == "before_response":
            async with session_maker.begin() as db:
                foreign = await callbacks.record_unmatched_followup_callback(
                    db,
                    status=payload("delivered", person_phone(2)),
                    kind="delivered",
                    signature_verified=True,
                    observed_at=clock[0],
                )
                assert not foreign.stored
                unsigned = await callbacks.record_unmatched_followup_callback(
                    db,
                    status=payload("delivered", person_phone(1)),
                    kind="delivered",
                    signature_verified=False,
                    observed_at=clock[0],
                )
                assert not unsigned.stored
            assert (await early_delivery()).stored
        release.set()
    assert worker.result()
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    assert sender.count == 1

    async with session_maker.begin() as db:
        row = (await db.scalars(select(Send))).one()
        assert row.attempt_count == 1
        if receipt == "lost_response":
            assert row.status == "unknown" and row.provider_message_id is None
            return
        assert row.provider_message_id == message_id and row.http_status == 200
        if receipt == "after_response":
            assert row.status == "accepted"
        else:
            assert row.status == "delivered"
            matched = (await db.scalars(select(Callback))).one()
            assert matched.send_id == row.id and matched.match_state == "confirmed" and matched.route_proven
        later = await callbacks.record_followup_callback(
            db,
            status=payload("read", person_phone(1)),
            kind="read",
            signature_verified=True,
            observed_at=clock[0],
        )
        assert later.advanced and row.status == "read"
        send_id = row.id

    # Neither replaying an older provider answer nor another recovery may demote a signed receipt.
    assert (
        await send_ledger.record_send_outcome(
            session_maker,
            send_id=send_id,
            status="accepted",
            reason_code=None,
            provider_message_id=message_id,
            http_status=200,
            now=clock[0],
        )
        == "superseded"
    )
    await scheduler.recover_stale_claims(session_maker, now=clock[0])
    assert await reports(session_maker) == ([("attempted", None)], [("read", 1)])
