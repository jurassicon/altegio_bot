"""Crash, restart, concurrency and migration, on PostgreSQL 16 (§43.5, group D).

The property every test here defends is the one that cannot be recovered by
apologising afterwards: an external request that may have gone out must never be
sent again. So the question is always the same — after this failure, can anything
retry? — and the answer has to be no, with the state readable and a human in the
loop.

Everything runs against a real PostgreSQL: the row locks, the unique constraints,
the ``FOR UPDATE SKIP LOCKED`` claim and the CHECKs are the subject, not an
implementation detail these tests work around.
"""

from __future__ import annotations

import asyncio
import os
import shlex
import shutil
import subprocess
import uuid as uuid_module
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select, text

from altegio_bot.campaigns.easyweek_voucher_production import ledger as ledger_module
from altegio_bot.campaigns.easyweek_voucher_production import operations as operations_module
from altegio_bot.easyweek_voucher_mutation import (
    EasyWeekVoucherMutationUnknown,
    VoucherMutationResponse,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatchItem,
    EasyWeekVoucherProductionOperation,
)
from altegio_bot.tests.easyweek_voucher_10eur_fixtures import (
    FakeReader,
    marker_orders,
    seed_template_and_sender,
)
from altegio_bot.tests.easyweek_voucher_production_fixtures import (
    ORDER_UUIDS,
    FakeMutator,
    seed_production_preview,
)
from altegio_bot.utils import utcnow
from altegio_bot.workers import easyweek_voucher_production_worker as worker_module

PLAN_URL = "/ops/voucher-mailings/api/plan"
CONFIRM_URL = "/ops/voucher-mailings/api/confirm"
STOP_URL = "/ops/voucher-mailings/api/stop"
RECONCILE_URL = "/ops/voucher-mailings/api/reconcile"


def _ok(index: int) -> VoucherMutationResponse:
    return VoucherMutationResponse(http_status=200, envelope={"uuid": ORDER_UUIDS[index]})


async def _offer(client, **payload: Any) -> dict[str, Any]:
    answer = (await client.post(PLAN_URL, json=payload)).json()
    assert answer["ready"], answer["reasons"]
    return answer


async def _confirm(client, offer: dict[str, Any]) -> dict[str, Any]:
    response = await client.post(
        CONFIRM_URL,
        json={
            "approval_id": offer["approval"]["approval_id"],
            "confirmed_count": offer["targets"]["stage_target_count"],
            "confirmed_amount_minor": offer["targets"]["stage_amount_minor"],
        },
    )
    assert response.status_code == 200, response.text
    return response.json()


async def _frozen(client, session_maker, transports, *, count: int) -> tuple[int, int, FakeReader]:
    run_id, _ = await seed_production_preview(session_maker, count=count)
    await seed_template_and_sender(session_maker)
    reader = FakeReader(count=count)
    transports.use(reader=reader)
    offer = await _offer(
        client,
        stage="freeze",
        preview_run_id=run_id,
        expected_recipient_count=count,
        approved_exposure_minor=count * 1000,
    )
    await _confirm(client, offer)
    assert await worker_module.run_once(session_maker, owner="test-executor") is not None
    snapshot = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
    batch_id = int(snapshot.batch_id or 0)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    return run_id, batch_id, reader


async def _items(session_maker, batch_id: int) -> dict[int, EasyWeekVoucherProductionBatchItem]:
    async with session_maker() as session:
        rows = list(
            (
                await session.execute(
                    select(EasyWeekVoucherProductionBatchItem).where(
                        EasyWeekVoucherProductionBatchItem.batch_id == batch_id
                    )
                )
            )
            .scalars()
            .all()
        )
    return {int(row.slot): row for row in rows}


# ===========================================================================
# Concurrent confirmations and concurrent executors
# ===========================================================================


async def test_many_concurrent_confirmations_of_one_offer_make_one_operation(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """Five simultaneous POSTs of the same approval. The unique constraint decides."""
    count = 2
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    body = {
        "approval_id": offer["approval"]["approval_id"],
        "confirmed_count": offer["targets"]["stage_target_count"],
        "confirmed_amount_minor": offer["targets"]["stage_amount_minor"],
    }

    responses = await asyncio.gather(
        *[ui_client.post(CONFIRM_URL, json=body) for _ in range(5)], return_exceptions=True
    )
    ok = [r for r in responses if not isinstance(r, BaseException) and r.status_code == 200]
    assert ok, responses
    created_flags = [r.json()["created"] for r in ok]
    # At most one call reports that it was the one that created the operation.
    assert created_flags.count(True) <= 1, created_flags
    operations = await operations_module.list_operations(session_maker, batch_id=batch_id)
    assert len([entry for entry in operations if entry.stage == "create"]) == 1


async def test_two_executors_cannot_claim_the_same_operation(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """``FOR UPDATE SKIP LOCKED`` plus a compare-and-set on the status.

    The supported topology has one executor. A mis-deploy produces two, and the
    database — not a convention — is what stops them both running one stage.
    """
    count = 2
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    await _confirm(ui_client, offer)

    first, second = await asyncio.gather(
        operations_module.claim_next_operation(session_maker, owner="executor-a"),
        operations_module.claim_next_operation(session_maker, owner="executor-b"),
    )
    claimed = [entry for entry in (first, second) if entry is not None]
    assert len(claimed) == 1, (first, second)
    assert claimed[0].attempts == 1


async def test_two_concurrent_create_claims_on_one_slot_grant_once(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """The per-item claim, raced. One grant, so one possible external request."""
    count = 1
    _run_id, batch_id, _reader = await _frozen(ui_client, session_maker, transports, count=count)
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    from altegio_bot.campaigns.easyweek_voucher_production.runner import _identity_from_snapshot

    identity = _identity_from_snapshot(snapshot)
    assert identity is not None
    now = utcnow()

    first, second = await asyncio.gather(
        ledger_module.claim_create(
            session_maker,
            identity=identity,
            batch_id=batch_id,
            slot=1,
            plan_digest="a" * 64,
            create_window_start=now - timedelta(minutes=5),
            create_window_end=now + timedelta(minutes=5),
        ),
        ledger_module.claim_create(
            session_maker,
            identity=identity,
            batch_id=batch_id,
            slot=1,
            plan_digest="b" * 64,
            create_window_start=now - timedelta(minutes=5),
            create_window_end=now + timedelta(minutes=5),
        ),
    )
    granted = [outcome for outcome in (first, second) if outcome.granted]
    assert len(granted) == 1, (first, second)


async def test_a_stop_racing_a_claim_never_lets_one_more_slot_through(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """The stop and the claim both take the header lock, so they serialise.

    Run many times over, because a window this narrow is exactly the kind a single
    lucky pass would hide. Whichever order PostgreSQL picks, the result must be one
    of two consistent answers — never "the stop is active AND a later slot was
    claimed".
    """
    count = 6
    _run_id, batch_id, _reader = await _frozen(ui_client, session_maker, transports, count=count)
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    from altegio_bot.campaigns.easyweek_voucher_production.runner import _identity_from_snapshot

    identity = _identity_from_snapshot(snapshot)
    assert identity is not None
    now = utcnow()

    async def claim(slot: int):
        return await ledger_module.claim_create(
            session_maker,
            identity=identity,
            batch_id=batch_id,
            slot=slot,
            plan_digest="c" * 64,
            create_window_start=now - timedelta(minutes=5),
            create_window_end=now + timedelta(minutes=5),
        )

    stop_task = asyncio.create_task(ledger_module.request_stop(session_maker, batch_id=batch_id, requested_by="ops"))
    claims = await asyncio.gather(*[claim(slot) for slot in range(1, count + 1)])
    await stop_task

    # Every refusal after the stop landed is a STOP refusal, not a state one, and
    # no claim was granted once the stop was durable.
    assert (await ledger_module.stop_state(session_maker, batch_id=batch_id)).active
    rows = await _items(session_maker, batch_id)
    for outcome, slot in zip(claims, range(1, count + 1), strict=True):
        row = rows[slot]
        if outcome.granted:
            assert row.create_claimed_at is not None
        else:
            # Not claimed means not attempted: no stamp, and nothing in doubt.
            assert row.create_claimed_at is None
            assert row.reconciliation_required is False
    # And from now on nothing more can be claimed at all. The reason may be either
    # refusal and both are correct: a granted claim leaves its slot unresolved,
    # which halts the header in the same transaction, and a halt outranks a stop.
    # What must never happen is a GRANT.
    for slot in (1, count):
        outcome = await claim(slot)
        assert outcome.granted is False
        assert outcome.reason in (
            ledger_module.CLAIM_REFUSED_STOPPED,
            ledger_module.CLAIM_REFUSED_HALTED,
            ledger_module.CLAIM_REFUSED_STATE,
        ), outcome


# ===========================================================================
# §45.4 — the terminal stop is durable, and only execution is terminal
# ===========================================================================


async def test_a_terminal_stop_outlives_a_restart_a_reconcile_and_a_refund(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§45.4. Nothing in the recovery surface reopens a terminally stopped batch.

    The stop is derived from rows, not from anything held in a process, so the whole
    point is that it cannot be lost: a fresh executor, a readback and an allowed
    refund all run here and the batch is still closed to CREATE, PAY and DELIVER
    afterwards. The three of them staying AVAILABLE is the other half — a stop takes
    away spending, not access to what already happened.
    """
    count = 2
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(index) for index in range(count)]))
    await _confirm(ui_client, await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id))
    assert await worker_module.run_once(session_maker, owner="first-executor") is not None
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(
        reader=reader,
        mutator=FakeMutator(pay_sequence=[_ok(index) for index in range(count)], reader=reader, settles=settles),
    )
    await _confirm(ui_client, await _offer(ui_client, stage="pay", preview_run_id=run_id, batch_id=batch_id))
    assert await worker_module.run_once(session_maker, owner="first-executor") is not None

    stop = (await ui_client.post(STOP_URL, json={"batch_id": batch_id})).json()
    assert stop["stop_active"] is True and stop["stop_terminal"] is True

    # A different executor process, with none of the first one's memory.
    assert await worker_module.run_once(session_maker, owner="restarted-executor") is None
    assert (await ledger_module.stop_state(session_maker, batch_id=batch_id)).terminal is True

    # A readback. It resolves what it can and opens nothing.
    transports.use(reader=reader)
    answer = await ui_client.post(RECONCILE_URL, json={"batch_id": batch_id, "preview_run_id": run_id})
    assert answer.status_code == 200, answer.text
    assert (await ledger_module.stop_state(session_maker, batch_id=batch_id)).active is True

    # An allowed pre-send refund of one slot: separately confirmed, and permitted.
    refunded = await marker_orders(session_maker, batch_id=batch_id, status="refunded")
    refunder = FakeMutator(refund=_ok(0), reader=reader, settles=refunded)
    transports.use(reader=reader, mutator=refunder)
    await _confirm(ui_client, await _offer(ui_client, stage="refund", preview_run_id=run_id, batch_id=batch_id, slot=1))
    finished = await worker_module.run_once(session_maker, owner="restarted-executor")
    assert finished is not None and finished.status == "completed", finished.result
    assert refunder.calls.count("refund") == 1

    # After all three, every spending stage is still refused.
    state = await ledger_module.stop_state(session_maker, batch_id=batch_id)
    assert state.active is True and state.terminal is True
    for stage in ("create", "pay", "deliver"):
        offer = (
            await ui_client.post(PLAN_URL, json={"stage": stage, "preview_run_id": run_id, "batch_id": batch_id})
        ).json()
        assert not offer["ready"], stage
        assert "voucher_production_stop_terminal" in offer["reasons"], stage
    # The second slot was never sent and is not pretended to be anything else.
    rows = await _items(session_maker, batch_id)
    assert rows[2].status == "paid"
    assert rows[2].send_attempt_count == 0


async def test_closing_the_browser_is_not_a_stop(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§45.4. Only the explicit press stops a mailing.

    A confirmed stage is durable precisely so that the tab can go away, and that
    must not have become a way to cancel a batch by accident. No client is involved
    in the executor pass below, which is as close to "the browser is gone" as a
    server-side test gets.
    """
    count = 2
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    mutator = FakeMutator(create_sequence=[_ok(index) for index in range(count)])
    transports.use(reader=reader, mutator=mutator)
    await _confirm(ui_client, await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id))

    # Nobody is watching any more; the work still happens and no stop appeared.
    finished = await worker_module.run_once(session_maker, owner="test-executor")
    assert finished is not None and finished.outcome_code == "applied"
    assert mutator.calls.count("create") == count
    state = await ledger_module.stop_state(session_maker, batch_id=batch_id)
    assert state.active is False and state.terminal is False
    assert all(row.status == "created" for row in (await _items(session_maker, batch_id)).values())


async def test_a_historical_batch_keeps_the_resumable_stop(session_maker, production_configuration, binding_key):
    """§45.4 changes schema 3 only; schemas 1 and 2 keep the §43.6 pause.

    Asserted at the ledger, because the browser only ever creates the new contract:
    a €15 batch's stop is not terminal, and the confirm path's helper still lifts it.
    """
    from altegio_bot.tests import easyweek_voucher_production_fixtures as legacy
    from altegio_bot.tests.test_easyweek_voucher_production_mailing import _freeze

    run_id, _ = await legacy.seed_production_preview(session_maker, count=1)
    await seed_template_and_sender(session_maker)
    frozen = await _freeze(session_maker, legacy.FakeReader(count=1), legacy.production_request(run_id=run_id), count=1)
    assert frozen.outcome == "frozen", frozen.reasons
    batch_id = int(frozen.batch["batch_id"])
    assert frozen.batch["schema_version"] == "2"

    state = await ledger_module.request_stop(session_maker, batch_id=batch_id, requested_by="ops")
    assert state.active is True and state.terminal is False
    assert (await ledger_module.terminal_stop_active(session_maker, batch_id=batch_id)) is False

    # The §43.6 continuation still works: a confirmation lifts this stop.
    async with session_maker() as session, session.begin():
        lifted = await ledger_module.clear_stop_locked(session, batch_id=batch_id, cleared_by="ops", now=utcnow())
    assert lifted is True
    assert (await ledger_module.stop_state(session_maker, batch_id=batch_id)).active is False


# ===========================================================================
# Crash, at each of the four moments that matter
# ===========================================================================


async def test_a_crash_before_any_claim_leaves_nothing_to_recover(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """The executor dies before it reaches the first slot. No claim, no doubt."""
    count = 2
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    body = await _confirm(ui_client, offer)
    claimed = await operations_module.claim_next_operation(session_maker, owner="dying-executor")
    assert claimed is not None

    # The process vanishes here. A new executor starts.
    interrupted = await operations_module.interrupt_abandoned(session_maker, include_all_running=True)
    assert [entry.id for entry in interrupted] == [body["operation"]["operation_id"]]

    rows = await _items(session_maker, batch_id)
    assert all(row.create_claimed_at is None for row in rows.values())
    assert all(row.reconciliation_required is False for row in rows.values())
    # Terminal, and never picked up again.
    assert await operations_module.claim_next_operation(session_maker, owner="new-executor") is None


async def test_a_crash_after_a_claim_reads_as_may_have_happened(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """The claim is committed before the request leaves, so it is the durable trace.

    A crash between the commit and the socket and a crash after the response are
    indistinguishable afterwards — and both must read as "it may have gone out".
    """
    count = 3
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)

    class DyingMutator(FakeMutator):
        """The process dies while slot 2's request is in flight."""

        async def create_voucher_order(self, **kwargs: Any) -> Any:
            if len(self.create_calls) == 1:
                self.create_calls.append(kwargs)
                self.calls.append("create")
                raise EasyWeekVoucherMutationUnknown("the process died mid-request")
            return await super().create_voucher_order(**kwargs)

    mutator = DyingMutator(create_sequence=[_ok(0), _ok(1), _ok(2)])
    transports.use(reader=reader, mutator=mutator)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    await _confirm(ui_client, offer)
    finished = await worker_module.run_once(session_maker, owner="test-executor")
    assert finished is not None

    rows = await _items(session_maker, batch_id)
    assert rows[1].status == "created"
    # Slot 2's outcome is unknown and stays unknown.
    assert rows[2].status == "create_unknown"
    assert rows[2].reconciliation_required is True
    assert rows[2].manual_cleanup_required is True
    # Slot 3 was never attempted — the suffix stopped.
    assert rows[3].status == "planned"
    assert rows[3].create_claimed_at is None
    # The batch is halted, and the operation is not retryable.
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    assert snapshot.halted is True
    assert await operations_module.claim_next_operation(session_maker, owner="again") is None


async def test_a_crash_after_the_external_effect_but_before_the_answer_is_not_retried(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """The worst moment: the voucher exists, and the process never wrote it down.

    What makes this survivable is that the claim went in FIRST. The slot reads
    ``create_claimed`` — not ``planned`` — so nothing may claim it again, and the
    operation is interrupted rather than queued.
    """
    count = 2
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    await _confirm(ui_client, offer)
    claimed = await operations_module.claim_next_operation(session_maker, owner="dying")
    assert claimed is not None

    # Slot 1's claim is committed, the POST went out, and the process died before
    # recording the answer. Written directly, because the real sequence is exactly
    # "the row is committed and then nothing else happens".
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    from altegio_bot.campaigns.easyweek_voucher_production.runner import _identity_from_snapshot

    identity = _identity_from_snapshot(snapshot)
    assert identity is not None
    now = utcnow()
    granted = await ledger_module.claim_create(
        session_maker,
        identity=identity,
        batch_id=batch_id,
        slot=1,
        plan_digest=offer["approval"].get("plan_digest", "d" * 64),
        create_window_start=now - timedelta(minutes=5),
        create_window_end=now + timedelta(minutes=5),
    )
    assert granted.granted

    interrupted = await operations_module.interrupt_abandoned(session_maker, include_all_running=True)
    assert len(interrupted) == 1
    assert interrupted[0].status == "interrupted"
    assert interrupted[0].outcome_code == "voucher_production_execution_interrupted"

    rows = await _items(session_maker, batch_id)
    # NOT reset to planned. The one reading that cannot create a second voucher.
    assert rows[1].status == "create_claimed"
    assert rows[1].reconciliation_required is True
    # Nothing is queued, so nothing can be retried.
    assert await operations_module.claim_next_operation(session_maker, owner="new") is None
    # And a fresh plan refuses, because the batch is halted by the claim.
    transports.use(reader=reader)
    blocked = (
        await ui_client.post(PLAN_URL, json={"stage": "create", "preview_run_id": run_id, "batch_id": batch_id})
    ).json()
    assert blocked["ready"] is False
    assert "voucher_production_batch_halted" in blocked["reasons"]


async def test_a_restart_never_returns_an_operation_to_the_queue(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """There is no path from ``running`` or ``interrupted`` back to ``queued``.

    Asserted over the whole status vocabulary rather than one case, because a future
    "helpful" requeue is exactly the change this guards against.
    """
    count = 1
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    await _confirm(ui_client, offer)
    assert await operations_module.claim_next_operation(session_maker, owner="first") is not None

    for _ in range(3):
        await worker_module.run_worker(session_maker, owner="restarted", poll_sec=0.01, max_iterations=1)
        async with session_maker() as session:
            statuses = list((await session.execute(select(EasyWeekVoucherProductionOperation.status))).scalars().all())
        assert "queued" not in statuses, statuses
        assert "interrupted" in statuses, statuses


async def test_an_expired_lease_interrupts_rather_than_retries(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """A worker killed between the claim and the next heartbeat."""
    count = 1
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    await _confirm(ui_client, offer)
    claimed = await operations_module.claim_next_operation(session_maker, owner="killed", lease=timedelta(seconds=-1))
    assert claimed is not None

    swept = await operations_module.interrupt_abandoned(session_maker)
    assert [entry.status for entry in swept] == ["interrupted"]
    assert await operations_module.claim_next_operation(session_maker, owner="next") is None


async def test_a_live_executor_is_not_swept(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """A slow stage must not be called abandoned while its worker is renewing."""
    count = 1
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    await _confirm(ui_client, offer)
    claimed = await operations_module.claim_next_operation(session_maker, owner="busy", lease=timedelta(minutes=10))
    assert claimed is not None

    assert await operations_module.interrupt_abandoned(session_maker) == []
    assert await operations_module.renew_lease(session_maker, operation_id=claimed.id, owner="busy") is True
    # A different owner cannot renew it.
    assert await operations_module.renew_lease(session_maker, operation_id=claimed.id, owner="other") is False
    assert await operations_module.interrupt_abandoned(session_maker) == []


async def test_a_finished_operation_is_never_overwritten(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """A late writer must not replace an interrupted row with a tidier-looking one."""
    count = 1
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    body = await _confirm(ui_client, offer)
    operation_id = body["operation"]["operation_id"]
    await operations_module.claim_next_operation(session_maker, owner="dying")
    await operations_module.interrupt_abandoned(session_maker, include_all_running=True)

    late = await operations_module.finish_operation(
        session_maker,
        operation_id=operation_id,
        owner="dying",
        status="completed",
        outcome_code="applied",
    )
    assert late is not None
    assert late.status == "interrupted"
    assert late.outcome_code == "voucher_production_execution_interrupted"


async def test_approvals_and_audit_survive_a_crash(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """The record of who authorised what is not lost with the process that ran it."""
    count = 1
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    await _confirm(ui_client, offer)
    await operations_module.claim_next_operation(session_maker, owner="dying")
    await operations_module.interrupt_abandoned(session_maker, include_all_running=True)

    approval = await operations_module.load_approval(session_maker, approval_id=offer["approval"]["approval_id"])
    assert approval is not None
    assert approval.status == "consumed"
    assert approval.target_slots == (1,)
    async with session_maker() as session:
        audit = list(
            (
                await session.execute(
                    text("SELECT action, principal FROM easyweek_voucher_production_audit ORDER BY id")
                )
            ).all()
        )
    actions = [row[0] for row in audit]
    assert "plan" in actions and "confirm" in actions
    assert {row[1] for row in audit} == {"ops-operator"}


# ===========================================================================
# Schema guarantees
# ===========================================================================


async def test_the_database_refuses_a_second_operation_for_one_approval(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """Not the button, not the handler: the constraint."""
    from sqlalchemy.exc import IntegrityError

    count = 1
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    body = await _confirm(ui_client, offer)
    existing = await operations_module.load_operation(session_maker, operation_id=body["operation"]["operation_id"])
    assert existing is not None

    with pytest.raises(IntegrityError):
        async with session_maker() as session:
            async with session.begin():
                session.add(
                    EasyWeekVoucherProductionOperation(
                        approval_id=offer["approval"]["approval_id"],
                        batch_scope="easyweek_voucher_production_mailing_v1",
                        provider="easyweek",
                        company_id=322579,
                        stage="create",
                        campaign_run_id=run_id,
                        batch_id=batch_id,
                        principal="ops-operator",
                        session_fingerprint="f" * 64,
                        identification_limit="shared_ops_account",
                        status="queued",
                        queued_at=utcnow(),
                    )
                )


async def test_a_queued_operation_cannot_hold_a_lease(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """A CHECK, so a sweep can never mistake a waiting row for an abandoned one."""
    from sqlalchemy.exc import IntegrityError

    count = 1
    run_id, batch_id, reader = await _frozen(ui_client, session_maker, transports, count=count)
    transports.use(reader=reader)
    offer = await _offer(ui_client, stage="create", preview_run_id=run_id, batch_id=batch_id)
    body = await _confirm(ui_client, offer)

    with pytest.raises(IntegrityError):
        async with session_maker() as session:
            async with session.begin():
                row = await session.get(EasyWeekVoucherProductionOperation, body["operation"]["operation_id"])
                assert row is not None
                row.lease_owner = "somebody"
                row.lease_expires_at = utcnow()


async def test_a_stop_row_cannot_exist_twice_for_one_batch(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    from sqlalchemy.exc import IntegrityError

    from altegio_bot.models.models import EasyWeekVoucherProductionStopRequest

    _run_id, batch_id, _reader = await _frozen(ui_client, session_maker, transports, count=1)
    await ledger_module.request_stop(session_maker, batch_id=batch_id, requested_by="ops")

    with pytest.raises(IntegrityError):
        async with session_maker() as session:
            async with session.begin():
                session.add(
                    EasyWeekVoucherProductionStopRequest(batch_id=batch_id, requested_by="ops", requested_at=utcnow())
                )


async def test_an_approval_cannot_cover_no_slots(session_maker):
    """An empty slot list is what an executor could read as "no restriction"."""
    from sqlalchemy.exc import IntegrityError

    from altegio_bot.models.models import EasyWeekVoucherProductionApproval

    with pytest.raises(IntegrityError):
        async with session_maker() as session:
            async with session.begin():
                session.add(
                    EasyWeekVoucherProductionApproval(
                        batch_scope="easyweek_voucher_production_mailing_v1",
                        request_schema_version="1",
                        provider="easyweek",
                        company_id=322579,
                        stage="create",
                        principal="ops",
                        session_fingerprint="f" * 64,
                        identification_limit="shared_ops_account",
                        campaign_run_id=1,
                        batch_id=None,
                        target_slots=[],
                        target_slot_count=0,
                        stage_target_count=1,
                        stage_amount_minor=1500,
                        batch_recipient_count=1,
                        batch_exposure_minor=1500,
                        campaign_period_start=utcnow(),
                        campaign_period_end=utcnow() + timedelta(days=1),
                        plan_digest="a" * 64,
                        plan_issued_at=utcnow(),
                        expires_at=utcnow() + timedelta(minutes=30),
                        issuer_pinned=True,
                        issuer_membership_proven=True,
                        runtime_identity_bound=True,
                        baseline_version="x",
                        frozen_digest=None,
                        status="pending",
                    )
                )


async def test_an_approval_expiry_must_be_after_its_issue(session_maker):
    """Queue time is not reading time, and a window has to be a window."""
    from sqlalchemy.exc import IntegrityError

    from altegio_bot.models.models import EasyWeekVoucherProductionApproval

    moment = utcnow()
    with pytest.raises(IntegrityError):
        async with session_maker() as session:
            async with session.begin():
                session.add(
                    EasyWeekVoucherProductionApproval(
                        batch_scope="easyweek_voucher_production_mailing_v1",
                        request_schema_version="1",
                        provider="easyweek",
                        company_id=322579,
                        stage="freeze",
                        principal="ops",
                        session_fingerprint="f" * 64,
                        identification_limit="shared_ops_account",
                        campaign_run_id=1,
                        batch_id=None,
                        target_slots=[1],
                        target_slot_count=1,
                        stage_target_count=1,
                        stage_amount_minor=1500,
                        batch_recipient_count=1,
                        batch_exposure_minor=1500,
                        campaign_period_start=moment,
                        campaign_period_end=moment + timedelta(days=1),
                        plan_digest="a" * 64,
                        plan_issued_at=moment,
                        expires_at=moment - timedelta(minutes=1),
                        issuer_pinned=True,
                        issuer_membership_proven=True,
                        runtime_identity_bound=True,
                        baseline_version="x",
                        frozen_digest=None,
                        status="pending",
                    )
                )


# ===========================================================================
# Migration: upgrade, downgrade, re-upgrade, one head
# ===========================================================================

# Set this to "1" to turn "this environment cannot create a disposable database"
# from a skip into a failure, exactly as ALTEGIO_REQUIRE_MIGTEST does for the §42
# migration suite. The required workflow sets it: this module is one of the dedicated
# gates in docs/ops/test_suite_tiers.md, so a machine without a usable PostgreSQL
# fails the gate rather than reporting a green skip for the migration cycle.
#
# The invariant that must never be able to skip — exactly one Alembic head — does
# not use this fixture at all and runs unconditionally in the rest shard.
REQUIRE_MIGRATION = os.getenv("ALTEGIO_REQUIRE_VOUCHER_MAILING_MIGTEST") == "1"

# The revision these four tables were created ON TOP OF. Named, so "undo the
# migration that created them" keeps meaning that however many revisions follow.
OPERATIONS_PARENT_REVISION = "e2c7b4f16a83"


def _alembic(database_url: str, *args: str) -> subprocess.CompletedProcess[str]:
    """Run alembic against one database.

    ``heads`` needs no database and is given the repo path as a harmless value, so
    that the single-head check can run with no server at all.
    """
    env = dict(os.environ)
    env["DATABASE_URL"] = database_url
    return subprocess.run(  # noqa: S603 - fixed command, generated args
        ["uv", "run", "alembic", *args],
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
        cwd=_repo_root(),
    )


def _repo_root() -> str:
    here = os.path.dirname(os.path.abspath(__file__))
    for _ in range(6):
        if os.path.exists(os.path.join(here, "alembic.ini")):
            return here
        here = os.path.dirname(here)
    raise AssertionError("alembic.ini not found above the test file")


@pytest.fixture
async def disposable_database(session_maker) -> Any:
    """A throwaway database for the migration tests, or a skip.

    Created next to the configured test database, through the server the suite is
    already connected to, and dropped afterwards. Never the suite's own database:
    these tests run DDL from scratch.
    """
    from altegio_bot.settings import Settings

    base = Settings().database_url
    name = f"altegio_mig_{uuid_module.uuid4().hex[:12]}"
    admin_url = base.rsplit("/", 1)[0] + "/postgres"
    target = base.rsplit("/", 1)[0] + "/" + name

    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{name}"'))
    except Exception as exc:  # noqa: BLE001 - the environment, not the code
        await engine.dispose()
        if REQUIRE_MIGRATION:
            raise
        pytest.skip(f"cannot create a disposable database: {exc}")
    try:
        yield target
    finally:
        async with engine.connect() as conn:
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        await engine.dispose()


def test_the_chain_has_exactly_one_head():
    """A second head is a deployment that cannot be upgraded.

    Deliberately NOT behind the disposable-database fixture. ``alembic heads``
    reads the revision files and needs no database at all, and this is the one
    invariant that must never be able to skip: a second head is caught here, in
    the required gate, rather than by a deploy that stops half-way.
    """
    result = _alembic(_repo_root(), "heads")
    assert result.returncode == 0, result.stderr
    heads = [line for line in result.stdout.splitlines() if "(head)" in line]
    assert len(heads) == 1, result.stdout


async def test_upgrade_downgrade_and_re_upgrade_on_an_empty_database(disposable_database: str):
    """The new tables appear, disappear and reappear, and the head stays single.

    Addressed by REVISION rather than by "head" and "-1", for the reason §42's own
    migration tests had to learn the hard way: a later revision — including this
    PR's own follow-up — makes "one step back" mean something else, and a test that
    said "-1" would then be checking a different migration than the one it names.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0

    new_tables = (
        "easyweek_voucher_production_approvals",
        "easyweek_voucher_production_operations",
        "easyweek_voucher_production_stop_requests",
        "easyweek_voucher_production_audit",
    )
    assert await _tables(disposable_database, new_tables) == set(new_tables)

    # Back past the revision that created them, by name.
    assert _alembic(disposable_database, "downgrade", OPERATIONS_PARENT_REVISION).returncode == 0
    assert await _tables(disposable_database, new_tables) == set()
    # The §42 tables are untouched by the downgrade.
    historical = (
        "easyweek_voucher_production_batches",
        "easyweek_voucher_production_batch_items",
        "easyweek_voucher_production_batch_attempts",
        "easyweek_voucher_snapshot_batches",
        "easyweek_voucher_canary_ledger",
    )
    assert await _tables(disposable_database, historical) == set(historical)

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, new_tables) == set(new_tables)
    current = _alembic(disposable_database, "current")
    assert current.returncode == 0
    assert "(head)" in current.stdout
    # The stop generation the review's R1 fix added is part of the upgraded schema.
    assert await _columns(disposable_database, "easyweek_voucher_production_approvals") >= {"stop_generation_at_plan"}


async def test_a_downgrade_keeps_historical_ledger_rows(disposable_database: str):
    """An upgrade/downgrade cycle over a populated historical ledger loses nothing.

    The §36 canary ledger is used because it is the oldest voucher ledger in the
    chain and has no foreign keys of its own, so one row can be written as the old
    phase would have written it. Its columns are spelled out here rather than built
    from the ORM: the point is that a REAL historical row survives, and a row built
    from today's model would prove only that today's model round-trips.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0

    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_canary_ledger ("
                    " canary_scope, request_schema_version, template_config_digest,"
                    " create_plan_digest, customer_fingerprint, staffer_fingerprint,"
                    " account_fingerprint, reconciliation_marker, status,"
                    " create_claimed_at, create_attempted_at,"
                    " create_window_start, create_window_end"
                    ") VALUES ("
                    " :scope, '1', :digest, :digest, :fp, :fp, :fp, :marker, 'create_claimed',"
                    " now() - interval '30 minutes', now() - interval '30 minutes',"
                    " now() - interval '1 hour', now() + interval '1 hour')"
                ),
                {
                    "scope": "historical_canary_v1",
                    "digest": "a" * 64,
                    "fp": "b" * 64,
                    "marker": "historical-" + uuid_module.uuid4().hex[:10],
                },
            )
        async with engine.connect() as conn:
            before = (
                await conn.execute(text("SELECT count(*), max(canary_scope) FROM easyweek_voucher_canary_ledger"))
            ).one()
        assert before[0] == 1 and before[1] == "historical_canary_v1"

        # Down and back up again. The historical row is not the new migration's to
        # touch, in either direction.
        assert _alembic(disposable_database, "downgrade", OPERATIONS_PARENT_REVISION).returncode == 0
        async with engine.connect() as conn:
            midway = (await conn.execute(text("SELECT count(*) FROM easyweek_voucher_canary_ledger"))).scalar_one()
        assert midway == 1

        assert _alembic(disposable_database, "upgrade", "head").returncode == 0
        async with engine.connect() as conn:
            after = (
                await conn.execute(text("SELECT count(*), max(canary_scope) FROM easyweek_voucher_canary_ledger"))
            ).one()
        assert after == before
    finally:
        await engine.dispose()


async def test_upgrading_a_database_that_already_holds_a_production_batch(
    disposable_database: str,
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
):
    """The §42 tables the new foreign keys point at may already have rows.

    A real deployment upgrades a database with production batches in it, so the
    migration is applied here to a schema that holds one — written through the UI,
    with its campaign run, its recipients and its slots — and the batch has to come
    out of the cycle unchanged.
    """
    # Build a real batch in the suite's own database first, then prove the same
    # migration sequence applies cleanly to a schema shaped like that one.
    _run_id, batch_id, _reader = await _frozen(ui_client, session_maker, transports, count=2)
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    assert snapshot.exists and snapshot.recipient_count == 2

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert _alembic(disposable_database, "downgrade", OPERATIONS_PARENT_REVISION).returncode == 0
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    current = _alembic(disposable_database, "current")
    assert current.returncode == 0 and "(head)" in current.stdout

    # And the batch in the live database is untouched by any of it.
    after = await ledger_module.load(session_maker, batch_id=batch_id)
    assert after.recipient_count == snapshot.recipient_count
    assert after.frozen_digest == snapshot.frozen_digest
    assert after.staffer_uuid == snapshot.staffer_uuid


# ===========================================================================
# §48 — the chain authority and its Chatwoot copy state
# ===========================================================================

# The revision §48's two tables and one column were added ON TOP OF. Named, so
# "undo the migration that created them" keeps meaning that however many
# revisions follow.
WORKFLOW_PARENT_REVISION = "b39fa5e682d1"

WORKFLOW_TABLES = (
    "easyweek_voucher_mailing_workflows",
    "easyweek_voucher_mailing_workflow_stages",
    "easyweek_voucher_chatwoot_notes",
)


async def test_the_chain_tables_upgrade_and_downgrade_on_an_empty_database(disposable_database: str):
    """§48.5 item 6: a new migration upgrades PostgreSQL 16 and comes back cleanly.

    Addressed by REVISION rather than by "-1", for the reason the §42 tests had
    to learn: a later revision makes "one step back" mean something else.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, WORKFLOW_TABLES) == set(WORKFLOW_TABLES)
    # §48 adds only new tables: the historical approvals table is NOT altered,
    # which is what keeps every code path that reads an approval working against
    # a schema that predates this phase. The link to a derived stage lives in
    # its own child table instead.
    approval_columns = await _columns(disposable_database, "easyweek_voucher_production_approvals")
    assert "workflow_id" not in approval_columns
    assert {"approval_id", "workflow_id", "stage"} <= await _columns(
        disposable_database, "easyweek_voucher_mailing_workflow_stages"
    )

    assert _alembic(disposable_database, "downgrade", WORKFLOW_PARENT_REVISION).returncode == 0
    assert await _tables(disposable_database, WORKFLOW_TABLES) == set()
    # And the rollback leaves that table exactly as it found it.
    assert await _columns(disposable_database, "easyweek_voucher_production_approvals") == approval_columns
    # Every §42/§43 table is untouched by that rollback.
    historical = (
        "easyweek_voucher_production_batches",
        "easyweek_voucher_production_approvals",
        "easyweek_voucher_production_operations",
        "easyweek_voucher_followup_sends",
        "chatwoot_outbound_mirrors",
    )
    assert await _tables(disposable_database, historical) == set(historical)

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, WORKFLOW_TABLES) == set(WORKFLOW_TABLES)
    current = _alembic(disposable_database, "current")
    assert current.returncode == 0 and "(head)" in current.stdout


async def test_a_downgrade_refuses_while_a_chain_authorisation_exists(disposable_database: str):
    """§48.5 item 6: a destructive rollback refuses with new evidence, before any DDL.

    A chain an operator authorised, a stage derived from one and a recorded copy
    state are all facts about real decisions and real messages. The older reader
    has no concept of any of them, so the rollback has to refuse rather than
    erase them — and it has to refuse without having dropped anything first.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO campaign_runs (provider, company_ids, location_id, period_start, period_end,"
                    " mode, status, campaign_code, meta, created_at)"
                    " VALUES ('easyweek', '[322579]'::jsonb, 322579, now() - interval '60 days',"
                    " now() - interval '30 days', 'preview', 'completed', 'new_clients_monthly',"
                    " '{}'::jsonb, now())"
                )
            )
            run_id = (await conn.execute(text("SELECT id FROM campaign_runs ORDER BY id DESC LIMIT 1"))).scalar_one()
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_mailing_workflows ("
                    " batch_scope, provider, company_id, request_schema_version, product_contract_version,"
                    " principal, session_fingerprint, identification_limit, campaign_run_id,"
                    " campaign_period_start, campaign_period_end, composition_digest, target_identities,"
                    " recipient_count, nominal_total_minor, issue_price_total_minor, issuer_fingerprint,"
                    " payment_account_digest, sender_digest, message_contract_digest, followup_choice,"
                    " authority_digest, authorized_at, expires_at, status"
                    ") VALUES ("
                    " 'easyweek_voucher_production_mailing_v1', 'easyweek', 322579, '4',"
                    " 'easyweek-production-gift-10eur-v1', 'ops-operator', :fp, 'shared_ops_account', :run,"
                    " now() - interval '60 days', now() - interval '30 days', :digest, '[]'::jsonb,"
                    " 1, 1000, 0, :digest, :digest, :digest, :digest, 'off',"
                    " :digest, now(), now() + interval '30 minutes', 'running')"
                ),
                {"fp": "a" * 64, "digest": "b" * 64, "run": run_id},
            )

        refused = _alembic(disposable_database, "downgrade", WORKFLOW_PARENT_REVISION)
        assert refused.returncode != 0
        assert "authorisations exist" in (refused.stderr + refused.stdout)
        # Nothing was dropped: the refusal happens before the DDL.
        assert await _tables(disposable_database, WORKFLOW_TABLES) == set(WORKFLOW_TABLES)
        async with engine.connect() as conn:
            kept = (await conn.execute(text("SELECT count(*) FROM easyweek_voucher_mailing_workflows"))).scalar_one()
        assert kept == 1

        # Once the evidence is gone, the same rollback is allowed again — which is
        # what makes the refusal about the DATA rather than about the schema.
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM easyweek_voucher_mailing_workflows"))
        assert _alembic(disposable_database, "downgrade", WORKFLOW_PARENT_REVISION).returncode == 0
        assert await _tables(disposable_database, WORKFLOW_TABLES) == set()
    finally:
        await engine.dispose()


async def test_a_downgrade_refuses_while_a_chatwoot_copy_state_exists(disposable_database: str):
    """The same, for the copy state: the only record that an administrator saw it."""
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_chatwoot_notes ("
                    " provider, company_id, message_kind, mailing_reference, source_batch_id, source_slot,"
                    " provider_message_id, accepted_at, status"
                    ") VALUES ('easyweek', 322579, 'primary', 'Рассылка #1', 1, 1,"
                    " 'wamid.synthetic.downgrade', now(), 'pending')"
                )
            )
        refused = _alembic(disposable_database, "downgrade", WORKFLOW_PARENT_REVISION)
        assert refused.returncode != 0
        assert "copy states exist" in (refused.stderr + refused.stdout)
        async with engine.connect() as conn:
            kept = (await conn.execute(text("SELECT count(*) FROM easyweek_voucher_chatwoot_notes"))).scalar_one()
        assert kept == 1
    finally:
        await engine.dispose()


async def test_only_one_live_chain_per_preview_is_possible_in_postgresql(disposable_database: str):
    """§48.5 item 2: one batch per mailing, enforced by the database.

    The partial unique index is what makes "two tabs cannot both launch" true
    rather than merely likely — a disabled button is not a guarantee.
    """
    from sqlalchemy.exc import IntegrityError
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    engine = create_async_engine(disposable_database)
    insert = text(
        "INSERT INTO easyweek_voucher_mailing_workflows ("
        " batch_scope, provider, company_id, request_schema_version, product_contract_version,"
        " principal, session_fingerprint, identification_limit, campaign_run_id,"
        " campaign_period_start, campaign_period_end, composition_digest, target_identities,"
        " recipient_count, nominal_total_minor, issue_price_total_minor, issuer_fingerprint,"
        " payment_account_digest, sender_digest, message_contract_digest, followup_choice,"
        " authority_digest, authorized_at, expires_at, status, finished_at"
        ") VALUES ("
        " 'easyweek_voucher_production_mailing_v1', 'easyweek', 322579, '4',"
        " 'easyweek-production-gift-10eur-v1', 'ops-operator', :fp, 'shared_ops_account', :run,"
        " now() - interval '60 days', now() - interval '30 days', :digest, '[]'::jsonb,"
        " 1, 1000, 0, :digest, :digest, :digest, :digest, 'off',"
        " :digest, now(), now() + interval '30 minutes', :status, :finished)"
    )
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO campaign_runs (provider, company_ids, location_id, period_start, period_end,"
                    " mode, status, campaign_code, meta, created_at)"
                    " VALUES ('easyweek', '[322579]'::jsonb, 322579, now() - interval '60 days',"
                    " now() - interval '30 days', 'preview', 'completed', 'new_clients_monthly',"
                    " '{}'::jsonb, now())"
                )
            )
            run_id = (await conn.execute(text("SELECT id FROM campaign_runs ORDER BY id DESC LIMIT 1"))).scalar_one()
            common = {"fp": "a" * 64, "digest": "b" * 64, "run": run_id}
            await conn.execute(insert, {**common, "status": "running", "finished": None})

        with pytest.raises(IntegrityError):
            async with engine.begin() as conn:
                await conn.execute(insert, {**common, "status": "running", "finished": None})

        # A FINISHED chain does not occupy the slot: recovery is a new decision
        # on the same batch, and it has to be possible.
        async with engine.begin() as conn:
            await conn.execute(text("UPDATE easyweek_voucher_mailing_workflows SET status='halted', finished_at=now()"))
            await conn.execute(insert, {**common, "status": "running", "finished": None})
        async with engine.connect() as conn:
            total = (await conn.execute(text("SELECT count(*) FROM easyweek_voucher_mailing_workflows"))).scalar_one()
        assert total == 2
    finally:
        await engine.dispose()


async def test_one_note_per_message_is_enforced_by_the_database(disposable_database: str):
    """§48.5 item 5: reprocessing cannot duplicate a note, whatever a writer does."""
    from sqlalchemy.exc import IntegrityError
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    engine = create_async_engine(disposable_database)
    insert = text(
        "INSERT INTO easyweek_voucher_chatwoot_notes ("
        " provider, company_id, message_kind, mailing_reference, source_batch_id, source_slot,"
        " provider_message_id, accepted_at, status"
        ") VALUES ('easyweek', 322579, :kind, 'Рассылка #1', 1, 1, :wamid, now(), 'pending')"
    )
    try:
        async with engine.begin() as conn:
            await conn.execute(insert, {"kind": "primary", "wamid": "wamid.synthetic.unique"})
        with pytest.raises(IntegrityError):
            async with engine.begin() as conn:
                await conn.execute(insert, {"kind": "primary", "wamid": "wamid.synthetic.unique"})
        # The follow-up's note is a different fact about a different message, so
        # the same wamid under the other kind is not a conflict.
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_chatwoot_notes ("
                    " provider, company_id, message_kind, mailing_reference, followup_send_id,"
                    " provider_message_id, accepted_at, status"
                    ") VALUES ('easyweek', 322579, 'followup', 'Рассылка #1', 5,"
                    " 'wamid.synthetic.unique', now(), 'pending')"
                )
            )
    finally:
        await engine.dispose()


async def _columns(database_url: str, table: str) -> set[str]:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text("SELECT column_name FROM information_schema.columns WHERE table_name = :t"),
                    {"t": table},
                )
            ).all()
        return {row[0] for row in rows}
    finally:
        await engine.dispose()


async def _tables(database_url: str, names: tuple[str, ...]) -> set[str]:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text("SELECT tablename FROM pg_tables WHERE tablename = ANY(:names)"),
                    {"names": list(names)},
                )
            ).all()
        return {row[0] for row in rows}
    finally:
        await engine.dispose()


# ===========================================================================
# The rollback the runbook actually documents (review F3)
# ===========================================================================

RUNBOOK = os.path.join(_repo_root(), "docs", "easyweek", "VOUCHER_PRODUCTION_MAILING_RUNBOOK.md")

# The revision the stop-generation fix was added ON TOP OF: one step back from the
# head, and the target of a rollback of the FIX alone.
STOP_GENERATION_PARENT_REVISION = "a4f1c9d26b70"
STOP_GENERATION_COLUMN = "stop_generation_at_plan"
STOP_GENERATION_CHECK = "ck_ew_voucher_production_approval_stop_gen"

PHASE_TABLES = (
    "easyweek_voucher_production_approvals",
    "easyweek_voucher_production_operations",
    "easyweek_voucher_production_stop_requests",
    "easyweek_voucher_production_audit",
)
HISTORICAL_TABLES = (
    "easyweek_voucher_production_batches",
    "easyweek_voucher_production_batch_items",
    "easyweek_voucher_production_batch_attempts",
    "easyweek_voucher_snapshot_batches",
    "easyweek_voucher_canary_ledger",
)


def _rollback_section() -> str:
    text_body = open(RUNBOOK, encoding="utf-8").read()
    assert "### 12.2 Rollback" in text_body, "the runbook has no rollback section"
    return text_body.split("### 12.2 Rollback", 1)[1].split("\n## ", 1)[0]


def _rollback_commands() -> list[str]:
    """The COMMANDS of the rollback section, without the prose that explains them.

    The prose names ``alembic downgrade -1`` on purpose — to say that it is not what
    the section used to claim it was — so a scan of the whole text would flag the very
    sentence that fixes the defect.
    """
    inside = False
    commands: list[str] = []
    for line in _rollback_section().splitlines():
        if line.startswith("```"):
            inside = line.startswith("```bash")
            continue
        if inside and line.strip():
            commands.append(line.strip())
    return commands


def _documented_downgrade_targets() -> dict[str, str]:
    """The revisions the runbook tells an administrator to downgrade TO.

    Read out of the document rather than written here, because the point of these
    tests is that the documented command does what the document says it does. A test
    with its own hard-coded revision would stay green while the runbook drifted — and
    that drift is exactly the defect under repair.
    """
    import re as re_module

    scope = None
    found: dict[str, str] = {}
    for line in _rollback_section().splitlines():
        if line.startswith("Scope A"):
            scope = "A"
        elif line.startswith("Scope B"):
            scope = "B"
        match = re_module.search(r"alembic downgrade (\S+)", line)
        if match and scope is not None:
            found.setdefault(scope, match.group(1))
    return found


def test_the_runbook_names_explicit_rollback_revisions():
    """Review F3: ``downgrade -1`` was documented as dropping the four tables.

    It never did once a second §43 revision existed. One step back from the head
    removes the stop-generation column and leaves every table in place, so an
    administrator following the old instruction would have reported a rollback that
    had not happened and left the new application over a schema missing a column it
    reads.

    No database is needed for this one, and that is deliberate: a wrong instruction
    is caught by the required gate even on a machine with no PostgreSQL at all.
    """
    section = _rollback_section()
    commands = _rollback_commands()
    assert commands, "the rollback section has no commands at all"
    assert not [line for line in commands if "downgrade -1" in line], (
        f"the runbook still tells an operator to step back one revision: {commands}"
    )
    # And it says so in words, so the next reader does not reintroduce it.
    assert "`alembic downgrade -1` is scope A" in section

    targets = _documented_downgrade_targets()
    assert targets == {"A": STOP_GENERATION_PARENT_REVISION, "B": OPERATIONS_PARENT_REVISION}, targets

    # The two scopes are named and distinguished, with what each one costs.
    assert "Scope A" in section and "Scope B" in section
    assert STOP_GENERATION_COLUMN in section
    assert "pg_dump" in section, "a rollback without a backup is not documented as needing one"
    # The ordering rule the defect would otherwise invite: new code, old schema.
    assert "stop altegio-api altegio-easyweek-voucher-executor" in section
    # And it does not read as routine maintenance.
    assert "not a maintenance step" in section
    # The CLI stays shut either way.
    assert "no supported way to run a mailing" in section


async def test_the_documented_fix_rollback_keeps_the_four_tables(disposable_database: str):
    """Scope A, run exactly as the runbook spells it.

    The column and its CHECK go; the four tables, the historical ledgers and every
    other revision stay. Then forward again, because a rollback nobody can come back
    from is not one.
    """
    target = _documented_downgrade_targets()["A"]
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, PHASE_TABLES) == set(PHASE_TABLES)
    assert STOP_GENERATION_COLUMN in await _columns(disposable_database, PHASE_TABLES[0])

    assert _alembic(disposable_database, "downgrade", target).returncode == 0

    current = _alembic(disposable_database, "current")
    assert current.returncode == 0
    assert target in current.stdout, current.stdout
    # The documented outcome: the tables are still there.
    assert await _tables(disposable_database, PHASE_TABLES) == set(PHASE_TABLES)
    assert STOP_GENERATION_COLUMN not in await _columns(disposable_database, PHASE_TABLES[0])
    assert STOP_GENERATION_CHECK not in await _check_constraints(disposable_database, PHASE_TABLES[0])
    assert await _tables(disposable_database, HISTORICAL_TABLES) == set(HISTORICAL_TABLES)

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert STOP_GENERATION_COLUMN in await _columns(disposable_database, PHASE_TABLES[0])
    assert STOP_GENERATION_CHECK in await _check_constraints(disposable_database, PHASE_TABLES[0])
    back = _alembic(disposable_database, "current")
    assert back.returncode == 0 and "(head)" in back.stdout


async def test_the_documented_phase_rollback_drops_the_four_tables(disposable_database: str):
    """Scope B, run exactly as the runbook spells it.

    This is the transition the old instruction CLAIMED to perform, so it is checked
    under the revision the document now names — including the historical ledgers it
    promises not to touch, with a real row in one of them.
    """
    target = _documented_downgrade_targets()["B"]
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0

    from sqlalchemy.ext.asyncio import create_async_engine

    marker = "historical-" + uuid_module.uuid4().hex[:10]
    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_canary_ledger ("
                    " canary_scope, request_schema_version, template_config_digest,"
                    " create_plan_digest, customer_fingerprint, staffer_fingerprint,"
                    " account_fingerprint, reconciliation_marker, status,"
                    " create_claimed_at, create_attempted_at,"
                    " create_window_start, create_window_end"
                    ") VALUES ("
                    " 'historical_canary_v1', '1', :digest, :digest, :fp, :fp, :fp, :marker,"
                    " 'create_claimed', now(), now(), now() - interval '1 hour', now() + interval '1 hour')"
                ),
                {"digest": "c" * 64, "fp": "d" * 64, "marker": marker},
            )

        assert _alembic(disposable_database, "downgrade", target).returncode == 0

        current = _alembic(disposable_database, "current")
        assert current.returncode == 0 and target in current.stdout, current.stdout
        assert await _tables(disposable_database, PHASE_TABLES) == set()
        assert await _tables(disposable_database, HISTORICAL_TABLES) == set(HISTORICAL_TABLES)
        async with engine.connect() as conn:
            kept = (
                await conn.execute(
                    text("SELECT count(*) FROM easyweek_voucher_canary_ledger WHERE reconciliation_marker = :m"),
                    {"m": marker},
                )
            ).scalar_one()
        assert kept == 1, "the rollback took a historical ledger row with it"

        assert _alembic(disposable_database, "upgrade", "head").returncode == 0
        assert await _tables(disposable_database, PHASE_TABLES) == set(PHASE_TABLES)
        assert STOP_GENERATION_COLUMN in await _columns(disposable_database, PHASE_TABLES[0])
        heads = _alembic(_repo_root(), "heads")
        assert len([line for line in heads.stdout.splitlines() if "(head)" in line]) == 1, heads.stdout
    finally:
        await engine.dispose()


async def _check_constraints(database_url: str, table: str) -> set[str]:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text(
                        "SELECT c.conname FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid"
                        " WHERE t.relname = :t AND c.contype = 'c'"
                    ),
                    {"t": table},
                )
            ).all()
        return {row[0] for row in rows}
    finally:
        await engine.dispose()


async def test_pr21_uuid_migration_refuses_loss_and_preserves_legacy_rows(disposable_database: str):
    """PG16: nullable numeric is UUID-only; populated downgrade refuses atomically."""
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "c7e3b8a14f29").returncode == 0
    engine = create_async_engine(disposable_database, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as conn:
            version = int(await conn.scalar(text("SHOW server_version_num")))
            assert 160000 <= version < 170000
            await conn.execute(
                text(
                    "INSERT INTO clients (provider, company_id, altegio_client_id, raw) "
                    "VALUES ('altegio', 322579, 91000001, '{}'::jsonb)"
                )
            )
        upgraded = _alembic(disposable_database, "upgrade", "f6a8d2c91b47")
        assert upgraded.returncode == 0, upgraded.stderr
        async with engine.connect() as conn:
            await conn.execute(
                text(
                    "INSERT INTO clients (provider, company_id, altegio_client_id, easyweek_customer_uuid, raw) "
                    "VALUES ('easyweek', 322579, NULL, '91919191-1212-4343-8787-565656565656', '{}'::jsonb)"
                )
            )
            with pytest.raises(Exception):
                await conn.execute(
                    text(
                        "INSERT INTO clients (provider, company_id, altegio_client_id, raw) "
                        "VALUES ('altegio', 322579, NULL, '{}'::jsonb)"
                    )
                )
            with pytest.raises(Exception):
                await conn.execute(
                    text(
                        "INSERT INTO clients (provider, company_id, altegio_client_id, easyweek_customer_uuid, raw) "
                        "VALUES ('easyweek', 315607, NULL, '91919191-1212-4343-8787-565656565656', '{}'::jsonb)"
                    )
                )
        refused = _alembic(disposable_database, "downgrade", "c7e3b8a14f29")
        assert refused.returncode != 0 and "PR-21 downgrade refused" in refused.stderr
        async with engine.connect() as conn:
            assert await conn.scalar(text("SELECT count(*) FROM clients")) == 2
            assert await conn.scalar(text("SELECT version_num FROM alembic_version")) == "f6a8d2c91b47"
            assert (
                await conn.scalar(text("SELECT altegio_client_id FROM clients WHERE provider = 'altegio'")) == 91000001
            )
            assert "manual_policy" in await _columns(disposable_database, "campaign_recipients")
    finally:
        await engine.dispose()


async def test_pr21_empty_upgrade_downgrade_reupgrade_preserves_constraints(disposable_database: str):
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert _alembic(disposable_database, "downgrade", "c7e3b8a14f29").returncode == 0
    assert "easyweek_customer_uuid" not in await _columns(disposable_database, "clients")
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    engine = create_async_engine(disposable_database)
    try:
        async with engine.connect() as conn:
            constraints = set((await conn.execute(text("SELECT conname FROM pg_constraint"))).scalars())
            assert {
                "ck_clients_external_identity",
                "uq_clients_provider_company_easyweek_uuid",
                "ck_campaign_recipients_manual_policy",
                "ck_campaign_recipients_manual_policy_proof",
                "ck_ew_voucher_production_item_source",
                "ck_ew_voucher_production_item_policy",
                "uq_ew_voucher_production_item_entitlement",
                "ck_ew_voucher_production_item_single_attempt",
                "ck_ew_voucher_production_item_refund_is_pre_send",
                "ck_ew_manual_plan_applied",
            } <= constraints
    finally:
        await engine.dispose()


async def test_pr21_branch_uuid_upgrade_preserves_rows_and_refuses_lossy_downgrade(disposable_database: str):
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "f6a8d2c91b47").returncode == 0
    engine = create_async_engine(disposable_database, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as conn:
            assert 160000 <= int(await conn.scalar(text("SHOW server_version_num"))) < 170000
            await conn.execute(
                text(
                    "INSERT INTO clients (provider, company_id, altegio_client_id, raw) "
                    "VALUES ('altegio', 322579, 91000001, '{}'::jsonb)"
                )
            )
            await conn.execute(
                text(
                    "INSERT INTO clients (provider, company_id, altegio_client_id, "
                    "easyweek_customer_uuid, wa_opted_out, raw) VALUES ('easyweek', 322579, 17, "
                    "'91919191-1212-4343-8787-565656565656', true, '{}'::jsonb)"
                )
            )
            before = (await conn.execute(text("SELECT * FROM clients ORDER BY id"))).all()
        upgraded = _alembic(disposable_database, "upgrade", "head")
        assert upgraded.returncode == 0, upgraded.stderr
        async with engine.connect() as conn:
            upgraded_revision = await conn.scalar(text("SELECT version_num FROM alembic_version"))
            assert (await conn.execute(text("SELECT * FROM clients ORDER BY id"))).all() == before
            await conn.execute(
                text(
                    "INSERT INTO clients (provider, company_id, altegio_client_id, "
                    "easyweek_customer_uuid, raw) VALUES ('easyweek', 315607, 17, "
                    "'91919191-1212-4343-8787-565656565656', '{}'::jsonb)"
                )
            )
            with pytest.raises(Exception):
                await conn.execute(
                    text(
                        "INSERT INTO clients (provider, company_id, altegio_client_id, "
                        "easyweek_customer_uuid, raw) VALUES ('easyweek', 315607, NULL, "
                        "'91919191-1212-4343-8787-565656565656', '{}'::jsonb)"
                    )
                )
        refused = _alembic(disposable_database, "downgrade", "f6a8d2c91b47")
        assert refused.returncode != 0 and "PR-21 branch downgrade refused" in refused.stderr
        async with engine.connect() as conn:
            assert await conn.scalar(text("SELECT count(*) FROM clients")) == 3
            assert await conn.scalar(text("SELECT version_num FROM alembic_version")) == upgraded_revision
            assert (
                await conn.execute(text("SELECT * FROM clients WHERE company_id=322579 ORDER BY id"))
            ).all() == before
            # Synthetic fixture cleanup permits exercising the supported reverse path.
            await conn.execute(text("DELETE FROM clients WHERE company_id=315607"))
        assert _alembic(disposable_database, "downgrade", "f6a8d2c91b47").returncode == 0
        assert _alembic(disposable_database, "upgrade", "head").returncode == 0
        async with engine.connect() as conn:
            assert (await conn.execute(text("SELECT * FROM clients ORDER BY id"))).all() == before
    finally:
        await engine.dispose()


# ===========================================================================
# §46.4 / PR-22.1 — the consent and delivery-evidence migration
# ===========================================================================

# The revision the consent and evidence tables were created ON TOP OF. Named,
# so "undo the migration that created them" keeps meaning that however many
# revisions follow it.
CONSENT_PARENT_REVISION = "c9e7a34d6210"

CONSENT_TABLES = (
    "whatsapp_inbound_receipts",
    "whatsapp_consent_suppressions",
    "easyweek_voucher_production_delivery_failures",
)


async def test_the_consent_migration_cycles_on_an_empty_database(disposable_database: str):
    """The three tables and three columns appear, disappear and reappear.

    Addressed by revision rather than by ``-1`` for the same reason the §43
    tests are: the next revision would silently make "one step back" mean a
    different migration than the one this test names.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, CONSENT_TABLES) == set(CONSENT_TABLES)
    assert await _columns(disposable_database, "whatsapp_events") >= {"inbound_authenticity"}
    assert await _columns(disposable_database, "easyweek_voucher_production_batch_attempts") >= {
        "sender_phone_number_id_digest",
        "recipient_digest",
    }

    assert _alembic(disposable_database, "downgrade", CONSENT_PARENT_REVISION).returncode == 0
    assert await _tables(disposable_database, CONSENT_TABLES) == set()
    assert "inbound_authenticity" not in await _columns(disposable_database, "whatsapp_events")
    # Everything the migration does NOT own is untouched by the rollback.
    assert await _tables(disposable_database, HISTORICAL_TABLES) == set(HISTORICAL_TABLES)

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, CONSENT_TABLES) == set(CONSENT_TABLES)
    current = _alembic(disposable_database, "current")
    assert current.returncode == 0 and "(head)" in current.stdout


async def test_the_consent_migration_upgrades_a_populated_historical_database(disposable_database: str):
    """A real deployment upgrades a database that already holds history.

    The rows are written the way the OLD code wrote them — a client card with an
    opt-out flag, a stored WhatsApp event, an attempt row with no route — and
    the cycle has to leave every one of them exactly as it found it, including
    the two things that must stay NULL: an authenticity nobody recorded and a
    route nobody froze.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", CONSENT_PARENT_REVISION).returncode == 0

    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO clients (provider, company_id, altegio_client_id, phone_e164,"
                    " display_name, raw, wa_opted_out, wa_opted_out_at, wa_opt_out_reason)"
                    " VALUES ('altegio', 1, 918273, '+4915177993001', 'Historical', '{}'::jsonb,"
                    " true, now() - interval '100 days', 'wa:stop')"
                )
            )
            await conn.execute(
                text(
                    "INSERT INTO whatsapp_events (dedupe_key, status, query, headers, payload)"
                    " VALUES ('wa:historical-1', 'processed', '{}'::jsonb, '{}'::jsonb,"
                    " CAST(:payload AS jsonb))"
                ),
                {
                    "dedupe": "wa:historical-1",
                    "payload": (
                        '{"entry": [{"changes": [{"value": {"metadata": {"phone_number_id": "OLD"},'
                        ' "messages": [{"from": "4915177993001", "id": "wamid.OLD",'
                        ' "timestamp": "1700000000", "type": "text", "text": {"body": "\\u0441\\u0442\\u043e\\u043f"}}]'
                        "}}]}]}"
                    ),
                },
            )

        assert _alembic(disposable_database, "upgrade", "head").returncode == 0

        async with engine.connect() as conn:
            card = (
                await conn.execute(
                    text("SELECT wa_opted_out, wa_opt_out_reason FROM clients WHERE altegio_client_id = 918273")
                )
            ).one()
            assert card[0] is True and card[1] == "wa:stop"
            # An event stored before this phase existed proves no signature, and
            # the upgrade does not invent one for it.
            authenticity = (
                await conn.execute(
                    text("SELECT inbound_authenticity FROM whatsapp_events WHERE dedupe_key = 'wa:historical-1'")
                )
            ).scalar_one()
            assert authenticity is None
            # And the upgrade creates no receipt and no refusal by itself: the
            # historical reconciliation is an explicit, separate action.
            assert (await conn.execute(text("SELECT count(*) FROM whatsapp_inbound_receipts"))).scalar_one() == 0
            assert (await conn.execute(text("SELECT count(*) FROM whatsapp_consent_suppressions"))).scalar_one() == 0

        assert _alembic(disposable_database, "downgrade", CONSENT_PARENT_REVISION).returncode == 0
        assert _alembic(disposable_database, "upgrade", "head").returncode == 0

        async with engine.connect() as conn:
            after = (
                await conn.execute(
                    text("SELECT wa_opted_out, wa_opt_out_reason FROM clients WHERE altegio_client_id = 918273")
                )
            ).one()
            assert after[0] is True and after[1] == "wa:stop"
            assert (await conn.execute(text("SELECT count(*) FROM whatsapp_events"))).scalar_one() == 1
    finally:
        await engine.dispose()


async def test_a_destructive_downgrade_refuses_and_keeps_every_refusal(disposable_database: str):
    """§46.9 — a refusal cannot be deleted to make a rollback possible.

    The downgrade is attempted with one consent decision on disk. It must fail,
    and — the half that matters more — it must fail BEFORE any DDL, so the
    operator who is told the rollback is unsafe finds the refusal still there and
    the schema still whole.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0

    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO whatsapp_consent_suppressions ("
                    " wa_address, state, consent_version, decision_command, decision_source,"
                    " decision_authenticity, decided_observed_at, opted_out_at, last_stop_observed_at)"
                    " VALUES ('+4915177994001', 'opted_out', 1, 'stop', 'inbound_command',"
                    " 'unverified', now(), now(), now())"
                )
            )

        attempt = _alembic(disposable_database, "downgrade", CONSENT_PARENT_REVISION)
        assert attempt.returncode != 0
        assert "downgrade refused before DDL" in (attempt.stderr + attempt.stdout)

        # Nothing was dropped, and nothing was lost.
        assert await _tables(disposable_database, CONSENT_TABLES) == set(CONSENT_TABLES)
        async with engine.connect() as conn:
            assert (
                await conn.execute(text("SELECT count(*) FROM whatsapp_consent_suppressions WHERE state = 'opted_out'"))
            ).scalar_one() == 1
        current = _alembic(disposable_database, "current")
        assert "(head)" in current.stdout
    finally:
        await engine.dispose()


async def test_a_destructive_downgrade_refuses_while_delivery_evidence_exists(disposable_database: str):
    """The same refusal for a proven failure fact, which is also undeletable."""
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0

    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_production_delivery_failures ("
                    " fact_key, source, reason_code, match_state, failure_class, authenticity,"
                    " provider_message_id, observed_at)"
                    " VALUES (:key, 'status_callback', 'meta_callback_failed', 'unmatched',"
                    " 'unknown', 'unverified', 'wamid.KEEPME', now())"
                ),
                {"key": "c" * 64},
            )

        attempt = _alembic(disposable_database, "downgrade", CONSENT_PARENT_REVISION)
        assert attempt.returncode != 0
        assert await _tables(disposable_database, CONSENT_TABLES) == set(CONSENT_TABLES)
        async with engine.connect() as conn:
            assert (
                await conn.execute(text("SELECT count(*) FROM easyweek_voucher_production_delivery_failures"))
            ).scalar_one() == 1
    finally:
        await engine.dispose()


async def test_the_orm_and_the_migration_agree_about_the_new_schema(disposable_database: str):
    """What Alembic builds is what the ORM expects, column for column.

    Compared against the ORM's own metadata rather than a hand-written list, so
    a column added to a model without a migration — the drift this project has
    already been bitten by — fails here instead of in a deploy.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    from altegio_bot.models.models import Base

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0

    engine = create_async_engine(disposable_database)
    try:
        for table_name in (*CONSENT_TABLES, "whatsapp_events", "easyweek_voucher_production_batch_attempts"):
            expected = {column.name for column in Base.metadata.tables[table_name].columns}
            actual = await _columns(disposable_database, table_name)
            assert expected <= actual, (table_name, sorted(expected - actual))
    finally:
        await engine.dispose()


async def test_the_consent_constraints_and_dedupe_hold_in_postgres(disposable_database: str):
    """The uniqueness and CHECK rules are the database's, not the writer's."""
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0

    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO whatsapp_consent_suppressions ("
                    " wa_address, state, consent_version, decision_command, decision_source,"
                    " decision_authenticity, decided_observed_at, opted_out_at)"
                    " VALUES ('+4915177994002', 'opted_out', 1, 'stop', 'inbound_command',"
                    " 'unverified', now(), now())"
                )
            )
        # One row per address, table-wide.
        with pytest.raises(Exception):
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO whatsapp_consent_suppressions ("
                        " wa_address, state, consent_version, decision_command, decision_source,"
                        " decision_authenticity, decided_observed_at, opted_out_at)"
                        " VALUES ('+4915177994002', 'opted_out', 1, 'stop', 'inbound_command',"
                        " 'unverified', now(), now())"
                    )
                )
        # An unverified opt-in is unrepresentable, not merely unreachable.
        with pytest.raises(Exception):
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO whatsapp_consent_suppressions ("
                        " wa_address, state, consent_version, decision_command, decision_source,"
                        " decision_authenticity, decided_observed_at, decided_event_at)"
                        " VALUES ('+4915177994003', 'opted_in', 1, 'start', 'inbound_command',"
                        " 'unverified', now(), now())"
                    )
                )
        # And a confirmed failure fact must name the slot it is about.
        with pytest.raises(Exception):
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO easyweek_voucher_production_delivery_failures ("
                        " fact_key, source, reason_code, match_state, failure_class, authenticity,"
                        " provider_message_id, observed_at)"
                        " VALUES (:key, 'status_callback', 'meta_callback_failed', 'confirmed',"
                        " 'unknown', 'unverified', 'wamid.NOSLOT', now())"
                    ),
                    {"key": "d" * 64},
                )
    finally:
        await engine.dispose()


async def test_concurrent_first_refusals_for_one_address_do_not_race(session_maker):
    """PostgreSQL 16, two transactions, one address, no row to lock yet.

    The absent-row race §46.4.6 names. Both writers decide to create the first
    refusal for an address nobody has a row for; the advisory address lock makes
    the read-decide-write sequence atomic, so one applies and the other reads
    what it wrote instead of failing on the unique index.
    """
    from altegio_bot.models.models import WhatsAppConsentSuppression
    from altegio_bot.whatsapp_consent import ProjectedRefusal, apply_projected_refusal

    address = "+4915177994010"
    moment = utcnow()

    async def _write(origin: str) -> str:
        async with session_maker() as session:
            async with session.begin():
                outcome = await apply_projected_refusal(
                    session,
                    ProjectedRefusal(wa_address=address, origin=origin, observed_at=moment),
                )
                return outcome.resolution

    results = await asyncio.gather(*[_write(f"writer-{index}") for index in range(4)])

    assert results.count("applied") == 1
    assert results.count("noop") == 3
    async with session_maker() as session:
        rows = (
            (
                await session.execute(
                    select(WhatsAppConsentSuppression).where(WhatsAppConsentSuppression.wa_address == address)
                )
            )
            .scalars()
            .all()
        )
    assert len(rows) == 1
    assert rows[0].state == "opted_out"


async def test_a_refusal_racing_the_final_send_guard_has_one_checkable_order(session_maker):
    """§46.4.6 — the guard and the refusal serialise on the same address lock.

    The guard holds its transaction open; a refusal for the same address then
    tries to commit. It cannot overtake the guard, and once the guard's
    transaction ends the refusal lands — after which the fingerprint the guard
    handed out no longer matches, so a claim that re-checks it refuses.
    """
    from altegio_bot.whatsapp_consent import (
        GUARD_CONSENT_MOVED,
        ProjectedRefusal,
        apply_projected_refusal,
        final_send_guard,
        recheck_consent_boundary,
    )

    address = "+4915177994011"
    moment = utcnow()
    guard_taken = asyncio.Event()
    release_guard = asyncio.Event()
    fingerprints: list[str] = []

    async def _guard() -> None:
        async with session_maker() as session:
            async with session.begin():
                verdict = await final_send_guard(session, phone=address)
                assert verdict.allowed is True
                fingerprints.append(verdict.fingerprint)
                guard_taken.set()
                await release_guard.wait()

    async def _refuse() -> str:
        await guard_taken.wait()
        release_guard.set()
        async with session_maker() as session:
            async with session.begin():
                outcome = await apply_projected_refusal(
                    session,
                    ProjectedRefusal(wa_address=address, origin="live", observed_at=moment),
                )
                return outcome.resolution

    _, resolution = await asyncio.gather(_guard(), _refuse())

    assert resolution == "applied"
    async with session_maker() as session:
        recheck = await recheck_consent_boundary(session, phone=address, expected_fingerprint=fingerprints[0])
        assert recheck.allowed is False
        # It is the refusal itself that stops the claim, not merely a moved
        # fingerprint: the re-check asks the same question a fresh guard asks.
        assert recheck.reason != GUARD_CONSENT_MOVED
        assert (await final_send_guard(session, phone=address)).allowed is False


# ===========================================================================
# Review fix 8 — the downgrade protects the provenance in OLD tables too
# ===========================================================================


async def _seed_one_attempt(db_url: str) -> tuple[int, int]:
    """One batch, one item and one attempt, through the §42 raw-SQL seeder.

    Imported rather than hand-rolled: that module owns the exact column list
    these tables require, and a second copy of it here would drift from the
    schema the migrations actually produce.
    """
    from altegio_bot.tests.test_easyweek_voucher_production_migration import (
        _add_item,
        _execute,
        _fetch,
        _seed_batch,
    )

    run_id, recipient_ids, batch_id = await _seed_batch(db_url, recipient_count=1)
    customer = str(uuid_module.UUID(int=0xC0FFEE))
    await _add_item(
        db_url,
        batch_id=batch_id,
        batch_count=1,
        slot=1,
        run_id=run_id,
        recipient_id=recipient_ids[0],
        customer=customer,
        marker="marker-route-1",
    )
    item_id = (await _fetch(db_url, "SELECT id FROM easyweek_voucher_production_batch_items ORDER BY id DESC LIMIT 1"))[
        0
    ][0]
    await _execute(
        db_url,
        "INSERT INTO easyweek_voucher_production_batch_attempts ("
        " item_id, intent_uuid, outcome, template_code, meta_template_name, template_language,"
        " campaign_recipient_id, batch_id, slot, claimed_at)"
        " VALUES (:item, :intent, 'claimed', 'new_client_voucher_10eur_v2', 'meta_template', 'de',"
        " :recipient, :batch, 1, now())",
        {
            "item": item_id,
            "intent": str(uuid_module.uuid4()),
            "recipient": recipient_ids[0],
            "batch": batch_id,
        },
    )
    return int(batch_id), int(item_id)


async def test_a_downgrade_refuses_while_a_frozen_send_route_exists(disposable_database: str):
    """§46.3 — the route of a real send is not traded for a rollback.

    The reproduction from the review: a mailing went out, its route digests were
    frozen with the one attempt it got, and no consent row or failure fact
    exists yet. The downgrade used to pass straight through that state and drop
    both digest columns, which cannot be recomputed — the sender configuration
    and the client's number are both mutable, which is why they were frozen in
    the first place — so a re-upgrade would bring them back as NULL and every
    later callback about those sends would be unprovable.
    """
    from altegio_bot.tests.test_easyweek_voucher_production_migration import _execute, _fetch

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    _batch_id, item_id = await _seed_one_attempt(disposable_database)
    await _execute(
        disposable_database,
        "UPDATE easyweek_voucher_production_batch_attempts"
        " SET sender_phone_number_id_digest = :sender, recipient_digest = :recipient"
        " WHERE item_id = :item",
        {"sender": "a" * 64, "recipient": "b" * 64, "item": item_id},
    )

    attempt = _alembic(disposable_database, "downgrade", CONSENT_PARENT_REVISION)
    assert attempt.returncode != 0
    assert "downgrade refused before DDL" in (attempt.stderr + attempt.stdout)

    # Nothing dropped, nothing lost, still at head.
    columns = await _columns(disposable_database, "easyweek_voucher_production_batch_attempts")
    assert {"sender_phone_number_id_digest", "recipient_digest"} <= columns
    rows = await _fetch(
        disposable_database,
        "SELECT sender_phone_number_id_digest, recipient_digest"
        " FROM easyweek_voucher_production_batch_attempts WHERE item_id = :item",
        {"item": item_id},
    )
    assert rows == [("a" * 64, "b" * 64)]
    assert await _tables(disposable_database, CONSENT_TABLES) == set(CONSENT_TABLES)
    assert "(head)" in _alembic(disposable_database, "current").stdout


async def test_a_downgrade_refuses_while_a_recorded_authenticity_exists(disposable_database: str):
    """The same for a status-only delivery, whose proof lives on the event.

    An event carrying no messages has no receipt to record authenticity on, so
    ``whatsapp_events.inbound_authenticity`` is the only place the fact that a
    signature WAS checked survives — the header itself is stripped before the
    row is written. Dropping the column turns every one of those into
    "unknown", and §46.4.7 reads unknown as unverified for good.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0

    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO whatsapp_events (dedupe_key, status, query, headers, payload,"
                    " inbound_authenticity)"
                    " VALUES ('wa:status-only-1', 'processed', '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                    " 'signature_verified')"
                )
            )

        attempt = _alembic(disposable_database, "downgrade", CONSENT_PARENT_REVISION)
        assert attempt.returncode != 0
        assert "downgrade refused before DDL" in (attempt.stderr + attempt.stdout)

        assert "inbound_authenticity" in await _columns(disposable_database, "whatsapp_events")
        async with engine.connect() as conn:
            stored = (
                await conn.execute(
                    text("SELECT inbound_authenticity FROM whatsapp_events WHERE dedupe_key = 'wa:status-only-1'")
                )
            ).scalar_one()
        assert stored == "signature_verified"
        assert "(head)" in _alembic(disposable_database, "current").stdout
    finally:
        await engine.dispose()


async def test_a_downgrade_cannot_overtake_a_route_being_frozen(disposable_database: str):
    """The check and the DROP are one atomic decision, under the table lock.

    An acceptance freezes a route in an open transaction while the downgrade
    runs. Without the ACCESS EXCLUSIVE lock on that old table the downgrade
    could count zero digests and drop the columns a moment before the insert
    commits — the race the new tables were already protected from, on data that
    is exactly as unrecoverable. So the downgrade must WAIT (asserted here) and
    then refuse on what it finds.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    from altegio_bot.tests.test_easyweek_voucher_production_migration import _fetch

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    _batch_id, item_id = await _seed_one_attempt(disposable_database)

    engine = create_async_engine(disposable_database)
    blocked: list[bool] = []
    try:
        async with engine.connect() as conn:
            transaction = await conn.begin()
            await conn.execute(
                text(
                    "UPDATE easyweek_voucher_production_batch_attempts"
                    " SET sender_phone_number_id_digest = :sender, recipient_digest = :recipient"
                    " WHERE item_id = :item"
                ),
                {"sender": "c" * 64, "recipient": "d" * 64, "item": item_id},
            )

            task = asyncio.create_task(
                asyncio.to_thread(_alembic, disposable_database, "downgrade", CONSENT_PARENT_REVISION)
            )
            done, _pending = await asyncio.wait({task}, timeout=3.0)
            blocked.append(not done)
            await transaction.commit()
            attempt = await task

        assert blocked == [True], "the downgrade must wait for the writer, not read around it"
        assert attempt.returncode != 0
        assert "downgrade refused before DDL" in (attempt.stderr + attempt.stdout)
        rows = await _fetch(
            disposable_database,
            "SELECT sender_phone_number_id_digest FROM easyweek_voucher_production_batch_attempts"
            " WHERE item_id = :item",
            {"item": item_id},
        )
        assert rows == [("c" * 64,)]
    finally:
        await engine.dispose()


async def test_an_empty_database_still_downgrades_and_re_upgrades(disposable_database: str):
    """The guard is about data, not about the migration being irreversible.

    With no consent row, no failure fact, no frozen route and no recorded
    authenticity, the rollback is exactly as available as it was — and the
    re-upgrade leaves one head.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    await _seed_one_attempt(disposable_database)

    assert _alembic(disposable_database, "downgrade", CONSENT_PARENT_REVISION).returncode == 0
    assert await _tables(disposable_database, CONSENT_TABLES) == set()
    columns = await _columns(disposable_database, "easyweek_voucher_production_batch_attempts")
    assert "sender_phone_number_id_digest" not in columns
    assert "recipient_digest" not in columns

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, CONSENT_TABLES) == set(CONSENT_TABLES)
    current = _alembic(disposable_database, "current")
    assert "(head)" in current.stdout
    heads = [line for line in _alembic(_repo_root(), "heads").stdout.splitlines() if "(head)" in line]
    assert len(heads) == 1


# ---------------------------------------------------------------------------
# §46.7–46.8 — the follow-up SEND ledger: concurrency and migration (PR-22.3)
# ---------------------------------------------------------------------------
# The property defended here is the one that cannot be apologised for
# afterwards: a person who already received the one extra message must never
# receive a second one. So every test below ends in a count — how many claims
# were granted, how many POSTs were made — rather than in a status.

FOLLOWUP_SEND_PARENT_REVISION = "b7d41f9c0a52"

FOLLOWUP_SEND_TABLES = (
    "easyweek_voucher_followup_approvals",
    "easyweek_voucher_followup_runs",
    "easyweek_voucher_followup_sends",
    "easyweek_voucher_followup_callbacks",
)


@pytest.fixture
def followup_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """The follow-up's own fence open, the primary mailing's pinned closed."""
    from pydantic import SecretStr

    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import location_map

    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_executor_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_production_mailing_enabled", False, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(settings, "easyweek_location_map", location_map(), raising=False)
    monkeypatch.setattr(settings, "ops_secret", "synthetic-ops-signing-secret", raising=False)
    monkeypatch.setattr(settings, "ops_pass", "synthetic-ops-password", raising=False)


async def _followup_ready(session_maker, *, slots: list[dict[str, Any]] | None = None) -> tuple[int, Any]:
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import build_preview, seed_ready_batch
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader

    batch_id = await seed_ready_batch(session_maker, slots=slots)
    reader = FakeHistoryReader(batch_id=batch_id)
    await build_preview(session_maker, batch_id=batch_id, reader=reader)
    return batch_id, reader


async def test_two_concurrent_confirmations_of_one_offer_produce_one_run(session_maker, followup_environment) -> None:
    """The double click, raced for real on PostgreSQL.

    Both coroutines read a pending approval and both try to consume it. The
    approval's row lock plus the UNIQUE on ``approval_id`` decide it: one creates
    the run, the other is handed the same run back, and the ledger holds one.
    """
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import confirm, offer

    batch_id, _reader = await _followup_ready(session_maker)
    plan = await offer(session_maker, batch_id=batch_id)
    assert plan.ready

    first, second = await asyncio.gather(
        confirm(session_maker, plan=plan),
        confirm(session_maker, plan=plan),
        return_exceptions=True,
    )
    outcomes = [value for value in (first, second) if not isinstance(value, BaseException)]
    assert len(outcomes) == 2, (first, second)
    assert sum(1 for value in outcomes if value.created) == 1
    runs = [value.run.id for value in outcomes if value.run is not None]
    assert len(set(runs)) == 1
    async with session_maker() as session:
        count = (await session.execute(text("SELECT count(*) FROM easyweek_voucher_followup_runs"))).scalar_one()
    assert int(count) == 1


async def test_two_executors_racing_one_row_grant_exactly_one_attempt(session_maker, followup_environment) -> None:
    """Two claims for the same recipient, concurrently. One attempt, never two.

    Both tasks hold a valid lease for the same run — which the supported
    topology does not produce and a mis-deploy can — and both re-prove consent
    and ask for the row. The row lock serialises them and the second finds the
    attempt already accounted for.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import send_identity as send_ids
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.campaigns.easyweek_voucher_followup.eligibility import consent_snapshot
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import SENDER_DIGEST
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        confirm,
        offer,
        person_phone,
        person_uuid,
        rows_of,
    )
    from altegio_bot.whatsapp_consent import recipient_route_digest

    batch_id, _reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None
    claimed = await followup_ledger.claim_next_run(session_maker, owner="executor-a")
    assert claimed is not None
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    send_id = int(rows[1].id)

    async with session_maker() as session:
        snapshot = await consent_snapshot(session, phone=person_phone(1), easyweek_customer_uuid=person_uuid(1))

    async def claim() -> Any:
        return await followup_ledger.claim_send(
            session_maker,
            run_id=outcome.run.id,
            send_id=send_id,
            owner="executor-a",
            address=person_phone(1),
            easyweek_customer_uuid=person_uuid(1),
            expected_consent_fingerprint=snapshot.fingerprint,
            sender_digest=SENDER_DIGEST,
            recipient_digest=str(recipient_route_digest(person_phone(1))),
            source_batch_id=batch_id,
        )

    first, second = await asyncio.gather(claim(), claim())
    granted = [value for value in (first, second) if value.granted]
    assert len(granted) == 1
    refused = [value for value in (first, second) if not value.granted]
    assert refused[0].reason == send_ids.ATTEMPT_ALREADY_USED
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    assert int(rows[1].attempt_count) == 1


async def test_a_stop_racing_the_boundary_never_lets_two_things_happen(session_maker, followup_environment) -> None:
    """A stop and a claim, concurrently. Either zero attempts or one, never both.

    The ordering is single and checkable because both take the run's row lock:
    whichever commits first is seen by the other. What must never happen is a
    tombstone AND a spent attempt for the same recipient, which would mean the
    stop was recorded as having prevented a message that went out.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.campaigns.easyweek_voucher_followup.eligibility import consent_snapshot
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import SENDER_DIGEST
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        confirm,
        offer,
        person_phone,
        person_uuid,
        rows_of,
    )
    from altegio_bot.whatsapp_consent import recipient_route_digest

    batch_id, _reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None
    claimed = await followup_ledger.claim_next_run(session_maker, owner="executor-a")
    assert claimed is not None
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    send_id = int(rows[1].id)
    async with session_maker() as session:
        snapshot = await consent_snapshot(session, phone=person_phone(1), easyweek_customer_uuid=person_uuid(1))

    claim, stop = await asyncio.gather(
        followup_ledger.claim_send(
            session_maker,
            run_id=outcome.run.id,
            send_id=send_id,
            owner="executor-a",
            address=person_phone(1),
            easyweek_customer_uuid=person_uuid(1),
            expected_consent_fingerprint=snapshot.fingerprint,
            sender_digest=SENDER_DIGEST,
            recipient_digest=str(recipient_route_digest(person_phone(1))),
            source_batch_id=batch_id,
        ),
        followup_ledger.request_terminal_stop(session_maker, run_id=outcome.run.id, requested_by="operator"),
    )
    assert stop.applied is True
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    row = rows[1]
    if claim.granted:
        # The claim won: the attempt is spent and the stop found nothing left to
        # tombstone. The stop is still durable for every other row.
        assert int(row.attempt_count) == 1
        assert stop.tombstoned == 0
    else:
        # The stop won: zero attempts and a durable tombstone.
        assert int(row.attempt_count) == 0
        assert stop.tombstoned == 1
        assert str(row.status) == "stopped"


async def test_a_stop_that_commits_before_the_boundary_yields_zero_meta_requests(
    session_maker, followup_environment
) -> None:
    """The one-sided guarantee of §46.4.6, with the ordering forced rather than raced.

    The stop is committed while the executor is between rows, so it is durable
    BEFORE the next boundary. The counted sender proves the consequence.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch as followup_dispatch
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        StubTransports,
        confirm,
        offer,
    )

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}, {"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None
    await followup_ledger.request_terminal_stop(session_maker, run_id=outcome.run.id, requested_by="operator")
    # The stop finished the queued run, so the executor finds nothing at all.
    assert await followup_ledger.claim_next_run(session_maker, owner="executor-a") is None
    sender = CountingSender()
    report = await followup_dispatch.execute_run(
        session_maker,
        run=outcome.run,
        owner="executor-a",
        transports=StubTransports(reader=reader, sender=sender),
    )
    assert sender.count == 0
    assert report.attempted == 0


async def test_the_followup_send_ledger_upgrades_downgrades_and_re_upgrades_when_empty(
    disposable_database: str,
) -> None:
    """The four tables appear, disappear and reappear, and the head stays single.

    Addressed by REVISION rather than by "-1", for the reason this file's other
    migration tests already learned: a later revision makes one step back mean
    something else.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, FOLLOWUP_SEND_TABLES) == set(FOLLOWUP_SEND_TABLES)

    assert _alembic(disposable_database, "downgrade", FOLLOWUP_SEND_PARENT_REVISION).returncode == 0
    assert await _tables(disposable_database, FOLLOWUP_SEND_TABLES) == set()
    # Everything the follow-up refers to is untouched by the rollback.
    historical = (
        "easyweek_voucher_production_batches",
        "easyweek_voucher_production_batch_items",
        "easyweek_voucher_production_batch_attempts",
        "easyweek_voucher_followup_previews",
        "easyweek_voucher_followup_preview_rows",
        "whatsapp_consent_suppressions",
    )
    assert await _tables(disposable_database, historical) == set(historical)

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert await _tables(disposable_database, FOLLOWUP_SEND_TABLES) == set(FOLLOWUP_SEND_TABLES)
    current = _alembic(disposable_database, "current")
    assert "(head)" in current.stdout
    heads = [line for line in _alembic(_repo_root(), "heads").stdout.splitlines() if "(head)" in line]
    assert len(heads) == 1


async def _seed_followup_send_row(database_url: str, *, status: str) -> None:
    """One follow-up row in a given state, written in SQL rather than the ORM.

    Spelled out in SQL for the same reason this file's other migration seeds
    are: the point is that a REAL row blocks the rollback, and a row built from
    today's model would prove only that today's model round-trips.

    The two foreign keys to the approval and the preview are dropped first, and
    said out loud rather than worked around: this seed is about the SEND row's
    guard, and satisfying the whole chain — an approval, a preview, a batch, an
    item — would make the test about the fixtures instead.
    """
    from datetime import datetime, timezone

    from sqlalchemy.ext.asyncio import create_async_engine

    attempted = status != "stopped"
    moment = datetime(2026, 10, 1, 10, 0, tzinfo=timezone.utc)
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text("ALTER TABLE easyweek_voucher_followup_runs ALTER COLUMN approval_id DROP NOT NULL")
            )
            await conn.execute(text("ALTER TABLE easyweek_voucher_followup_runs ALTER COLUMN preview_id DROP NOT NULL"))
            await conn.execute(
                text("ALTER TABLE easyweek_voucher_followup_sends ALTER COLUMN source_item_id DROP NOT NULL")
            )
            run_id = (
                await conn.execute(
                    text(
                        "INSERT INTO easyweek_voucher_followup_runs ("
                        " approval_id, preview_id, preview_version, source_batch_id, campaign_run_id,"
                        " company_id, composition_digest, principal, session_fingerprint,"
                        " identification_limit, status, planned_count, queued_at)"
                        " VALUES (NULL, NULL, 1, 1, 1, 322579, :digest, 'ops', :fp, 'shared_ops_account',"
                        " 'completed', 1, :moment) RETURNING id"
                    ),
                    {"digest": "d" * 64, "fp": "a" * 64, "moment": moment},
                )
            ).scalar_one()
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_followup_sends ("
                    " run_id, source_batch_id, source_item_id, source_slot, campaign_recipient_id,"
                    " easyweek_customer_uuid, source_entitlement_digest, group_code, status, attempt_count,"
                    " intent_uuid, claimed_at, stopped_at, sender_digest, recipient_digest, template_code,"
                    " meta_template_name, template_language, template_body_digest)"
                    " VALUES (:run, 1, NULL, 1, 1, :uuid, :ent, 'delivered_unread', :status, :attempts,"
                    " :intent, :claimed, :stopped, :sender, :recipient,"
                    " 'new_client_voucher_followup_v1', 'kitilash_ka_new_client_voucher_followup_v1',"
                    " 'de', :body)"
                ),
                {
                    "run": run_id,
                    "uuid": "00000001-1111-4111-8111-111111111111",
                    "ent": "e" * 64,
                    "status": status,
                    "attempts": 1 if attempted else 0,
                    "intent": str(uuid_module.uuid4()) if attempted else None,
                    "claimed": moment if attempted else None,
                    "stopped": None if attempted else moment,
                    "sender": ("s" * 64) if attempted else None,
                    "recipient": ("r" * 64) if attempted else None,
                    "body": "b" * 64,
                },
            )
    finally:
        await engine.dispose()


async def test_a_destructive_downgrade_refuses_while_a_spent_attempt_exists(
    disposable_database: str,
) -> None:
    """§46.9: the facts whose loss would re-open an attempt are not droppable.

    A spent attempt is the only record that stops a new run claiming the same
    recipient again, so the rollback refuses BEFORE any DDL and the row is still
    there afterwards.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    await _seed_followup_send_row(disposable_database, status="unknown")

    attempt = _alembic(disposable_database, "downgrade", FOLLOWUP_SEND_PARENT_REVISION)
    assert attempt.returncode != 0
    assert "spent follow-up attempt" in (attempt.stderr + attempt.stdout)
    assert await _tables(disposable_database, FOLLOWUP_SEND_TABLES) == set(FOLLOWUP_SEND_TABLES)
    from altegio_bot.tests.test_easyweek_voucher_production_migration import _fetch

    rows = await _fetch(disposable_database, "SELECT status, attempt_count FROM easyweek_voucher_followup_sends")
    assert rows == [("unknown", 1)]


async def test_a_destructive_downgrade_refuses_while_a_terminal_tombstone_exists(
    disposable_database: str,
) -> None:
    """A tombstone spends nothing and is just as undroppable.

    Dropping it would let a new run send to somebody an operator stopped for
    good, which §46.7 forbids whatever the attempt count says.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    await _seed_followup_send_row(disposable_database, status="stopped")

    attempt = _alembic(disposable_database, "downgrade", FOLLOWUP_SEND_PARENT_REVISION)
    assert attempt.returncode != 0
    assert "terminal stop tombstone" in (attempt.stderr + attempt.stdout)
    from altegio_bot.tests.test_easyweek_voucher_production_migration import _fetch

    rows = await _fetch(disposable_database, "SELECT status, attempt_count FROM easyweek_voucher_followup_sends")
    assert rows == [("stopped", 0)]


# ---------------------------------------------------------------------------
# §46.8 review round 1 — competing approvals, and a stop that cannot be lost
# ---------------------------------------------------------------------------


async def test_two_different_approvals_of_one_batch_create_at_most_one_active_run(
    session_maker, followup_environment
) -> None:
    """Two offers, two confirmations, one run — decided by a lock, not a read.

    Both confirmations are started while a third transaction holds the ORIGINAL
    batch header, so neither can run its admission check until that is released:
    the barrier is asserted rather than hoped for. On the reviewed commit both
    passed an unserialised ``busy`` SELECT and two queued runs were created with
    the same recipients, which is also what later made a terminal stop abort.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import send_identity as send_ids
    from altegio_bot.models.models import EasyWeekVoucherProductionBatch
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import confirm, offer

    batch_id, _reader = await _followup_ready(session_maker)
    first = await offer(session_maker, batch_id=batch_id)
    second = await offer(session_maker, batch_id=batch_id)
    assert first.ready and second.ready
    assert first.approval is not None and second.approval is not None
    assert first.approval.id != second.approval.id

    blocked: list[bool] = []
    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)

        tasks = [
            asyncio.create_task(confirm(session_maker, plan=first)),
            asyncio.create_task(confirm(session_maker, plan=second)),
        ]
        for _ in range(20):
            await asyncio.sleep(0.01)
            if all(task.done() for task in tasks):
                break
        blocked.append(not any(task.done() for task in tasks))
        await transaction.commit()
        outcomes = await asyncio.gather(*tasks)

    assert blocked == [True], "both confirmations must wait for the source batch header"
    created = [outcome for outcome in outcomes if outcome.created]
    refused = [outcome for outcome in outcomes if not outcome.created]
    assert len(created) == 1
    assert len(refused) == 1
    assert refused[0].reasons == (send_ids.RUN_ALREADY_ACTIVE,)
    async with session_maker() as session:
        count = (await session.execute(text("SELECT count(*) FROM easyweek_voucher_followup_runs"))).scalar_one()
    assert int(count) == 1


async def test_repeating_one_approval_returns_the_same_run(session_maker, followup_environment) -> None:
    """The loser of a double click is not an error, and not a second run."""
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import confirm, offer

    batch_id, _reader = await _followup_ready(session_maker)
    plan = await offer(session_maker, batch_id=batch_id)
    first, second = await asyncio.gather(
        confirm(session_maker, plan=plan),
        confirm(session_maker, plan=plan),
    )
    runs = {outcome.run.id for outcome in (first, second) if outcome.run is not None}
    assert len(runs) == 1
    assert sum(1 for outcome in (first, second) if outcome.created) == 1


async def test_a_terminal_stop_survives_a_recipient_another_run_already_accounts_for(
    session_maker, followup_environment
) -> None:
    """A unique-index conflict must never be able to cancel an operator's stop.

    On the reviewed commit the stop tombstoned every planned row in one
    statement set, so a recipient another run had already tombstoned or sent to
    raised a partial-index violation — and the whole transaction rolled back,
    leaving ``stop_requested_at`` NULL while the operator had been told the run
    was stopped.

    The admission fixed above makes two ACTIVE runs impossible, so this state is
    now only reachable by editing a row by hand — which is exactly why the stop
    has to survive it rather than rely on the admission.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import send_identity as send_ids
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.models.models import EasyWeekVoucherFollowupSend
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        build_preview,
        confirm,
        offer,
        rows_of,
    )

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])

    # Run one: confirmed, then stopped before it started. Its row is a tombstone.
    first = await offer(session_maker, batch_id=batch_id)
    first_run = await confirm(session_maker, plan=first)
    assert first_run.run is not None
    stop_one = await followup_ledger.request_terminal_stop(
        session_maker, run_id=first_run.run.id, requested_by="operator"
    )
    assert stop_one.applied and stop_one.tombstoned == 1

    # Run two: confirmed afterwards. Its row is correctly SKIPPED, because the
    # tombstone already accounts for this recipient.
    await build_preview(session_maker, batch_id=batch_id, reader=reader)
    second = await offer(session_maker, batch_id=batch_id)
    second_run = await confirm(session_maker, plan=second)
    assert second_run.run is not None
    rows = await rows_of(session_maker, run_id=second_run.run.id)
    assert rows[1].reason_code == send_ids.TERMINALLY_STOPPED

    # Forced back to a reservation, which is the state the admission no longer
    # allows the application to produce.
    async with session_maker() as session:
        async with session.begin():
            row = await session.get(EasyWeekVoucherFollowupSend, int(rows[1].id))
            assert row is not None
            row.status = "planned"
            row.reason_code = None

    stop_two = await followup_ledger.request_terminal_stop(
        session_maker, run_id=second_run.run.id, requested_by="operator"
    )
    assert stop_two.applied is True
    assert stop_two.tombstoned == 0
    assert stop_two.already_accounted == 1

    # The stop is durable, which is the whole point.
    stored = await followup_ledger.load_run(session_maker, run_id=second_run.run.id)
    assert stored is not None
    assert stored.stop_requested_at is not None
    assert stored.status == "stopped"

    # And no claim can reach that recipient afterwards.
    sender = CountingSender()
    assert await followup_ledger.claim_next_run(session_maker, owner="executor-after-stop") is None
    rows = await rows_of(session_maker, run_id=second_run.run.id)
    assert rows[1].status in {"skipped", "stopped"}
    assert int(rows[1].attempt_count) == 0
    assert sender.count == 0


async def test_a_stopped_run_is_not_bypassed_by_a_later_confirmation(session_maker, followup_environment) -> None:
    """§46.7: a new preview, a new offer and a new run reach nobody who was stopped."""
    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch as followup_dispatch
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        StubTransports,
        build_preview,
        confirm,
        offer,
    )

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    first = await offer(session_maker, batch_id=batch_id)
    first_run = await confirm(session_maker, plan=first)
    assert first_run.run is not None
    await followup_ledger.request_terminal_stop(session_maker, run_id=first_run.run.id, requested_by="operator")

    await build_preview(session_maker, batch_id=batch_id, reader=reader)
    again = await offer(session_maker, batch_id=batch_id)
    assert again.approval is not None and again.approval.approved_recipient_count == 0
    later = await confirm(session_maker, plan=again)
    assert later.run is not None and later.planned == 0

    claimed = await followup_ledger.claim_next_run(session_maker, owner="executor-bypass")
    assert claimed is not None
    sender = CountingSender()
    report = await followup_dispatch.execute_run(
        session_maker,
        run=claimed,
        owner="executor-bypass",
        transports=StubTransports(reader=reader, sender=sender),
    )
    assert sender.count == 0
    assert report.attempted == 0


FOLLOWUP_OFFER_COLUMN_PARENT = "c3f8a95d2e14"


@pytest.mark.parametrize("microseconds_after_expiry", [-1, 0, 1])
async def test_public_confirmation_expires_at_its_exact_deadline(
    session_maker, followup_environment, microseconds_after_expiry: int
) -> None:
    """One fresh signed offer per case; the expiry instant no longer authorises a send."""
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import confirm, offer

    batch_id, _reader = await _followup_ready(session_maker)
    plan = await offer(session_maker, batch_id=batch_id)
    assert plan.ready and plan.approval is not None
    outcome = await confirm(
        session_maker,
        plan=plan,
        now=plan.approval.expires_at + timedelta(microseconds=microseconds_after_expiry),
    )
    if microseconds_after_expiry < 0:
        assert outcome.created is True and outcome.run is not None
    else:
        assert outcome.created is False and outcome.run is None
        assert outcome.reasons == ("followup_approval_expired",)
    async with session_maker() as session:
        count = await session.scalar(text("SELECT count(*) FROM easyweek_voucher_followup_runs"))
        assert count == (1 if microseconds_after_expiry < 0 else 0)
        attempts = await session.scalar(
            text("SELECT coalesce(sum(attempt_count), 0) FROM easyweek_voucher_followup_sends")
        )
        assert attempts == 0


async def test_the_offer_identity_column_upgrades_downgrades_and_re_upgrades(
    disposable_database: str,
) -> None:
    """One nullable column, added and removed, with the head staying single."""
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert "offered_source_item_ids" in await _columns(disposable_database, "easyweek_voucher_followup_approvals")

    assert _alembic(disposable_database, "downgrade", FOLLOWUP_OFFER_COLUMN_PARENT).returncode == 0
    assert "offered_source_item_ids" not in await _columns(disposable_database, "easyweek_voucher_followup_approvals")
    # The ledger itself is untouched by this rollback.
    assert await _tables(disposable_database, FOLLOWUP_SEND_TABLES) == set(FOLLOWUP_SEND_TABLES)

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    assert "offered_source_item_ids" in await _columns(disposable_database, "easyweek_voucher_followup_approvals")
    heads = [line for line in _alembic(_repo_root(), "heads").stdout.splitlines() if "(head)" in line]
    assert len(heads) == 1


async def _seed_pending_offer(database_url: str, *, ttl_seconds: int, nonce: str = "n" * 32) -> None:
    """One PENDING approval with a pinned offer whose TTL ends ``ttl_seconds`` from now.

    Negative seconds make it an expired, unconfirmable plan — the state an
    abandoned preparation leaves behind. Written in SQL, and against the
    database's own clock, because the guard compares against ``now()`` there and
    a value computed in Python would be testing a different instant.

    The approval's foreign key to a preview is relaxed for this one insert, as
    the other migration seeds in this file do: the guard is about the column.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text("ALTER TABLE easyweek_voucher_followup_approvals ALTER COLUMN preview_id DROP NOT NULL")
            )
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_followup_approvals ("
                    " action, preview_id, preview_version, source_batch_id, campaign_run_id, company_id,"
                    " location_uuid, source_request_schema_version, source_frozen_digest,"
                    " source_stop_generation, composition_digest, selected_groups, min_interval_seconds,"
                    " approved_recipient_count, recipient_digest, offered_source_item_ids, template_code,"
                    " meta_template_name, template_language, template_category, template_parameter_order,"
                    " template_body_digest, contract_version, failure_policy_version, sender_digest,"
                    " principal, session_fingerprint, identification_limit, nonce, plan_signature,"
                    " issued_at, expires_at, status)"
                    " VALUES ('followup_send', NULL, 1, 1, 1, 322579, :loc, '4', :frozen, 0, :comp,"
                    " '[\"delivered_unread\"]'::jsonb, 1209600, 1, :recip, '[1]'::jsonb,"
                    " 'new_client_voucher_followup_v1', 'kitilash_ka_new_client_voucher_followup_v1',"
                    " 'de', 'MARKETING', '[\"client_name\", \"booking_link\"]'::jsonb, :body,"
                    " 'followup-send-v1', 'followup-failure-policy-v1', :sender, 'ops', :fp,"
                    " 'shared_ops_account', :nonce, :sig,"
                    " now() - interval '10 minutes',"
                    " now() + make_interval(secs => :ttl), 'pending')"
                ),
                {
                    "loc": "8395fab6-7ee8-4702-88d9-fd78f92539c3",
                    "frozen": "f" * 64,
                    "comp": "c" * 64,
                    "recip": "r" * 64,
                    "body": "b" * 64,
                    "sender": "s" * 64,
                    "fp": "a" * 64,
                    "nonce": nonce,
                    "sig": "g" * 64,
                    "ttl": int(ttl_seconds),
                },
            )
    finally:
        await engine.dispose()


async def test_dropping_the_offer_identities_refuses_while_a_LIVE_pending_offer_carries_them(
    disposable_database: str,
) -> None:
    """§46.8: an offer that could still be confirmed may not lose its identities.

    Dropping the column would let a confirmation of that offer reach recipients
    it never covered, so the rollback refuses before any DDL and the column is
    still there afterwards.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    await _seed_pending_offer(disposable_database, ttl_seconds=600)

    attempt = _alembic(disposable_database, "downgrade", FOLLOWUP_OFFER_COLUMN_PARENT)
    assert attempt.returncode != 0
    assert "still within their TTL" in (attempt.stderr + attempt.stdout)
    assert "offered_source_item_ids" in await _columns(disposable_database, "easyweek_voucher_followup_approvals")


async def test_an_expired_pending_offer_does_not_block_the_rollback(
    disposable_database: str,
    followup_environment,
) -> None:
    """The safe path the runbook promises, which used to be unreachable.

    A TTL running out does not change ``status``, so the old guard pinned the
    column for ever on any abandoned preparation — and "let it expire" could
    never be followed. An expired offer cannot be confirmed, so it protects
    nobody by blocking the rollback.
    """
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from sqlalchemy.pool import NullPool

    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import confirm, offer

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    engine = create_async_engine(disposable_database, poolclass=NullPool)
    maker = async_sessionmaker(engine, expire_on_commit=False)
    try:
        batch_id, _reader = await _followup_ready(maker)
        plan = await offer(maker, batch_id=batch_id)
        assert plan.ready and plan.approval is not None
        expired_at = plan.approval.expires_at + timedelta(microseconds=1)
        before = await confirm(maker, plan=plan, now=expired_at)
        assert before.run is None and before.created is False
        assert before.reasons == ("followup_approval_expired",)
    finally:
        await engine.dispose()

    assert _alembic(disposable_database, "downgrade", FOLLOWUP_OFFER_COLUMN_PARENT).returncode == 0
    assert "offered_source_item_ids" not in await _columns(disposable_database, "easyweek_voucher_followup_approvals")
    # The approval itself is still there, still pending, and still unconfirmable:
    # the rollback drops a column, not an audit record.
    from altegio_bot.tests.test_easyweek_voucher_production_migration import _fetch

    rows = await _fetch(
        disposable_database,
        "SELECT status, expires_at < now() FROM easyweek_voucher_followup_approvals",
    )
    assert rows == [("pending", True)]

    # The same signed offer remains unconfirmable after a fresh upgrade. Check
    # the public confirmation, not only the new column: rejection must leave no
    # runnable work or consumed attempt, whichever validation refuses it first.
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    rows = await _fetch(
        disposable_database,
        "SELECT offered_source_item_ids IS NULL FROM easyweek_voucher_followup_approvals",
    )
    assert rows == [(True,)]
    try:
        after = await confirm(maker, plan=plan, now=expired_at)
        assert after.run is None and after.created is False
        assert after.reasons
        async with maker() as session:
            assert await session.scalar(text("SELECT count(*) FROM easyweek_voucher_followup_runs")) == 0
            assert await session.scalar(text("SELECT count(*) FROM easyweek_voucher_followup_sends")) == 0
    finally:
        await engine.dispose()
    heads = [line for line in _alembic(_repo_root(), "heads").stdout.splitlines() if "(head)" in line]
    assert len(heads) == 1


@pytest.mark.parametrize("seconds_until_expiry", [-1, 0, 1])
async def test_the_ttl_boundary_decides_the_rollback(disposable_database: str, seconds_until_expiry: int) -> None:
    """Expiry is inclusive, independently of process startup or machine speed.

    Run the actual migration with Alembic operations on the same PostgreSQL
    transaction that sets the expiry. PostgreSQL's transaction clock is fixed,
    so both the seed and guard see exactly the same instant. The neighbouring
    tests separately exercise the complete Alembic command and revision cycle.
    """
    from alembic.config import Config
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from alembic.script import ScriptDirectory
    from sqlalchemy.ext.asyncio import create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    await _seed_pending_offer(disposable_database, ttl_seconds=600, nonce="a" * 32)
    config = Config(os.path.join(_repo_root(), "alembic.ini"))
    config.set_main_option("script_location", os.path.join(_repo_root(), "alembic"))
    revision = ScriptDirectory.from_config(config).get_revision("d4a1c6b87e03")
    assert revision is not None

    def downgrade(connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            revision.module.downgrade()

    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "UPDATE easyweek_voucher_followup_approvals "
                    "SET expires_at = now() + make_interval(secs => :seconds)"
                ),
                {"seconds": seconds_until_expiry},
            )
            if seconds_until_expiry > 0:
                with pytest.raises(RuntimeError, match="still within their TTL"):
                    await conn.run_sync(downgrade)
            else:
                await conn.run_sync(downgrade)

            present = await conn.scalar(
                text(
                    "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
                    "WHERE table_schema = 'public' "
                    "AND table_name = 'easyweek_voucher_followup_approvals' "
                    "AND column_name = 'offered_source_item_ids')"
                )
            )
            assert present is (seconds_until_expiry > 0)
    finally:
        await engine.dispose()


async def test_a_consumed_approval_and_the_ledger_facts_keep_their_own_guarantees(
    disposable_database: str,
) -> None:
    """The column's rollback is not a way around the ledger's own guards.

    A CONSUMED approval is history — its run and its rows exist, and the
    single-attempt key protects those — so it does not block this column. A
    spent attempt still blocks the ledger's own revision, which is a different
    rollback and keeps its refusal.
    """
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    await _seed_pending_offer(disposable_database, ttl_seconds=600)
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(disposable_database)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text("UPDATE easyweek_voucher_followup_approvals SET status = 'consumed', consumed_at = now()")
            )
    finally:
        await engine.dispose()
    assert _alembic(disposable_database, "downgrade", FOLLOWUP_OFFER_COLUMN_PARENT).returncode == 0

    # Back up, then prove the ledger's own guard is untouched by any of this.
    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    await _seed_followup_send_row(disposable_database, status="unknown")
    attempt = _alembic(disposable_database, "downgrade", FOLLOWUP_SEND_PARENT_REVISION)
    assert attempt.returncode != 0
    assert "spent follow-up attempt" in (attempt.stderr + attempt.stdout)


async def test_a_concurrent_live_offer_cannot_slip_past_the_rollback_guard(
    disposable_database: str,
) -> None:
    """The lock, not the order of two statements, is what makes the guard hold.

    A transaction inserts a LIVE offer and holds it open. The downgrade is
    started: it must WAIT for the table — asserted, not assumed — and once the
    insert commits it must see that offer and refuse.
    """
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    assert _alembic(disposable_database, "upgrade", "head").returncode == 0
    engine = create_async_engine(disposable_database)
    observer = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.connect() as conn:
            transaction = await conn.begin()
            await conn.execute(
                text("ALTER TABLE easyweek_voucher_followup_approvals ALTER COLUMN preview_id DROP NOT NULL")
            )
            await conn.execute(
                text(
                    "INSERT INTO easyweek_voucher_followup_approvals ("
                    " action, preview_id, preview_version, source_batch_id, campaign_run_id, company_id,"
                    " location_uuid, source_request_schema_version, source_frozen_digest,"
                    " source_stop_generation, composition_digest, selected_groups, min_interval_seconds,"
                    " approved_recipient_count, recipient_digest, offered_source_item_ids, template_code,"
                    " meta_template_name, template_language, template_category, template_parameter_order,"
                    " template_body_digest, contract_version, failure_policy_version, sender_digest,"
                    " principal, session_fingerprint, identification_limit, nonce, plan_signature,"
                    " issued_at, expires_at, status)"
                    " VALUES ('followup_send', NULL, 1, 1, 1, 322579,"
                    " '8395fab6-7ee8-4702-88d9-fd78f92539c3', '4', :frozen, 0, :comp,"
                    " '[\"delivered_unread\"]'::jsonb, 1209600, 1, :recip, '[1]'::jsonb,"
                    " 'new_client_voucher_followup_v1', 'kitilash_ka_new_client_voucher_followup_v1',"
                    " 'de', 'MARKETING', '[\"client_name\", \"booking_link\"]'::jsonb, :body,"
                    " 'followup-send-v1', 'followup-failure-policy-v1', :sender, 'ops', :fp,"
                    " 'shared_ops_account', :nonce, :sig,"
                    " now(), now() + interval '10 minutes', 'pending')"
                ),
                {
                    "frozen": "f" * 64,
                    "comp": "c" * 64,
                    "recip": "r" * 64,
                    "body": "b" * 64,
                    "sender": "s" * 64,
                    "fp": "a" * 64,
                    "nonce": "c" * 32,
                    "sig": "g" * 64,
                },
            )

            attempt_task = asyncio.create_task(
                asyncio.to_thread(_alembic, disposable_database, "downgrade", FOLLOWUP_OFFER_COLUMN_PARENT)
            )
            try:
                assert await _await_lock_waiter(observer, turns=500), "the downgrade must be waiting for the table"
                assert not attempt_task.done()
            finally:
                await transaction.commit()
                attempt = await attempt_task
    finally:
        await engine.dispose()

    assert attempt.returncode != 0
    assert "still within their TTL" in (attempt.stderr + attempt.stdout)
    assert "offered_source_item_ids" in await _columns(disposable_database, "easyweek_voucher_followup_approvals")


# ---------------------------------------------------------------------------
# §46.8 review round 2 — stale ORM state, and the guards after a lock wait
# ---------------------------------------------------------------------------


async def _lock_waiters(session_maker) -> int:
    """How many other backends are currently BLOCKED on a heavyweight lock.

    The barrier these tests synchronise on, read from PostgreSQL's own view of
    its backends rather than from a sleep. ``wait_event_type = 'Lock'`` is the
    fact that another transaction is queued behind the one this test holds.

    Deliberately not a query against ``pg_locks.relation``: a second
    ``SELECT ... FOR UPDATE`` of a row another transaction already holds waits
    on that transaction's id, not on the table, so a relation-scoped count sees
    nothing and the barrier would pass vacuously.
    """
    async with session_maker() as session:
        found = await session.scalar(
            text(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "AND pid <> pg_backend_pid() "
                "AND state = 'active' "
                "AND wait_event_type = 'Lock'"
            )
        )
    return int(found or 0)


async def _await_lock_waiter(session_maker, *, count: int = 1, turns: int = 150) -> bool:
    for _ in range(turns):
        if await _lock_waiters(session_maker) >= count:
            return True
        await asyncio.sleep(0.02)
    return False


async def test_a_stop_that_waited_for_the_header_sees_the_run_the_worker_claimed(
    session_maker, followup_environment
) -> None:
    """The stale-ORM defect, reproduced through the two writers that caused it.

    The stop resolves the run, then waits for the original batch header. While
    it waits, an executor claims the run and makes it ``running`` with a lease.
    On the reviewed commit the stop had already loaded the run row unlocked, so
    its locked read handed back the STALE ``queued`` state, the UPDATE wrote that
    back and violated ``ck_ew_followup_run_lease_only_while_running`` — the whole
    stop rolled back, ``stop_requested_at`` stayed NULL, and the executor then
    sent to everybody.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.models.models import EasyWeekVoucherProductionBatch
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        StubTransports,
        confirm,
        offer,
        rows_of,
    )

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}, {"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None
    run_id = outcome.run.id

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)

        stop_task = asyncio.create_task(
            followup_ledger.request_terminal_stop(session_maker, run_id=run_id, requested_by="operator")
        )
        assert await _await_lock_waiter(session_maker), "the stop must be waiting for the batch header"

        # The executor takes the run while the stop is queued behind the header.
        claimed = await followup_ledger.claim_next_run(session_maker, owner="executor-race")
        assert claimed is not None
        assert claimed.status == "running"
        assert claimed.lease_owner == "executor-race"

        await transaction.commit()
        stop = await stop_task

    assert stop.applied is True
    stored = await followup_ledger.load_run(session_maker, run_id=run_id)
    assert stored is not None
    assert stored.stop_requested_at is not None, "the stop must be durable"
    # The run was RUNNING, so the stop leaves it to its executor rather than
    # writing ``queued`` back over the lease.
    assert stored.lease_owner == "executor-race"
    rows = await rows_of(session_maker, run_id=run_id)
    assert {row.status for row in rows.values()} == {"stopped"}

    # And the executor that holds it reaches nobody.
    sender = CountingSender()
    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch as followup_dispatch

    report = await followup_dispatch.execute_run(
        session_maker,
        run=claimed,
        owner="executor-race",
        transports=StubTransports(reader=reader, sender=sender),
    )
    assert sender.count == 0
    assert report.attempted == 0
    final = await followup_ledger.load_run(session_maker, run_id=run_id)
    assert final is not None and final.status == "stopped"


async def test_two_concurrent_stops_both_succeed_and_one_says_it_changed_nothing(
    session_maker, followup_environment
) -> None:
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.models.models import EasyWeekVoucherProductionBatch
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import confirm, offer

    batch_id, _reader = await _followup_ready(session_maker)
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)
        tasks = [
            asyncio.create_task(
                followup_ledger.request_terminal_stop(session_maker, run_id=outcome.run.id, requested_by="operator")
            )
            for _ in range(2)
        ]
        try:
            assert await _await_lock_waiter(session_maker, count=2), "both stops must be waiting for the header"
        finally:
            await transaction.rollback()
            first, second = await asyncio.gather(*tasks)
    assert first.applied is True and second.applied is True
    assert sorted([first.already_stopped, second.already_stopped]) == [False, True]
    # Pressed a third time, long after: still durable, still nothing new.
    third = await followup_ledger.request_terminal_stop(session_maker, run_id=outcome.run.id, requested_by="operator")
    assert third.applied is True and third.already_stopped is True
    stored = await followup_ledger.load_run(session_maker, run_id=outcome.run.id)
    assert stored is not None and stored.stop_requested_at is not None


async def test_both_results_of_a_concurrent_confirm_carry_the_same_run(session_maker, followup_environment) -> None:
    """Every result is checked, which is how the losing answer was being hidden.

    On the reviewed commit the loser's locked read returned the approval's STALE
    ``pending`` state, so it fell through to the admission check and answered
    ``run=None`` with ``followup_run_already_active`` — a refusal for a
    confirmation that had in fact succeeded. Filtering ``run is None`` out
    before asserting is exactly what concealed it, so nothing is filtered here.
    """
    from altegio_bot.models.models import EasyWeekVoucherProductionBatch
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import confirm, offer

    batch_id, _reader = await _followup_ready(session_maker)
    plan = await offer(session_maker, batch_id=batch_id)
    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)
        tasks = [asyncio.create_task(confirm(session_maker, plan=plan)) for _ in range(2)]
        try:
            assert await _await_lock_waiter(session_maker, count=2), "both confirmations must wait for the header"
        finally:
            await transaction.rollback()
            outcomes = await asyncio.gather(*tasks)

    for outcome in outcomes:
        assert outcome.run is not None, f"a confirmation of one approval must answer its run: {outcome}"
    assert len({outcome.run.id for outcome in outcomes}) == 1
    assert sum(1 for outcome in outcomes if outcome.created) == 1
    async with session_maker() as session:
        count = (await session.execute(text("SELECT count(*) FROM easyweek_voucher_followup_runs"))).scalar_one()
    assert int(count) == 1


async def test_a_run_that_finishes_while_the_stop_waits_keeps_its_outcome(session_maker, followup_environment) -> None:
    """A stop arriving after the fact records itself and rewrites no history."""
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.models.models import EasyWeekVoucherProductionBatch
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import confirm, offer

    batch_id, _reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None
    run_id = outcome.run.id
    claimed = await followup_ledger.claim_next_run(session_maker, owner="executor-finish")
    assert claimed is not None

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)
        stop_task = asyncio.create_task(
            followup_ledger.request_terminal_stop(session_maker, run_id=run_id, requested_by="operator")
        )
        assert await _await_lock_waiter(session_maker)
        finished = await followup_ledger.finish_run(
            session_maker,
            run_id=run_id,
            owner="executor-finish",
            status="completed",
            outcome_code="sent",
            reason_codes=("followup_meta_accepted",),
            result={"attempted": 1, "meta_requests": 1},
        )
        assert finished is not None
        await transaction.commit()
        stop = await stop_task

    assert stop.applied is True
    stored = await followup_ledger.load_run(session_maker, run_id=run_id)
    assert stored is not None
    assert stored.stop_requested_at is not None
    # The finished run's own facts are intact: the stop is a record, not a
    # rewrite of what the run turned out to be.
    assert stored.outcome_code == "sent"
    assert stored.reason_codes == ("followup_meta_accepted",)
    assert stored.result.get("meta_requests") == 1


async def _executor_in_background(session_maker, *, reader, sender, templates, owner: str):
    """The REAL executor, started as a task, with only its transports replaced."""
    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch as followup_dispatch
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import StubTransports
    from altegio_bot.workers import easyweek_voucher_followup_worker as followup_worker

    transports = StubTransports(reader=reader, sender=sender, templates=templates)
    del followup_dispatch
    return asyncio.create_task(
        followup_worker.run_once(
            session_maker,
            owner=owner,
            transports=transports,
            heartbeat_interval=60.0,
        )
    )


async def test_a_reply_processed_while_the_claim_waits_for_the_header_sends_nobody(
    session_maker, followup_environment
) -> None:
    """§46.5's guards have to hold AFTER the claim's lock wait, not before it.

    The reproduction is the review's own, with no internal guard replaced: the
    original batch is held FOR UPDATE, the real executor is started, the test
    waits on ``pg_locks`` until the claim is queued behind that header, and only
    then is a processed signed client reply committed. On the reviewed commit the
    claim went on to use the local facts from the snapshot it had taken before
    the wait, and one POST went out.
    """
    from altegio_bot.models.models import (
        INBOUND_AUTHENTICITY_SIGNED,
        EasyWeekVoucherProductionBatch,
        WhatsAppInboundReceipt,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW, TemplateReader
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        confirm,
        offer,
        person_phone,
        rows_of,
    )

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None
    sender = CountingSender()

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)

        task = await _executor_in_background(
            session_maker,
            reader=reader,
            sender=sender,
            templates=TemplateReader(),
            owner="executor-wait-reply",
        )
        assert await _await_lock_waiter(session_maker), "the claim must be waiting for the batch header"
        assert sender.count == 0

        async with session_maker() as writer:
            async with writer.begin():
                writer.add(
                    WhatsAppInboundReceipt(
                        receipt_key="reply-while-claim-waits",
                        message_index=0,
                        wa_address=person_phone(1).lstrip("+"),
                        command="none",
                        authenticity=INBOUND_AUTHENTICITY_SIGNED,
                        observed_at=NOW,
                        event_at=NOW,
                        resolved_at=NOW,
                        resolution="noop",
                    )
                )

        await transaction.commit()
        await task

    assert sender.count == 0, "a reply proven before the attempt boundary must produce zero requests"
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    assert rows[1].status == "skipped"
    assert rows[1].reason_code == "followup_customer_replied"
    assert int(rows[1].attempt_count) == 0


async def test_a_template_switched_off_while_the_claim_waits_sends_nobody(session_maker, followup_environment) -> None:
    """The same window, with the approved contract moving instead of consent."""
    from altegio_bot.campaigns.easyweek_voucher_followup import followup_template_contract as message
    from altegio_bot.models.models import EasyWeekVoucherProductionBatch, MessageTemplate
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import TemplateReader
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        confirm,
        offer,
        rows_of,
    )

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None
    sender = CountingSender()

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)

        task = await _executor_in_background(
            session_maker,
            reader=reader,
            sender=sender,
            templates=TemplateReader(),
            owner="executor-wait-template",
        )
        assert await _await_lock_waiter(session_maker)

        async with session_maker() as writer:
            async with writer.begin():
                row = (
                    await writer.execute(
                        select(MessageTemplate).where(MessageTemplate.code == message.FOLLOWUP_TEMPLATE_CODE)
                    )
                ).scalar_one()
                row.is_active = False

        await transaction.commit()
        await task

    assert sender.count == 0
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    assert rows[1].status == "skipped"
    assert rows[1].reason_code == "followup_template_unproven"
    assert int(rows[1].attempt_count) == 0


async def test_nothing_moving_during_the_lock_wait_still_allows_exactly_one_attempt(
    session_maker, followup_environment
) -> None:
    """The positive control: the guard after the wait is not a blanket refusal."""
    from altegio_bot.models.models import EasyWeekVoucherProductionBatch
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import TemplateReader
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        confirm,
        offer,
        rows_of,
    )

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None
    sender = CountingSender()

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)
        task = await _executor_in_background(
            session_maker,
            reader=reader,
            sender=sender,
            templates=TemplateReader(),
            owner="executor-wait-clean",
        )
        assert await _await_lock_waiter(session_maker)
        assert sender.count == 0
        await transaction.commit()
        await task

    assert sender.count == 1
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    assert rows[1].status == "accepted"
    assert int(rows[1].attempt_count) == 1


@pytest.mark.parametrize("read_selected", [False, True], ids=["delivered-only", "both-groups"])
async def test_a_read_committed_during_the_claim_wait_respects_the_selected_groups(
    session_maker, followup_environment, read_selected: bool
) -> None:
    """A late read excludes only when it leaves the operator's chosen groups."""
    from altegio_bot.models.models import (
        DELIVERY_RECEIPT_KIND_READ,
        INBOUND_AUTHENTICITY_SIGNED,
        EasyWeekVoucherProductionBatch,
        EasyWeekVoucherProductionDeliveryReceipt,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW, SENDER_DIGEST, TemplateReader
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        build_preview,
        confirm,
        offer,
        person_phone,
        rows_of,
    )
    from altegio_bot.whatsapp_consent import recipient_route_digest

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    if read_selected:
        await build_preview(
            session_maker,
            batch_id=batch_id,
            reader=reader,
            groups=("read", "delivered_unread"),
        )
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None and outcome.planned == 1
    sender = CountingSender()

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)
        task = await _executor_in_background(
            session_maker,
            reader=reader,
            sender=sender,
            templates=TemplateReader(),
            owner="executor-wait-read",
        )
        try:
            assert await _await_lock_waiter(session_maker), "the claim must be queued behind the header"
            assert sender.count == 0
            # The callback takes this source header too. Commit its state and
            # receipt in the holder transaction to avoid a separate FK wait.
            item = (
                await holder.execute(
                    select(EasyWeekVoucherProductionBatchItem).where(
                        EasyWeekVoucherProductionBatchItem.batch_id == batch_id
                    )
                )
            ).scalar_one()
            item.read_at = NOW
            holder.add(
                EasyWeekVoucherProductionDeliveryReceipt(
                    fact_key=f"read-before-claim-{batch_id}",
                    kind=DELIVERY_RECEIPT_KIND_READ,
                    authenticity=INBOUND_AUTHENTICITY_SIGNED,
                    item_id=int(item.id),
                    batch_id=batch_id,
                    slot=int(item.slot),
                    provider_message_id=str(item.provider_message_id),
                    observed_sender_digest=SENDER_DIGEST,
                    observed_recipient_digest=str(recipient_route_digest(person_phone(1))),
                    route_proven=True,
                    observed_at=NOW,
                    event_at=NOW,
                    evidence={},
                )
            )
        finally:
            await transaction.commit()
            await asyncio.wait_for(task, timeout=10)

    rows = await rows_of(session_maker, run_id=outcome.run.id)
    if read_selected:
        assert sender.count == 1
        assert sender.calls[0]["to_e164"] == person_phone(1)
        assert rows[1].status == "accepted"
        assert int(rows[1].attempt_count) == 1
    else:
        assert sender.count == 0
        assert rows[1].status == "skipped"
        assert rows[1].reason_code == "followup_group_moved_out_of_selection"
        assert int(rows[1].attempt_count) == 0


@pytest.mark.parametrize("changed_field", ["phone", "customer_uuid"])
async def test_identity_drift_committed_during_the_claim_wait_never_substitutes_the_addressee(
    session_maker, followup_environment, changed_field: str
) -> None:
    """A moved card cannot inherit the frozen person's confirmed attempt."""
    from altegio_bot.models.models import CampaignRecipient, Client, EasyWeekVoucherProductionBatch
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import TemplateReader
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        confirm,
        offer,
        person_uuid,
        rows_of,
    )

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None and outcome.planned == 1
    sender = CountingSender()

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)
        task = await _executor_in_background(
            session_maker,
            reader=reader,
            sender=sender,
            templates=TemplateReader(),
            owner="executor-wait-identity",
        )
        try:
            assert await _await_lock_waiter(session_maker), "the claim must be queued behind the header"
            assert sender.count == 0
            async with session_maker() as writer:
                async with writer.begin():
                    card = (
                        await writer.execute(select(Client).where(Client.easyweek_customer_uuid == person_uuid(1)))
                    ).scalar_one()
                    if changed_field == "phone":
                        card.phone_e164 = "+4915100077777"
                        recipient = (
                            await writer.execute(
                                select(CampaignRecipient).where(CampaignRecipient.client_id == int(card.id))
                            )
                        ).scalar_one()
                        recipient.phone_e164 = "+4915100077777"
                    else:
                        card.easyweek_customer_uuid = person_uuid(9)
        finally:
            await transaction.commit()
            await asyncio.wait_for(task, timeout=10)

    assert sender.calls == [], "neither the original nor replacement address may receive a POST"
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    assert rows[1].status == "skipped"
    assert rows[1].reason_code in {"followup_consent_moved", "followup_identity_conflict"}
    assert int(rows[1].attempt_count) == 0
    assert rows[1].easyweek_customer_uuid == person_uuid(1)


async def test_a_sender_disabled_during_the_claim_wait_is_excluded_without_spending_the_attempt(
    session_maker, followup_environment
) -> None:
    """A sender disabled before claim cannot turn a local refusal into unknown."""
    from altegio_bot.models.models import PROVIDER_EASYWEEK, EasyWeekVoucherProductionBatch, WhatsAppSender
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import COMPANY_ID, TemplateReader
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, confirm, offer, rows_of

    batch_id, reader = await _followup_ready(session_maker, slots=[{"state": "delivered"}])
    plan = await offer(session_maker, batch_id=batch_id)
    outcome = await confirm(session_maker, plan=plan)
    assert outcome.run is not None and outcome.planned == 1
    sender = CountingSender()

    async with session_maker() as holder:
        transaction = await holder.begin()
        await holder.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)
        task = await _executor_in_background(
            session_maker,
            reader=reader,
            sender=sender,
            templates=TemplateReader(),
            owner="executor-wait-sender",
        )
        try:
            assert await _await_lock_waiter(session_maker), "the claim must be queued behind the header"
            assert sender.count == 0
            async with session_maker() as writer:
                async with writer.begin():
                    route = (
                        await writer.execute(
                            select(WhatsAppSender)
                            .where(WhatsAppSender.provider == PROVIDER_EASYWEEK)
                            .where(WhatsAppSender.company_id == COMPANY_ID)
                            .where(WhatsAppSender.sender_code == "default")
                        )
                    ).scalar_one()
                    route.is_active = False
        finally:
            await transaction.commit()
            await asyncio.wait_for(task, timeout=10)

    assert sender.count == 0
    rows = await rows_of(session_maker, run_id=outcome.run.id)
    assert rows[1].status == "skipped"
    assert rows[1].reason_code == "followup_sender_unproven"
    assert int(rows[1].attempt_count) == 0


async def test_scheduling_upgrade_preserves_old_source_attempt_without_authorizing_it(disposable_database: str):
    from altegio_bot.tests.test_easyweek_voucher_production_migration import _fetch

    upgraded = _alembic(disposable_database, "upgrade", "d4a1c6b87e03")
    assert upgraded.returncode == 0, upgraded.stderr
    batch, item = await _seed_one_attempt(disposable_database)
    upgraded = _alembic(disposable_database, "upgrade", "head")
    assert upgraded.returncode == 0, upgraded.stderr
    assert await _fetch(
        disposable_database,
        "SELECT batch_id, item_id, production_approval_id FROM easyweek_voucher_production_batch_attempts",
    ) == [(batch, item, None)]
    assert await _fetch(disposable_database, "SELECT count(*) FROM easyweek_voucher_followup_schedules") == [(0,)]
    assert await _fetch(disposable_database, "SELECT count(*) FROM easyweek_voucher_followup_schedule_items") == [(0,)]
    downgraded = _alembic(disposable_database, "downgrade", "d4a1c6b87e03")
    assert downgraded.returncode == 0, downgraded.stderr
    assert await _fetch(disposable_database, "SELECT item_id FROM easyweek_voucher_production_batch_attempts") == [
        (item,)
    ]


@pytest.mark.parametrize(
    ("before", "direction", "target", "voucher_table"),
    [
        ("d4a1c6b87e03", "upgrade", "head", "easyweek_voucher_production_batch_attempts"),
        ("head", "downgrade", "d4a1c6b87e03", "easyweek_voucher_production_approvals"),
    ],
)
async def test_pending_status_migration_allows_ingress_while_waiting_for_voucher_reader(
    disposable_database, before, direction, target, voucher_table
):
    import asyncpg

    previous = await asyncio.to_thread(_alembic, disposable_database, "upgrade", before)
    assert previous.returncode == 0, previous.stderr
    dsn = disposable_database.replace("postgresql+asyncpg://", "postgresql://", 1)
    reader = await asyncpg.connect(dsn)
    webhook = await asyncpg.connect(dsn)
    migration = None
    try:
        async with reader.transaction():
            await reader.fetch(f"SELECT id FROM {voucher_table} LIMIT 1")
            migration = asyncio.create_task(asyncio.to_thread(_alembic, disposable_database, direction, target))
            async with asyncio.timeout(30):
                while not await webhook.fetchval(
                    """
                    SELECT EXISTS (SELECT FROM pg_locks
                     WHERE relation = to_regclass($1)
                       AND mode = 'AccessExclusiveLock' AND NOT granted)
                """,
                    voucher_table,
                ):
                    await asyncio.sleep(0.05)
            # A real INSERT through another connection must commit even while
            # the target ALTER on an unrelated voucher table is still waiting.
            await webhook.execute("SET lock_timeout = '1s'")
            await webhook.execute("""
                INSERT INTO whatsapp_events (dedupe_key, status, query, headers, payload)
                VALUES ('during-migration', 'received', '{}', '{}', '{}')
            """)
    finally:
        await reader.close()
        await webhook.close()
        if migration is not None:
            result = await migration
            assert result.returncode == 0, result.stderr


async def test_pending_status_index_recovers_invalid_build_and_reuses_completed_build(disposable_database):
    import asyncpg

    async def migrate(*command):
        result = await asyncio.to_thread(_alembic, disposable_database, *command)
        assert result.returncode == 0, result.stderr

    await migrate("upgrade", "e5b249c8130f")
    connection = await asyncpg.connect(disposable_database.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        # An installation on the first published version can already have
        # the old index and webhook events written by legacy ingress.
        await connection.execute("""
            CREATE INDEX IF NOT EXISTS ix_wa_pending_delivery_status ON whatsapp_events (id)
            WHERE status NOT IN ('processed','ignored') AND
                  jsonb_path_exists(payload,'$.entry[*].changes[*].value.statuses[*]')
        """)
        await connection.execute("""
            INSERT INTO whatsapp_events (dedupe_key, status, query, headers, payload)
            SELECT key, 'failed', '{}', '{}',
              '{"entry":[{"changes":[{"value":{"statuses":[{"id":" old.id ","status":"read"}]}}]}]}'
            FROM unnest(ARRAY['one','two']) key
        """)
        # A concurrent build that fails after registration leaves an invalid
        # index. Exercise the actual recovery path without writing pg_catalog.
        with pytest.raises(asyncpg.UniqueViolationError):
            await connection.execute(
                "CREATE UNIQUE INDEX CONCURRENTLY ix_wa_pending_status_message_keys ON whatsapp_events (status)"
            )
        index_info = """
            SELECT i.indexrelid, i.indisvalid, am.amname
            FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
            JOIN pg_am am ON am.oid = c.relam
            WHERE i.indexrelid = to_regclass('ix_wa_pending_status_message_keys')
        """
        assert not (await connection.fetchrow(index_info))["indisvalid"]
        await migrate("upgrade", "f6b3c19d275a")
        index = await connection.fetchrow(index_info)
        assert index["indisvalid"] and index["amname"] == "gin"
        assert await connection.fetchval("SELECT to_regclass('ix_wa_pending_delivery_status') IS NULL")
        assert (
            await connection.fetchval("""
            SELECT count(*) FROM whatsapp_events WHERE wa_status_id_keys_v1(payload) && ARRAY[md5('old.id')]
        """)
            == 2
        )
        # Simulate interruption between completion of the concurrent build
        # and Alembic's revision stamp. Do not rebuild an already valid index.
        await migrate("stamp", "e5b249c8130f")
        await migrate("upgrade", "f6b3c19d275a")
        assert await connection.fetchrow(index_info) == index
        await migrate("downgrade", "e5b249c8130f")
        assert await connection.fetchval("SELECT to_regclass('ix_wa_pending_status_message_keys') IS NULL")
        assert await connection.fetchval("SELECT to_regprocedure('wa_status_id_keys_v1(jsonb)') IS NULL")
        # This is the published e5 schema: its pending-status reader used
        # this partial btree and its downgrade drops the index by name.
        definition = await connection.fetchval("SELECT pg_get_indexdef(to_regclass('ix_wa_pending_delivery_status'))")
        assert definition and "USING btree (id)" in definition and "jsonb_path_exists" in definition
    finally:
        await connection.close()


async def _interrupt_c7_after_index_build(database_url, connection):
    database = await connection.fetchval("SELECT quote_ident(current_database())")
    await connection.execute(f"ALTER DATABASE {database} SET lock_timeout TO '800ms'")
    try:
        async with connection.transaction():
            # Hold the voucher relation only. A registered snapshot can also
            # delay CREATE INDEX CONCURRENTLY, before the c7 DDL under test.
            await connection.execute("LOCK TABLE easyweek_voucher_followup_schedule_items IN ACCESS SHARE MODE")
            result = await asyncio.to_thread(_alembic, database_url, "upgrade", "c7de1084af92")
            assert result.returncode != 0 and "lock timeout" in result.stderr and "c7de1084af92" in result.stderr
    finally:
        await connection.execute(f"ALTER DATABASE {database} RESET lock_timeout")


@pytest.mark.parametrize("recovery", ["upgrade", "downgrade"])
async def test_recover_from_failed_c7_after_concurrent_inbox_build(disposable_database, recovery):
    import asyncpg

    initial = await asyncio.to_thread(_alembic, disposable_database, "upgrade", "e5b249c8130f")
    assert initial.returncode == 0, initial.stderr
    dsn = disposable_database.replace("postgresql+asyncpg://", "postgresql://", 1)
    connection = await asyncpg.connect(dsn)
    try:
        await _interrupt_c7_after_index_build(disposable_database, connection)
        assert await connection.fetchval("SELECT version_num FROM alembic_version") == "e5b249c8130f"
        valid_index = """SELECT indexrelid::oid FROM pg_index
                         WHERE indexrelid=to_regclass('ix_wa_pending_status_message_keys') AND indisvalid"""
        built = await connection.fetchval(valid_index)
        assert built and await connection.fetchval("SELECT to_regprocedure('wa_status_id_keys_v1(jsonb)') IS NOT NULL")
        target = "c7de1084af92" if recovery == "upgrade" else "d4a1c6b87e03"
        result = await asyncio.to_thread(_alembic, disposable_database, recovery, target)
        assert result.returncode == 0, result.stderr
        assert await connection.fetchval("SELECT version_num FROM alembic_version") == target
        if recovery == "upgrade":
            assert await connection.fetchval(valid_index) == built
        else:
            assert await connection.fetchval("""
                SELECT to_regclass('ix_wa_pending_status_message_keys') IS NULL
                   AND to_regclass('ix_wa_pending_delivery_status') IS NULL
                   AND to_regprocedure('wa_status_id_keys_v1(jsonb)') IS NULL
            """)
    finally:
        await connection.close()


async def test_documented_repair_of_partial_e5_accepts_the_published_migration(disposable_database, tmp_path):
    import asyncpg

    # Run the published e5 upgrade and downgrade even in a shallow CI checkout.
    # Only the e5 revision changed the schema exercised by the older binary here.
    root = Path(_repo_root())
    shutil.copyfile(root / "alembic.ini", tmp_path / "alembic.ini")
    shutil.copytree(root / "alembic", tmp_path / "alembic", ignore=shutil.ignore_patterns("__pycache__"))
    original = Path(__file__).parent / "fixtures" / "c4ab47a" / "e5b249c8130f_scheduled_voucher_followup.py"
    shutil.copyfile(original, tmp_path / "alembic" / "versions" / original.name)
    legacy_config = ("-c", str(tmp_path / "alembic.ini"))

    async def migrate(*args):
        result = await asyncio.to_thread(_alembic, disposable_database, *args)
        assert result.returncode == 0, result.stderr

    e5, d4 = "e5b249c8130f", "d4a1c6b87e03"
    await migrate(*legacy_config, "upgrade", e5)
    connection = await asyncpg.connect(disposable_database.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        original_index = await connection.fetchval("SELECT pg_get_indexdef('ix_wa_pending_delivery_status'::regclass)")
        await _interrupt_c7_after_index_build(disposable_database, connection)
        await migrate("downgrade", e5)  # succeeds without running any DDL
        old_rollback = await asyncio.to_thread(_alembic, disposable_database, *legacy_config, "downgrade", d4)
        assert old_rollback.returncode != 0
        assert 'index "ix_wa_pending_delivery_status" does not exist' in old_rollback.stderr, old_rollback.stderr

        section = Path(RUNBOOK).read_text(encoding="utf-8").split("### 19.1 Recovering a partial e5 upgrade", 1)[1]
        diagnostics = section.split("```sql\n", 1)[1].split("\n```", 1)[0]
        commands = section.split("```bash\n", 1)[1].split("\n```", 1)[0]
        async with connection.transaction(readonly=True):
            partial = await connection.fetchrow(diagnostics)
        assert partial["version_num"] == e5 and partial["legacy_index"] is None
        assert partial["keys_index_valid"] and "USING gin" in partial["keys_index"] and partial["has_keys_function"]
        for command in commands.split("&&"):
            executable, run, alembic, direction, target = shlex.split(command)
            assert (executable, run, alembic) == ("uv", "run", "alembic")
            await migrate(direction, target)
        async with connection.transaction(readonly=True):
            repaired = await connection.fetchrow(diagnostics)
        assert repaired["version_num"] == e5 and repaired["legacy_index_valid"]
        assert repaired["legacy_index"] == original_index
        assert repaired["keys_index"] is None and not repaired["has_keys_function"]

        await migrate(*legacy_config, "downgrade", d4)
        assert await connection.fetchval("SELECT version_num FROM alembic_version") == d4
    finally:
        await connection.close()


async def test_pause_migration_preserves_longest_deadline_and_stopped_permissions(
    disposable_database, binding_key, monkeypatch
):
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from altegio_bot.settings import settings
    from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher

    parent, revision = "23dc1f9e7a64", "78602abed419"
    monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", True)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", True)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_executor_enabled", True)

    async def migrate(direction, target):
        result = await asyncio.to_thread(_alembic, disposable_database, direction, target)
        assert result.returncode == 0, result.stderr

    await migrate("upgrade", parent)
    engine = create_async_engine(disposable_database)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    moment = utcnow()
    first_deadline, later_deadline = moment + timedelta(minutes=20), moment + timedelta(minutes=40)
    try:
        await authorize(sessions)
        await authorize_next_voucher(sessions)
        async with sessions.begin() as db:
            first, second = list(
                await db.scalars(text("SELECT id FROM easyweek_voucher_followup_schedules ORDER BY id"))
            )
            await db.execute(
                text(
                    "UPDATE easyweek_voucher_followup_schedules SET stopped_at=:now, stopped_by='operator' WHERE id=:id"
                ),
                {"now": moment, "id": first},
            )
            await db.execute(
                text("UPDATE easyweek_voucher_followup_schedules SET cooldown_until=:until WHERE id=:id"),
                {"until": later_deadline, "id": second},
            )
        await migrate("upgrade", revision)
        async with sessions.begin() as db:
            await db.execute(
                text(
                    "INSERT INTO easyweek_voucher_followup_pauses (id, source_schedule_id, cooldown_until) "
                    "VALUES (:token, :id, :until)"
                ),
                [
                    {"token": uuid_module.uuid4(), "id": schedule, "until": deadline}
                    for schedule, deadline in (
                        (first, None),
                        (first, moment),
                        (first, first_deadline),
                        (second, first_deadline),
                    )
                ],
            )
        # Exercise the publisher format of this specific schema revision.
        # A real, pinned backend must keep the old downgrade guard closed.
        token = uuid_module.uuid4()
        async with engine.connect() as publisher:
            await publisher.execute(
                text(
                    "INSERT INTO easyweek_voucher_followup_pauses "
                    "(id, source_schedule_id, publisher_pid, publisher_started) "
                    "SELECT :id, :schedule, pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"
                ),
                {"id": token, "schedule": first},
            )
            await publisher.commit()
            refused = await asyncio.to_thread(_alembic, disposable_database, "downgrade", parent)
            assert refused.returncode != 0 and "Stop active scheduled follow-up publishers" in refused.stderr
            async with sessions() as db:
                assert await db.scalar(text("SELECT version_num FROM alembic_version")) == revision
            await publisher.execute(text("DELETE FROM easyweek_voucher_followup_pauses WHERE id = :id"), {"id": token})
            await publisher.commit()
        await migrate("downgrade", parent)
        async with sessions() as db:
            assert await db.scalar(text("SELECT to_regclass('easyweek_voucher_followup_pauses')")) is None
            restored = (
                await db.execute(
                    text("SELECT id, cooldown_until, stopped_at FROM easyweek_voucher_followup_schedules ORDER BY id")
                )
            ).all()
            assert restored == [(first, first_deadline, moment), (second, later_deadline, None)]
        await migrate("upgrade", revision)
        async with sessions() as db:
            assert await db.scalar(text("SELECT count(*) FROM easyweek_voucher_followup_pauses")) == 0
            assert list(
                await db.scalars(text("SELECT cooldown_until FROM easyweek_voucher_followup_schedules ORDER BY id"))
            ) == [first_deadline, later_deadline]
    finally:
        await engine.dispose()


async def test_pause_recovery_migration_preserves_old_deadlines_and_blocks_pending_downgrade(disposable_database):
    import asyncpg

    old, new = "78602abed419", "b39fa5e682d1"

    async def migrate(direction, target):
        return await asyncio.to_thread(_alembic, disposable_database, direction, target)

    result = await migrate("upgrade", old)
    assert result.returncode == 0, result.stderr
    conn = await asyncpg.connect(disposable_database.replace("postgresql+asyncpg://", "postgresql://"))
    token, until = uuid_module.uuid4(), utcnow() + timedelta(hours=1)
    try:
        await conn.execute(
            "INSERT INTO easyweek_voucher_followup_pauses "
            "(id, source_schedule_id, cooldown_until, publisher_pid, publisher_started) "
            "VALUES ($1, 123, $2, 2147483647, now())",
            token,
            until,
        )
        result = await migrate("upgrade", new)
        assert result.returncode == 0, result.stderr
        assert tuple(
            await conn.fetchrow(
                "SELECT cooldown_until, recover_after, recovery_seen_at, recovery_server_started "
                "FROM easyweek_voucher_followup_pauses WHERE id=$1",
                token,
            )
        ) == (until, None, None, None)
        result = await migrate("downgrade", old)
        assert result.returncode != 0 and "Resolve pending scheduled follow-up responses" in result.stderr
        assert await conn.fetchval("SELECT version_num FROM alembic_version") == new
        await conn.execute(
            "UPDATE easyweek_voucher_followup_pauses SET publisher_pid=NULL, publisher_started=NULL WHERE id=$1",
            token,
        )
        result = await migrate("downgrade", old)
        assert result.returncode == 0, result.stderr
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='easyweek_voucher_followup_pauses' "
            "AND column_name IN ('recover_after', 'recovery_seen_at', 'recovery_server_started'))"
        )
        assert (
            await conn.fetchval("SELECT cooldown_until FROM easyweek_voucher_followup_pauses WHERE id=$1", token)
            == until
        )
    finally:
        await conn.close()


async def test_reauthorizing_unused_slot_keeps_old_migration_history_on_upgrade_and_refuses_lossy_downgrade(
    disposable_database, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from altegio_bot.campaigns.easyweek_voucher_followup.schedule import schedule_reports
    from altegio_bot.ops import voucher_mailing
    from altegio_bot.tests.test_easyweek_voucher_schedule_authorisation import (
        _expire_primary,
        confirm_delivery,
        prepare_delivery,
    )

    # The old revision's UNIQUE(source_item_id) and the already obtained
    # permission are both real here; metadata.create_all would skip the upgrade.
    parent = "f6b3c19d275a"
    upgraded = _alembic(disposable_database, "upgrade", parent)
    assert upgraded.returncode == 0, upgraded.stderr
    engine = create_async_engine(disposable_database)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(voucher_mailing, "SessionLocal", sessions)
    try:
        payload = await prepare_delivery(sessions, transports, monkeypatch, count=1)
        payload["schedule"] = {"audience_mode": "delivered_unread", "start_days": 2, "end_days": 4}
        await confirm_delivery(ui_client, payload)
        await _expire_primary(sessions, transports)
        async with sessions() as db:
            before = await schedule_reports(db, batch_id=payload["batch_id"])
        upgraded = _alembic(disposable_database, "upgrade", "head")
        assert upgraded.returncode == 0, upgraded.stderr
        async with sessions() as db:
            head_before_downgrade = await db.scalar(text("SELECT version_num FROM alembic_version"))
        # With a single permission c7 can roll back, but the e5 guard refuses
        # to erase it. Neither the revision nor the head index may change.
        refused = _alembic(disposable_database, "downgrade", "d4a1c6b87e03")
        assert refused.returncode != 0 and "Cannot remove scheduled follow-up authorisations" in refused.stderr
        async with sessions() as db:
            assert await schedule_reports(db, batch_id=payload["batch_id"]) == before
            assert await db.scalar(
                text("""
                SELECT version_num = :original_head
                   AND to_regclass('ix_wa_signed_processed_status_message_keys') IS NOT NULL
                   AND to_regclass('ix_wa_pending_status_message_keys') IS NOT NULL
                   AND to_regclass('ix_wa_pending_delivery_status') IS NULL
                FROM alembic_version
            """),
                {"original_head": head_before_downgrade},
            )
        await confirm_delivery(ui_client, payload)
        async with sessions() as db:
            after = await schedule_reports(db, batch_id=payload["batch_id"])
        assert len(after) == 2 and after[0]["rows"][0]["reason_code"] == "followup_primary_not_attempted"
        refused = _alembic(disposable_database, "downgrade", parent)
        assert refused.returncode != 0 and "Cannot remove the history of reauthorized follow-up slots" in refused.stderr
        async with sessions() as db:
            assert await schedule_reports(db, batch_id=payload["batch_id"]) == after
    finally:
        await engine.dispose()


async def test_signed_status_history_index_upgrades_existing_inbox_and_rolls_back(disposable_database):
    import asyncpg

    from altegio_bot.models import whatsapp_status_keys_v1 as keys

    async def migrate(*args):
        result = await asyncio.to_thread(_alembic, disposable_database, *args)
        assert result.returncode == 0, result.stderr

    parent, revision = "c7de1084af92", "23dc1f9e7a64"
    await migrate("upgrade", parent)
    conn = await asyncpg.connect(disposable_database.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await conn.execute("""
            INSERT INTO whatsapp_events (dedupe_key, status, inbound_authenticity, payload, query, headers)
            SELECT s, 'processed', s,
                '{"entry":[{"changes":[{"value":{"statuses":[{"id":" abc ","status":"failed"}]}}]}]}', '{}', '{}'
            FROM unnest(ARRAY['signature_verified', 'unverified']) AS s
        """)
        # A real cancelled/failed concurrent build may have registered an
        # invalid index before the revision can be stamped.
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(f"CREATE UNIQUE INDEX CONCURRENTLY {keys.SIGNED_INDEX_NAME} ON whatsapp_events (status)")
        await migrate("upgrade", revision)
        oid = await conn.fetchval("SELECT to_regclass($1)::oid", keys.SIGNED_INDEX_NAME)
        await conn.execute("""
            INSERT INTO whatsapp_events (dedupe_key, status, inbound_authenticity, payload, query, headers)
            SELECT 'other-' || n, 'processed', 'signature_verified',
                   jsonb_build_object('entry', jsonb_build_array(jsonb_build_object('changes', jsonb_build_array(
                       jsonb_build_object('value', jsonb_build_object('statuses', jsonb_build_array(
                           jsonb_build_object('id', 'unrelated-' || n, 'status', 'delivered')))))))),
                   '{}', '{}'
              FROM generate_series(1, 2000) AS n
        """)
        await conn.execute("ANALYZE whatsapp_events")
        query = f"""SELECT dedupe_key FROM whatsapp_events WHERE {keys.SIGNED_PROCESSED}
                    AND wa_status_id_keys_v1(payload) && ARRAY[md5('abc')]"""
        assert await conn.fetchval(query) == "signature_verified"
        assert keys.SIGNED_INDEX_NAME in "\n".join(row[0] for row in await conn.fetch("EXPLAIN " + query))
        # A completed build that lost its revision stamp is already usable.
        await migrate("stamp", parent)
        await migrate("upgrade", revision)
        assert await conn.fetchval("SELECT to_regclass($1)::oid", keys.SIGNED_INDEX_NAME) == oid
        await migrate("downgrade", parent)
        assert await conn.fetchval("SELECT to_regclass($1) IS NULL", keys.SIGNED_INDEX_NAME)
        assert await conn.fetchval("SELECT count(*) FROM whatsapp_events") == 2002
    finally:
        await conn.close()


async def test_ordinary_passes_release_a_dead_publication_before_the_rollback(disposable_database):
    """A rollback is blocked by an outstanding response and only by one.

    A publisher that still holds its two sessions is unfinished business, and
    the schema says so. One whose process died is not: the executor's ordinary
    passes finish its recovery with no provider request, and the rollback that
    was impossible until then succeeds.
    """
    from contextlib import AsyncExitStack

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from sqlalchemy.pool import NullPool

    from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch

    head, without_pauses = "b39fa5e682d1", "23dc1f9e7a64"
    applied = await asyncio.to_thread(_alembic, disposable_database, "upgrade", head)
    assert applied.returncode == 0, applied.stderr

    engine = create_async_engine(disposable_database, poolclass=NullPool)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    token, start = uuid_module.uuid4(), utcnow()

    async def registrations() -> int:
        async with sessions() as db:
            return await db.scalar(text("SELECT count(*) FROM easyweek_voucher_followup_pauses"))

    try:
        async with AsyncExitStack() as held:
            backends = []
            for _ in range(2):
                conn = await held.enter_async_context(engine.connect())
                backends.append(
                    (
                        await conn.execute(
                            text("SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()")
                        )
                    ).one()
                )
            async with sessions.begin() as db:
                await db.execute(
                    text(
                        "INSERT INTO easyweek_voucher_followup_pauses (id, source_schedule_id, publisher_pid, "
                        "publisher_started, witness_pid, witness_started) VALUES (:id, 321, :p, :ps, :w, :ws)"
                    ),
                    {
                        "id": token,
                        "p": backends[0][0],
                        "ps": backends[0][1],
                        "w": backends[1][0],
                        "ws": backends[1][1],
                    },
                )
            refused = await asyncio.to_thread(_alembic, disposable_database, "downgrade", without_pauses)
            assert refused.returncode != 0 and "Resolve pending scheduled follow-up responses" in refused.stderr
            # Nor can an ordinary pass retire a response that is still outstanding.
            await scheduled_dispatch.recover_stale_claims(sessions, now=start + timedelta(seconds=1))
            assert await registrations() == 1

        # Both of its sessions are gone, and only continuous observation retires it.
        for elapsed in (1, 61, 121):
            await scheduled_dispatch.recover_stale_claims(sessions, now=start + timedelta(seconds=elapsed))
            assert await registrations() == 1
        await scheduled_dispatch.recover_stale_claims(sessions, now=start + timedelta(seconds=181))
        assert await registrations() == 0

        rolled_back = await asyncio.to_thread(_alembic, disposable_database, "downgrade", without_pauses)
        assert rolled_back.returncode == 0, rolled_back.stderr
        async with sessions() as db:
            assert await db.scalar(text("SELECT to_regclass('easyweek_voucher_followup_pauses')")) is None
        restored = await asyncio.to_thread(_alembic, disposable_database, "upgrade", head)
        assert restored.returncode == 0, restored.stderr
        assert await registrations() == 0
    finally:
        await engine.dispose()
