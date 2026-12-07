"""One page, one confirmation, one chain — and every refusal it has to make (§48).

What this file proves is the product requirement of §48, not a layer of it: an
operator who has only a browser reads a checked audience, answers the follow-up
question, presses ONE button, and the server freezes the list, creates the
vouchers, pays for them and sends the messages — with nothing depending on the
tab staying open, and with every existing per-stage protection still in force.

How it is driven
----------------
Through the real app, over HTTP, with a genuine signed session cookie and this
session's CSRF token, against the real page and the real JSON API. The executor
is the real one: every stage below runs because ``run_once`` picked up a durable
operation that the chain derived, which is the only way a derived stage ever
executes.

The only things faked are EasyWeek, Meta, Chatwoot and the narrow issuer seam,
installed where production builds a transport — so the launch endpoint and the
executor both get the fake, and neither can quietly reach a real API.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from altegio_bot.campaigns.easyweek_voucher_followup import followup_template_contract as followup_message
from altegio_bot.campaigns.easyweek_voucher_production import chatwoot_notes
from altegio_bot.campaigns.easyweek_voucher_production import dispatch as dispatch_module
from altegio_bot.campaigns.easyweek_voucher_production import ledger as ledger_module
from altegio_bot.campaigns.easyweek_voucher_production import operations as operations_module
from altegio_bot.campaigns.easyweek_voucher_production import runner as runner_module
from altegio_bot.campaigns.easyweek_voucher_production import workflow as workflow_module
from altegio_bot.campaigns.easyweek_voucher_production.identity import (
    APPROVAL_ALREADY_CONSUMED,
    APPROVAL_COUNT_UNCONFIRMED,
    COMPOSITION_DRIFTED,
    PLAN_EXPIRED,
    PREVIEW_ALREADY_FROZEN,
    RUNTIME_IDENTITY_UNUSABLE,
    STOP_TERMINAL,
)
from altegio_bot.easyweek_voucher_mutation import VoucherMutationResponse
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    VOUCHER_NOTE_FAILED,
    VOUCHER_NOTE_KIND_FOLLOWUP,
    VOUCHER_NOTE_KIND_PRIMARY,
    VOUCHER_NOTE_PENDING,
    VOUCHER_NOTE_POSTED,
    VOUCHER_NOTE_UNKNOWN,
    VOUCHER_PRODUCTION_ITEM_PROVIDER_ACCEPTED,
    VOUCHER_WORKFLOW_COMPLETED,
    VOUCHER_WORKFLOW_EXPIRED,
    VOUCHER_WORKFLOW_HALTED,
    VOUCHER_WORKFLOW_RUNNING,
    CampaignRecipient,
    ChatwootOutboundMirror,
    EasyWeekVoucherChatwootNote,
    EasyWeekVoucherFollowupSchedule,
    EasyWeekVoucherMailingWorkflow,
    EasyWeekVoucherProductionApproval,
    EasyWeekVoucherProductionBatch,
    EasyWeekVoucherProductionBatchItem,
    EasyWeekVoucherProductionOperation,
    MessageTemplate,
    WhatsAppSender,
)
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_10eur_fixtures import (
    CONTRACT,
    FakeReader,
    marker_orders,
    seed_template_and_sender,
)
from altegio_bot.tests.easyweek_voucher_followup_fixtures import approved_meta_templates
from altegio_bot.tests.easyweek_voucher_mailing_ui_fixtures import StubTransports
from altegio_bot.tests.easyweek_voucher_production_fixtures import (
    COMPANY_ID,
    ORDER_UUIDS,
    FakeMutator,
    FakeSender,
    accepted_outcome,
    seed_production_preview,
    unknown_outcome,
)
from altegio_bot.utils import utcnow
from altegio_bot.workers import easyweek_voucher_production_worker as worker_module

LAUNCH_URL = "/ops/voucher-mailings/api/chain/launch"
CHAIN_STOP_URL = "/ops/voucher-mailings/api/chain/stop"
COMPOSITION_URL = "/ops/voucher-mailings/api/composition"
STATUS_URL = "/ops/voucher-mailings/api/status"
PLAN_URL = "/ops/voucher-mailings/api/plan"
CONFIRM_URL = "/ops/voucher-mailings/api/confirm"
UNIFIED_URL = "/ops/voucher-mailings/unified"


# ===========================================================================
# Helpers that drive exactly what the page drives
# ===========================================================================


def _ok(index: int) -> VoucherMutationResponse:
    return VoucherMutationResponse(http_status=200, envelope={"uuid": ORDER_UUIDS[index]})


async def _seed(session_maker, *, count: int) -> tuple[int, FakeReader]:
    run_id, _ = await seed_production_preview(session_maker, count=count)
    await seed_template_and_sender(session_maker)
    return run_id, FakeReader(count=count)


async def _enable_followup(session_maker, monkeypatch) -> None:
    """The follow-up's own three flags plus its approved local row.

    Exactly what §46 requires of a deployment that may schedule one. Without it
    the chain must refuse a chosen follow-up rather than drop it, which is its
    own test below.
    """
    async with session_maker.begin() as session:
        session.add(
            MessageTemplate(
                provider=PROVIDER_EASYWEEK,
                company_id=COMPANY_ID,
                code=followup_message.FOLLOWUP_TEMPLATE_CODE,
                language=followup_message.FOLLOWUP_TEMPLATE_LANGUAGE,
                body=followup_message.FOLLOWUP_TEMPLATE_BODY,
                meta_template_name=followup_message.FOLLOWUP_META_TEMPLATE_NAME,
                is_active=True,
            )
        )
    for flag in ("scheduler", "executor", "send"):
        monkeypatch.setattr(settings, f"easyweek_voucher_followup_{flag}_enabled", True)


async def _check(client, run_id: int) -> dict[str, Any]:
    """The composition check the page runs by itself once a preview exists."""
    response = await client.post(COMPOSITION_URL, json={"preview_run_id": run_id})
    assert response.status_code == 200, response.text
    return response.json()


async def _launch(
    client,
    view: dict[str, Any],
    *,
    run_id: int,
    followup: dict[str, Any] | None,
    **overrides: Any,
) -> tuple[int, dict[str, Any]]:
    """Press the one button, echoing the server's own numbers back as the page does."""
    payload: dict[str, Any] = {
        "preview_run_id": run_id,
        "confirmation_id": str(uuid4()),
        "confirmed_count": view["recipient_count"],
        "confirmed_nominal_minor": view["total_exposure_minor"],
        "composition_digest": view["composition_digest"],
        "followup": followup if followup is not None else {"mode": "off"},
    }
    payload.update(overrides)
    response = await client.post(LAUNCH_URL, json=payload)
    return response.status_code, response.json()


async def _drain(session_maker, transports: StubTransports, reader: FakeReader, *, count: int) -> list[Any]:
    """Let the real executor carry the chain as far as the stubs allow.

    Each pass installs the transport the NEXT stage needs, which is how the
    deployment behaves: the executor opens its own transports per stage, and a
    stage that opens one this walk did not expect fails loudly.
    """
    finished: list[Any] = []
    # freeze
    transports.use(reader=reader)
    finished.append(await worker_module.run_once(session_maker, owner="test-executor"))
    batch_id = (await ledger_module.load_for_preview(session_maker, campaign_run_id=_run_of(finished))).batch_id
    assert batch_id is not None, finished[0].reason_codes
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    # create
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    finished.append(await worker_module.run_once(session_maker, owner="test-executor"))
    # pay
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(
        reader=reader,
        mutator=FakeMutator(pay_sequence=[_ok(i) for i in range(count)], reader=reader, settles=settles),
    )
    finished.append(await worker_module.run_once(session_maker, owner="test-executor"))
    # deliver
    transports.use(reader=reader, sender=FakeSender(outcomes=[accepted_outcome(i) for i in range(count)]))
    finished.append(await worker_module.run_once(session_maker, owner="test-executor"))
    return finished


def _run_of(finished: list[Any]) -> int:
    return int(finished[0].campaign_run_id)


async def _chain(session_maker, run_id: int) -> workflow_module.StoredWorkflow | None:
    return await workflow_module.latest_for_preview(session_maker, preview_run_id=run_id)


async def _notes(session_maker) -> list[EasyWeekVoucherChatwootNote]:
    async with session_maker() as session:
        return list(
            (await session.execute(select(EasyWeekVoucherChatwootNote).order_by(EasyWeekVoucherChatwootNote.id.asc())))
            .scalars()
            .all()
        )


class FakeChatwoot:
    """Record requests and reject any attempt to post a public message."""

    def __init__(self, *, answer: Any = "ok") -> None:
        self.answer = answer
        self.posted: list[dict[str, Any]] = []
        self.scanned: list[tuple[int, str]] = []
        self.scan_answer: int | None = None
        self.scope_id = "synthetic-installation/1/g1"

    async def send_message(
        self, conversation_id, text_body, *, message_type, private, content_attributes, log_response_body
    ):
        assert message_type == "outgoing" and private is True and log_response_body is False
        self.posted.append(
            {
                "conversation_id": conversation_id,
                "body": text_body,
                "provider_message_id": content_attributes["whatsapp_provider_message_id"],
            }
        )
        if self.answer == "ok":
            return 5000 + len(self.posted)
        if isinstance(self.answer, BaseException):
            raise self.answer
        return None

    async def get_or_create_contact(self, phone, name=None):
        return 11

    async def get_or_create_conversation(self, contact_id):
        return 901

    async def find_outbound_mirror_note(self, conversation_id, provider_message_id):
        self.scanned.append((conversation_id, provider_message_id))
        return self.scan_answer

    async def aclose(self) -> None:
        return None


@pytest.fixture
def chatwoot_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    """A configured installation with NO branch inbox map.

    The documented unconfigured-map fallback is the deployed state (§48.4), so
    the normal path has to work through it rather than needing a new one.
    """
    monkeypatch.setattr(settings, "chatwoot_enabled", True, raising=False)
    monkeypatch.setattr(settings, "chatwoot_base_url", "http://rails:3000", raising=False)
    monkeypatch.setattr(settings, "chatwoot_api_token", "synthetic-chatwoot-token", raising=False)
    monkeypatch.setattr(settings, "chatwoot_account_id", 1, raising=False)
    monkeypatch.setattr(settings, "chatwoot_inbox_id", 5, raising=False)
    monkeypatch.setattr(settings, "chatwoot_installation_generation", "synthetic-generation", raising=False)
    monkeypatch.setattr(settings, "chatwoot_inbox_company_map", "{}", raising=False)


# ===========================================================================
# Item 1 / item 2 — the one-page normal path and its single confirmation
# ===========================================================================


async def test_one_confirmation_runs_the_whole_chain_without_a_browser(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    chatwoot_configured,
    ui_client,
    transports,
    monkeypatch,
):
    """§48.2/§48.5 item 1 and item 2: one press, four stages, one batch, one schedule.

    Every stage below runs because the chain DERIVED its approval and the real
    executor claimed it. No stage is confirmed from the browser, and no stage is
    started inside the HTTP request that authorised the chain.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    await _enable_followup(session_maker, monkeypatch)
    reader.meta_templates.extend(approved_meta_templates())
    chatwoot = FakeChatwoot()
    monkeypatch.setattr(chatwoot_notes, "_default_factory", lambda inbox_id: chatwoot)

    page = await ui_client.get(f"{UNIFIED_URL}?preview_run_id={run_id}")
    assert page.status_code == 200
    # The one button, the follow-up question and the terms are all on this page.
    assert 'id="btn-chain-launch"' in page.text
    assert 'id="chain-followup"' in page.text
    assert "Без follow-up" in page.text
    assert "XXXX-XXXX-XXXX" in page.text
    # And no per-stage buttons at all: §48.2 replaces them for this scenario.
    assert 'id="btn-stage-create"' not in page.text
    assert 'id="btn-stage-pay"' not in page.text

    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert view["composition_proven"] is True
    assert view["recipient_count"] == count
    assert view["total_exposure_minor"] == count * CONTRACT.face_value_minor
    # The two sums are reported apart, and the gift costs nothing to issue.
    assert view["total_issue_price_minor"] == 0

    confirmation_id = str(uuid4())
    status, body = await _launch(
        ui_client,
        view,
        run_id=run_id,
        followup={"mode": "delivered_unread", "start_days": 7, "end_days": 10},
        confirmation_id=confirmation_id,
    )
    assert status == 200, body
    assert body["created"] is True
    chain = body["workflow"]
    assert chain["status"] == VOUCHER_WORKFLOW_RUNNING
    assert chain["recipient_count"] == count
    assert chain["issue_price_total_minor"] == 0
    assert chain["followup"] == {"mode": "delivered_unread", "start_days": 7, "end_days": 10}

    # Nothing external has happened yet: the authority is a row, and the batch
    # does not exist until the executor runs the derived FREEZE.
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False

    finished = await _drain(session_maker, transports, reader, count=count)
    assert [entry.stage for entry in finished] == ["freeze", "create", "pay", "deliver"]
    assert [entry.status for entry in finished] == ["completed"] * 4

    stored = await _chain(session_maker, run_id)
    assert stored is not None
    # One more pass is what notices DELIVER proved out and closes the chain.
    await worker_module.run_once(session_maker, owner="test-executor")
    stored = await _chain(session_maker, run_id)
    assert stored is not None and stored.status == VOUCHER_WORKFLOW_COMPLETED

    # Exactly one batch, and every slot accepted by Meta.
    async with session_maker() as session:
        batches = list((await session.execute(select(EasyWeekVoucherProductionBatch))).scalars().all())
        assert len(batches) == 1
        schedules = list((await session.execute(select(EasyWeekVoucherFollowupSchedule))).scalars().all())
        # Created atomically with the authorised DELIVER, with no second
        # operator decision anywhere.
        assert len(schedules) == 1
        assert (schedules[0].audience_mode, schedules[0].start_days, schedules[0].end_days) == (
            "delivered_unread",
            7,
            10,
        )
    snapshot = await ledger_module.load(session_maker, batch_id=int(stored.batch_id or 0))
    assert [item.status for item in snapshot.items] == [VOUCHER_PRODUCTION_ITEM_PROVIDER_ACCEPTED] * count

    # Every derived approval names its parent, and no approval in this mailing
    # was ever offered to a browser.
    async with session_maker() as session:
        approvals = list(
            (
                await session.execute(
                    select(EasyWeekVoucherProductionApproval).order_by(EasyWeekVoucherProductionApproval.id.asc())
                )
            )
            .scalars()
            .all()
        )
    assert [row.stage for row in approvals] == ["freeze", "create", "pay", "deliver"]
    derived = await workflow_module.derived_approvals(session_maker, workflow_id=stored.id)
    assert [entry[0] for entry in derived] == ["freeze", "create", "pay", "deliver"]
    assert [entry[1] for entry in derived] == [int(row.id) for row in approvals]

    # §48.4: one copy owed per accepted message, and the same executor posts
    # them — the closing pass above already did one, because a pass that finds
    # no stage to run spends it on the copies instead.
    assert len(await _notes(session_maker)) == count
    while await chatwoot_notes.process_once(session_maker, owner="test-executor") is not None:
        pass
    notes = await _notes(session_maker)
    assert [note.status for note in notes] == [VOUCHER_NOTE_POSTED] * count
    assert [note.message_kind for note in notes] == [VOUCHER_NOTE_KIND_PRIMARY] * count

    # Every note names a Meta message id and carries a placeholder, never a code.
    assert all(note.provider_message_id for note in notes)
    assert len({note.provider_message_id for note in notes}) == count
    for posted in chatwoot.posted:
        assert posted["provider_message_id"]
        assert chatwoot_notes.VOUCHER_CODE_PLACEHOLDER in posted["body"]
        assert "Клиенту она не отправлена" in posted["body"]

    # And the page reports the copies separately from delivery.
    status_body = (await ui_client.get(f"{STATUS_URL}?preview_run_id={run_id}")).json()
    assert status_body["chatwoot_copy_posted"] == count
    assert status_body["chatwoot_copy_unknown"] == 0
    assert status_body["workflow"]["status"] == VOUCHER_WORKFLOW_COMPLETED
    status, replay = await _launch(
        ui_client,
        view,
        run_id=run_id,
        followup={"mode": "delivered_unread", "start_days": 7, "end_days": 10},
        confirmation_id=confirmation_id,
    )
    assert status == 200 and replay["created"] is False
    assert replay["workflow"]["workflow_id"] == chain["workflow_id"]
    assert replay["workflow"]["status"] == VOUCHER_WORKFLOW_COMPLETED


async def test_no_followup_is_an_answer_and_creates_no_schedule(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    """§48.3: "off" is a choice, is stored as one, and is still visible after launch."""
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    await _enable_followup(session_maker, monkeypatch)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    status, body = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"})
    assert status == 200, body
    assert body["workflow"]["followup"] == {"mode": "off", "start_days": None, "end_days": None}

    await _drain(session_maker, transports, reader, count=count)
    async with session_maker() as session:
        assert list((await session.execute(select(EasyWeekVoucherFollowupSchedule))).scalars().all()) == []
    chain = await _chain(session_maker, run_id)
    assert chain is not None and chain.followup_choice == "off"


async def test_the_page_keeps_blockers_visible_and_tucks_the_standing_help_away(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, monkeypatch
):
    """§48.3: compact help, and a blocking reason that is never compacted away.

    The standing explanation — which checks are live, who answers for the
    voucher's term, what this application does not claim to prove — is one
    click away rather than always open. A refusal is the opposite: it stays in
    a coloured block with its own reason code, because it is the one thing on
    the page that changes and that an operator has to act on.
    """
    run_id, _reader = await _seed(session_maker, count=1)

    page = await ui_client.get(f"{UNIFIED_URL}?preview_run_id={run_id}")
    assert page.status_code == 200
    assert "id='readiness-ok'" in page.text or 'id="readiness-ok"' in page.text
    assert "Подробнее о проверках" in page.text
    # Nothing was dropped, only folded away.
    assert "не подтверждает дату активации" in page.text
    assert "Срок действия и погашение контролируются EasyWeek" in page.text
    # The issuer is still said out loud (§43.9), and so are both sums.
    assert "Юлии Мюллер" in page.text
    assert "10.00 €" in page.text and "0.00 €" in page.text

    # With the fence shut the blocker is visible, with its code, and the launch
    # control is not offered at all.
    monkeypatch.setattr(settings, "easyweek_voucher_production_mailing_enabled", False, raising=False)
    shut = await ui_client.get(f"{UNIFIED_URL}?preview_run_id={run_id}")
    assert shut.status_code == 200
    assert 'id="readiness-blockers"' in shut.text
    assert "voucher_production_disabled" in shut.text


async def test_a_launch_body_without_a_followup_answer_is_refused(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§48.3: "the page forgot" and "the operator said no" must never be the same request."""
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    response = await ui_client.post(
        LAUNCH_URL,
        json={
            "preview_run_id": run_id,
            "confirmation_id": str(uuid4()),
            "confirmed_count": view["recipient_count"],
            "confirmed_nominal_minor": view["total_exposure_minor"],
            "composition_digest": view["composition_digest"],
        },
    )
    assert response.status_code == 422
    assert await _chain(session_maker, run_id) is None


async def test_a_chosen_followup_that_is_disabled_refuses_the_launch(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    """§48.5 item 3: a selected disabled follow-up is never discarded silently.

    The launch refuses, with the configuration reason, and nothing is frozen —
    rather than sending the primary mailing with a choice quietly removed.
    """
    run_id, reader = await _seed(session_maker, count=1)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", False)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    status, body = await _launch(
        ui_client, view, run_id=run_id, followup={"mode": "delivered_unread", "start_days": 7, "end_days": 10}
    )
    assert status == 409
    assert body["reasons"] == [workflow_module.CHAIN_FOLLOWUP_UNAVAILABLE]
    assert await _chain(session_maker, run_id) is None
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False

    # The page says so too, instead of showing a selection that quietly stopped applying.
    page = await ui_client.get(f"{UNIFIED_URL}?preview_run_id={run_id}")
    assert "id='followup-unavailable'" in page.text


async def test_a_second_press_of_the_button_does_not_create_a_second_chain(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    """§48.5 item 2: a retry must identify both the original decision and session."""
    from types import SimpleNamespace

    from altegio_bot.ops import auth
    from altegio_bot.tests.easyweek_voucher_mailing_ui_fixtures import csrf_for, session_cookie

    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    confirmation_id = str(uuid4())
    first = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}, confirmation_id=confirmation_id)
    assert first[0] == 200 and first[1]["created"] is True
    second = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}, confirmation_id=confirmation_id)
    assert second[0] == 200, second[1]
    assert second[1]["created"] is False
    assert second[1]["workflow"]["workflow_id"] == first[1]["workflow"]["workflow_id"]
    assert second[1]["reasons"] == []

    for overrides in (
        {"confirmation_id": str(uuid4())},
        {"confirmation_id": confirmation_id, "confirmed_count": 100},
        {"confirmation_id": confirmation_id, "composition_digest": "0" * 64},
    ):
        status, conflict = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}, **overrides)
        assert status == 409
        assert conflict["workflow"] is None
        assert conflict["reasons"] == [workflow_module.CHAIN_CONFIRMATION_CONFLICT]

    status, conflict = await _launch(
        ui_client,
        view,
        run_id=run_id,
        followup={"mode": "delivered_unread", "start_days": 7, "end_days": 10},
        confirmation_id=confirmation_id,
    )
    assert status == 409
    assert conflict["reasons"] == [workflow_module.CHAIN_CONFIRMATION_CONFLICT]

    original_cookie = ui_client.cookies.get(auth.SESSION_COOKIE)
    assert original_cookie
    timestamp = int(original_cookie.split(":")[1])
    monkeypatch.setattr(auth, "time", SimpleNamespace(time=lambda: timestamp + 1))
    new_cookie = session_cookie()
    assert new_cookie != original_cookie
    ui_client.cookies.set(auth.SESSION_COOKIE, new_cookie)
    ui_client.headers.update({"X-Ops-CSRF": csrf_for(new_cookie)})
    status, conflict = await _launch(
        ui_client, view, run_id=run_id, followup={"mode": "off"}, confirmation_id=confirmation_id
    )
    assert status == 409
    assert conflict["workflow"] is None
    assert conflict["reasons"] == [workflow_module.CHAIN_CONFIRMATION_CONFLICT]
    async with session_maker() as session:
        rows = list((await session.execute(select(EasyWeekVoucherMailingWorkflow))).scalars().all())
    assert len(rows) == 1


async def test_selected_followup_with_a_paused_meta_template_refuses_launch(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    run_id, reader = await _seed(session_maker, count=1)
    await _enable_followup(session_maker, monkeypatch)
    reader.meta_templates.extend([{**approved_meta_templates()[0], "status": "PAUSED"}])
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert view["composition_proven"]
    status, body = await _launch(
        ui_client, view, run_id=run_id, followup={"mode": "delivered_unread", "start_days": 7, "end_days": 10}
    )
    assert status == 409 and body["reasons"] == [workflow_module.CHAIN_FOLLOWUP_TEMPLATE_UNPROVEN]
    assert await _chain(session_maker, run_id) is None


async def test_a_composition_that_changed_after_the_check_cannot_launch(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§48.2/§48.5 item 3: changing the audience invalidates the offered confirmation."""
    run_id, reader = await _seed(session_maker, count=2)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    status, body = await _launch(
        ui_client,
        view,
        run_id=run_id,
        followup={"mode": "off"},
        composition_digest="f" * 64,
    )
    assert status == 409
    assert body["reasons"] == [COMPOSITION_DRIFTED]
    assert await _chain(session_maker, run_id) is None


async def test_equal_size_recipient_swap_after_launch_is_refused_before_freeze(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    run_id, (old, new) = await seed_production_preview(session_maker, count=2)
    await seed_template_and_sender(session_maker)
    async with session_maker.begin() as session:
        (await session.get(CampaignRecipient, new)).status = "skipped"
    transports.use(reader=FakeReader(count=2))
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    async with session_maker.begin() as session:
        (await session.get(CampaignRecipient, old)).status = "skipped"
        (await session.get(CampaignRecipient, new)).status = "candidate"

    replacement = await _check(ui_client, run_id)
    assert replacement["composition_proven"] and replacement["recipient_count"] == view["recipient_count"] == 1
    assert replacement["composition_digest"] != view["composition_digest"]
    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [(step.action, step.reasons) for step in steps] == [("halted", (COMPOSITION_DRIFTED,))]
    assert not (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists


async def test_route_change_on_the_same_sender_row_blocks_derived_stage(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    async with session_maker.begin() as session:
        sender = await session.scalar(select(WhatsAppSender).where(WhatsAppSender.company_id == COMPANY_ID))
        sender.phone_number_id = "5550123"

    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [(step.action, step.reasons) for step in steps] == [("halted", (RUNTIME_IDENTITY_UNUSABLE,))]
    assert not (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists


async def test_deliver_rechecks_the_route_used_by_the_actual_send(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200

    build_stage_plan = runner_module.build_stage_plan
    deliver_reads = 0

    async def build_plan_after_sender_change(*args, **kwargs):
        nonlocal deliver_reads
        if kwargs["stage"] == "deliver":
            deliver_reads += 1
            if deliver_reads == 2:
                # The executor checked the parent's route, and now its own
                # live proof is about to read the edited sender row.
                async with session_maker.begin() as session:
                    sender = await session.scalar(select(WhatsAppSender).where(WhatsAppSender.company_id == COMPANY_ID))
                    sender.phone_number_id = "5550123"
        return await build_stage_plan(*args, **kwargs)

    monkeypatch.setattr(runner_module, "build_stage_plan", build_plan_after_sender_change)
    finished = await _drain(session_maker, transports, reader, count=1)
    assert deliver_reads == 2
    assert finished[-1].status == "refused"
    assert finished[-1].reason_codes == (RUNTIME_IDENTITY_UNUSABLE,)
    snapshot = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
    assert snapshot.items[0].send_attempt_count == 0


async def test_a_wrong_count_or_sum_cannot_launch(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """The echoed numbers are COMPARED, never used: a tampered client gets nothing."""
    run_id, reader = await _seed(session_maker, count=2)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    status, body = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}, confirmed_count=99)
    assert status == 409 and body["reasons"] == [APPROVAL_COUNT_UNCONFIRMED]
    assert await _chain(session_maker, run_id) is None


# ===========================================================================
# Item 3 — expiry, STOP, drift and unproven outcomes stop the chain
# ===========================================================================


async def test_the_thirty_minute_horizon_stops_the_chain_and_is_not_extended(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    """§48.2: the primary horizon is not widened, silently or otherwise."""
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    confirmation_id = str(uuid4())
    status, first = await _launch(
        ui_client, view, run_id=run_id, followup={"mode": "off"}, confirmation_id=confirmation_id
    )
    assert status == 200

    chain = await _chain(session_maker, run_id)
    assert chain is not None
    # The horizon is exactly the unchanged one, measured from the decision.
    assert chain.expires_at - chain.authorized_at == workflow_module.PLAN_MAX_AGE
    async with session_maker.begin() as session:
        await session.execute(
            text("UPDATE easyweek_voucher_mailing_workflows SET authorized_at = :a, expires_at = :e WHERE id = :i"),
            {
                "a": chain.authorized_at - timedelta(hours=2),
                "e": chain.expires_at - timedelta(hours=2),
                "i": chain.id,
            },
        )

    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [step.action for step in steps] == ["expired"]
    stopped = await _chain(session_maker, run_id)
    assert stopped is not None
    assert stopped.status == VOUCHER_WORKFLOW_EXPIRED
    assert stopped.halted_reason == PLAN_EXPIRED
    assert stopped.blocked_stage == "freeze"
    # Nothing was derived, so nothing was frozen.
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    # And a later pass does not resurrect it.
    assert await workflow_module.advance(session_maker, transports=transports) == []
    with monkeypatch.context() as fenced:
        fenced.setattr(settings, "easyweek_voucher_production_mailing_enabled", False)
        status, replay = await _launch(
            ui_client, view, run_id=run_id, followup={"mode": "off"}, confirmation_id=confirmation_id
        )
    assert status == 200
    assert replay["created"] is False
    assert replay["workflow"]["workflow_id"] == first["workflow"]["workflow_id"]
    assert replay["workflow"]["status"] == VOUCHER_WORKFLOW_EXPIRED
    assert replay["workflow"]["expires_at"] == stopped.expires_at.isoformat()

    status, fresh = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"})
    assert status == 200 and fresh["created"] is True
    assert fresh["workflow"]["workflow_id"] != first["workflow"]["workflow_id"]


async def test_a_queued_stage_cannot_outlive_the_parent_authority(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    chain = await _chain(session_maker, run_id)
    assert chain is not None
    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [step.action for step in steps] == ["derived"]
    operation = await operations_module.claim_next_operation(session_maker, owner="test-executor")
    assert operation is not None
    finished = await dispatch_module.execute_operation(
        session_maker,
        operation=operation,
        owner="test-executor",
        transports=transports,
        now=chain.expires_at,
    )
    assert finished is not None and finished.status == "expired"
    assert not (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists
    assert [step.action for step in await workflow_module.advance(session_maker)] == ["expired"]


async def test_create_claim_rechecks_expiry_after_locking_the_recipient(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    frozen = await worker_module.run_once(session_maker, owner="test-executor")
    assert frozen is not None and frozen.batch_id is not None
    chain = await _chain(session_maker, run_id)
    assert chain is not None
    reader.orders.update(await marker_orders(session_maker, batch_id=frozen.batch_id))
    mutator = FakeMutator(create_sequence=[_ok(0)])
    transports.use(reader=reader, mutator=mutator)

    match_recipient = ledger_module._current_recipient_matches

    async def match_after_lock(*args, **kwargs):
        result = await match_recipient(*args, **kwargs)
        # The create claim holds the batch/recipient locks, but its request
        # has not started. The operator's original permission now expires.
        monkeypatch.setattr(ledger_module, "utcnow", lambda: chain.expires_at)
        return result

    monkeypatch.setattr(ledger_module, "_current_recipient_matches", match_after_lock)
    finished = await worker_module.run_once(session_maker, owner="test-executor")
    assert finished is not None and finished.stage == "create"
    assert not mutator.calls
    snapshot = await ledger_module.load(session_maker, batch_id=frozen.batch_id)
    assert snapshot.items[0].status == "planned"
    async with session_maker() as session:
        item = await session.scalar(
            select(EasyWeekVoucherProductionBatchItem).where(
                EasyWeekVoucherProductionBatchItem.batch_id == frozen.batch_id
            )
        )
    assert item is not None and item.create_attempted_at is None
    assert PLAN_EXPIRED in finished.reason_codes


async def test_a_terminal_stop_halts_the_chain_before_the_next_stage(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§45.4 and §48.2: an operator stop is terminal and the chain does not resume."""
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200

    transports.use(reader=reader)
    frozen = await worker_module.run_once(session_maker, owner="test-executor")
    assert frozen is not None and frozen.stage == "freeze"
    batch_id = int(frozen.batch_id or 0)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))

    stop = await ui_client.post("/ops/voucher-mailings/api/stop", json={"batch_id": batch_id})
    assert stop.status_code == 200 and stop.json()["stop_terminal"] is True

    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [step.action for step in steps] == ["halted"]
    chain = await _chain(session_maker, run_id)
    assert chain is not None
    assert chain.status == VOUCHER_WORKFLOW_HALTED
    assert chain.halted_reason == STOP_TERMINAL
    assert chain.current_stage == "freeze"
    assert chain.blocked_stage == "create"
    # No CREATE was ever derived, so no mutation transport was opened.
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    assert [item.status for item in snapshot.items] == ["planned"]


async def test_stop_while_freeze_is_running_blocks_the_batch_write(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    confirmation_id = str(uuid4())
    status, launch = await _launch(
        ui_client, view, run_id=run_id, followup={"mode": "off"}, confirmation_id=confirmation_id
    )
    assert status == 200
    workflow_id = launch["workflow"]["workflow_id"]

    freeze_batch = ledger_module.freeze_batch
    before_batch_write = asyncio.Event()
    release_batch_write = asyncio.Event()

    async def paused_freeze(*args, **kwargs):
        before_batch_write.set()
        await release_batch_write.wait()
        return await freeze_batch(*args, **kwargs)

    monkeypatch.setattr(ledger_module, "freeze_batch", paused_freeze)
    worker = asyncio.create_task(worker_module.run_once(session_maker, owner="test-executor"))
    try:
        await asyncio.wait_for(before_batch_write.wait(), timeout=10)
        response = await ui_client.post(CHAIN_STOP_URL, json={"workflow_id": workflow_id})
        assert response.status_code == 200, response.text
        stopped = response.json()["workflow"]
        assert stopped["batch_id"] is None
        assert stopped["status"] == VOUCHER_WORKFLOW_HALTED
        assert stopped["halted_reason"] == STOP_TERMINAL
        assert stopped["blocked_stage"] == "freeze"
    finally:
        release_batch_write.set()
        operation = await worker

    assert operation is not None and operation.reason_codes == (STOP_TERMINAL,)
    assert not (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists
    assert await workflow_module.advance(session_maker, transports=transports) == []
    status, replay = await _launch(
        ui_client, view, run_id=run_id, followup={"mode": "off"}, confirmation_id=confirmation_id
    )
    assert status == 200 and replay["created"] is False
    assert replay["workflow"] == stopped
    status, fresh = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"})
    assert status == 409 and fresh["reasons"] == [STOP_TERMINAL]


async def test_an_unknown_send_outcome_halts_the_chain_without_a_second_attempt(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    """§48.2: partial and unknown are not success, and nothing retries them."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200

    transports.use(reader=reader)
    frozen = await worker_module.run_once(session_maker, owner="test-executor")
    assert frozen is not None
    batch_id = int(frozen.batch_id or 0)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    assert await worker_module.run_once(session_maker, owner="test-executor") is not None
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(
        reader=reader,
        mutator=FakeMutator(pay_sequence=[_ok(i) for i in range(count)], reader=reader, settles=settles),
    )
    assert await worker_module.run_once(session_maker, owner="test-executor") is not None

    sender = FakeSender(outcomes=[unknown_outcome(), accepted_outcome(1)])
    transports.use(reader=reader, sender=sender)
    delivered = await worker_module.run_once(session_maker, owner="test-executor")
    assert delivered is not None
    assert delivered.outcome_code not in {"frozen", "applied"}
    # Exactly one POST: the unknown halted the rest, and nothing repeated it.
    assert sender.calls == 1

    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [step.action for step in steps] == ["halted"]
    chain = await _chain(session_maker, run_id)
    assert chain is not None and chain.status == VOUCHER_WORKFLOW_HALTED
    # And no note is owed for a send whose acceptance was never proven.
    assert await _notes(session_maker) == []


async def test_an_unproven_composition_cannot_launch(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§48.2: empty or unproven composition cannot launch."""
    run_id, _ = await seed_production_preview(session_maker, count=1)
    await seed_template_and_sender(session_maker)
    reader = FakeReader(count=1)
    reader.customers = {}
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert view["composition_proven"] is False
    response = await ui_client.post(
        LAUNCH_URL,
        json={
            "preview_run_id": run_id,
            "confirmed_count": 1,
            "confirmed_nominal_minor": CONTRACT.face_value_minor,
            "confirmation_id": str(uuid4()),
            "composition_digest": "a" * 64,
            "followup": {"mode": "off"},
        },
    )
    assert response.status_code == 409
    assert await _chain(session_maker, run_id) is None


async def test_a_crash_between_deriving_and_queueing_a_stage_is_recovered(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§48.5 item 2: an interruption at a stage boundary loses nothing and duplicates nothing.

    The approval is derived and its operation is not written — the exact state a
    process killed between the two commits leaves behind. The next pass finishes
    that same decision rather than deriving a second one, so the chain neither
    stalls nor acquires two operations for one stage.
    """
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200

    chain = await _chain(session_maker, run_id)
    assert chain is not None
    # Derive the FREEZE approval exactly as the executor does, then stop short
    # of consuming it — the crash.
    offer = await dispatch_module.offer_stage(
        session_maker,
        stage="freeze",
        principal=operations_module.OpsPrincipal(
            account=chain.principal, session_fingerprint=chain.session_fingerprint
        ),
        preview_run_id=run_id,
        expected_recipient_count=count,
        approved_exposure_minor=count * CONTRACT.face_value_minor,
        workflow=(chain.id, "freeze"),
        transports=transports,
    )
    assert offer.ready and offer.approval is not None, offer.reasons
    assert await operations_module.operation_for_approval(session_maker, approval_id=offer.approval.id) is None

    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [step.action for step in steps] == ["derived"]
    # The SAME approval became the operation — not a second one.
    recovered = await operations_module.operation_for_approval(session_maker, approval_id=offer.approval.id)
    assert recovered is not None
    derived = await workflow_module.derived_approvals(session_maker, workflow_id=chain.id)
    assert derived == (("freeze", offer.approval.id),)

    transports.use(reader=reader)
    frozen = await worker_module.run_once(session_maker, owner="test-executor")
    assert frozen is not None and frozen.id == recovered.id and frozen.status == "completed"
    async with session_maker() as session:
        batches = list((await session.execute(select(EasyWeekVoucherProductionBatch))).scalars().all())
    assert len(batches) == 1


async def test_interrupted_freeze_preserves_batch_ownership_and_uses_batch_stop(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    status, launch = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"})
    assert status == 200
    workflow_id = launch["workflow"]["workflow_id"]
    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [step.action for step in steps] == ["derived"]
    claimed = await operations_module.claim_next_operation(session_maker, owner="lost-executor")
    assert claimed is not None and claimed.batch_id is None

    async def lose_process_after_commit(*args, **kwargs):
        raise asyncio.CancelledError

    with monkeypatch.context() as crashing:
        crashing.setattr(operations_module, "finish_operation", lose_process_after_commit)
        with pytest.raises(asyncio.CancelledError):
            await dispatch_module.execute_operation(
                session_maker, operation=claimed, owner="lost-executor", transports=transports
            )

    batch = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
    assert batch.exists and batch.batch_id is not None
    bound = await workflow_module.for_batch(session_maker, batch_id=batch.batch_id)
    assert bound is not None and bound.id == workflow_id
    stored = await operations_module.load_operation(session_maker, operation_id=claimed.id)
    assert stored is not None and stored.batch_id == batch.batch_id

    # STOP reaches the existing batch before the executor even records that it
    # lost the lease, because the association was settled with FREEZE.
    response = await ui_client.post(CHAIN_STOP_URL, json={"workflow_id": workflow_id})
    assert response.status_code == 200, response.text
    persisted_stop = await ledger_module.stop_state(session_maker, batch_id=batch.batch_id)
    assert persisted_stop.active and persisted_stop.terminal
    (interrupted,) = await operations_module.interrupt_abandoned(session_maker, include_all_running=True)
    assert interrupted.id == claimed.id and interrupted.batch_id == batch.batch_id
    (step,) = await workflow_module.advance(session_maker, transports=transports)
    assert step.action == "halted" and step.stage == "freeze"
    after = await workflow_module.for_batch(session_maker, batch_id=batch.batch_id)
    assert after is not None and after.status == VOUCHER_WORKFLOW_HALTED
    assert await operations_module.claim_next_operation(session_maker, owner="new-executor") is None


# ===========================================================================
# Item 6 — the two sources of authority stay apart
# ===========================================================================


async def test_a_derived_approval_cannot_be_spent_from_the_browser(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§48.2: a derived approval belongs to its chain and to nothing else.

    The browser's own confirm endpoint names no workflow, so even with the right
    id, the right principal and the right numbers it cannot turn a derived
    approval into a stage an operator never confirmed.
    """
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    transports.use(reader=reader)
    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [step.action for step in steps] == ["derived"]

    async with session_maker() as session:
        approval = (await session.execute(select(EasyWeekVoucherProductionApproval))).scalars().one()
    # Refused by name, before the approval is touched at all: nobody confirmed
    # this stage on its own, so this endpoint cannot spend it as though they had.
    response = await ui_client.post(
        CONFIRM_URL,
        json={
            "approval_id": int(approval.id),
            "confirmed_count": int(approval.stage_target_count),
            "confirmed_amount_minor": int(approval.stage_amount_minor),
        },
    )
    assert response.status_code == 409
    assert response.json()["reasons"] == [workflow_module.CHAIN_DERIVED_STAGE]
    # And the link is what says so, not a column on the historical table.
    assert "workflow_id" not in EasyWeekVoucherProductionApproval.__table__.c
    assert await workflow_module.derived_stage_of(session_maker, approval_id=int(approval.id)) is not None


async def test_the_manual_stage_api_is_refused_while_a_chain_runs(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§48.2: two authorities never act on one batch."""
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    offer = await ui_client.post(
        PLAN_URL,
        json={
            "stage": "freeze",
            "preview_run_id": run_id,
            "expected_recipient_count": 1,
            "approved_exposure_minor": CONTRACT.face_value_minor,
        },
    )
    assert offer.status_code == 409
    assert offer.json()["reasons"] == [workflow_module.CHAIN_IN_FLIGHT]

    # And once the batch exists, its own page says so instead of leaving an
    # operator to discover it by pressing a button.
    transports.use(reader=reader)
    frozen = await worker_module.run_once(session_maker, owner="test-executor")
    assert frozen is not None and frozen.batch_id is not None
    mailing = await ui_client.get(f"/ops/voucher-mailings/{int(frozen.batch_id)}")
    assert mailing.status_code == 200
    assert "id='chain-owns-batch'" in mailing.text


@pytest.mark.parametrize("manual_confirmation_first", [True, False])
async def test_pending_manual_freeze_and_unified_launch_cannot_both_be_confirmed(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
    manual_confirmation_first,
):
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    plan = await ui_client.post(
        PLAN_URL,
        json={
            "stage": "freeze",
            "preview_run_id": run_id,
            "expected_recipient_count": 1,
            "approved_exposure_minor": CONTRACT.face_value_minor,
        },
    )
    assert plan.status_code == 200, plan.text
    confirm = {
        "approval_id": plan.json()["approval"]["approval_id"],
        "confirmed_count": 1,
        "confirmed_amount_minor": CONTRACT.face_value_minor,
    }
    if manual_confirmation_first:
        assert (await ui_client.post(CONFIRM_URL, json=confirm)).status_code == 200
        status, body = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"})
        assert status == 409 and body["reasons"] == [workflow_module.CHAIN_IN_FLIGHT]
    else:
        assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
        response = await ui_client.post(CONFIRM_URL, json=confirm)
        assert response.status_code == 409 and response.json()["reasons"] == [workflow_module.CHAIN_IN_FLIGHT]


async def test_concurrent_advances_derive_one_freeze(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    chain = await _chain(session_maker, run_id)
    assert chain is not None
    left, right = await asyncio.gather(
        workflow_module.advance(session_maker, transports=transports),
        workflow_module.advance(session_maker, transports=transports),
    )
    assert sorted([left[0].action, right[0].action]) == ["derived", "in_flight"]
    assert len(await workflow_module.derived_approvals(session_maker, workflow_id=chain.id)) == 1


async def test_a_preview_that_is_already_frozen_keeps_its_manual_path(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§48.1: existing batches stay on their existing contracts.

    A preview that already became a batch is not enrolled in the new chain: the
    launch refuses by name, and the per-stage buttons it already has keep
    working exactly as before.
    """
    from altegio_bot.tests.easyweek_voucher_10eur_fixtures import ui_frozen

    run_id, batch_id, reader = await ui_frozen(ui_client, session_maker, transports, count=1)
    view = {
        "recipient_count": 1,
        "total_exposure_minor": CONTRACT.face_value_minor,
        "composition_digest": "b" * 64,
    }
    status, body = await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"})
    assert status == 409
    assert body["reasons"] == [workflow_module.CHAIN_PREVIEW_ALREADY_FROZEN]
    # The manual CREATE offer is still available for that batch.
    transports.use(reader=reader)
    offer = await ui_client.post(PLAN_URL, json={"stage": "create", "preview_run_id": run_id, "batch_id": batch_id})
    assert offer.status_code == 200, offer.text


# ===========================================================================
# Item 5 — the private notes
# ===========================================================================


async def test_a_historical_batch_is_never_retrofitted_with_a_note(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """§48.4: the copies cover the NEW workflow's messages and nothing else."""
    from altegio_bot.tests.easyweek_voucher_10eur_fixtures import ui_frozen

    _run_id, batch_id, _reader = await ui_frozen(ui_client, session_maker, transports, count=1)
    from altegio_bot.utils import utcnow

    async with session_maker.begin() as session:
        assert not await chatwoot_notes.enqueue_primary_locked(
            session,
            batch_id=batch_id,
            slot=1,
            campaign_run_id=_run_id,
            provider_message_id="wamid.synthetic.historical",
            accepted_at=utcnow(),
        )
    assert await _notes(session_maker) == []


async def test_reprocessing_an_acceptance_does_not_duplicate_the_note(
    session_maker, production_configuration, binding_key, executor_enabled, chatwoot_configured, ui_client, transports
):
    """§48.5 item 5: a second pass finds the row instead of posting again."""
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    await _drain(session_maker, transports, reader, count=count)
    notes = await _notes(session_maker)
    assert len(notes) == 1
    identifier = notes[0].provider_message_id
    batch_id = int(notes[0].source_batch_id or 0)

    for _ in range(3):
        async with session_maker.begin() as session:
            assert await chatwoot_notes.enqueue_primary_locked(
                session,
                batch_id=batch_id,
                slot=int(notes[0].source_slot or 0),
                campaign_run_id=run_id,
                provider_message_id=identifier,
                accepted_at=notes[0].accepted_at,
            )
    assert len(await _notes(session_maker)) == 1


async def test_copy_refuses_a_recipient_number_changed_after_meta_acceptance(
    session_maker, production_configuration, binding_key, executor_enabled, chatwoot_configured, ui_client, transports
):
    from altegio_bot.models.models import EasyWeekVoucherProductionBatchItem

    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    await _drain(session_maker, transports, reader, count=1)
    async with session_maker.begin() as session:
        item = (await session.scalars(select(EasyWeekVoucherProductionBatchItem))).one()
        recipient = await session.get(CampaignRecipient, item.campaign_recipient_id)
        recipient.phone_e164 = "+491700001111"

    chatwoot = FakeChatwoot()
    result = await chatwoot_notes.process_once(session_maker, owner="note-executor", client_factory=lambda _: chatwoot)
    assert result == "refused"
    assert not chatwoot.posted
    (note,) = await _notes(session_maker)
    assert (note.status, note.last_reason) == (VOUCHER_NOTE_FAILED, chatwoot_notes.REASON_RECIPIENT_UNRESOLVED)


@pytest.mark.parametrize("worker_lost", [False, True])
async def test_an_ambiguous_chatwoot_answer_is_unknown_and_never_reposted(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    chatwoot_configured,
    ui_client,
    transports,
    monkeypatch,
    worker_lost,
):
    """§48.4: absence has to be PROVEN before a repost, and it cannot be.

    The Chatwoot answer is ambiguous, so the row becomes ``unknown``. The
    reconcile that follows asks the registry and the bounded scan — both
    fail-closed — and leaves the row exactly where it is. Nothing posts a second
    note, and the Meta send is untouched throughout.
    """
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    from altegio_bot.utils import utcnow

    chatwoot = FakeChatwoot(answer=asyncio.CancelledError() if worker_lost else None)
    monkeypatch.setattr(chatwoot_notes, "_default_factory", lambda inbox_id: chatwoot)
    await _drain(session_maker, transports, reader, count=count)

    moment = utcnow()
    if worker_lost:
        with pytest.raises(asyncio.CancelledError):
            await chatwoot_notes.process_once(session_maker, owner="test-executor", now=moment)
        assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=moment) is None
        moment += chatwoot_notes.LEASE + timedelta(seconds=1)
    else:
        assert await chatwoot_notes.process_once(session_maker, owner="test-executor", now=moment) == "unknown"
        assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=moment) is None
        moment = (await _notes(session_maker))[0].next_attempt_at
    assert [note.status for note in await _notes(session_maker)] == [VOUCHER_NOTE_UNKNOWN]
    assert len(chatwoot.posted) == 1

    # The active scope is temporarily unavailable. Recovery must not demote an
    # uncertain POST to failed and issue a second POST when configuration returns.
    monkeypatch.setattr(settings, "chatwoot_enabled", False)
    assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=moment) == "unknown"
    monkeypatch.setattr(settings, "chatwoot_enabled", True)
    assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=moment) is None
    assert not chatwoot.scanned
    moment = (await _notes(session_maker))[0].next_attempt_at
    for _ in range(6):
        assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=moment) == "unknown"
        (note,) = await _notes(session_maker)
        assert note.next_attempt_at == moment + timedelta(seconds=min(30 * 2 ** (note.attempts - 1), 3600))
        moment = note.next_attempt_at
    # Reconciled, not reposted: still exactly one attempted post.
    assert len(chatwoot.posted) == 1
    assert chatwoot.scanned
    assert [note.status for note in await _notes(session_maker)] == [VOUCHER_NOTE_UNKNOWN]

    # The send itself stayed successful and spent exactly one attempt.
    snapshot = await ledger_module.load(session_maker, batch_id=int((await _notes(session_maker))[0].source_batch_id))
    assert [item.status for item in snapshot.items] == [VOUCHER_PRODUCTION_ITEM_PROVIDER_ACCEPTED]
    assert [item.send_attempt_count for item in snapshot.items] == [1]

    # A later reconcile that DOES find the note promotes the row without posting.
    chatwoot.scan_answer = 4242
    assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=moment) == "posted"
    assert len(chatwoot.posted) == 1
    assert [note.status for note in await _notes(session_maker)] == [VOUCHER_NOTE_POSTED]
    async with session_maker() as session:
        mirror = (await session.scalars(select(ChatwootOutboundMirror))).one()
        assert (mirror.chatwoot_conversation_id, mirror.chatwoot_message_id) == (901, 4242)
        assert mirror.provider_message_id == chatwoot.posted[0]["provider_message_id"]


async def test_a_chatwoot_configuration_problem_is_shown_and_sends_nothing_twice(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    chatwoot_configured,
    ui_client,
    transports,
    monkeypatch,
    caplog,
):
    """A durable note survives more than the old five failed claims and recovers."""
    import json
    import logging

    import httpx
    import respx

    from altegio_bot.utils import utcnow

    monkeypatch.setattr(settings, "chatwoot_enabled", False, raising=False)
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    page = await ui_client.get(f"{UNIFIED_URL}?preview_run_id={run_id}")
    assert "id='copy-config-blocker'" in page.text

    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    await _drain(session_maker, transports, reader, count=count)
    moment = utcnow()
    for attempt in range(1, 7):
        assert await chatwoot_notes.process_once(session_maker, owner="test-executor", now=moment) == "refused"
        (note,) = await _notes(session_maker)
        assert (note.status, note.last_reason) == (VOUCHER_NOTE_FAILED, chatwoot_notes.REASON_NOT_CONFIGURED)
        assert note.attempts == attempt
        assert note.next_attempt_at == moment + timedelta(seconds=30 * 2 ** (attempt - 1))
        assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=moment) is None
        moment = note.next_attempt_at

    monkeypatch.setattr(settings, "chatwoot_enabled", True)
    prefix = "http://rails:3000/api/v1/accounts/1"
    marker = "SYNTHETIC-PRIVATE-PROVIDER-REPLY"

    def search_exact_phone(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"payload": [{"id": 11, "phone_number": request.url.params["q"]}]})

    with respx.mock(assert_all_called=False) as router:
        phone_search = router.get(f"{prefix}/contacts/search").mock(side_effect=search_exact_phone)
        discover = router.get(f"{prefix}/contacts/11/conversations").mock(
            return_value=httpx.Response(503, json={"error": marker})
        )
        create = router.post(f"{prefix}/conversations").mock(return_value=httpx.Response(201, json={"id": 22}))
        with caplog.at_level(logging.INFO, logger="httpx"):
            assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=moment) == "refused"
        assert not create.called
        assert marker not in caplog.text
        assert phone_search.calls.last.request.url.params["q"] not in caplog.text
        assert "%2B" not in caplog.text
        (note,) = await _notes(session_maker)
        assert note.next_attempt_at == moment + timedelta(minutes=32)

        conversation = {"id": 901, "inbox_id": 5, "status": "open"}
        discover.mock(return_value=httpx.Response(200, json={"payload": [conversation]}))
        post = router.post(f"{prefix}/conversations/901/messages").mock(
            return_value=httpx.Response(200, json={"id": 4242})
        )
        assert await chatwoot_notes.process_once(session_maker, owner="replacement", now=note.next_attempt_at) == (
            "refused"
        )
        assert not post.called
        assert not create.called
        (note,) = await _notes(session_maker)
        assert (note.status, note.last_reason) == (VOUCHER_NOTE_FAILED, chatwoot_notes.REASON_ROUTE_UNRESOLVED)
        assert note.chatwoot_conversation_id is None
        discover.mock(
            return_value=httpx.Response(200, json={"payload": [{**conversation, "meta": {"sender": {"id": 11}}}]})
        )
        result = await chatwoot_notes.process_once(session_maker, owner="replacement", now=note.next_attempt_at)
        assert result == "posted"
        assert post.call_count == 1
        assert json.loads(post.calls.last.request.content)["private"] is True
        assert not create.called

    (note,) = await _notes(session_maker)
    assert note.status == VOUCHER_NOTE_POSTED
    assert note.next_attempt_at is None
    snapshot = await ledger_module.load(session_maker, batch_id=int(note.source_batch_id or 0))
    assert [item.status for item in snapshot.items] == [VOUCHER_PRODUCTION_ITEM_PROVIDER_ACCEPTED]
    assert [item.send_attempt_count for item in snapshot.items] == [1]


async def test_a_followup_acceptance_gets_its_own_note_bound_to_its_own_message(
    session_maker, chatwoot_configured, monkeypatch
):
    """§48.5 item 5: the follow-up's note is its own, with its own exact binding.

    Driven through the REAL follow-up send path — preview, offer, confirm,
    execute — because what is being proven is that a proven acceptance of a
    chain-owned mailing owes a note, and a hand-written ledger row would prove
    only that a hand-written row round-trips.
    """
    import respx
    from pydantic import SecretStr

    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch as followup_dispatch
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import SENDER_DIGEST, location_map
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        accepted,
        build_preview,
        confirm,
        offer,
        rows_of,
        seed_ready_batch,
    )
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        StubTransports as FollowupTransports,
    )
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader

    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(settings, "easyweek_location_map", location_map(), raising=False)
    monkeypatch.setattr(settings, "ops_secret", "synthetic-ops-signing-secret", raising=False)
    monkeypatch.setattr(settings, "ops_pass", "synthetic-ops-password", raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_executor_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_production_mailing_enabled", True, raising=False)

    with respx.mock(assert_all_called=False, assert_all_mocked=True):
        batch_id = await seed_ready_batch(session_maker, slots=[{"state": "delivered"}])
        await _bind_chain_to(session_maker, batch_id=batch_id)
        reader = FakeHistoryReader(batch_id=batch_id)
        await build_preview(session_maker, batch_id=batch_id, reader=reader)
        plan = await offer(session_maker, batch_id=batch_id)
        assert plan.ready, plan.reasons
        outcome = await confirm(session_maker, plan=plan)
        assert outcome.created and outcome.run is not None
        claimed = await send_ledger.claim_next_run(session_maker, owner="executor-1")
        assert claimed is not None
        sender = CountingSender(answers=[accepted("wamid.synthetic.followup.1")])
        report = await followup_dispatch.execute_run(
            session_maker,
            run=claimed,
            owner="executor-1",
            transports=FollowupTransports(reader=reader, sender=sender),
        )
        assert (report.outcome, report.accepted) == ("sent", 1), report.reasons
        rows = await rows_of(session_maker, run_id=int(claimed.id))
        assert [row.provider_message_id for row in rows.values()] == ["wamid.synthetic.followup.1"]

    notes = await _notes(session_maker)
    assert len(notes) == 1
    assert notes[0].message_kind == VOUCHER_NOTE_KIND_FOLLOWUP
    assert notes[0].source_batch_id == batch_id
    assert notes[0].provider_message_id == "wamid.synthetic.followup.1"
    assert notes[0].followup_send_id == int(next(iter(rows.values())).id)
    assert notes[0].workflow_id is not None
    assert notes[0].status == VOUCHER_NOTE_PENDING
    chatwoot = FakeChatwoot()
    assert (
        await chatwoot_notes.process_once(session_maker, owner="note-executor", client_factory=lambda _: chatwoot)
        == "posted"
    )
    (posted,) = chatwoot.posted
    assert posted["provider_message_id"] == "wamid.synthetic.followup.1"
    assert "für Sie ist bei uns ein Gutschein" in posted["body"]
    assert chatwoot_notes.VOUCHER_CODE_PLACEHOLDER not in posted["body"]
    assert SENDER_DIGEST


async def test_a_followup_of_a_mailing_no_chain_owns_gets_no_note(
    session_maker, chatwoot_configured, monkeypatch
) -> None:
    """§48.4 scope, from the other side: a batch no chain owns owes nothing."""
    from pydantic import SecretStr

    from altegio_bot.tests.easyweek_voucher_followup_fixtures import location_map
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import seed_ready_batch

    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(settings, "easyweek_location_map", location_map(), raising=False)
    batch_id = await seed_ready_batch(session_maker, slots=[{"state": "delivered"}])

    class _Row:
        id = 1
        source_batch_id = batch_id
        source_slot = 1

    from datetime import datetime, timezone

    async with session_maker.begin() as session:
        assert (
            await chatwoot_notes.enqueue_followup_locked(
                session,
                send_row=_Row(),
                provider_message_id="wamid.synthetic.orphan",
                accepted_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
            )
            is False
        )
    assert await _notes(session_maker) == []


async def _bind_chain_to(session_maker, *, batch_id: int) -> int:
    """One completed chain, bound to an existing batch, written directly.

    What the follow-up note test needs is only the OWNERSHIP fact — §48.4 copies
    the messages of a chain-launched mailing — so the chain is recorded as the
    launch endpoint would have left it, rather than by walking the whole primary
    path a second time inside a follow-up test.
    """
    from datetime import timezone

    from altegio_bot.campaigns.easyweek_voucher_production.identity import PRODUCTION_SCOPE

    async with session_maker.begin() as session:
        batch = await session.get(EasyWeekVoucherProductionBatch, batch_id)
        assert batch is not None
        now = batch.frozen_at or batch.created_at
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        workflow = EasyWeekVoucherMailingWorkflow(
            batch_scope=PRODUCTION_SCOPE,
            provider=PROVIDER_EASYWEEK,
            company_id=int(batch.company_id),
            request_schema_version=CONTRACT.request_schema_version,
            product_contract_version=CONTRACT.version,
            principal="ops-operator",
            session_fingerprint="d" * 64,
            identification_limit="shared_ops_account",
            campaign_run_id=int(batch.campaign_run_id),
            batch_id=batch_id,
            campaign_period_start=batch.campaign_period_start,
            campaign_period_end=batch.campaign_period_end,
            composition_digest=str(batch.frozen_digest),
            target_identities=[{"slot": 1, "campaign_recipient_id": 1, "recipient_basis": "earned_first_visit"}],
            recipient_count=1,
            nominal_total_minor=CONTRACT.face_value_minor,
            issue_price_total_minor=0,
            issuer_fingerprint="e" * 64,
            payment_account_digest="f" * 64,
            sender_digest="0" * 64,
            message_contract_digest="1" * 64,
            followup_choice="delivered_unread",
            followup_start_days=7,
            followup_end_days=10,
            authority_digest="2" * 64,
            authorized_at=now,
            expires_at=now + timedelta(minutes=30),
            status=VOUCHER_WORKFLOW_COMPLETED,
            current_stage="deliver",
            finished_at=now,
        )
        session.add(workflow)
        await session.flush()
        return int(workflow.id)


def test_a_note_body_never_contains_a_voucher_code() -> None:
    """§48.4: the real code is replaced by a labelled placeholder, by construction.

    There is no path from a copy row to a real code: the row does not hold one,
    the body is composed from the repository's approved contract, and the only
    substitution is the placeholder.
    """
    from datetime import datetime, timezone

    row = chatwoot_notes.ClaimedNote(
        id=1,
        company_id=COMPANY_ID,
        message_kind=VOUCHER_NOTE_KIND_PRIMARY,
        mailing_reference="Рассылка #7",
        source_batch_id=7,
        source_slot=3,
        followup_send_id=None,
        provider_message_id="wamid.synthetic.1",
        accepted_at=datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc),
        status=VOUCHER_NOTE_PENDING,
        attempts=1,
    )
    body = chatwoot_notes.note_body(row, client_name="Кундин")
    assert chatwoot_notes.VOUCHER_CODE_PLACEHOLDER in body
    assert "Рассылка #7" in body
    assert "позиция 3" in body
    assert "Первичное" in body
    # The approved customer text is included, with the placeholder in the code's
    # position and nothing resembling a real one anywhere.
    assert "{voucher_code}" not in body
    assert body.count(chatwoot_notes.VOUCHER_CODE_PLACEHOLDER) >= 2


def test_the_follow_up_choice_is_explicit_by_construction() -> None:
    """§48.3: three states, and no default that could stand in for an answer."""
    off = workflow_module.ChainFollowup(mode="off")
    assert off.chosen is False and off.selection() is None
    chosen = workflow_module.ChainFollowup(mode="delivered_unread", start_days=7, end_days=10)
    assert chosen.chosen is True
    selection = chosen.selection()
    assert selection is not None
    assert (selection.audience_mode, selection.start_days, selection.end_days) == ("delivered_unread", 7, 10)
    with pytest.raises(ValueError):
        workflow_module.ChainFollowup(mode="delivered_unread")
    with pytest.raises(ValueError):
        workflow_module.ChainFollowup(mode="delivered_unread", start_days=10, end_days=7)
    with pytest.raises(ValueError):
        workflow_module.ChainFollowup(mode="off", start_days=7, end_days=10)


async def _seed_chain_owned_batch(session_maker) -> tuple[int, int]:
    """One frozen batch a completed chain owns, written directly.

    Only the OWNERSHIP fact is needed by the queue test below, so the chain is
    recorded as the launch endpoint would have left it rather than by walking
    the whole primary path again.
    """
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import seed_ready_batch

    batch_id = await seed_ready_batch(session_maker, slots=[{"state": "delivered"}])
    return batch_id, await _bind_chain_to(session_maker, batch_id=batch_id)


@pytest.mark.parametrize("stale_at", ["offer", "consume", "offer_with_unproven_binding"])
async def test_a_stale_second_executor_replays_the_finished_freeze_without_halting(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch, stale_at
):
    """Before offering or consuming FREEZE, a stale pass yields to the bound batch."""
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200

    stale = await _chain(session_maker, run_id)
    assert stale is not None and stale.batch_id is None

    if stale_at != "consume":
        offer = dispatch_module.offer_stage
        before_offer = asyncio.Event()
        resume_offer = asyncio.Event()

        async def pause_first_offer(*args, **kwargs):
            if not before_offer.is_set():
                assert kwargs["stage"] == "freeze"
                before_offer.set()
                await resume_offer.wait()
            return await offer(*args, **kwargs)

        monkeypatch.setattr(dispatch_module, "offer_stage", pause_first_offer)
        async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
            # The stale pass found no approval. A second executor now derives
            # and commits FREEZE before the first can read the batch in its offer.
            stale_pass = tasks.create_task(workflow_module.advance(session_maker, transports=transports))
            await before_offer.wait()
            frozen = await worker_module.run_once(session_maker, owner="executor-a")
            assert frozen is not None and frozen.status == "completed" and frozen.batch_id is not None
            if stale_at == "offer_with_unproven_binding":
                # A batch from this preview alone cannot establish which
                # approval created it. Keep the ids and change that evidence.
                async with session_maker.begin() as session:
                    batch = await session.get(EasyWeekVoucherProductionBatch, frozen.batch_id)
                    assert batch is not None
                    batch.freeze_plan_digest = "0" * 64
            resume_offer.set()
        (step,) = stale_pass.result()
    else:
        assert [step.action for step in await workflow_module.advance(session_maker, transports=transports)] == [
            "derived"
        ]
        frozen = await worker_module.run_once(session_maker, owner="executor-a")
        derived = await workflow_module.derived_approvals(session_maker, workflow_id=stale.id)
        assert [entry[0] for entry in derived] == ["freeze"]
        approval = await operations_module.load_approval(session_maker, approval_id=derived[0][1])
        assert approval is not None

        step = await workflow_module._consume(session_maker, chain=stale, approval=approval, now=utcnow())
        assert step.reasons == (APPROVAL_ALREADY_CONSUMED,)

    assert frozen is not None and frozen.status == "completed" and frozen.batch_id is not None

    still = await _chain(session_maker, run_id)
    assert still is not None
    if stale_at == "offer_with_unproven_binding":
        assert (step.action, step.reasons) == ("halted", (PREVIEW_ALREADY_FROZEN,))
        assert (still.status, still.halted_reason) == (VOUCHER_WORKFLOW_HALTED, PREVIEW_ALREADY_FROZEN)
        return

    # No second operation, no second batch, and the chain stays running.
    assert step.action == "in_flight"
    assert still.status == VOUCHER_WORKFLOW_RUNNING
    assert still.halted_reason is None
    assert still.batch_id == frozen.batch_id
    async with session_maker() as session:
        operations = list(
            (
                await session.execute(
                    select(EasyWeekVoucherProductionOperation).order_by(EasyWeekVoucherProductionOperation.id.asc())
                )
            )
            .scalars()
            .all()
        )
        batches = list((await session.execute(select(EasyWeekVoucherProductionBatch))).scalars().all())
    assert [int(row.id) for row in operations] == [frozen.id]
    assert len(batches) == 1

    # And the next pass advances from the real state rather than the snapshot.
    reader.orders.update(await marker_orders(session_maker, batch_id=int(frozen.batch_id)))
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    assert [step.action for step in await workflow_module.advance(session_maker, transports=transports)] == ["derived"]
    assert [entry[0] for entry in await workflow_module.derived_approvals(session_maker, workflow_id=stale.id)] == [
        "freeze",
        "create",
    ]


async def test_a_stale_replay_still_cannot_start_a_stage_after_a_terminal_stop(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """The other half of scenario 3: recognising the past is not permission to act.

    The same replay, with a terminal STOP recorded in between. Retrieving the
    finished FREEZE still answers, because it happened — and the stage that
    had not started yet is refused, so the chain halts on the stop rather than
    deriving a CREATE.
    """
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    stale = await _chain(session_maker, run_id)
    assert stale is not None

    transports.use(reader=reader)
    await workflow_module.advance(session_maker, transports=transports)
    frozen = await worker_module.run_once(session_maker, owner="executor-a")
    assert frozen is not None and frozen.batch_id is not None
    batch_id = int(frozen.batch_id)

    stop = await ui_client.post("/ops/voucher-mailings/api/stop", json={"batch_id": batch_id})
    assert stop.status_code == 200 and stop.json()["stop_terminal"] is True

    derived = await workflow_module.derived_approvals(session_maker, workflow_id=stale.id)
    approval = await operations_module.load_approval(session_maker, approval_id=derived[0][1])
    assert approval is not None
    step = await workflow_module._consume(session_maker, chain=stale, approval=approval, now=utcnow())
    assert step.action == "in_flight"
    halted = await _chain(session_maker, run_id)
    assert halted is not None and halted.status == VOUCHER_WORKFLOW_RUNNING

    # The stage that has NOT started is still refused, and the chain halts.
    transports.use(reader=reader)
    assert [step.action for step in await workflow_module.advance(session_maker, transports=transports)] == ["halted"]
    stopped = await _chain(session_maker, run_id)
    assert stopped is not None
    assert (stopped.status, stopped.halted_reason) == (VOUCHER_WORKFLOW_HALTED, STOP_TERMINAL)
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    assert [item.status for item in snapshot.items] == ["planned"]


async def test_a_stale_replay_after_the_horizon_passed_is_not_a_halt_of_its_own(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports
):
    """Scenario 3, the case that costs the most: the horizon passed in between.

    A long FREEZE can legitimately outlive the 30-minute authorisation. A
    second executor replaying that finished stage is asking what already
    happened, so it must get the operation back — the expiry decides whether
    the NEXT stage may start, and that decision belongs to the ordinary pass,
    with the chain recorded as expired rather than halted on a stale snapshot.
    """
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    view = await _check(ui_client, run_id)
    assert (await _launch(ui_client, view, run_id=run_id, followup={"mode": "off"}))[0] == 200
    stale = await _chain(session_maker, run_id)
    assert stale is not None

    transports.use(reader=reader)
    await workflow_module.advance(session_maker, transports=transports)
    frozen = await worker_module.run_once(session_maker, owner="executor-a")
    assert frozen is not None and frozen.status == "completed" and frozen.batch_id is not None

    # The one horizon, now behind us.
    async with session_maker.begin() as session:
        await session.execute(
            text("UPDATE easyweek_voucher_mailing_workflows SET authorized_at = :a, expires_at = :e WHERE id = :i"),
            {
                "a": stale.authorized_at - timedelta(hours=2),
                "e": stale.expires_at - timedelta(hours=2),
                "i": stale.id,
            },
        )

    derived = await workflow_module.derived_approvals(session_maker, workflow_id=stale.id)
    approval = await operations_module.load_approval(session_maker, approval_id=derived[0][1])
    assert approval is not None
    step = await workflow_module._consume(session_maker, chain=stale, approval=approval, now=utcnow())
    assert step.action == "in_flight"
    assert step.reasons == (APPROVAL_ALREADY_CONSUMED,)
    carried = await _chain(session_maker, run_id)
    assert carried is not None
    assert carried.status == VOUCHER_WORKFLOW_RUNNING
    assert carried.halted_reason is None

    # The expiry is still enforced — by the ordinary pass, on the stage that
    # has not started, and recorded as an expiry rather than a halt.
    transports.use(reader=reader)
    assert [entry.action for entry in await workflow_module.advance(session_maker, transports=transports)] == [
        "expired"
    ]
    expired = await _chain(session_maker, run_id)
    assert expired is not None
    assert (expired.status, expired.halted_reason) == (VOUCHER_WORKFLOW_EXPIRED, PLAN_EXPIRED)
    snapshot = await ledger_module.load(session_maker, batch_id=int(frozen.batch_id))
    assert [item.status for item in snapshot.items] == ["planned"]


@pytest.mark.parametrize(
    ("retry_status", "retry_offset_seconds", "expected_first"),
    [
        (VOUCHER_NOTE_FAILED, 30, VOUCHER_NOTE_PENDING),
        (VOUCHER_NOTE_UNKNOWN, 30, VOUCHER_NOTE_PENDING),
        (VOUCHER_NOTE_UNKNOWN, -30, VOUCHER_NOTE_UNKNOWN),
        (VOUCHER_NOTE_FAILED, 0, VOUCHER_NOTE_FAILED),
    ],
)
async def test_ready_note_claims_follow_due_time_then_id(
    session_maker,
    production_configuration,
    binding_key,
    chatwoot_configured,
    retry_status,
    retry_offset_seconds,
    expected_first,
):
    """The oldest ready work gets a turn regardless of its copy state."""
    from datetime import timezone

    now = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    batch_id, workflow_id = await _seed_chain_owned_batch(session_maker)

    async with session_maker.begin() as session:
        session.add_all(
            [
                EasyWeekVoucherChatwootNote(
                    provider=PROVIDER_EASYWEEK,
                    company_id=COMPANY_ID,
                    message_kind=VOUCHER_NOTE_KIND_PRIMARY,
                    mailing_reference=f"Рассылка #{batch_id}",
                    source_batch_id=batch_id,
                    source_slot=1,
                    workflow_id=workflow_id,
                    provider_message_id="wamid.synthetic.old.retry",
                    accepted_at=now - timedelta(hours=1),
                    created_at=now - timedelta(hours=1),
                    status=retry_status,
                    attempts=1,
                    next_attempt_at=now + timedelta(seconds=retry_offset_seconds),
                ),
                EasyWeekVoucherChatwootNote(
                    provider=PROVIDER_EASYWEEK,
                    company_id=COMPANY_ID,
                    message_kind=VOUCHER_NOTE_KIND_PRIMARY,
                    mailing_reference=f"Рассылка #{batch_id}",
                    source_batch_id=batch_id,
                    source_slot=2,
                    workflow_id=workflow_id,
                    provider_message_id="wamid.synthetic.new.pending",
                    accepted_at=now,
                    created_at=now,
                    status=VOUCHER_NOTE_PENDING,
                    attempts=0,
                ),
            ]
        )

    claimed = await chatwoot_notes._claim(session_maker, owner="executor-1", now=now + timedelta(minutes=5))
    assert claimed is not None
    second = await chatwoot_notes._claim(session_maker, owner="executor-1", now=now + timedelta(minutes=5))
    assert second is not None
    assert claimed.status == expected_first
    assert {claimed.status, second.status} == {retry_status, VOUCHER_NOTE_PENDING}
