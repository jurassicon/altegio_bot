"""Browser-level acceptance of the operator UI (review R8, §43.7).

Chromium, against the real pages, over real HTTP, with a real session cookie. Every
step here is the operator's: a click on the button they would click, a value typed
into the field they would type it into, a wait for the page to repaint, and
navigation followed where the page navigates. No step is replaced by an API POST, and
no screen is opened by a URL assembled from a database read — which is the difference
between proving the interface works and proving the contracts behind it do.

EasyWeek and Meta are faked at the dispatch seam. The executor is the real one and is
driven between operator actions, which is how it behaves in the deployment: the
browser confirms, the worker picks the operation up, the page notices.

Required, not skippable: ``ALTEGIO_REQUIRE_BROWSER_TESTS=1`` makes a missing browser
a failure. See ``easyweek_voucher_mailing_browser_fixtures``.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from datetime import timedelta

import pytest
from pydantic import SecretStr
from sqlalchemy import select

import altegio_bot.settings as settings_module
from altegio_bot.campaigns.easyweek_voucher_production import dispatch as dispatch_module
from altegio_bot.campaigns.easyweek_voucher_production import ledger as ledger_module
from altegio_bot.campaigns.easyweek_voucher_production import operations as operations_module
from altegio_bot.campaigns.easyweek_voucher_production import runner as production_runner
from altegio_bot.campaigns.easyweek_voucher_production import workflow as workflow_module
from altegio_bot.easyweek_voucher_mutation import VoucherMutationResponse
from altegio_bot.models.models import (
    CampaignRecipient,
    Client,
    EasyWeekVoucherFollowupSchedule,
    EasyWeekVoucherMailingWorkflow,
    EasyWeekVoucherProductionApproval,
    EasyWeekVoucherProductionBatch,
)
from altegio_bot.tests import easyweek_booking_report_fixtures as report_fixtures
from altegio_bot.tests.easyweek_voucher_10eur_fixtures import (
    FakeReader,
    marker_orders,
    meta_template,
    seed_template_and_sender,
    template_payload,
)
from altegio_bot.tests.easyweek_voucher_mailing_browser_fixtures import (
    WAIT_MS,
    assert_no_page_errors,
    tab_with_no_cache,
    watch_for_errors,
)
from altegio_bot.tests.easyweek_voucher_production_fixtures import (
    CUSTOMER_UUIDS,
    ORDER_UUIDS,
    PHONES,
    VOUCHER_CODE_SENTINELS,
    FakeMutator,
    FakeSender,
    customer_payload,
    customers_page,
    seed_production_preview,
    unknown_outcome,
)
from altegio_bot.tests.easyweek_voucher_production_fixtures import FakeReader as ProductionReader
from altegio_bot.workers import easyweek_voucher_production_worker as worker_module

# Only the numeric mailing page. A glob would also match the prepare screen the
# browser is already on, and `wait_for_url` would return without navigating.
_MAILING_URL = re.compile(r"/ops/voucher-mailings/\d+$")

# The booking report group below works with instants in the PAST, because the
# served routes read the real clock and cannot be handed one.
_REPORT_SENT = report_fixtures.utc(2026, 9, 1, 9, 0)
_REPORT_NUMERIC = 774001


async def test_owner_gift_real_browser_backend_worker_lifecycle(page, monkeypatch, session_maker):
    """Real queue/approvals/worker; only EasyWeek transports use synthetic data."""
    from altegio_bot.campaigns import easyweek_voucher_owner_test as owner_test
    from altegio_bot.ops import voucher_gift_test as gift_ui
    from altegio_bot.settings import settings
    from altegio_bot.tests.test_easyweek_voucher_owner_test import (
        OwnerTestReader,
        OwnerTestWriter,
        configure_owner_test,
    )

    original_user, original_secret = settings.ops_user, settings.ops_secret
    configure_owner_test(monkeypatch)
    # Keep the already-authenticated browser's signing key and account.
    monkeypatch.setattr(settings, "ops_user", original_user)
    monkeypatch.setattr(settings, "ops_secret", original_secret)
    monkeypatch.setattr(gift_ui, "SessionLocal", session_maker)
    reader = OwnerTestReader()
    writer = OwnerTestWriter(reader)

    @contextlib.asynccontextmanager
    async def read_transport(*args, **kwargs):
        yield reader

    @contextlib.asynccontextmanager
    async def write_transport(*args, **kwargs):
        yield writer

    monkeypatch.setattr(owner_test, "_reader", read_transport)
    monkeypatch.setattr(owner_test, "_writer", write_transport)
    await page.goto("/ops/voucher-gift-test")
    await page.wait_for_selector("#gift-create:not([disabled])")
    await page.click("#gift-create")
    await page.wait_for_selector("#gift-confirm-panel:not(.d-none)")
    assert writer.creates == writer.pays == 0
    await page.click("#gift-confirm")
    await page.wait_for_function("document.querySelector('#gift-status').textContent === 'create_queued'")
    assert writer.creates == 0
    await worker_module.run_once(session_maker, owner="owner-gift-browser")
    await page.wait_for_selector("#gift-pay:not([disabled])")
    assert writer.creates == 1 and writer.pays == 0
    await page.click("#gift-pay")
    await page.wait_for_selector("#gift-confirm-panel:not(.d-none)")
    await page.click("#gift-confirm")
    await page.wait_for_function("document.querySelector('#gift-status').textContent === 'pay_queued'")
    await worker_module.run_once(session_maker, owner="owner-gift-browser")
    await page.wait_for_function("document.querySelector('#gift-status').textContent === 'paid'")
    assert writer.creates == writer.pays == 1
    assert await page.is_disabled("#gift-create") and await page.is_disabled("#gift-pay")
    await page.reload()
    await page.wait_for_function("document.querySelector('#gift-status').textContent === 'paid'")
    await worker_module.run_once(session_maker, owner="owner-gift-browser-restarted")
    assert writer.creates == writer.pays == 1
    assert_no_page_errors(page)


async def test_owner_gift_test_shows_wait_and_separate_confirmations(page, monkeypatch, session_maker):
    """Real browser controls; backend queue contract is independently tested."""
    from altegio_bot.campaigns import easyweek_voucher_owner_test as owner_test
    from altegio_bot.ops import voucher_gift_test as gift_ui
    from altegio_bot.tests.test_easyweek_voucher_gift_test_ui import safe_state

    monkeypatch.setattr(gift_ui, "SessionLocal", session_maker)
    state = safe_state()
    entered, release = asyncio.Event(), asyncio.Event()
    confirmations = []

    async def status(*args):
        return dict(state)

    async def offer(*args, stage, **kwargs):
        entered.set()
        await release.wait()
        return {
            "ready": True,
            "stage": stage,
            "approval_id": "synthetic-" + stage,
            "expires_at": "2030-01-01T00:00:00Z",
        }

    async def confirm(*args, **kwargs):
        confirmations.append(kwargs)
        stage = kwargs["approval_id"].removeprefix("synthetic-")
        state.update(
            state="open" if stage == "create" else "paid",
            order_observed=True,
            code_present=stage == "pay",
            available_actions=["pay", "reconcile", "stop"] if stage == "create" else ["reconcile", "stop"],
        )
        return {"accepted": True}

    async def stop(*args, **kwargs):
        state.update(stopped=True, available_actions=["reconcile"])
        return {"accepted": True}

    monkeypatch.setattr(owner_test, "get_status", status)
    monkeypatch.setattr(owner_test, "offer", offer)
    monkeypatch.setattr(owner_test, "confirm", confirm)
    monkeypatch.setattr(owner_test, "stop", stop)

    await page.goto("/ops/voucher-gift-test")
    await page.wait_for_selector("#gift-create:not([disabled])")
    assert await page.is_disabled("#gift-pay")
    assert not await page.locator("#gift-deliver").count()
    await page.click("#gift-create")
    await asyncio.wait_for(entered.wait(), timeout=5)
    assert await page.is_visible("#gift-loading")
    assert await page.is_disabled("#gift-create")
    assert await page.is_hidden("#gift-confirm-panel")
    assert confirmations == []
    release.set()
    await page.wait_for_selector("#gift-confirm-panel:not(.d-none)")
    assert "CREATE" in await page.inner_text("#gift-confirm-summary")
    await page.click("#gift-confirm")
    await page.wait_for_selector("#gift-pay:not([disabled])")
    assert len(confirmations) == 1
    assert confirmations[0]["confirmed_issue_minor"] == 0
    assert confirmations[0]["confirmed_nominal_minor"] == 1000
    await page.click("#gift-pay")
    await page.wait_for_selector("#gift-confirm-panel:not(.d-none)")
    assert "PAY" in await page.inner_text("#gift-confirm-summary")
    assert len(confirmations) == 1
    await page.click("#gift-confirm")
    await page.wait_for_function("document.querySelector('#gift-status').textContent === 'paid'")
    assert len(confirmations) == 2
    await page.reload()
    await page.wait_for_function("document.querySelector('#gift-status').textContent === 'paid'")
    assert await page.is_disabled("#gift-create")
    assert await page.is_disabled("#gift-pay")
    page.once("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    await page.click("#gift-stop")
    await page.wait_for_function("document.querySelector('#gift-facts').textContent.includes('Остановлен: да')")
    assert await page.is_disabled("#gift-stop")
    assert await page.is_enabled("#gift-reconcile")
    assert_no_page_errors(page)


async def test_owner_gift_test_failed_check_clears_wait_without_enabling_retry(page, monkeypatch, session_maker):
    from altegio_bot.campaigns import easyweek_voucher_owner_test as owner_test
    from altegio_bot.ops import voucher_gift_test as gift_ui
    from altegio_bot.tests.test_easyweek_voucher_gift_test_ui import safe_state

    monkeypatch.setattr(gift_ui, "SessionLocal", session_maker)

    async def status(*args):
        return safe_state()

    async def offer(*args, **kwargs):
        raise owner_test.OwnerTestError("owner_test_live_read_failed")

    monkeypatch.setattr(owner_test, "get_status", status)
    monkeypatch.setattr(owner_test, "offer", offer)
    await page.goto("/ops/voucher-gift-test")
    await page.wait_for_selector("#gift-create:not([disabled])")
    await page.click("#gift-create")
    await page.wait_for_function(
        "document.querySelector('#gift-message').textContent.includes('owner_test_live_read_failed')"
    )
    assert await page.is_hidden("#gift-loading")
    assert await page.is_hidden("#gift-confirm-panel")
    assert await page.is_disabled("#gift-create")
    assert await page.is_disabled("#gift-confirm")
    await page.click("#gift-refresh")
    await page.wait_for_selector("#gift-create:not([disabled])")
    assert_no_page_errors(page)


def _ok(index: int) -> VoucherMutationResponse:
    return VoucherMutationResponse(http_status=200, envelope={"uuid": ORDER_UUIDS[index]})


async def _press_confirm(page) -> None:
    """Press the confirmation and wait for the request to have LANDED.

    ``click`` returns once the event is dispatched, not once the fetch it starts has
    completed. Everything after a confirmation — running the executor, claiming the
    operation, pressing a second tab's button — depends on the operation actually
    existing, so the test must wait for the page's own evidence that the answer came
    back. ``confirmStage`` closes the panel only after awaiting its POST, so the panel
    disappearing is exactly that evidence.
    """
    await page.click("#btn-confirm")
    await page.wait_for_selector("#confirm-panel", state="hidden")


async def _wait_for_slots_text(page, needle: str) -> None:
    """Wait for the slots table to show something, allowing for the poll interval.

    The page repaints on a timer, so the window is the poll period plus a render —
    longer than the default so a slow machine is not mistaken for a broken page.
    """
    await page.wait_for_function(
        "(needle) => { const t = document.querySelector('#slots-table'); return t && t.innerText.includes(needle); }",
        arg=needle,
        timeout=30_000,
    )


async def _drain(session_maker) -> operations_module.StoredOperation | None:
    """Let the real executor take whatever the browser just confirmed."""
    return await worker_module.run_once(session_maker, owner="browser-test-executor")


async def _seed(session_maker, *, count: int, offset: int = 0) -> tuple[int, FakeReader]:
    run_id, _ = await seed_production_preview(session_maker, count=count, offset=offset)
    await seed_template_and_sender(session_maker)
    return run_id, FakeReader(indices=list(range(offset, offset + count)))


async def _freeze_through_browser(page, session_maker, transports, *, run_id: int, count: int) -> int:
    """Everything an operator does to get a batch: look, read, type, confirm.

    Returns the batch id the page NAVIGATED to, read back out of the URL — never out
    of the database, because landing on the right screen is part of what is tested.
    """
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")

    # "Проверить состав" — a read of the real audience (review R3).
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    shown_count = (await page.inner_text("#c-count")).strip()
    shown_total = (await page.inner_text("#c-total")).strip()
    assert shown_count == str(count), shown_count
    assert "€" in shown_total
    assert f"{count * 10:.2f}" in shown_total
    terms = await page.inner_text(".voucher-terms")
    assert "10 EUR" in terms and "Одноразовый" in terms and "календарный месяц с активации" in terms
    assert "einen Monat" in await page.inner_text("pre")

    # The confirmation fields only appear once a real composition was proven.
    await page.wait_for_selector("#freeze-panel:not(.d-none)")

    # The operator types what they read.
    euro = f"{count * 1000 / 100:.2f}"
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", euro)
    await page.click("#btn-plan-freeze")

    # A separate confirmation, which only now appears.
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    summary = await page.inner_text("#confirm-summary")
    assert str(count) in summary and euro in summary, summary

    await _press_confirm(page)
    # The freeze is asynchronous: the page watches the operation until a batch
    # exists, then navigates to it (review R5).
    await page.wait_for_selector("#tracked-operation")
    await _drain(session_maker)
    await page.wait_for_url(_MAILING_URL, timeout=20_000)
    batch_id = int(page.url.rstrip("/").rsplit("/", 1)[-1])
    assert batch_id > 0
    return batch_id


async def _run_stage_through_browser(page, session_maker, *, button: str) -> None:
    """Press a stage button, confirm, and let the executor finish it."""
    await page.wait_for_selector(f"#{button}:not([disabled])")
    await page.click(f"#{button}")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)
    await _drain(session_maker)


# ===========================================================================
# The whole path, in a browser
# ===========================================================================


async def test_an_operator_walks_preview_to_deliver_in_a_browser(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    page,
    transports,
):
    """preview → composition → freeze → create → pay → deliver, by clicking."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)

    # The entry point: the list page offers this preview.
    await page.goto("/ops/voucher-mailings")
    assert await page.is_visible(f"a[href='/ops/voucher-mailings/prepare?preview_run_id={run_id}']")
    assert "Юлии Мюллер" in await page.inner_text("body")

    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))

    # The slots table names the clients, not just ordinals (review R7).
    await page.wait_for_selector("#slots-table")
    table = await page.inner_text("#slots-table")
    assert "Synthetic Production 1" in table, table

    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    await _wait_for_slots_text(page, "created")

    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(
        reader=reader,
        mutator=FakeMutator(pay_sequence=[_ok(i) for i in range(count)], reader=reader, settles=settles),
    )
    await _run_stage_through_browser(page, session_maker, button="btn-stage-pay")
    await _wait_for_slots_text(page, "paid")

    sender = FakeSender()
    transports.use(reader=reader, sender=sender)
    await _run_stage_through_browser(page, session_maker, button="btn-stage-deliver")
    await _wait_for_slots_text(page, "provider_accepted")

    assert sender.calls == count
    # The four delivery facts are on screen and not merged.
    delivery = await page.inner_text("#delivery-panel")
    assert "Meta приняла" in delivery and f"{count} из {count}" in delivery
    assert "Прочитано" in delivery and "0 из" in delivery
    # No voucher code anywhere on the page.
    body = await page.inner_text("body")
    for sentinel in VOUCHER_CODE_SENTINELS[:count]:
        assert sentinel not in body
    assert_no_page_errors(page)


async def test_checking_the_composition_does_not_freeze_anything(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review R3, from the operator's side: the read is a read.

    Pressing "Проверить состав" must show the real list and reveal the fields — and
    must not create a batch, an approval or an operation.
    """
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")

    rows = await page.locator("#composition-table tbody tr").count()
    assert rows == count
    assert (await page.inner_text("#c-count")).strip() == str(count)
    # The real period, not today's month.
    assert "2026-08-01..2026-08-31" in await page.inner_text("#c-period")
    # The fields are reachable...
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    # ...and the confirmation is NOT armed.
    assert await page.is_hidden("#confirm-panel")
    # The numbers are shown as an expectation, and the fields are left empty for the
    # operator to state them.
    assert str(count) in await page.inner_text("#approval-hint")
    assert await page.input_value("#f-count") == ""

    assert await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id) is not None
    snapshot = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
    assert snapshot.exists is False
    assert await operations_module.list_operations(session_maker, campaign_run_id=run_id) == []
    assert_no_page_errors(page)


@pytest.mark.parametrize("blocker", ["future_booking", "duplicate"])
async def test_composition_explains_each_blocked_earned_row(
    session_maker, production_configuration, binding_key, page, transports, monkeypatch, blocker
):
    from altegio_bot.models.models import Record
    from altegio_bot.tests.easyweek_voucher_mixed_ui_fixtures import MixedReader, seed_mixed_editor
    from altegio_bot.utils import utcnow

    monkeypatch.setattr(settings_module.settings, "easyweek_allowed_service_categories", '["Wimpernverlängerung"]')
    run_id, recipient_id = await seed_mixed_editor(session_maker)
    reader = MixedReader(count=1)
    transports.use(reader=reader)
    async with session_maker() as session, session.begin():
        row = await session.get(CampaignRecipient, recipient_id)
        if blocker == "future_booking":
            session.add(
                Record(
                    provider=row.provider,
                    company_id=row.company_id,
                    client_id=row.client_id,
                    altegio_record_id=990001,
                    starts_at=utcnow() + timedelta(days=4),
                    raw={},
                )
            )
        else:
            # Two earned rows can resolve to one customer while their stored
            # manual-customer UUIDs are both NULL.
            session.add(
                CampaignRecipient(
                    provider=row.provider,
                    company_id=row.company_id,
                    campaign_run_id=run_id,
                    client_id=row.client_id,
                    phone_e164=row.phone_e164,
                    display_name=row.display_name,
                    status="candidate",
                    recipient_basis=row.recipient_basis,
                    source_easyweek_event_id=row.source_easyweek_event_id,
                    source_record_id=row.source_record_id,
                    source_booking_uuid=row.source_booking_uuid,
                    source_visits_total=row.source_visits_total,
                    source_visits_total_updated_at=row.source_visits_total_updated_at,
                )
            )

    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table tbody tr")
    rows = await page.locator("#composition-table tbody tr").all_inner_texts()
    if blocker == "future_booking":
        assert len(rows) == 1
        assert "easyweek_campaign_future_booking_known_locally" in rows[0]
        assert "без запросов к EasyWeek" in rows[0]
        assert "EasyWeek-клиент изменился" not in rows[0]
        assert reader.history_calls == []
    else:
        assert len(rows) == 2
        assert all("voucher_production_composition_duplicate_customer" in text for text in rows)
        assert all("Не прошёл проверку" in text for text in rows)


async def test_wrong_numbers_do_not_create_a_batch(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """A miscount refuses the whole freeze, from the browser."""
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")

    # Approving four people for a list of three.
    await page.fill("#f-count", str(count + 1))
    await page.fill("#f-euro", f"{(count + 1) * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    # By TEXT, not by presence: the composition step already left an alert there, so
    # waiting for "an alert" would pass instantly on the previous one.
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area'); return el && el.innerText.includes('недоступно'); }"
    )
    assert await page.is_hidden("#confirm-panel")
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    # The refusal also says the shown list is no longer known to be current, because
    # a reason code cannot distinguish a miscount from an edited preview (review F1).
    await page.wait_for_selector("#composition-stale")

    # The right numbers alone are not enough now: the audience is proven again first.
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-stale", state="hidden")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    # Still nothing created: the confirmation has not been pressed.
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert_no_page_errors(page)


async def test_a_pending_freeze_survives_a_refresh_and_a_relogin(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review R5: a confirmed FREEZE has no batch yet, and the page must track it.

    The executor is deliberately NOT run until after the reload, so the operation is
    genuinely still queued while the browser is restarted.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await page.click("#btn-confirm")

    # Queued, not finished: the page says it is waiting rather than offering a freeze.
    await page.wait_for_selector("#tracked-operation")
    waiting = await page.inner_text("#tracked-operation")
    assert "очереди" in waiting or "выполняется" in waiting, waiting
    operations = await operations_module.list_operations(session_maker, campaign_run_id=run_id)
    assert len(operations) == 1 and operations[0].batch_id is None

    # A refresh — the operator's F5, and the same thing a fresh login lands on.
    await page.reload()
    await page.wait_for_selector("#tracked-operation")
    assert len(await operations_module.list_operations(session_maker, campaign_run_id=run_id)) == 1

    # Now the worker runs, and the page follows to the batch it created.
    await _drain(session_maker)
    await page.wait_for_url(_MAILING_URL, timeout=20_000)
    batch_id = int(page.url.rstrip("/").rsplit("/", 1)[-1])
    snapshot = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
    assert snapshot.batch_id == batch_id
    # Exactly one freeze happened.
    assert len(await operations_module.list_operations(session_maker, batch_id=batch_id)) == 1
    assert_no_page_errors(page)


async def test_a_refused_freeze_is_shown_and_not_retried_silently(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review R5: the page reports a worker refusal rather than spinning forever."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)
    await page.wait_for_selector("#tracked-operation")

    # The audience changes under the confirmed plan, so the executor refuses it.
    async with session_maker() as session:
        from sqlalchemy import update

        from altegio_bot.models.models import CampaignRecipient

        await session.execute(
            update(CampaignRecipient).where(CampaignRecipient.campaign_run_id == run_id).values(status="excluded")
        )
        await session.commit()
    finished = await _drain(session_maker)
    assert finished is not None and finished.status == "refused"

    await page.wait_for_function(
        "() => { const el = document.querySelector('#tracked-operation');"
        " return el && el.innerText.includes('отказано'); }"
    )
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert_no_page_errors(page)


async def test_two_browser_tabs_confirming_one_offer_act_once(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    page,
    transports,
    ops_server,
):
    """Two real tabs, one offer, one effect."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))

    mutator = FakeMutator(create_sequence=[_ok(i) for i in range(count)])
    transports.use(reader=reader, mutator=mutator)

    other = await page.context.new_page()
    try:
        await other.goto(f"/ops/voucher-mailings/{batch_id}")
        for tab in (page, other):
            await tab.wait_for_selector("#btn-stage-create:not([disabled])")
            await tab.click("#btn-stage-create")
            await tab.wait_for_selector("#confirm-panel:not(.d-none)")
        # Both tabs press their own confirmation.
        # The first tab's confirmation lands first, so the second one is attempted
        # while an operation really is in flight — which is the race R1 is about.
        await _press_confirm(page)
        await _press_confirm(other)
        await _drain(session_maker)
        assert await _drain(session_maker) is None, "a second operation was queued"
    finally:
        await other.close()

    assert mutator.calls.count("create") == count
    creates = [
        entry
        for entry in await operations_module.list_operations(session_maker, batch_id=batch_id)
        if entry.stage == "create"
    ]
    assert len(creates) == 1, creates
    assert_no_page_errors(page)


async def test_a_terminal_stop_from_the_browser_offers_no_continuation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """§45.4. The stop an operator presses here ends this €10 mailing's execution.

    Supersedes ``test_stop_and_a_fresh_confirmation_from_the_browser``, whose whole
    point was that a fresh confirmation RESUMED the batch. That is the §43.6 rule the
    owner replaced for this contract; schemas 1 and 2 keep it, and the API suites
    cover the server's side of the refusal.

    What the page has to get right is the honesty: it says execution stopped, it does
    not say the issued vouchers were annulled or the money returned, and it keeps
    offering the two things that still work — reading and reconciling.
    """
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))

    # The press is guarded by a dialog that spells the terminality out. Accepting it
    # explicitly is the test: a browser that silently dismissed it would prove that
    # an operator can stop a mailing for good without being told.
    warnings: list[str] = []

    async def _accept(dialog):
        warnings.append(dialog.message)
        await dialog.accept()

    page.on("dialog", _accept)
    await page.wait_for_selector("#btn-stop:not([disabled])")
    assert "окончательно" in await page.inner_text("#btn-stop")
    await page.click("#btn-stop")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#stop-banner');"
        " return el && el.innerText.includes('окончательно'); }"
    )
    assert warnings and "окончательно" in warnings[0]
    # Said before the write, not after: what it stops, and what it does not do.
    assert "не аннулир" in warnings[0] and "возвра" in warnings[0]

    state = await ledger_module.stop_state(session_maker, batch_id=batch_id)
    assert state.active is True and state.terminal is True

    banner = await page.inner_text("#stop-banner")
    assert "не означает" in banner and "аннулированы" in banner
    # No stage is offered any more, and the stop cannot be pressed a second time.
    for stage in ("create", "pay", "deliver"):
        assert await page.get_attribute(f"#btn-stage-{stage}", "disabled") is not None
    assert await page.get_attribute("#btn-stop", "disabled") is not None
    # Reading the outside world back is still an operator action.
    assert await page.get_attribute("#btn-reconcile", "disabled") is None
    await page.click("#btn-reconcile")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area'); return el && el.innerText.trim().length > 0; }"
    )

    # Nothing was bought, and the executor has nothing to take.
    mutator = FakeMutator(create_sequence=[_ok(i) for i in range(count)])
    transports.use(reader=reader, mutator=mutator)
    assert await _drain(session_maker) is None
    assert mutator.calls == []
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    assert {item.status for item in snapshot.items} == {"planned"}
    assert (await ledger_module.stop_state(session_maker, batch_id=batch_id)).active is True
    assert_no_page_errors(page)


async def test_reconcile_and_an_allowed_refund_still_work_after_a_terminal_stop(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """§45.4. Stopping takes away spending, not access to what already happened.

    The batch is paid before the stop, so there is real money out there — which is
    exactly when an operator must still be able to read the outside world back and
    get one slot's money returned, from the same interface, with its own separate
    confirmation.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(
        reader=reader,
        mutator=FakeMutator(pay_sequence=[_ok(i) for i in range(count)], reader=reader, settles=settles),
    )
    await _run_stage_through_browser(page, session_maker, button="btn-stage-pay")
    await _wait_for_slots_text(page, "paid")

    page.on("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    await page.click("#btn-stop")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#stop-banner');"
        " return el && el.innerText.includes('окончательно'); }"
    )
    assert (await ledger_module.stop_state(session_maker, batch_id=batch_id)).terminal is True

    # Reconciliation: still an operator action, and it reopens nothing.
    transports.use(reader=reader)
    await page.click("#btn-reconcile")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area'); return el && el.innerText.trim().length > 0; }"
    )

    # One slot's money back, separately confirmed, through the same page.
    refunded = await marker_orders(session_maker, batch_id=batch_id, status="refunded")
    mutator = FakeMutator(refund=_ok(0), reader=reader, settles=refunded)
    transports.use(reader=reader, mutator=mutator)
    await page.wait_for_selector("#slots-table button[data-slot='1']")
    await page.click("#slots-table button[data-slot='1']")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)
    finished = await _drain(session_maker)
    assert finished is not None and finished.status == "completed", finished
    assert mutator.calls.count("refund") == 1
    await _wait_for_slots_text(page, "refunded")

    # And the stop is still terminal: no stage came back with the refund.
    state = await ledger_module.stop_state(session_maker, batch_id=batch_id)
    assert state.active is True and state.terminal is True
    for stage in ("create", "pay", "deliver"):
        assert await page.get_attribute(f"#btn-stage-{stage}", "disabled") is not None
    assert_no_page_errors(page)


async def test_a_reconcile_during_an_active_send_is_refused_in_the_browser(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    page,
    transports,
):
    """Review R2 from the operator's side: the button answers busy, not success."""
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))

    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(0)]))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(reader=reader, mutator=FakeMutator(pay_sequence=[_ok(0)], reader=reader, settles=settles))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-pay")

    # The send is confirmed and the operation is claimed but not finished, so a
    # stage is genuinely executing while the operator presses "Сверить".
    sender = FakeSender()
    transports.use(reader=reader, sender=sender)
    await page.wait_for_selector("#btn-stage-deliver:not([disabled])")
    await page.click("#btn-stage-deliver")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)
    claimed = await operations_module.claim_next_operation(session_maker, owner="busy-executor")
    assert claimed is not None

    await page.click("#btn-reconcile")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area'); return el && el.innerText.includes('недоступна'); }"
    )
    assert sender.calls == 0
    assert_no_page_errors(page)


async def test_unknown_then_reconcile_then_continue_in_the_browser(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    page,
    transports,
):
    """An ambiguous send halts the rest, the page says so, and the readback is offered."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(
        reader=reader,
        mutator=FakeMutator(pay_sequence=[_ok(i) for i in range(count)], reader=reader, settles=settles),
    )
    await _run_stage_through_browser(page, session_maker, button="btn-stage-pay")

    sender = FakeSender(outcomes=[unknown_outcome(), unknown_outcome()])
    transports.use(reader=reader, sender=sender)
    await _run_stage_through_browser(page, session_maker, button="btn-stage-deliver")

    await page.wait_for_function(
        "() => { const el = document.querySelector('#stop-banner'); return el && el.innerText.includes('сверка'); }"
    )
    # One send, and the second slot was never attempted.
    assert sender.calls == 1
    # The next stage is not offered while an outcome is in doubt.
    assert await page.is_disabled("#btn-stage-deliver")
    # The readback is.
    transports.use(reader=reader)
    await page.click("#btn-reconcile")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && (el.innerText.includes('выполнена') || el.innerText.includes('недоступна')); }"
    )
    assert_no_page_errors(page)


async def test_an_allowed_refund_names_its_client_and_runs_from_the_browser(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Reviews R6 and R7: the right rows offer a refund, and it says whose it is."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(
        reader=reader,
        mutator=FakeMutator(pay_sequence=[_ok(i) for i in range(count)], reader=reader, settles=settles),
    )
    await _run_stage_through_browser(page, session_maker, button="btn-stage-pay")

    await page.wait_for_selector("#slots-table button[data-slot='1']")
    refunded = await marker_orders(session_maker, batch_id=batch_id, status="refunded")
    mutator = FakeMutator(refund=_ok(0), reader=reader, settles=refunded)
    transports.use(reader=reader, mutator=mutator)

    await page.click("#slots-table button[data-slot='1']")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    summary = await page.inner_text("#confirm-summary")
    # The confirmation names the person, not only the ordinal (review R7).
    assert "Synthetic Production 1" in summary, summary
    await _press_confirm(page)
    finished = await _drain(session_maker)
    assert finished is not None and finished.status == "completed", finished
    assert mutator.calls.count("refund") == 1
    await _wait_for_slots_text(page, "refunded")
    # The refunded row no longer offers a refund; the other is untouched.
    assert await page.locator("#slots-table button[data-slot='1']").count() == 0
    assert_no_page_errors(page)


async def test_no_refund_is_offered_after_a_send_attempt(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    page,
    transports,
):
    """Review R6: the UI must not offer what the server forbids."""
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(0)]))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(reader=reader, mutator=FakeMutator(pay_sequence=[_ok(0)], reader=reader, settles=settles))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-pay")
    await page.wait_for_selector("#slots-table button[data-slot='1']")

    transports.use(reader=reader, sender=FakeSender())
    await _run_stage_through_browser(page, session_maker, button="btn-stage-deliver")
    await _wait_for_slots_text(page, "provider_accepted")
    assert await page.locator("#slots-table button[data-slot='1']").count() == 0
    assert_no_page_errors(page)


async def test_two_clients_with_the_same_name_stay_distinguishable(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review R7: identical names must still identify different preview rows."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    async with session_maker() as session:
        from sqlalchemy import update

        from altegio_bot.models.models import CampaignRecipient

        await session.execute(
            update(CampaignRecipient)
            .where(CampaignRecipient.campaign_run_id == run_id)
            .values(display_name="Анна <b>Иванова</b>")
        )
        await session.commit()
    transports.use(reader=reader)
    await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)

    await page.wait_for_selector("#slots-table")
    rows = page.locator("#slots-table tbody tr")
    assert await rows.count() == count
    links = await page.locator("#slots-table tbody tr td:nth-child(3)").all_inner_texts()
    # Same name, different preview rows — and the two are told apart by them.
    assert len(set(links)) == count, links
    # The angle brackets are text, not markup: nothing was injected.
    assert await page.locator("#slots-table b").count() == 0
    assert "Анна <b>Иванова</b>" in await page.inner_text("#slots-table")
    assert_no_page_errors(page)


async def test_two_previews_do_not_show_each_others_operations(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review R5: a page watching one preview is scoped to it."""
    run_a, reader_a = await _seed(session_maker, count=1)
    run_b, reader_b = await _seed(session_maker, count=1, offset=10)
    transports.use(reader=reader_a)
    batch_a = await _freeze_through_browser(page, session_maker, transports, run_id=run_a, count=1)

    # The second preview's own page, before it has any operation of its own.
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_b}")
    transports.use(reader=reader_b)
    scoped = await page.evaluate(
        "async (runId) => {"
        " const r = await fetch('/ops/voucher-mailings/api/status?preview_run_id=' + runId,"
        " {credentials: 'same-origin'});"
        " return await r.json(); }",
        run_b,
    )
    # Preview A's freeze must not appear here.
    assert scoped["operations"] == [], scoped["operations"]
    assert scoped["active_operation"] is None
    assert (scoped.get("batch") or {}).get("exists") is not True

    # And preview A's own page still shows its own.
    await page.goto(f"/ops/voucher-mailings/{batch_a}")
    await page.wait_for_selector("#operation-panel")
    own = await page.evaluate(
        "async (batchId) => {"
        " const r = await fetch('/ops/voucher-mailings/api/status?batch_id=' + batchId,"
        " {credentials: 'same-origin'});"
        " return await r.json(); }",
        batch_a,
    )
    assert [entry["stage"] for entry in own["operations"]] == ["freeze"]
    assert_no_page_errors(page)


async def test_a_closed_fence_blocks_the_buttons_and_says_why(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """With the fence shut the pages render, explain, and start nothing."""
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    from altegio_bot.settings import settings as live

    monkeypatch.setattr(live, "easyweek_voucher_production_mailing_enabled", False, raising=False)

    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    assert "voucher_production_disabled" in await page.inner_text("body")
    await page.click("#btn-load")
    await page.wait_for_selector("#alert-area .alert")
    assert await page.is_hidden("#freeze-panel")
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert await operations_module.list_operations(session_maker, campaign_run_id=run_id) == []
    assert_no_page_errors(page)


async def test_an_unauthenticated_browser_is_sent_to_the_login_form(
    session_maker, production_configuration, binding_key, executor_enabled, ops_server
):
    """No session, no pages — checked in a browser with no cookie at all."""
    try:
        from playwright.async_api import async_playwright
    except ImportError:  # pragma: no cover - the fixture already enforces this
        return
    async with async_playwright() as pw:
        browser = await pw.chromium.launch()
        try:
            context = await browser.new_context(base_url=ops_server)
            anonymous = await context.new_page()
            await anonymous.goto("/ops/voucher-mailings")
            assert "/ops/login" in anonymous.url, anonymous.url
            # And the API refuses rather than acting.
            answer = await anonymous.evaluate(
                "async () => {"
                " const r = await fetch('/ops/voucher-mailings/api/stop',"
                "  {method: 'POST', headers: {'Content-Type': 'application/json'},"
                "   body: JSON.stringify({batch_id: 1})});"
                " return r.status; }"
            )
            assert answer in (401, 403), answer
        finally:
            await browser.close()
    assert await operations_module.list_operations(session_maker) == []


async def test_concurrent_browser_confirmations_of_two_stages_do_not_overlap(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review R1 in a browser: a second stage cannot start while one is in flight."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))

    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    await page.wait_for_selector("#btn-stage-create:not([disabled])")
    await page.click("#btn-stage-create")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)

    # A second confirmation attempted through the page's own API, while the first
    # operation is still queued.
    refusal = await page.evaluate(
        "async (args) => {"
        " const plan = await fetch('/ops/voucher-mailings/api/plan',"
        "  {method: 'POST', credentials: 'same-origin',"
        "   headers: {'Content-Type': 'application/json', 'X-Ops-CSRF': CSRF},"
        "   body: JSON.stringify({stage: 'create', preview_run_id: args.run, batch_id: args.batch})});"
        " const offer = await plan.json();"
        " if (!offer.ready) return {stage: 'plan', reasons: offer.reasons};"
        " const confirm = await fetch('/ops/voucher-mailings/api/confirm',"
        "  {method: 'POST', credentials: 'same-origin',"
        "   headers: {'Content-Type': 'application/json', 'X-Ops-CSRF': CSRF},"
        "   body: JSON.stringify({approval_id: offer.approval.approval_id,"
        "     confirmed_count: offer.targets.stage_target_count,"
        "     confirmed_amount_minor: offer.targets.stage_amount_minor})});"
        " return {stage: 'confirm', status: confirm.status, body: await confirm.json()}; }",
        {"run": run_id, "batch": batch_id},
    )
    if refusal["stage"] == "confirm":
        assert refusal["status"] == 409, refusal
        assert "voucher_production_operation_in_flight" in refusal["body"]["reasons"]

    await _drain(session_maker)
    assert await _drain(session_maker) is None
    creates = [
        entry
        for entry in await operations_module.list_operations(session_maker, batch_id=batch_id)
        if entry.stage == "create"
    ]
    assert len(creates) == 1, creates
    assert_no_page_errors(page)


async def test_the_executor_runs_the_work_without_any_manual_exec(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review R4: a UI-confirmed stage is executed by the worker loop itself.

    Driven through ``run_worker`` — the deployed entrypoint's own loop — rather than a
    single hand-called pass, so what is proven is that the supervised service would
    pick the work up.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))

    mutator = FakeMutator(create_sequence=[_ok(i) for i in range(count)])
    transports.use(reader=reader, mutator=mutator)
    await page.wait_for_selector("#btn-stage-create:not([disabled])")
    await page.click("#btn-stage-create")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)

    stop_event = asyncio.Event()
    worker = asyncio.create_task(
        worker_module.run_worker(session_maker, owner="supervised", poll_sec=0.05, stop_event=stop_event)
    )
    try:
        await _wait_for_slots_text(page, "created")
    finally:
        stop_event.set()
        await asyncio.wait_for(worker, timeout=10)

    assert mutator.calls.count("create") == count
    assert_no_page_errors(page)


# ===========================================================================
# F1 — the composition and the plan answer are different payloads
# ===========================================================================


async def _composition_on_screen(page) -> dict[str, object]:
    """What the composition panel is telling the operator, right now."""
    return {
        "period": (await page.inner_text("#c-period")).strip(),
        "count": (await page.inner_text("#c-count")).strip(),
        "total": (await page.inner_text("#c-total")).strip(),
        "rows": await page.locator("#composition-table tbody tr").count(),
    }


async def test_the_composition_survives_preparing_the_confirmation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review F1, exactly as reported.

    The reviewed page passed the ``/api/plan`` answer — a stage offer — to the
    composition renderer, which reads top-level fields that payload does not have. So
    the moment the operator pressed "Проверить и зафиксировать", the list they had
    just read was repainted as 0 recipients, 0,00 €, "—" and "Состав пуст", while the
    confirmation dialog beside it still said two recipients and 30 €.

    The composition is therefore read BEFORE and AFTER the dialog appears and has to
    be the same both times, which is the assertion the earlier browser tests were
    missing: they checked the panel before pressing and never looked again.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")

    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    before = await _composition_on_screen(page)
    assert before["rows"] == count
    assert before["count"] == str(count)
    assert "20.00" in str(before["total"]), before
    assert "2026-08-01..2026-08-31" in str(before["period"]), before

    euro = f"{count * 1000 / 100:.2f}"
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", euro)
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")

    after = await _composition_on_screen(page)
    assert after == before, f"the composition changed while the confirmation was prepared: {before} -> {after}"
    # And the two panels agree, which is the whole point: the dialog's numbers are
    # the plan's, the table's are the composition's, and they are the same numbers.
    summary = await page.inner_text("#confirm-summary")
    assert str(count) in summary and euro in summary, summary
    assert await page.is_hidden("#composition-stale")
    assert_no_page_errors(page)


async def test_a_refused_plan_marks_the_composition_instead_of_zeroing_it(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """A refusal does not become an empty audience, and does not become a freeze.

    Two things have to be true at once: the list stays on screen with its real
    numbers, and it stops counting as current — because a refused freeze plan cannot
    say whether the operator miscounted or the preview changed underneath them.
    """
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    before = await _composition_on_screen(page)

    # One recipient too many.
    await page.fill("#f-count", str(count + 1))
    await page.fill("#f-euro", f"{(count + 1) * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#composition-stale")

    assert await _composition_on_screen(page) == before, "a refusal repainted the composition"
    assert await page.is_hidden("#confirm-panel")

    # And the stale list cannot be frozen on: the numbers mean nothing until the
    # audience is proven again.
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Сначала проверьте состав'); }"
    )
    assert await page.is_hidden("#confirm-panel")

    # Nothing was created by any of it.
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert await operations_module.list_operations(session_maker, campaign_run_id=run_id) == []

    # Re-checking the list clears the mark and the right numbers then arm the step.
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-stale", state="hidden")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert_no_page_errors(page)


async def test_a_voucher_settings_refusal_keeps_the_checked_composition(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Preview #48, in a browser: five recipients, €50, and a product refusal.

    The reported case. The server confirmed the audience and the money and then
    refused to prepare the freeze, because the live voucher product did not pass
    its check. The page answered with the bare code
    ``voucher_production_baseline_drift`` and marked the list it had just proven as
    stale — so the operator was told to re-read the whole audience to clear a
    setting in EasyWeek, which re-reading cannot clear.

    What is asserted here is the whole operator path: the refusal names WHICH
    voucher setting failed, the proven list and sum stay proven, nothing is armed
    and nothing is written, and once the cause is gone the step can be prepared
    again without re-checking the composition.

    Two things about the wording are asserted because they are easy to get wrong.
    A named setting is reported as a REQUIREMENT, not as a reading: the page is
    never given the observed values, and the counters' own name covers an absent
    count, a fractional one, a zero and two counts that disagree, so "they do not
    match" would be a guess. And a product that could not be READ names nothing
    and asks for the step to be prepared again, because there is no setting for an
    operator to correct and the next read may well succeed.

    The grown catalogue the later attempts read is a SYNTHETIC size, picked only
    because it is larger than the pin; no count was recorded from the preview. What
    the positive half says is that the pinned size is no longer a condition of this
    path, whatever the live number happens to be.
    """
    count = 5
    run_id, reader = await _seed(session_maker, count=count)
    # A real product edit, and the one §45.1 records as actually observed in this
    # workspace: the product stopped being single-charge. Not a counter, so it
    # refuses both before and after this change.
    reader.template = template_payload(is_single_charge=False)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")

    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    checked = await _composition_on_screen(page)
    assert checked["rows"] == count
    assert checked["count"] == str(count)
    assert "50.00" in str(checked["total"]), checked

    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", "50.00")
    await page.click("#btn-plan-freeze")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('настройки ваучера'); }"
    )

    # The message is about the VOUCHER, by the server's own field name, and it says
    # what the operator does next — which is not "check the list again".
    told = await page.inner_text("#alert-area")
    assert "is_single_charge" in told, told
    assert "одноразовое списание" in told, told
    assert "состав перепроверять не нужно" in told, told
    assert "Список и сумма остаются проверенными" in told, told

    # The list is still the proven one, and it is not marked stale.
    assert await _composition_on_screen(page) == checked
    assert await page.is_hidden("#composition-stale")
    # A proven list is still not an authorisation: nothing is armed.
    assert await page.is_hidden("#confirm-panel")

    # And nothing was written: no approval, no batch, no operation.
    async with session_maker() as session:
        assert (await session.scalars(select(EasyWeekVoucherProductionApproval))).all() == []
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert await operations_module.list_operations(session_maker, campaign_run_id=run_id) == []

    # A counter the check cannot accept — two sizes that disagree. Pressed without
    # re-reading the composition, as every attempt in this test is.
    reader.template = template_payload(services_count=5, all_services_count=7)
    await page.click("#btn-plan-freeze")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('счётчики услуг'); }"
    )
    told = await page.inner_text("#alert-area")
    # The requirement, by name, with no claim about what the two counts were: this
    # one code also covers an absent, fractional or zero count.
    assert "services_count_vs_all_services_count" in told, told
    assert "требуются целые значения больше нуля, равные между собой" in told, told
    assert "не совпада" not in told, told
    # Neither observed count is quoted back, because the page is never given any.
    assert "5" not in told and "7" not in told, told
    assert "Список и сумма остаются проверенными" in told, told
    assert await _composition_on_screen(page) == checked
    assert await page.is_hidden("#composition-stale")
    assert await page.is_hidden("#confirm-panel")

    # The product could not be READ at all. Nothing is named, and what the operator
    # is asked for is another attempt at the step — not a fix they cannot make.
    reader.template = RuntimeError("EasyWeek did not answer")
    await page.click("#btn-plan-freeze")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('не удалось проверить'); }"
    )
    told = await page.inner_text("#alert-area")
    assert "Настройки ваучера не удалось проверить" in told, told
    assert "Повторите подготовку шага" in told, told
    assert "Список и сумма остаются проверенными" in told, told
    # Nothing is named and nothing is blamed: no field name, and no demand to go
    # and correct a setting nobody was shown to have broken.
    assert "is_single_charge" not in told and "services_count" not in told, told
    assert "Исправьте настройки ваучера" not in told, told
    assert await _composition_on_screen(page) == checked
    assert await page.is_hidden("#composition-stale")
    assert await page.is_hidden("#confirm-panel")
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False

    # The administrator fixed the product in EasyWeek. The catalogue it reads back
    # is a SYNTHETIC grown one, which the old pinned baseline would still have
    # refused; the number itself carries no meaning beyond being bigger than the pin.
    reader.template = template_payload(services_count=47, all_services_count=47)

    # Pressed WITHOUT re-reading the composition, which is the point of the fix.
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    summary = await page.inner_text("#confirm-summary")
    assert str(count) in summary and "50.00" in summary, summary
    assert await _composition_on_screen(page) == checked
    assert await page.is_hidden("#composition-stale")
    # Preparing is still not freezing: the batch appears only after a confirmation.
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False

    # A MIXED refusal keeps the older protection, unchanged. The product drifts
    # again AND the approved Meta template is no longer approved, so the product is
    # not the only thing that failed — and a reason code cannot say what the others
    # were about. The stated numbers stay correct here deliberately: the audience
    # itself is re-proved, so what makes this stale is the second reason and
    # nothing else.
    reader.template = template_payload(is_single_charge=False)
    reader.meta_templates = [meta_template(status="REJECTED")]
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#composition-stale")
    assert await page.is_hidden("#confirm-panel")
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert_no_page_errors(page)


async def test_a_composition_that_changed_after_the_check_is_not_confirmable(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """A swap keeps the count and the money identical, so the digest decides.

    One recipient excluded and another admitted leaves "3 people, 45 €" true, the
    operator's typed numbers correct and the plan ready — while the list on screen
    names somebody who is no longer in it. Numbers cannot catch that; the composition
    digest the plan re-proved can.
    """
    count = 3
    run_id, recipient_ids = await seed_production_preview(session_maker, count=count + 1)
    await seed_template_and_sender(session_maker)
    reader = FakeReader(indices=list(range(count + 1)))
    transports.use(reader=reader)

    async def include(ids: list[int], *, status: str) -> None:
        async with session_maker() as session:
            from sqlalchemy import update

            from altegio_bot.models.models import CampaignRecipient

            await session.execute(update(CampaignRecipient).where(CampaignRecipient.id.in_(ids)).values(status=status))
            await session.commit()

    # Three of the four are in the mailing when the operator looks.
    await include([recipient_ids[-1]], status="excluded")
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    shown = await _composition_on_screen(page)
    assert shown["rows"] == count and shown["count"] == str(count), shown

    # Now the first is dropped and the fourth admitted: three people and 45 € are
    # still both true, so the operator's typed numbers will match a ready plan.
    await include([recipient_ids[0]], status="excluded")
    await include([recipient_ids[-1]], status="candidate")

    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#composition-stale")

    assert await page.is_hidden("#confirm-panel")
    assert await _composition_on_screen(page) == shown, "the stale list was repainted as the new one"
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert_no_page_errors(page)


# ===========================================================================
# F2 — the page restores itself from the server
# ===========================================================================


async def _confirm_a_freeze(page, session_maker, *, run_id: int, count: int) -> None:
    """Everything up to and including the confirmation, with nothing drained."""
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)
    await page.wait_for_selector("#tracked-operation")


async def test_a_queued_freeze_is_found_by_a_tab_that_stored_nothing(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, ops_server
):
    """Review F2, cases 1 and 2.

    A new tab has its own empty sessionStorage, and so does a fresh login. The
    reviewed page resumed only from that store, so both of them showed a preview with
    a confirmed, queued FREEZE as a mailing nobody had started — and would have
    offered a second freeze.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await _confirm_a_freeze(page, session_maker, run_id=run_id, count=count)
    queued = await operations_module.list_operations(session_maker, campaign_run_id=run_id)
    assert len(queued) == 1 and queued[0].batch_id is None

    # Case 1: a tab whose sessionStorage is emptied before any page script runs, so
    # the only possible source of what it shows is the server.
    other = await tab_with_no_cache(page, ops_server)
    try:
        await other.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
        await other.wait_for_selector("#tracked-operation")
        shown = await other.inner_text("#tracked-operation")
        assert "очереди" in shown or "выполняется" in shown, shown
        assert_no_page_errors(other)
    finally:
        await other.context.close()

    # Case 2: a fresh login, in a context that was never on this page at all.
    relogged = await tab_with_no_cache(page, ops_server)
    try:
        await relogged.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
        await relogged.wait_for_selector("#tracked-operation")
        assert "очереди" in await relogged.inner_text("#tracked-operation")
        # Still one operation: watching is a read.
        assert len(await operations_module.list_operations(session_maker, campaign_run_id=run_id)) == 1

        # The executor runs, and the tab that stored nothing follows to the batch.
        await _drain(session_maker)
        await relogged.wait_for_url(_MAILING_URL, timeout=20_000)
        batch_id = int(relogged.url.rstrip("/").rsplit("/", 1)[-1])
        snapshot = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
        assert snapshot.batch_id == batch_id
        assert len(await operations_module.list_operations(session_maker, batch_id=batch_id)) == 1
        assert_no_page_errors(relogged)
    finally:
        await relogged.context.close()


async def test_a_lost_confirm_answer_is_resolved_from_the_server(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review F2, case 3: the request is carried out, the answer never arrives.

    The route lets the POST reach the server and then drops the response, so the
    operation really is committed while the browser sees a failed fetch. The page must
    not press again, must not report that nothing happened, and must find the
    operation that exists.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)

    async def swallow_the_answer(route):
        await route.fetch()
        await route.abort()

    await page.route("**/api/confirm", swallow_the_answer)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)

    # It says the answer was lost, and that it is not confirming again.
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Ответ не получен'); }"
    )
    # ...and then shows the operation the server actually has.
    await page.wait_for_selector("#tracked-operation")
    committed = await operations_module.list_operations(session_maker, campaign_run_id=run_id)
    assert len(committed) == 1, committed

    # Reopening is the same answer, not a second freeze.
    await page.unroute("**/api/confirm")
    await page.reload()
    await page.wait_for_selector("#tracked-operation")
    assert len(await operations_module.list_operations(session_maker, campaign_run_id=run_id)) == 1

    await _drain(session_maker)
    await page.wait_for_url(_MAILING_URL, timeout=20_000)
    batch_id = int(page.url.rstrip("/").rsplit("/", 1)[-1])
    assert len(await operations_module.list_operations(session_maker, batch_id=batch_id)) == 1
    assert await _drain(session_maker) is None, "a second freeze was queued"
    assert (await ledger_module.load(session_maker, batch_id=batch_id)).recipient_count == count
    assert_no_page_errors(page)


async def test_a_failing_read_is_shown_as_a_lost_connection_and_recovers(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review F2, case 4: a temporary read failure must not end the watch.

    The reviewed code returned silently when the fetch threw or the body would not
    parse, which stopped the polling for good — the screen then looked like a mailing
    nobody had started while a confirmed stage was running on the server.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)

    failures = {"left": 2}

    async def flaky(route):
        if failures["left"] > 0:
            failures["left"] -= 1
            await route.abort()
            return
        await route.continue_()

    await page.route("**/api/operation*", flaky)
    # Deliberately NOT _confirm_a_freeze: that helper waits for the operation to be
    # on screen, which would swallow the very phase under test.
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)

    # Not knowing is its own state, and it is not "nothing is happening".
    await page.wait_for_selector("#operation-unreachable")
    assert "Связь" in await page.inner_text("#operation-unreachable")
    assert len(await operations_module.list_operations(session_maker, campaign_run_id=run_id)) == 1

    # The reads start working again and the watch picks the operation back up.
    await page.wait_for_selector("#tracked-operation")
    assert failures["left"] == 0
    await _drain(session_maker)
    await page.wait_for_url(_MAILING_URL, timeout=20_000)
    batch_id = int(page.url.rstrip("/").rsplit("/", 1)[-1])
    assert len(await operations_module.list_operations(session_maker, batch_id=batch_id)) == 1
    assert_no_page_errors(page)


async def test_a_refusal_is_still_there_when_the_operator_comes_back(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, ops_server
):
    """Review F2, case 5: a refused freeze is visible from a tab that stored nothing."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await _confirm_a_freeze(page, session_maker, run_id=run_id, count=count)

    # The audience changes under the confirmed plan, so the executor refuses it.
    async with session_maker() as session:
        from sqlalchemy import update

        from altegio_bot.models.models import CampaignRecipient

        await session.execute(
            update(CampaignRecipient).where(CampaignRecipient.campaign_run_id == run_id).values(status="excluded")
        )
        await session.commit()
    finished = await _drain(session_maker)
    assert finished is not None and finished.status == "refused"

    other = await tab_with_no_cache(page, ops_server)
    try:
        await other.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
        await other.wait_for_function(
            "() => { const el = document.querySelector('#tracked-operation');"
            " return el && el.innerText.includes('отказано'); }"
        )
        assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
        assert_no_page_errors(other)
    finally:
        await other.context.close()


async def test_a_batch_created_while_nobody_watched_opens_its_own_page(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, ops_server
):
    """Review F2, case 7: the freeze finished before the operator came back."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await _confirm_a_freeze(page, session_maker, run_id=run_id, count=count)
    await _drain(session_maker)
    snapshot = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
    assert snapshot.exists and snapshot.batch_id is not None

    other = await tab_with_no_cache(page, ops_server)
    try:
        await other.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
        await other.wait_for_url(_MAILING_URL, timeout=20_000)
        assert other.url.rstrip("/").endswith(f"/{snapshot.batch_id}")
        # Arriving at the mailing is not a new freeze.
        assert len(await operations_module.list_operations(session_maker, batch_id=snapshot.batch_id)) == 1
        assert_no_page_errors(other)
    finally:
        await other.context.close()


async def test_another_previews_page_never_shows_this_operation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review F2, case 6, now that the restore comes from the server.

    The resume is scoped by preview, so the preview next door stays empty — and a
    cached id belonging to another preview is dropped rather than displayed.
    """
    count = 1
    run_a, reader_a = await _seed(session_maker, count=count)
    run_b, _reader_b = await _seed(session_maker, count=count, offset=10)
    transports.use(reader=reader_a)
    await _confirm_a_freeze(page, session_maker, run_id=run_a, count=count)
    mine = await operations_module.list_operations(session_maker, campaign_run_id=run_a)
    assert len(mine) == 1

    other = watch_for_errors(await page.context.new_page())
    try:
        # Plant preview A's operation id in preview B's cache slot — the only way a
        # cache could ever cross previews — and then open preview B.
        await other.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_b}")
        await other.evaluate(
            "(args) => window.sessionStorage.setItem('ew-voucher-op-' + args.run, String(args.id))",
            {"run": run_b, "id": mine[0].id},
        )
        await other.reload()
        # The planted id is DROPPED rather than displayed, because the server — not the
        # store — decides what this preview has.
        await other.wait_for_function(
            "(run) => window.sessionStorage.getItem('ew-voucher-op-' + run) === null",
            arg=run_b,
        )
        assert await other.is_hidden("#tracked-operation")
        assert await other.is_hidden("#operation-unreachable")
        assert_no_page_errors(other)
    finally:
        await other.close()


# ===========================================================================
# An undecided result is neither an absent operation nor a refusal
# ===========================================================================
#
# The last review finding: everything that could not be read was being reported as
# something that HAD been read. A database error answered 200 with an empty snapshot,
# so a page reloading during the hiccup concluded there was no operation and threw
# away the id of a freeze that was queued in that very database; and a 502, a
# truncated body or an incomplete envelope reached the confirmation as
# "Отказ: неизвестно" — a refusal nobody had issued, about a stage that had in fact
# been committed.
#
# The substitutions below are made at the test boundary only: the runner's status read
# is replaced with one that raises, and the confirmation's RESPONSE is replaced after
# the real request has reached the real server. Every operator action, and everything
# asserted about what they see, goes through the browser.


@contextlib.contextmanager
def _status_read_broken():
    """A database that cannot answer the status read, for the length of the block.

    Substituted at the runner seam and restored by hand rather than through
    ``monkeypatch.undo()``: that would also undo what the fixtures patched for this
    test — the session factory the in-process app uses, and the production
    configuration — and the page would then be looking at a different world rather
    than at a database that had recovered.
    """
    from sqlalchemy.exc import OperationalError

    async def boom(*_args, **_kwargs):
        raise OperationalError("SELECT 1", {}, Exception("connection reset"))

    original = production_runner.run_status
    production_runner.run_status = boom
    try:
        yield
    finally:
        production_runner.run_status = original


async def _confirm_answer_replaced_by(page, replacement) -> dict[str, int]:
    """Let the confirmation reach the server, then hand the browser *replacement*.

    ``route.fetch()`` performs the real request — same cookie, same CSRF header, same
    body — so the operation really is committed. Only the answer is substituted, which
    is exactly the failure being reproduced: the work happened and the browser cannot
    tell.
    """
    seen = {"posts": 0}

    async def handler(route):
        seen["posts"] += 1
        await route.fetch()
        await route.fulfill(**replacement)

    await page.route("**/api/confirm", handler)
    return seen


async def _freeze_up_to_the_confirmation(page, *, run_id: int, count: int) -> None:
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")


async def _unconfirmed_result_is_shown(page) -> None:
    """The page says the result is unknown — never that it was refused."""
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Результат не подтверждён'); }"
    )
    assert "Отказ" not in await page.inner_text("#alert-area")


async def _one_operation_recovered_and_finished(page, session_maker, *, run_id: int, count: int, seen) -> None:
    """One confirm, one operation, found by a READ, and the right batch afterwards."""
    await page.wait_for_selector("#tracked-operation")
    assert seen["posts"] == 1, f"the confirmation was sent {seen['posts']} times"
    operations = await operations_module.list_operations(session_maker, campaign_run_id=run_id)
    assert len(operations) == 1, operations

    await page.unroute("**/api/confirm")
    await _drain(session_maker)
    await page.wait_for_url(_MAILING_URL, timeout=20_000)
    batch_id = int(page.url.rstrip("/").rsplit("/", 1)[-1])
    snapshot = await ledger_module.load(session_maker, batch_id=batch_id)
    assert snapshot.recipient_count == count
    assert len(await operations_module.list_operations(session_maker, batch_id=batch_id)) == 1
    # Nothing was queued a second time, so nothing can reach EasyWeek or Meta twice.
    assert await _drain(session_maker) is None, "a second operation was queued"
    assert_no_page_errors(page)


async def test_an_unreadable_status_is_not_an_absent_operation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, ops_server
):
    """Scenario A: a queued FREEZE, and the status read fails.

    The reviewed endpoint answered 200 with empty ``batch`` and ``operations``, which a
    page cannot tell from "this preview has nothing" — so it cleared its tracking and
    showed an empty panel while the operation sat in the database.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    quiet_run_id, _quiet_reader = await _seed(session_maker, count=1, offset=30)
    transports.use(reader=reader)
    await _freeze_up_to_the_confirmation(page, run_id=run_id, count=count)
    await _press_confirm(page)
    await page.wait_for_selector("#tracked-operation")
    assert len(await operations_module.list_operations(session_maker, campaign_run_id=run_id)) == 1

    with _status_read_broken():
        # A tab with nothing of its own cannot know the id, and must not pretend to
        # know that there is none.
        blind = await tab_with_no_cache(page, ops_server)
        try:
            await blind.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
            await blind.wait_for_selector("#operation-unreachable")
            assert await blind.is_hidden("#tracked-operation")
            assert_no_page_errors(blind)
        finally:
            await blind.context.close()
        # The operation is exactly where it was.
        assert len(await operations_module.list_operations(session_maker, campaign_run_id=run_id)) == 1

        # The tab that does know the id keeps it, and finds the same operation again.
        await page.reload()
        await page.wait_for_selector("#tracked-operation")
        assert "очереди" in await page.inner_text("#tracked-operation")
        kept = await page.evaluate("(run) => window.sessionStorage.getItem('ew-voucher-op-' + run)", run_id)
        assert kept is not None and int(kept) > 0, "the known operation id was thrown away"

    # The database comes back: the same operation, then its batch.
    await page.reload()
    await page.wait_for_selector("#tracked-operation")
    await _drain(session_maker)
    await page.wait_for_url(_MAILING_URL, timeout=20_000)
    batch_id = int(page.url.rstrip("/").rsplit("/", 1)[-1])
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).batch_id == batch_id
    assert len(await operations_module.list_operations(session_maker, batch_id=batch_id)) == 1

    # And a genuinely empty preview still reads as empty — unavailability and absence
    # are two different answers, not one.
    empty = await tab_with_no_cache(page, ops_server)
    try:
        await empty.goto(f"/ops/voucher-mailings/prepare?preview_run_id={quiet_run_id}")
        await empty.wait_for_selector("#composition-panel")
        await empty.wait_for_function(
            "(run) => window.sessionStorage.getItem('ew-voucher-op-' + run) === null",
            arg=quiet_run_id,
        )
        assert await empty.is_hidden("#tracked-operation")
        assert await empty.is_hidden("#operation-unreachable")
        assert_no_page_errors(empty)
    finally:
        await empty.context.close()
    assert_no_page_errors(page)


async def test_a_502_page_in_place_of_a_confirm_answer_is_not_a_refusal(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Scenario B: the operation is committed and the browser is handed 502 HTML."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    seen = await _confirm_answer_replaced_by(
        page,
        {
            "status": 502,
            "content_type": "text/html",
            "body": "<html><head><title>502</title></head><body>Bad Gateway</body></html>",
        },
    )
    await _freeze_up_to_the_confirmation(page, run_id=run_id, count=count)
    await _press_confirm(page)

    await _unconfirmed_result_is_shown(page)
    await _one_operation_recovered_and_finished(page, session_maker, run_id=run_id, count=count, seen=seen)


async def test_a_truncated_confirm_answer_is_not_a_refusal(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Scenario C: HTTP 200, and a JSON body that stops in the middle."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    seen = await _confirm_answer_replaced_by(
        page,
        {
            "status": 200,
            "content_type": "application/json",
            "body": '{"accepted": true, "created": true, "operation": {"operation_id"',
        },
    )
    await _freeze_up_to_the_confirmation(page, run_id=run_id, count=count)
    await _press_confirm(page)

    await _unconfirmed_result_is_shown(page)
    await _one_operation_recovered_and_finished(page, session_maker, run_id=run_id, count=count, seen=seen)


async def test_an_incomplete_success_envelope_is_not_believed_either_way(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Scenario D: valid JSON, ``accepted: true``, and no operation to point at.

    Neither a refusal nor a success: there is no operation id in it, so the page has
    nothing to watch and must go and read what exists rather than guess which.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    seen = await _confirm_answer_replaced_by(
        page,
        {
            "status": 200,
            "content_type": "application/json",
            "body": '{"accepted": true, "created": true, "reasons": [], "operation": {"stage": "freeze"}}',
        },
    )
    await _freeze_up_to_the_confirmation(page, run_id=run_id, count=count)
    await _press_confirm(page)

    await _unconfirmed_result_is_shown(page)
    await _one_operation_recovered_and_finished(page, session_maker, run_id=run_id, count=count, seen=seen)


async def test_a_real_refusal_is_still_reported_as_a_refusal(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """The other half of the distinction, and the one it must not swallow.

    The refusal here is the server's own: the confirmation's REQUEST is altered so it
    states a count the approval does not authorise, and the real
    :func:`confirm_stage` refuses it with its own reason. Nothing is faked about the
    answer — and nothing must be created.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)

    async def miscount(route):
        import json as json_module

        payload = json_module.loads(route.request.post_data or "{}")
        payload["confirmed_count"] = int(payload.get("confirmed_count") or 0) + 1
        await route.continue_(post_data=json_module.dumps(payload))

    await page.route("**/api/confirm", miscount)
    await _freeze_up_to_the_confirmation(page, run_id=run_id, count=count)
    await _press_confirm(page)

    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area'); return el && el.innerText.includes('Отказ'); }"
    )
    shown = await page.inner_text("#alert-area")
    assert "voucher_production_approval_count_unconfirmed" in shown, shown
    assert "не подтверждён" not in shown, shown
    # A refusal creates nothing, and leaves nothing to watch.
    assert await operations_module.list_operations(session_maker, campaign_run_id=run_id) == []
    assert (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists is False
    assert await page.is_hidden("#tracked-operation")
    assert_no_page_errors(page)


async def test_a_status_error_does_not_blank_a_mailings_progress(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """The mailing page keeps what was proven when the next read fails.

    Repainting from an unavailable answer would empty the slots table and zero the
    delivery counters of a mailing that is running — the same confusion as scenario A,
    on the screen where the money is.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=count)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    mutator = FakeMutator(create_sequence=[_ok(i) for i in range(count)])
    transports.use(reader=reader, mutator=mutator)
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    await _wait_for_slots_text(page, "created")
    rows_before = await page.locator("#slots-table tbody tr").count()
    assert rows_before == count

    with _status_read_broken():
        await page.wait_for_selector("#status-unavailable")

        # The progress is still the progress.
        assert await page.locator("#slots-table tbody tr").count() == rows_before
        assert "created" in await page.inner_text("#slots-table")
        assert "Получателей нет" not in await page.inner_text("#slots-panel")

    # And it repaints again once the read works.
    await page.wait_for_selector("#status-unavailable", state="hidden")
    assert await page.locator("#slots-table tbody tr").count() == rows_before
    assert mutator.calls.count("create") == count
    assert_no_page_errors(page)


async def test_operator_adds_checked_subset_to_earned_preview_and_delivers_mixed_mailing(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    page,
    transports,
    monkeypatch,
):
    """Paste → read results → explicit subset → four stage confirmations, all in UI."""
    from sqlalchemy import func, select

    import altegio_bot.ops.voucher_mailing as voucher_ops
    from altegio_bot.models.models import CampaignRecipient, Client
    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_mixed_ui_fixtures import MixedReader as HistoricalMixedReader
    from altegio_bot.tests.easyweek_voucher_mixed_ui_fixtures import seed_mixed_editor
    from altegio_bot.tests.easyweek_voucher_production_fixtures import CUSTOMER_UUIDS, PHONES

    monkeypatch.setattr(settings, "easyweek_allowed_service_categories", '["Wimpernverlängerung"]')
    run_id, earned_id = await seed_mixed_editor(session_maker)

    class MixedReader(HistoricalMixedReader, FakeReader):
        """Reuse mixed audience proof with the explicit new product reader."""

    await seed_template_and_sender(session_maker)
    reader = MixedReader(count=3)
    # Third contact's malformed history is never interpreted as empty.
    reader.history[CUSTOMER_UUIDS[2]] = {"data": [], "meta": {"total": 0}}
    transports.use(reader=reader)
    monkeypatch.setattr(voucher_ops, "EasyWeekClient", lambda: reader)
    await page.goto(f"/ops/campaigns/{run_id}")
    assert "Automatic: 1" in await page.inner_text("#preview-basis-counts")
    async with session_maker() as session:
        initial_client_count = await session.scalar(select(func.count()).select_from(Client))
    await page.fill("#bulk-phones", "\n".join([PHONES[0], PHONES[1], PHONES[1], PHONES[2]]))
    await page.check("#bulk-altegio")
    await page.check("#bulk-karlsruhe")
    await page.click("#bulk-check")
    await page.wait_for_selector("#bulk-result-table")
    results = await page.inner_text("#bulk-result-table")
    assert "Можно добавить" in results and "Уже присутствует" in results and "Повтор строки" in results
    assert "Историю EasyWeek не удалось доказать" in results
    assert await page.is_disabled("#bulk-confirm")
    async with session_maker() as session:
        assert await session.scalar(select(func.count()).select_from(Client)) == initial_client_count
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 1
    await page.check("#bulk-subset-confirmed")
    await page.click("#bulk-confirm")
    await page.wait_for_function("document.querySelector('#bulk-status').innerText.includes('Состав добавлен: 1')")
    await page.reload()
    assert await page.is_hidden("#bulk-confirm-panel")
    assert "manual: 1" in await page.inner_text("#preview-basis-counts")
    async with session_maker() as session:
        earned = await session.get(CampaignRecipient, earned_id)
        assert earned.recipient_basis == "earned_first_visit"
        assert earned.source_booking_uuid is not None
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 2

    # Navigate by the page's actual action; do not hand-copy ids into the mailing URL.
    await page.click("#preview-vouchers-link")
    await page.wait_for_url(re.compile(r"/ops/voucher-mailings/prepare\?preview_run_id=\d+$"))
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    assert (await page.inner_text("#c-count")).strip() == "2"
    composition_text = await page.inner_text("#composition-table")
    assert "доказанный первый визит" in composition_text and "заявление о визите Altegio" in composition_text
    await page.fill("#f-count", "2")
    await page.fill("#f-euro", "20.00")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)
    await page.wait_for_selector("#tracked-operation")
    await _drain(session_maker)
    await page.wait_for_url(_MAILING_URL, timeout=20_000)
    batch_id = int(page.url.rstrip("/").rsplit("/", 1)[-1])
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(0), _ok(1)]))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    await _wait_for_slots_text(page, "created")
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(reader=reader, mutator=FakeMutator(pay_sequence=[_ok(0), _ok(1)], reader=reader, settles=settles))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-pay")
    await _wait_for_slots_text(page, "paid")
    sender = FakeSender()
    transports.use(reader=reader, sender=sender)
    await _run_stage_through_browser(page, session_maker, button="btn-stage-deliver")
    await _wait_for_slots_text(page, "provider_accepted")
    assert sender.calls == 2
    await page.reload()
    await _wait_for_slots_text(page, "provider_accepted")
    assert sender.calls == 2
    delivery = await page.inner_text("#delivery-panel")
    assert "Meta приняла" in delivery and "Прочитано" in delivery and "0 из" in delivery
    assert_no_page_errors(page)


async def test_the_browser_states_the_terms_and_claims_no_proof_of_its_own(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """§45.4, in the operator's real browser, on the real default guard.

    Supersedes ``test_the_browser_refuses_to_issue_a_voucher_it_could_not_deliver``.
    That test's refusal is the one the owner removed, so it could not simply be
    reworded — what it protected is kept and asserted here instead: the terms an
    operator reads before buying, the honest arithmetic on the confirmation, and the
    page never claiming a proof this application does not perform.

    Nothing is bought: the confirmation is cancelled rather than approved, which is
    also the proof that reaching it is not itself an effect.
    """
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=1)
    terms = await page.inner_text(".voucher-terms")
    assert "10 EUR" in terms
    assert "календарный месяц с активации" in terms
    assert "не с получения WhatsApp" in terms
    assert "10 €" in await page.inner_text("pre")
    body = await page.inner_text("body")
    assert "kitilash_ka_new_client_voucher_10eur_v2" in body
    # Who answers for the term, said out loud — and no fictional proof anywhere.
    assert "Срок действия и погашение контролируются EasyWeek" in body
    assert "не подтверждает дату активации" in body
    assert "voucher_production_validity_capability_unproven" not in await page.content()
    assert "issued_validity_capability_proven" not in await page.content()
    assert "issued_validity_proven" not in await page.content()

    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    # A mutator is installed so a create that DID happen would show in its call list
    # rather than failing for want of a transport.
    mutator = FakeMutator(create_sequence=[_ok(0)])
    transports.use(reader=reader, mutator=mutator)
    await page.wait_for_selector("#btn-stage-create:not([disabled])")
    await page.click("#btn-stage-create")
    # The step an operator may now take, with the money it commits spelled out.
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    assert "10.00 €" in await page.inner_text("#confirm-summary")
    await page.click("text=Отмена")
    await page.wait_for_selector("#confirm-panel.d-none", state="attached")

    # Cancelled, so nothing was bought and nothing needs reconciling.
    assert mutator.create_calls == [] and mutator.pay_calls == []
    snapshot = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
    assert snapshot.items[0].status == "planned"
    assert snapshot.items[0].send_attempt_count == 0
    assert not snapshot.halted and not snapshot.reconciliation_required
    assert_no_page_errors(page)


async def test_a_voucher_easyweek_calls_expired_stays_paid_and_unsent_in_browser(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """§45.4. The invalidity signal EasyWeek actually publishes still stops a send.

    Replaces ``test_an_issued_voucher_with_an_unproven_term_stays_paid_and_unsent_in_browser``,
    whose premise — an artifact with no dates — is now the normal case. The invariant
    it was protecting is unchanged: the browser refuses DELIVER, the attempt is not
    spent, and the money stays recoverable through the refund the page still offers.
    """
    run_id, reader = await _seed(session_maker, count=1)
    transports.use(reader=reader)
    batch_id = await _freeze_through_browser(page, session_maker, transports, run_id=run_id, count=1)
    reader.orders.update(await marker_orders(session_maker, batch_id=batch_id))
    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(0)]))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-create")
    settles = await marker_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(reader=reader, mutator=FakeMutator(pay_sequence=[_ok(0)], reader=reader, settles=settles))
    await _run_stage_through_browser(page, session_maker, button="btn-stage-pay")
    await _wait_for_slots_text(page, "paid")

    # EasyWeek now says this voucher is unusable.
    for order in reader.orders.values():
        if isinstance(order, dict):
            for voucher in order.get("vouchers") or []:
                voucher["is_expired"] = True

    sender = FakeSender()
    transports.use(reader=reader, sender=sender)
    await page.wait_for_selector("#btn-stage-deliver:not([disabled])")
    await page.click("#btn-stage-deliver")
    await page.wait_for_function(
        "document.querySelector('#alert-area').innerText.includes('EasyWeek сообщает, что ваучер недействителен')"
    )
    assert await page.is_hidden("#confirm-panel")
    assert sender.calls == 0
    snapshot = await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)
    assert snapshot.items[0].status == "paid"
    assert snapshot.items[0].send_attempt_count == 0
    # The money is still recoverable: the slot still offers its refund.
    assert await page.locator("#slots-table button[data-slot='1']").count() == 1
    assert_no_page_errors(page)


# ===========================================================================
# Checking the list: the running state, and what a late answer may not do
# ===========================================================================


async def test_the_check_shows_a_running_indicator_before_the_answer_arrives(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Pressing «Проверить состав» must visibly do something immediately.

    The reviewed page showed nothing until the answer came back, which on a real
    list of thirty-four people reads as a dead button. The indicator is asserted
    while the read is deliberately held, so a version that paints it only after the
    response cannot pass.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)

    release = asyncio.Event()

    async def held(route):
        await release.wait()
        await route.fallback()

    await page.route("**/api/composition", held)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")

    # Text, not only a spinner, and announced through role=status.
    await page.wait_for_selector("#composition-progress")
    assert "Проверяем состав" in await page.inner_text("#composition-progress")
    status_area = page.locator("#composition-status")
    assert await status_area.get_attribute("role") == "status"
    assert await status_area.get_attribute("aria-live") == "polite"
    assert await page.get_attribute("#composition-panel", "aria-busy") == "true"
    # Competing actions are shut while the audience is being decided.
    assert await page.get_attribute("#btn-load", "disabled") is not None

    release.set()
    await page.wait_for_selector("#composition-table")
    # And the running state ends on success.
    assert await page.get_attribute("#composition-panel", "aria-busy") == "false"
    assert await page.inner_text("#composition-status") == ""
    assert await page.get_attribute("#btn-load", "disabled") is None
    await page.unroute("**/api/composition")
    assert_no_page_errors(page)


async def test_a_double_click_on_the_check_sends_one_request(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Two presses while the first is deciding are one check, not two."""
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)

    release = asyncio.Event()
    seen: list[str] = []

    async def counted(route):
        seen.append(route.request.url)
        await release.wait()
        await route.fallback()

    await page.route("**/api/composition", counted)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-progress")
    # The button is disabled, so the press has to be forced to prove the guard is
    # in the code and not only in the attribute.
    await page.dispatch_event("#btn-load", "click")
    await page.evaluate("() => { inspectComposition(); }")
    assert len(seen) == 1, seen

    release.set()
    await page.wait_for_selector("#composition-table")
    assert len(seen) == 1, seen
    await page.unroute("**/api/composition")
    assert_no_page_errors(page)


async def test_an_old_confirmation_is_unavailable_while_a_new_check_runs(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """A prepared confirmation must not survive into a re-read of the audience.

    It is dropped as the check STARTS, before any answer is waited for: a dialog
    still on screen beside a running check is a dialog an operator can press.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")

    release = asyncio.Event()

    async def held(route):
        await release.wait()
        await route.fallback()

    await page.route("**/api/composition", held)
    # Started, not awaited: the point is what the page looks like WHILE the check is
    # still in flight, and returning the promise would make Playwright wait for it.
    await page.evaluate("() => { inspectComposition(); }")
    await page.wait_for_selector("#composition-progress")

    assert await page.is_hidden("#confirm-panel")
    assert await page.evaluate("() => OFFER") is None
    assert await page.get_attribute("#btn-confirm", "disabled") is not None

    release.set()
    await page.wait_for_selector("#composition-table")
    await page.unroute("**/api/composition")
    assert_no_page_errors(page)


@pytest.mark.parametrize(
    ("failure", "needle"),
    [
        ("network", "Ответ не получен"),
        ("auth", "Сессия Ops недействительна"),
        ("rate", "Слишком много запросов"),
        ("server", "Ответ сервера не распознан"),
        ("garbage", "Ответ сервера не распознан"),
    ],
)
async def test_every_failed_check_ends_the_running_state_and_offers_a_retry(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, failure, needle
):
    """Success is not the only exit. Each of these must stop the spinner and explain.

    A loading state that survives its own failure is the worst outcome: the
    operator cannot tell whether the check is slow or dead, and the only control
    that would tell them is the one still disabled.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)

    async def broken(route):
        if failure == "network":
            await route.abort()
        elif failure == "auth":
            await route.fulfill(status=401, content_type="application/json", body='{"error":"ops_session_invalid"}')
        elif failure == "rate":
            await route.fulfill(status=429, content_type="application/json", body="{}")
        elif failure == "server":
            await route.fulfill(status=503, content_type="application/json", body="{}")
        else:
            await route.fulfill(status=200, content_type="application/json", body="{not json at all")

    await page.route("**/api/composition", broken)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")

    await page.wait_for_function(
        "(needle) => { const el = document.querySelector('#alert-area'); return el && el.innerText.includes(needle); }",
        arg=needle,
        timeout=20_000,
    )
    # The running state is over, and the check can be pressed again.
    assert await page.get_attribute("#composition-panel", "aria-busy") == "false"
    assert await page.inner_text("#composition-status") == ""
    assert await page.get_attribute("#btn-load", "disabled") is None
    # Nothing was armed by a failure.
    assert await page.is_hidden("#confirm-panel")
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is False

    await page.unroute("**/api/composition")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    assert_no_page_errors(page)


async def test_a_refused_check_shows_every_row_with_its_own_reason(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """The reported defect, from the screen: one bad row must not hide the rest.

    Three people, one opted out. The operator sees all three, the failing one
    marked and explained in Russian with its code beside it, the other two marked
    checked — and no freeze offered for any of it.
    """
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    async with session_maker() as session, session.begin():
        recipient = await session.scalar(
            select(CampaignRecipient)
            .where(CampaignRecipient.campaign_run_id == run_id)
            .order_by(CampaignRecipient.id.asc())
            .limit(1)
        )
        client = await session.get(Client, recipient.client_id)
        client.wa_opted_out = True
        blocked_id = recipient.id
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")

    assert await page.locator("#composition-table tbody tr").count() == count
    assert (await page.inner_text("#c-observed")).strip() == str(count)
    assert (await page.inner_text("#c-proven")).strip() == str(count - 1)
    assert (await page.inner_text("#c-problems")).strip() == "1 / 0"
    table = await page.inner_text("#composition-table")
    assert "Не прошёл проверку" in table
    assert "Клиент отказался от сообщений WhatsApp" in table
    assert "voucher_production_recipient_opted_out" in table
    assert "Проверен" in table
    # The money on screen is labelled as not being an approved amount.
    assert "не разрешённая сумма" in await page.inner_text("#c-total-note")
    # And there is no way forward from a refused list.
    assert await page.is_hidden("#freeze-panel")
    assert await page.locator(f"button[data-exclude-recipient='{blocked_id}']").count() == 1
    assert_no_page_errors(page)


@pytest.mark.parametrize("status", [429, 503, None], ids=["429", "503", "transport-timeout"])
async def test_retryable_voucher_check_reports_the_same_response_in_ops_and_json(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch, status
):
    import httpx

    from altegio_bot.easyweek_client import CANONICAL_API_BASE_URL, EasyWeekClient
    from altegio_bot.tests.easyweek_voucher_delivery_fixtures import BOOKING_UUID, seed_recipient

    monkeypatch.setattr(settings_module.settings, "easyweek_allowed_service_categories", '["Wimpernverlängerung"]')
    run_id, _ = await seed_recipient(session_maker)
    await seed_template_and_sender(session_maker)
    paths = []

    def respond(request):
        paths.append(request.url.path)
        if status is None:
            raise httpx.ReadTimeout("synthetic timeout", request=request)
        return httpx.Response(status)

    async with EasyWeekClient(
        api_key="synthetic",
        workspace_slug="synthetic",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(respond),
        sleep=lambda _: asyncio.sleep(0),
        max_attempts=3,
    ) as client:
        transports.use(reader=client)
        await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
        async with page.expect_response("**/api/composition") as pending:
            await page.click("#btn-load")
        response = await pending.value
        (row,) = (await response.json())["recipients"]
        await page.wait_for_selector("#composition-table")

    assert len(paths) == 3 and all(path.endswith(str(BOOKING_UUID)) for path in paths)
    facts = row["history_check"]
    assert row["origin_reason"] == facts["reason"] == "easyweek_campaign_api_retryable_uncertainty"
    assert facts["requests_started"] == 3 and facts["http_status"] == status
    assert facts["response_received"] is (status is not None)
    table = await page.inner_text("#composition-table")
    assert facts["summary"] in table and facts["reason_text"] in table
    if status is None:
        assert "ответа EasyWeek нет" in table and "HTTP " not in table
    else:
        assert f"HTTP {status}" in table
        assert "не ответил" not in table and "ответа EasyWeek нет" not in table
    assert await page.is_hidden("#freeze-panel")
    assert_no_page_errors(page)


async def test_a_hostile_name_is_shown_as_text_in_the_browser(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """A stored name is data. The real DOM is what proves the escaping holds."""
    hostile = '<img src=x onerror="window.__xss=1">'
    count = 1
    run_id, reader = await _seed(session_maker, count=count)
    reader.customers[CUSTOMER_UUIDS[0]] = customer_payload(0, first_name=hostile)
    reader.customer_pages[PHONES[0]] = [customers_page([customer_payload(0, first_name=hostile)])]
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")

    assert hostile in await page.inner_text("#composition-table")
    assert await page.locator("#composition-table img").count() == 0
    assert await page.evaluate("() => window.__xss === undefined") is True
    assert_no_page_errors(page)


async def test_a_successful_check_stops_being_a_permission_after_a_failed_recheck(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """A proven audience followed by a lost re-read must not stay confirmable.

    This is the dangerous shape: the screen still shows a list and a filled-in
    count, and the only thing that changed is that nobody knows whether it still
    holds. The freeze refuses on the state, not on the appearance.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is True
    before = await _composition_on_screen(page)

    async def dead(route):
        await route.abort()

    await page.route("**/api/composition", dead)
    await page.click("#btn-load")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Ответ не получен'); }"
    )

    # The list is still on screen, with its real numbers, and marked stale.
    assert await _composition_on_screen(page) == before
    await page.wait_for_selector("#composition-stale")
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is False
    assert await page.is_hidden("#freeze-panel")

    # And a freeze attempted anyway is refused by the page, not by luck.
    await page.evaluate("() => { planFreeze(); }")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Сначала проверьте состав'); }"
    )
    assert await page.is_hidden("#confirm-panel")
    await page.unroute("**/api/composition")
    assert_no_page_errors(page)


async def test_a_late_answer_cannot_repaint_a_screen_that_has_moved_on(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """The race the epoch counter exists for, driven deterministically.

    A check is started and held. The screen then moves on — which is what an
    exclusion, or a newer check, does to it — and the held answer arrives
    afterwards, describing the audience as it was. It must be dropped entirely:
    applying it would put the old list, the old count, the old money and the old
    confirmation back, and one of those is a permission.

    The state change is made through the page's own ``invalidateShownComposition``,
    which is the single function both the exclusion and a new check call. Driving it
    directly is what makes the ordering certain — an exclusion cannot be clicked
    during a check, because this page deliberately disables competing actions while
    the audience is being decided, and that is asserted separately.
    """
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is True

    release = asyncio.Event()

    async def held(route):
        await release.wait()
        await route.fallback()

    await page.route("**/api/composition", held)
    await page.evaluate("() => { inspectComposition(); }")
    await page.wait_for_selector("#composition-progress")
    # Whatever the answer turns out to say, it is already about a past screen.
    epoch_before = await page.evaluate("() => COMPOSITION_EPOCH")
    await page.evaluate("() => { invalidateShownComposition(); }")
    assert await page.evaluate("() => COMPOSITION_EPOCH") == epoch_before + 1

    release.set()
    # Give the dropped answer every chance to land.
    await page.wait_for_timeout(500)
    await page.unroute("**/api/composition")

    # It did not re-arm anything, and it did not clear the newer state's own
    # running flag either.
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is False
    assert await page.is_hidden("#freeze-panel")
    assert await page.is_hidden("#confirm-panel")
    await page.evaluate("() => { planFreeze(); }")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Сначала проверьте состав'); }"
    )
    # And a real check still works afterwards.
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    assert (await page.inner_text("#c-count")).strip() == str(count)
    assert_no_page_errors(page)


async def test_an_exclusion_is_refused_while_a_check_is_still_running(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Competing actions are shut while the audience is being decided.

    An exclusion accepted mid-check would be answered against a list the operator
    is no longer looking at, and the check's own answer would then describe an
    audience that changed under it. So the button is disabled AND the function
    refuses, because a disabled button is a convenience and not a control.
    """
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    victim = int((await page.inner_text("#composition-table tbody tr:first-child td:nth-child(3)")).lstrip("#"))

    release = asyncio.Event()
    attempts: list[str] = []

    async def held(route):
        await release.wait()
        await route.fallback()

    async def counted(route):
        attempts.append(route.request.url)
        await route.fallback()

    await page.route("**/api/composition", held)
    await page.route("**/api/exclude-recipient", counted)
    await page.evaluate("() => { inspectComposition(); }")
    await page.wait_for_selector("#composition-progress")

    page.on("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    await page.evaluate("(id) => { excludeRecipient(id); }", victim)
    await page.wait_for_timeout(300)
    assert attempts == [], attempts
    async with session_maker() as session:
        assert (await session.get(CampaignRecipient, victim)).status == "candidate"

    release.set()
    await page.wait_for_selector("#composition-table")
    await page.unroute("**/api/composition")
    await page.unroute("**/api/exclude-recipient")
    assert_no_page_errors(page)


async def test_excluding_a_problem_row_from_the_browser_needs_a_confirmation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """The whole operator loop in a real browser, including the dialog's wording.

    Three people, one opted out. The operator reads the reason on that row,
    presses «Исключить из этого preview», is told what it does and does NOT do,
    confirms — and then has to check the list again before anything may be frozen.
    """
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    async with session_maker() as session, session.begin():
        recipient = await session.scalar(
            select(CampaignRecipient)
            .where(CampaignRecipient.campaign_run_id == run_id)
            .order_by(CampaignRecipient.id.asc())
            .limit(1)
        )
        client = await session.get(Client, recipient.client_id)
        client.wa_opted_out = True
        blocked_id = recipient.id
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    assert await page.is_hidden("#freeze-panel")

    # A cancelled dialog changes nothing at all.
    dismissed: list[str] = []

    async def decline(dialog):
        dismissed.append(dialog.message)
        await dialog.dismiss()

    page.on("dialog", decline)
    await page.click(f"button[data-exclude-recipient='{blocked_id}']")
    await page.wait_for_timeout(300)
    assert dismissed and f"#{blocked_id}" in dismissed[0]
    assert "не удаляется" in dismissed[0]
    assert "заново проверить состав" in dismissed[0]
    async with session_maker() as session:
        assert (await session.get(CampaignRecipient, blocked_id)).status == "candidate"

    # Confirmed, it is a soft removal and the screen says the result is stale.
    page.remove_listener("dialog", decline)
    page.on("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    await page.click(f"button[data-exclude-recipient='{blocked_id}']")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Получатель исключён'); }",
        timeout=20_000,
    )
    async with session_maker() as session:
        row = await session.get(CampaignRecipient, blocked_id)
        assert row.status == "skipped" and row.excluded_reason == "manual_removed"
        # The client card itself is untouched.
        assert await session.get(Client, row.client_id) is not None

    # Nothing may be frozen until the rest is checked again.
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is False
    await page.evaluate("() => { planFreeze(); }")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Сначала проверьте состав'); }"
    )

    # The fresh check: two people, and the money follows.
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    assert (await page.inner_text("#c-count")).strip() == str(count - 1)
    assert f"{(count - 1) * 1000 / 100:.2f}" in await page.inner_text("#c-total")
    assert await page.locator(f"button[data-exclude-recipient='{blocked_id}']").count() == 0
    assert_no_page_errors(page)


async def test_an_exclusion_whose_answer_is_lost_claims_nothing(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """A mutation with no readable answer is an unknown, and is reported as one.

    It may well have been applied — it is applied here — so the page must not say
    it failed, must not retry it, and must send the operator to re-read the list.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-table")
    victim = int((await page.inner_text("#composition-table tbody tr:first-child td:nth-child(3)")).lstrip("#"))

    attempts: list[str] = []

    async def swallow_the_answer(route):
        attempts.append(route.request.url)
        await route.fetch()
        await route.abort()

    await page.route("**/api/exclude-recipient", swallow_the_answer)
    page.on("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    # The proven rows carry no button, so this one is invoked the way the page
    # would invoke it — with the preview row id and nothing else.
    await page.evaluate("(id) => { excludeRecipient(id); }", victim)

    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('неизвестно, применено ли исключение'); }",
        timeout=20_000,
    )
    # One attempt, no blind repeat.
    assert len(attempts) == 1, attempts
    # The server did apply it, which is exactly why no failure was claimed.
    async with session_maker() as session:
        assert (await session.get(CampaignRecipient, victim)).status == "skipped"
    # And nothing is confirmable on the strength of the old result.
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is False
    assert await page.is_hidden("#confirm-panel")
    await page.unroute("**/api/exclude-recipient")
    assert_no_page_errors(page)


# ===========================================================================
# F1 — a check slower than the old constant still reaches the operator
# ===========================================================================


async def test_a_check_slower_than_the_old_twenty_second_constant_still_lands(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """F1, in the browser. The reported list took 24.73 s; the page gave up at 20.

    The answer is held past the old constant and then released. The page must still
    be waiting, still say so, and then show the proven composition — without the
    operator pressing anything a second time.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")

    # The page's own wait, read off the page, must now exceed that constant.
    assert await page.evaluate("() => compositionReadTimeoutMs()") > 20_000

    release = asyncio.Event()

    async def held(route):
        await release.wait()
        await route.fallback()

    await page.route("**/api/composition", held)
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-progress")
    # The operator is told the page's own limit, rather than left guessing. It is a
    # bound on the WAIT and not an estimate for this list: an estimate derived from
    # the audience would be wrong as soon as the preview was edited elsewhere.
    progress = await page.inner_text("#composition-progress")
    assert "ожидание не более" in progress
    assert str(dispatch_module.composition_browser_wait_seconds()) in progress

    # Past the old deadline, and still waiting rather than reporting a lost answer.
    await page.wait_for_timeout(21_000)
    assert await page.get_attribute("#composition-panel", "aria-busy") == "true"
    assert "Ответ не получен" not in await page.inner_text("#alert-area")

    release.set()
    await page.wait_for_selector("#freeze-panel:not(.d-none)", timeout=20_000)
    assert (await page.inner_text("#c-count")).strip() == str(count)
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is True
    await page.unroute("**/api/composition")
    assert_no_page_errors(page)


# ===========================================================================
# F2 — a late FREEZE plan may not re-arm a confirmation
# ===========================================================================


async def test_a_late_freeze_plan_cannot_rearm_the_confirmation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """F2, the reported sequence, with a real unfinished ``/api/plan``.

    A proven composition; a freeze plan started and held; the screen state moved on;
    the plan then comes back ``ready=true``. It used to arm the confirmation anyway —
    an enabled «Подтвердить» over a composition marked stale and unfreezable.

    The state is moved on through ``invalidateShownComposition``, the one function
    every state change on this page goes through. Starting a competing check by hand
    is no longer possible, which is the other half of the fix and is asserted below.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")

    release = asyncio.Event()

    async def held(route):
        await release.wait()
        await route.fallback()

    await page.route("**/api/plan", held)
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.evaluate("() => { planFreeze(); }")
    await page.wait_for_function("() => COMPOSITION_BUSY === true")

    # The screen moves on while the plan is on the wire.
    await page.evaluate("() => { invalidateShownComposition(); }")
    release.set()
    await page.wait_for_timeout(700)
    await page.unroute("**/api/plan")

    # The ready plan armed nothing.
    assert await page.evaluate("() => OFFER") is None
    assert await page.is_hidden("#confirm-panel")
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is False
    assert await page.get_attribute("#composition-panel", "aria-busy") == "false"
    assert_no_page_errors(page)


async def test_a_ready_plan_arriving_during_a_failed_recheck_arms_nothing(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """F2, the exact response ordering from the report, 503 and all.

    The freeze plan answers ready while the audience is being re-read, and the
    re-read then fails with a 503. Both halves have to hold: the plan is about a
    screen that moved on, and the 503 leaves the old list stale rather than empty.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    before = await _composition_on_screen(page)

    plan_release = asyncio.Event()

    async def held_plan(route):
        await plan_release.wait()
        await route.fallback()

    async def dead_check(route):
        await route.fulfill(status=503, content_type="application/json", body="{}")

    await page.route("**/api/plan", held_plan)
    await page.route("**/api/composition", dead_check)
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.evaluate("() => { planFreeze(); }")
    await page.wait_for_function("() => COMPOSITION_BUSY === true")

    # The state moves on, then the ready plan lands, then the re-read fails.
    await page.evaluate("() => { invalidateShownComposition(); }")
    plan_release.set()
    await page.wait_for_timeout(500)
    await page.click("#btn-load")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Ответ сервера не распознан'); }",
        timeout=20_000,
    )

    # No permission anywhere, and the list is stale rather than zeroed.
    assert await page.evaluate("() => OFFER") is None
    assert await page.is_hidden("#confirm-panel")
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is False
    assert await _composition_on_screen(page) == before
    await page.wait_for_selector("#composition-stale")
    await page.unroute("**/api/plan")
    await page.unroute("**/api/composition")
    assert_no_page_errors(page)


async def test_a_check_cannot_start_while_a_freeze_plan_is_being_prepared(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """F2. Preparing a step takes the same lock a check does.

    Two answers about the audience must not be in flight at once, because the order
    they land in is the network's choice and not the operator's.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")

    release = asyncio.Event()
    checks: list[str] = []

    async def held_plan(route):
        await release.wait()
        await route.fallback()

    async def counted_check(route):
        checks.append(route.request.url)
        await route.fallback()

    await page.route("**/api/plan", held_plan)
    await page.route("**/api/composition", counted_check)
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.evaluate("() => { planFreeze(); }")
    await page.wait_for_function("() => COMPOSITION_BUSY === true")

    assert await page.get_attribute("#btn-load", "disabled") is not None
    await page.evaluate("() => { inspectComposition(); }")
    await page.wait_for_timeout(300)
    assert checks == [], checks

    release.set()
    await page.wait_for_selector("#confirm-panel:not(.d-none)", timeout=20_000)
    await page.unroute("**/api/plan")
    await page.unroute("**/api/composition")
    assert_no_page_errors(page)


async def test_a_stale_composition_stops_the_confirmation_before_it_is_sent(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """F2. The check that matters sits next to the request, not on the button.

    An armed freeze confirmation, then the shown audience is invalidated. Pressing
    confirm — or calling it directly, past the disabled attribute — must not send
    ``/api/confirm`` at all.
    """
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")

    sent: list[str] = []

    async def counted(route):
        sent.append(route.request.url)
        await route.fallback()

    await page.route("**/api/confirm", counted)
    await page.evaluate("() => { markCompositionStale('тест'); }")
    await page.evaluate("() => { confirmStage(); }")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Нет актуального плана'); }"
    )
    assert sent == [], sent
    assert await page.evaluate("() => OFFER") is None
    assert await page.is_hidden("#confirm-panel")
    assert await operations_module.list_operations(session_maker, campaign_run_id=run_id) == []

    # And a fresh check plus a fresh plan is a working freeze again.
    await page.unroute("**/api/confirm")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    await _press_confirm(page)
    assert await _drain(session_maker) is not None
    assert_no_page_errors(page)


async def test_an_excluded_recipient_invalidates_a_prepared_confirmation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """F2. An exclusion is a state change, so a plan prepared before it is void."""
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    async with session_maker() as session, session.begin():
        recipient = await session.scalar(
            select(CampaignRecipient)
            .where(CampaignRecipient.campaign_run_id == run_id)
            .order_by(CampaignRecipient.id.asc())
            .limit(1)
        )
        victim = recipient.id
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    await page.fill("#f-count", str(count))
    await page.fill("#f-euro", f"{count * 1000 / 100:.2f}")
    await page.click("#btn-plan-freeze")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")

    page.on("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    await page.evaluate("(id) => { excludeRecipient(id); }", victim)
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Получатель исключён'); }",
        timeout=20_000,
    )

    assert await page.evaluate("() => OFFER") is None
    assert await page.is_hidden("#confirm-panel")
    sent: list[str] = []

    async def counted(route):
        sent.append(route.request.url)
        await route.fallback()

    await page.route("**/api/confirm", counted)
    await page.evaluate("() => { confirmStage(); }")
    await page.wait_for_timeout(300)
    assert sent == [], sent
    assert await operations_module.list_operations(session_maker, campaign_run_id=run_id) == []
    await page.unroute("**/api/confirm")
    assert_no_page_errors(page)


# ===========================================================================
# A preview that grew after the page opened: the wait must still cover the read
# ===========================================================================


def _shrink_read_policy(monkeypatch, *, per_recipient: int, ceiling: int, margin: int) -> None:
    """Scale the SERVER's waiting policy down so a real race fits in a test.

    The policy is scaled, never the page's number: the page derives its deadline
    from these same constants, so shrinking them exercises the real derivation
    instead of hiding the defect behind a hand-edited browser budget.
    """
    monkeypatch.setattr(dispatch_module, "COMPOSITION_FIXED_BUDGET_SECONDS", 0)
    monkeypatch.setattr(dispatch_module, "COMPOSITION_PER_RECIPIENT_BUDGET_SECONDS", per_recipient)
    monkeypatch.setattr(dispatch_module, "COMPOSITION_READ_BUDGET_CEILING_SECONDS", ceiling)
    monkeypatch.setattr(dispatch_module, "COMPOSITION_TRANSPORT_MARGIN_SECONDS", margin)


async def _grow_preview(session_maker, reader, *, run_id: int, already: int, extra: int) -> None:
    """Add *extra* new people to this preview, as the preview editor would.

    Seeded as real rows and then pointed at the run under test, which is what an
    operator adding contacts in another tab leaves behind. The reader is taught the
    new customers so the live proof can succeed for them.
    """
    _other_run, extra_ids = await seed_production_preview(session_maker, count=extra, offset=already)
    async with session_maker() as session, session.begin():
        for recipient_id in extra_ids:
            recipient = await session.get(CampaignRecipient, recipient_id)
            recipient.campaign_run_id = run_id
    reader.teach(list(range(already, already + extra)))


async def test_a_preview_that_grew_after_the_page_opened_is_still_waited_for(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """The reported race, with the policy scaled down so it fits in a test.

    The page is opened at sixteen recipients; eighteen more are added in the preview
    editor; the successful answer then arrives LATER than the deadline the page used
    to hold — the one derived from the sixteen-recipient budget — and EARLIER than
    the server's bound for the real audience of thirty-four.

    Before the fix the page aborted at the stale deadline, received no answer,
    therefore learned no new budget, and aborted at the same point on every retry;
    only reloading the page could get the operator out of it. The wait now comes
    from the policy's ceiling, which no audience change can move.
    """
    # per=1, ceiling=40, margin=2. So: sixteen recipients → a 16 s read budget and
    # the 31 s deadline the old page would have held (16 + its own 15 s margin);
    # thirty-four → a 34 s budget; and the page's own wait is 42 s.
    _shrink_read_policy(monkeypatch, per_recipient=1, ceiling=40, margin=2)
    start = 16
    run_id, reader = await _seed(session_maker, count=start)
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    stale_deadline_ms = dispatch_module.composition_read_budget_seconds(start) * 1000 + 15_000
    assert await page.evaluate("() => compositionReadTimeoutMs()") > stale_deadline_ms

    # Another tab's editor: the audience doubles while this page sits open.
    await _grow_preview(session_maker, reader, run_id=run_id, already=start, extra=18)
    grown = start + 18
    assert await dispatch_module.active_recipient_count(session_maker, run_id) == grown
    current_server_limit_ms = dispatch_module.composition_read_budget_seconds(grown) * 1000
    assert stale_deadline_ms < current_server_limit_ms

    # The answer arrives after the stale deadline and before the real server bound.
    held_for_ms = (stale_deadline_ms + current_server_limit_ms) // 2

    async def late_but_in_time(route):
        await asyncio.sleep(held_for_ms / 1000)
        await route.fallback()

    await page.route("**/api/composition", late_but_in_time)
    await page.click("#btn-load")
    await page.wait_for_selector("#composition-progress")
    # The spinner states the page's own limit, which is the only number here that
    # cannot be stale — not an estimate for an audience that may have changed.
    progress = await page.inner_text("#composition-progress")
    assert "ожидание не более" in progress
    assert str(dispatch_module.composition_browser_wait_seconds()) in progress

    # No reload anywhere: the answer lands on the page that was already open.
    await page.wait_for_selector("#freeze-panel:not(.d-none)", timeout=60_000)
    assert (await page.inner_text("#c-count")).strip() == str(grown)
    assert (await page.inner_text("#c-observed")).strip() == str(grown)
    assert (await page.inner_text("#c-proven")).strip() == str(grown)
    assert f"{grown * 1000 / 100:.2f}" in await page.inner_text("#c-total")
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is True
    assert "Ответ не получен" not in await page.inner_text("#alert-area")

    await page.unroute("**/api/composition")
    assert_no_page_errors(page)


async def test_the_page_wait_covers_every_bound_the_read_policy_can_produce(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """The invariant the fix rests on, asserted against the live page.

    A page's deadline is fixed when it is rendered, so the only way it can be
    correct for an audience that changes afterwards is to cover EVERY bound the read
    policy can produce. The old per-composition deadline did not: a page opened at
    two recipients carried a wait far below the budget a large audience earns, and
    nothing short of a reload could raise it.

    Checked from the page itself, for the smallest and the largest audience the
    policy admits, so a future change to either side has to keep them consistent.
    """
    _shrink_read_policy(monkeypatch, per_recipient=1, ceiling=40, margin=1)
    run_id, reader = await _seed(session_maker, count=2)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")

    page_wait_ms = await page.evaluate("() => compositionReadTimeoutMs()")
    for audience in (0, 1, 2, 34, 1000, 10_000):
        bound_ms = dispatch_module.composition_read_budget_seconds(audience) * 1000
        assert page_wait_ms > bound_ms, (audience, page_wait_ms, bound_ms)
    # Bounded, not merely large: the wait is the policy's own number and nothing more.
    assert page_wait_ms == dispatch_module.composition_browser_wait_seconds() * 1000
    assert_no_page_errors(page)


async def test_a_retry_after_a_real_timeout_is_not_stuck_on_a_stale_deadline(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """A genuine timeout returns control, and the next press is not degraded.

    This is the half the old «Повторите проверку» could not deliver: the page only
    ever learned a deadline from a final answer, so a timeout left it with the old
    number and the retry hit the same wall. The deadline is now independent of
    answers, so it is identical before and after — asserted, not assumed — and the
    retry succeeds.
    """
    _shrink_read_policy(monkeypatch, per_recipient=1, ceiling=2, margin=1)
    count = 2
    run_id, reader = await _seed(session_maker, count=count)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    before_ms = await page.evaluate("() => compositionReadTimeoutMs()")

    forever = asyncio.Event()

    async def never_answers(route):
        await forever.wait()
        await route.fallback()

    await page.route("**/api/composition", never_answers)
    await page.click("#btn-load")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Ответ не получен'); }",
        timeout=30_000,
    )
    # Control is back, and a timeout permits nothing.
    assert await page.get_attribute("#composition-panel", "aria-busy") == "false"
    assert await page.get_attribute("#btn-load", "disabled") is None
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is False
    assert await page.is_hidden("#freeze-panel")
    assert await page.is_hidden("#confirm-panel")
    assert await page.evaluate("() => compositionReadTimeoutMs()") == before_ms

    forever.set()
    await page.unroute("**/api/composition")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)", timeout=30_000)
    assert (await page.inner_text("#c-count")).strip() == str(count)
    assert await page.evaluate("() => compositionReadTimeoutMs()") == before_ms
    assert_no_page_errors(page)


async def test_an_exclusion_that_shrinks_the_audience_still_checks_and_freezes(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """The opposite direction, and the one the operator actually drives.

    Excluding a recipient makes the audience smaller, so the server's own bound
    shrinks with it. The page's wait does not depend on that number, so nothing
    needs to be relearned — and the shrunk composition still checks, still shows the
    new sum, and is still freezable. No external mutation happens at any point.
    """
    _shrink_read_policy(monkeypatch, per_recipient=1, ceiling=40, margin=2)
    count = 3
    run_id, reader = await _seed(session_maker, count=count)
    mutator = FakeMutator(create_sequence=[_ok(index) for index in range(count)])
    sender = FakeSender()
    transports.use(reader=reader, mutator=mutator, sender=sender)
    await page.goto(f"/ops/voucher-mailings/prepare?preview_run_id={run_id}")
    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)")
    victim = int((await page.inner_text("#composition-table tbody tr:first-child td:nth-child(3)")).lstrip("#"))
    wait_ms = await page.evaluate("() => compositionReadTimeoutMs()")

    page.on("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    await page.evaluate("(id) => { excludeRecipient(id); }", victim)
    await page.wait_for_function(
        "() => { const el = document.querySelector('#alert-area');"
        " return el && el.innerText.includes('Получатель исключён'); }",
        timeout=30_000,
    )

    await page.click("#btn-load")
    await page.wait_for_selector("#freeze-panel:not(.d-none)", timeout=30_000)
    assert (await page.inner_text("#c-count")).strip() == str(count - 1)
    assert f"{(count - 1) * 1000 / 100:.2f}" in await page.inner_text("#c-total")
    assert await page.evaluate("() => COMPOSITION_FREEZABLE") is True
    # The page's limit is a property of the policy, not of this audience.
    assert await page.evaluate("() => compositionReadTimeoutMs()") == wait_ms
    # Reading and excluding reach no provider mutation and send nothing.
    assert mutator.calls == []
    assert sender.calls == 0
    assert_no_page_errors(page)


# ===========================================================================
# The compact booking report, in the browser
# ===========================================================================
# Its own group because the report is a different product from the stages: it
# acts on nothing, and what it is judged on is whether a human can read it —
# six numbers, one row per person, the technical facts folded away, filters
# that work, and a refresh that says when it last succeeded and when it failed.


async def _report_batch(session_maker, *, count: int = 2):
    """A delivered batch with one captured booking inside the window.

    Seeded rather than clicked: the stages already have their own browser tests
    above, and what this group is about starts after a mailing has been sent.
    """
    reader = ProductionReader(count=count)
    _run_id, batch_id, _request = await report_fixtures.delivered_batch(session_maker, reader, count=count)
    for slot in range(1, count + 1):
        await report_fixtures.set_send_times(
            session_maker,
            batch_id=batch_id,
            slot=slot,
            attempted_at=_REPORT_SENT,
            accepted_at=_REPORT_SENT,
        )
        await report_fixtures.bind_numeric(
            session_maker, batch_id=batch_id, slot=slot, customer_id=_REPORT_NUMERIC + slot - 1
        )
    # One booking for the first recipient, in another branch of the workspace.
    await report_fixtures.capture(
        session_maker,
        payload=report_fixtures.booking_payload(
            booking_uuid="7a1c4e9b-2d63-4f10-8a21-000000000001",
            customer_id=_REPORT_NUMERIC,
            created_at=report_fixtures.iso(_REPORT_SENT + timedelta(days=3)),
            company_id=report_fixtures.DURLACH_COMPANY_ID,
        ),
        received_at=_REPORT_SENT + timedelta(days=3),
    )
    return batch_id


async def test_the_booking_report_is_compact_expandable_and_filterable(
    session_maker, production_configuration, workspace_branches, binding_key, executor_enabled, page, transports
):
    """The operator reaches it by a link and reads it without scrolling sideways."""
    batch_id = await _report_batch(session_maker)
    transports.use(reader=ProductionReader(count=2))

    await page.goto(f"/ops/voucher-mailings/{batch_id}")
    await page.click(f"a[href='/ops/voucher-mailings/report?batch_id={batch_id}']")
    await page.wait_for_url(re.compile(r"/ops/voucher-mailings/report\?batch_id=\d+$"))
    await page.wait_for_selector("#report-rows tr[data-slot]")

    # The compact summary, with the overlap stated rather than implied.
    summary = await page.inner_text("#report-summary")
    for title in ("Получателей", "Принято Meta", "Доставлено", "Прочитано", "Записались после отправки"):
        assert title in summary, summary
    assert "пересекаются" in summary

    # The main table is five columns, and none of them is a UUID, an attempt
    # count, a reason code, a basis or a technical timestamp.
    headers = await page.locator("#report-table thead th").all_inner_texts()
    assert len(headers) == 5
    assert [value.strip() for value in headers[:4]] == [
        "Клиент",
        "Сообщение",
        "Запись после отправки",
        # A CREATION column, not a promise about the next visit.
        "Созданные записи",
    ]

    rows = page.locator("#report-rows tr[data-slot]")
    assert await rows.count() == 2
    first = await rows.nth(0).inner_text()
    assert "Synthetic Production" in first
    assert "записался" in first
    assert "durlach" in first
    # The date is labelled as a creation, in the row the operator reads.
    assert "Создана:" in first
    # And the window the page used is stated, from the campaign's own value.
    assert "Окно учёта записей: 30 дн." in await page.inner_text("#report-window")

    # The technical facts exist, folded away until asked for.
    details = page.locator('[data-details-for="1"]')
    assert await details.is_hidden()
    await page.click('[data-details-toggle="1"]')
    await details.wait_for(state="visible")
    body = await details.inner_text()
    for needle in ("Слот", "Строка preview", "Окно учёта", "Identity", "Созданные записи в окне"):
        assert needle in body, body
    assert "момент регистрации подтверждения" in body
    assert "не дата визита" in body

    # The filters really filter.
    await page.select_option("#filter-booking", "booking_not_observed")
    await page.wait_for_function(
        "() => document.querySelectorAll('#report-rows tr[data-slot]:not(.d-none)').length === 1"
    )
    assert "Показано строк: 1" in await page.inner_text("#filter-count")
    await page.select_option("#filter-message", "not_sent")
    await page.wait_for_function(
        "() => document.querySelectorAll('#report-rows tr[data-slot]:not(.d-none)').length === 0"
    )
    assert await page.is_visible("#report-empty")
    await page.select_option("#filter-message", "")
    await page.select_option("#filter-booking", "")
    await page.wait_for_function(
        "() => document.querySelectorAll('#report-rows tr[data-slot]:not(.d-none)').length === 2"
    )

    # The stage actions are not here, and the page says where they are.
    assert await page.locator("#btn-stage-create").count() == 0
    assert await page.is_visible(f"a[href='/ops/voucher-mailings/{batch_id}']")
    assert_no_page_errors(page)


async def test_the_booking_report_says_when_it_updated_and_when_it_failed(
    session_maker, production_configuration, workspace_branches, binding_key, executor_enabled, page, transports
):
    """A refresh shows progress, states its time, and never fails silently."""
    batch_id = await _report_batch(session_maker, count=1)
    transports.use(reader=ProductionReader(count=1))

    await page.goto(f"/ops/voucher-mailings/report?batch_id={batch_id}")
    await page.wait_for_selector("#report-rows tr[data-slot]")
    updated = await page.inner_text("#report-updated")
    assert "Обновлено:" in updated and "Europe/" in updated
    assert await page.is_hidden("#report-spinner")

    # Now make the read fail, slowly, so the loading state is observable.
    # Held long enough that the loading state is observable rather than raced:
    # "the screen says it is working" is the behaviour under test.
    async def refuse(route):
        await asyncio.sleep(1.5)
        await route.fulfill(
            status=503,
            content_type="application/json",
            body='{"report_known": false, "reasons": ["voucher_production_database_unavailable"]}',
        )

    await page.route(
        re.compile(r"/ops/voucher-mailings/api/booking-report\?"),
        lambda route: asyncio.ensure_future(refuse(route)),
    )
    await page.click("#btn-refresh")
    await page.wait_for_selector("#report-spinner:not(.d-none)")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#report-error'); return el && el.innerText.trim().length > 0; }",
        timeout=30_000,
    )
    assert "не прочитан" in await page.inner_text("#report-error")
    # The spinner stops and the button is usable again: the screen is not stuck.
    await page.wait_for_selector("#report-spinner", state="hidden")
    assert await page.is_enabled("#btn-refresh")
    # The rows that were already read are still on screen rather than blanked.
    assert await page.locator("#report-rows tr[data-slot]").count() == 1
    assert_no_page_errors(page)


async def test_the_booking_report_fits_a_phone_and_a_desktop(
    session_maker, production_configuration, workspace_branches, binding_key, executor_enabled, page, transports
):
    """Compact at 390px and at 1280px, with no sideways scrolling of the page."""
    batch_id = await _report_batch(session_maker)
    transports.use(reader=ProductionReader(count=2))

    for width, height in ((390, 844), (1280, 900)):
        await page.set_viewport_size({"width": width, "height": height})
        await page.goto(f"/ops/voucher-mailings/report?batch_id={batch_id}")
        await page.wait_for_selector("#report-rows tr[data-slot]")
        overflow = await page.evaluate(
            "() => document.documentElement.scrollWidth - document.documentElement.clientWidth"
        )
        assert overflow <= 1, f"the page scrolls sideways at {width}px: {overflow}"
        # On a phone the widest column folds into the details instead.
        nearest_visible = await page.evaluate(
            "() => { const cell = document.querySelector('#report-rows tr[data-slot] td:nth-child(4)');"
            " return cell ? cell.getClientRects().length > 0 : false; }"
        )
        assert nearest_visible is (width >= 768)
        # The details stay reachable at both widths.
        await page.click('[data-details-toggle="1"]')
        await page.locator('[data-details-for="1"]').wait_for(state="visible")
        assert "Созданные записи в окне" in await page.inner_text('[data-details-for="1"]')
        assert_no_page_errors(page)
    await page.set_viewport_size({"width": 1280, "height": 900})


async def test_a_preview_without_a_batch_is_not_drawn_as_a_sent_mailing(
    session_maker, production_configuration, workspace_branches, binding_key, executor_enabled, page, transports
):
    """The report of an unfrozen preview says so, in the browser, in words."""
    run_id, reader = await _seed(session_maker, count=2)
    transports.use(reader=reader)

    await page.goto("/ops/voucher-mailings")
    await page.click(f"a[href='/ops/voucher-mailings/report?preview_run_id={run_id}']")
    await page.wait_for_url(re.compile(r"/ops/voucher-mailings/report\?preview_run_id=\d+$"))
    await page.wait_for_function(
        "() => { const el = document.querySelector('#report-stage');"
        " return el && el.innerText.includes('зафиксирована'); }"
    )

    stage = await page.inner_text("#report-stage")
    assert "ещё не зафиксирована" in stage
    assert "отправки не было" in stage
    assert await page.locator("#report-rows tr[data-slot]").count() == 0
    assert "Записались после отправки" in await page.inner_text("#report-summary")
    assert_no_page_errors(page)


async def test_the_booking_report_never_shows_a_creation_as_the_next_visit(
    session_maker, production_configuration, workspace_branches, binding_key, executor_enabled, page, transports
):
    """Review fix: the first created booking is cancelled, another is active.

    The compact line must label its date as a creation and must not read as the
    customer's next appointment — the report has no confirmed appointment time.
    """
    batch_id = await _report_batch(session_maker, count=1)
    transports.use(reader=ProductionReader(count=1))
    # A booking created EARLIER than the one `_report_batch` seeded, and
    # cancelled afterwards, so the earliest creation is the cancelled one.
    cancelled_at = _REPORT_SENT + timedelta(days=1)
    payload = report_fixtures.booking_payload(
        booking_uuid="7a1c4e9b-2d63-4f10-8a21-000000000002",
        customer_id=_REPORT_NUMERIC,
        created_at=report_fixtures.iso(cancelled_at),
    )
    await report_fixtures.capture(session_maker, payload=payload, received_at=cancelled_at)
    await report_fixtures.capture(
        session_maker,
        payload=payload,
        event_hint="booking-canceled",
        received_at=cancelled_at + timedelta(hours=1),
    )

    await page.goto(f"/ops/voucher-mailings/report?batch_id={batch_id}")
    await page.wait_for_selector("#report-rows tr[data-slot]")

    row = await page.locator("#report-rows tr[data-slot]").nth(0).inner_text()
    assert "записался" in row
    # The earliest CREATION is the cancelled booking, and the line says both.
    assert "Создана:" in row
    assert "отменена" in row
    assert "ещё записей: 1" in row

    await page.click('[data-details-toggle="1"]')
    details = page.locator('[data-details-for="1"]')
    await details.wait_for(state="visible")
    body = await details.inner_text()
    assert "Созданные записи в окне" in body
    assert "отменена" in body and "активна" in body
    assert "не дата визита" in body
    assert_no_page_errors(page)


async def test_the_booking_report_shows_a_previews_real_size(
    session_maker, production_configuration, workspace_branches, binding_key, executor_enabled, page, transports
):
    """Review fix: an unfrozen preview of five people shows five, not zero."""
    run_id, reader = await _seed(session_maker, count=5)
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/report?preview_run_id={run_id}")
    await page.wait_for_function(
        "() => { const el = document.querySelector('#report-summary');"
        " return el && el.innerText.includes('Получателей'); }"
    )

    summary = await page.inner_text("#report-summary")
    assert "5" in summary
    assert "активных в preview" in summary
    assert "Записались после отправки" in summary
    stage = await page.inner_text("#report-stage")
    assert "ещё не зафиксирована" in stage
    assert await page.locator("#report-rows tr[data-slot]").count() == 0
    assert_no_page_errors(page)


async def test_followup_preview_real_browser_operator_path(page, monkeypatch, session_maker):
    """§46.6, in Chromium: original mailing → groups → interval → text → check.

    Every step is the operator's own. The follow-up page is reached by clicking
    the link on the mailing page rather than by a URL assembled from a database
    read, the groups are ticked, the interval is typed, the button is clicked,
    and the page is then asserted to show the composition it computed. That is
    the difference between proving the interface works and proving the contract
    behind it does — and §43's R3 defect was exactly a right contract behind a
    screen that dead-ended.

    What this also proves, and could not be proved any other way: there is no
    control on this screen that sends anything, the banner saying so is visible
    to a real renderer, and the page carries no voucher code, phone number or
    customer identifier.
    """
    import contextlib as _contextlib

    import altegio_bot.ops.voucher_followup as followup_ops
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        TemplateReader,
        seed_sender_and_template,
        seed_source_batch,
    )
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader

    monkeypatch.setattr(settings_module.settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(
        settings_module.settings,
        "easyweek_voucher_delivery_hmac_key",
        SecretStr("k" * 48),
        raising=False,
    )

    # The configured branch registry, which the booking CREATION capture needs
    # in order to know which branches of the workspace the question covers.
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import location_map as followup_location_map

    monkeypatch.setattr(settings_module.settings, "easyweek_location_map", followup_location_map(), raising=False)

    booking_reader = FakeHistoryReader()
    templates = TemplateReader()

    @_contextlib.asynccontextmanager
    async def fake_client():
        yield booking_reader

    monkeypatch.setattr(followup_ops, "EasyWeekClient", lambda *a, **k: fake_client())
    # The live Meta half, which the page and the action both reach after closing
    # their read session.
    meta_proof = followup_ops.preview_module.prove_meta_followup_template

    async def meta_with_reader(reader=None):
        return await meta_proof(templates)

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", meta_with_reader)

    await seed_sender_and_template(session_maker, with_followup_template=True)
    batch_id, _ = await seed_source_batch(
        session_maker,
        slots=[{"state": "delivered", "index": 1}, {"state": "read", "index": 2}],
    )

    # The operator starts where they always start: the mailing's own page.
    opened = watch_for_errors(page)
    await opened.goto(f"/ops/voucher-mailings/{batch_id}")
    await opened.click("text=Повторное сообщение: предпросмотр")
    await opened.wait_for_url(re.compile(rf"/ops/voucher-mailings/{batch_id}/followup$"), timeout=15_000)

    body = await opened.inner_text("body")
    assert "Четыре отдельных шага" in body
    example = opened.locator("pre").filter(has_text="[Vorname]")
    booking, unsubscribe = (await example.inner_text()).splitlines()
    assert booking.rstrip().endswith("Termin buchen: [Buchungslink].")
    assert unsubscribe == "Wenn Sie keine Nachrichten mehr von uns möchten, antworten Sie mit STOP."
    # PR-22.3 added the send, and this environment opens neither fence — so the
    # page must SAY the send is closed rather than offer a control that fails,
    # and it must say that the primary mailing's permission is not this one.
    assert "Отправка закрыта отдельным переключателем" in body
    assert "Разрешение первичной рассылки этот переключатель не открывает" in body

    # Nothing is selected by default, and the check refuses an empty choice.
    assert await opened.is_checked("#group-delivered_unread") is False
    assert await opened.is_checked("#group-read") is False
    assert await opened.is_checked("#group-confirmed_failure") is False
    await opened.click("#followup-check")
    await opened.wait_for_function(
        "() => document.getElementById('followup-result').textContent.includes('группу')",
        timeout=15_000,
    )

    # Now the operator's real choice: one group, and an explicit interval.
    await opened.check("#group-delivered_unread")
    await opened.fill("#followup-interval", "14")
    await opened.click("#followup-check")
    await opened.wait_for_function(
        "() => document.body.innerText.includes('Результат проверки')",
        timeout=15_000,
    )

    final = await opened.inner_text("body")
    assert "подходили для повторного сообщения" in final
    # §46.6: the standing of the result is stated, not implied.
    assert await opened.get_attribute("#followup-stored", "data-followup-standing") == "current"
    assert "Состав при этом не пересчитывался" in final
    assert "Минимальный интервал после исходной попытки: 14 дн." in final
    # The read slot was not selected, so it is not part of this proposal.
    assert "Прочитано (подтверждено)" in final  # the checkbox label stays on screen
    for forbidden in ("+4915100", "Person 1", "wamid.", "00000001-1111"):
        assert forbidden not in final, forbidden
    assert_no_page_errors(opened)

    # And the server kept its side of the bargain: one stored version, nothing
    # sent, no second attempt anywhere.
    from altegio_bot.models.models import (
        EasyWeekVoucherFollowupPreview,
        EasyWeekVoucherProductionBatchItem,
        MessageJob,
        OutboxMessage,
    )

    async with session_maker() as session:
        stored = list((await session.execute(select(EasyWeekVoucherFollowupPreview))).scalars())
        jobs = list((await session.execute(select(MessageJob))).scalars())
        outbox = list((await session.execute(select(OutboxMessage))).scalars())
        attempts = list(
            (await session.execute(select(EasyWeekVoucherProductionBatchItem.send_attempt_count))).scalars()
        )
    assert len(stored) == 1
    assert stored[0].included_count == 1
    assert (jobs, outbox) == ([], [])
    assert set(attempts) == {1}


async def test_followup_stored_result_standing_in_a_real_browser(page, monkeypatch, session_maker):
    """§46.6 in Chromium: a saved result never looks newly confirmed.

    The operator saves a preview, the follow-up template is then paused in Meta,
    and the page is reopened. What must be visible is a historical result with
    its standing stated — not the green block, and not the current text passed
    off as the text that composition was computed with.

    The same page is then checked at phone width, because §46.8 keeps the
    screen usable on both and a block that only fits a laptop is not usable.
    """
    import contextlib as _contextlib

    import altegio_bot.ops.voucher_followup as followup_ops
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        TemplateReader,
        approved_meta_templates,
        seed_sender_and_template,
        seed_source_batch,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        location_map as followup_location_map,
    )
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader

    monkeypatch.setattr(settings_module.settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(
        settings_module.settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False
    )
    monkeypatch.setattr(settings_module.settings, "easyweek_location_map", followup_location_map(), raising=False)

    booking_reader = FakeHistoryReader()
    templates = TemplateReader()

    @_contextlib.asynccontextmanager
    async def fake_client():
        yield booking_reader

    monkeypatch.setattr(followup_ops, "EasyWeekClient", lambda *a, **k: fake_client())
    meta_proof = followup_ops.preview_module.prove_meta_followup_template

    async def meta_with_reader(reader=None):
        return await meta_proof(templates)

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", meta_with_reader)

    await seed_sender_and_template(session_maker, with_followup_template=True)
    batch_id, _ = await seed_source_batch(session_maker, slots=[{"state": "delivered"}])

    opened = watch_for_errors(page)
    await opened.goto(f"/ops/voucher-mailings/{batch_id}/followup")
    await opened.check("#group-delivered_unread")
    await opened.fill("#followup-interval", "14")
    await opened.click("#followup-check")
    await opened.wait_for_function("() => document.body.innerText.includes('Результат проверки')", timeout=15_000)
    assert await opened.get_attribute("#followup-stored", "data-followup-standing") == "current"

    # The template is paused in Meta between two page loads, which is exactly
    # the case a TTL-only freshness rule cannot see.
    paused = approved_meta_templates()
    paused[0]["status"] = "PAUSED"
    templates.templates = paused

    await opened.reload()
    body = await opened.inner_text("body")
    assert await opened.get_attribute("#followup-stored", "data-followup-standing") == "historical"
    assert "сейчас не подтверждён" in body
    assert "НЕ подтверждены заново" in body
    # And nothing personal appears on the historical block either.
    for forbidden in ("+4915100", "Person 1", "wamid.", "FOLLOWUP-TEST-CODE"):
        assert forbidden not in body, forbidden

    # Phone width: the page still renders its three counters and its banner.
    await opened.set_viewport_size({"width": 390, "height": 844})
    await opened.reload()
    narrow = await opened.inner_text("body")
    assert "Четыре отдельных шага" in narrow
    assert "исключены" in narrow
    overflow = await opened.evaluate(
        "() => document.documentElement.scrollWidth - document.documentElement.clientWidth"
    )
    assert overflow <= 1, overflow
    assert_no_page_errors(opened)


async def test_followup_failed_refresh_demotes_the_open_page(page, monkeypatch, session_maker):
    """Review round 2, finding 6, in Chromium and without a reload.

    The operator is looking at a green saved result. The Meta template is paused
    behind their back. They press «Проверить состав», the POST comes back 409 —
    and the old block used to stay green, still claiming «Эти проверки
    актуальны», because the script only replaced
    one line of status text. The click had just proved the opposite.

    Three outcomes are checked on the one open page: a refusal, a network
    failure, and a successful recalculation that really does produce a new
    result. Then the same page at phone width, and no PII anywhere.
    """
    import contextlib as _contextlib

    import altegio_bot.ops.voucher_followup as followup_ops
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        TemplateReader,
        approved_meta_templates,
        seed_sender_and_template,
        seed_source_batch,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        location_map as followup_location_map,
    )
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader

    monkeypatch.setattr(settings_module.settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(
        settings_module.settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False
    )
    monkeypatch.setattr(settings_module.settings, "easyweek_location_map", followup_location_map(), raising=False)

    booking_reader = FakeHistoryReader()
    templates = TemplateReader()

    @_contextlib.asynccontextmanager
    async def fake_client():
        yield booking_reader

    monkeypatch.setattr(followup_ops, "EasyWeekClient", lambda *a, **k: fake_client())
    meta_proof = followup_ops.preview_module.prove_meta_followup_template

    async def meta_with_reader(reader=None):
        return await meta_proof(templates)

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", meta_with_reader)

    await seed_sender_and_template(session_maker, with_followup_template=True)
    batch_id, _ = await seed_source_batch(session_maker, slots=[{"state": "delivered"}])

    opened = watch_for_errors(page)
    await opened.goto(f"/ops/voucher-mailings/{batch_id}/followup")
    await opened.check("#group-delivered_unread")
    await opened.fill("#followup-interval", "14")
    await opened.click("#followup-check")
    await opened.wait_for_function("() => document.body.innerText.includes('Результат проверки')", timeout=15_000)
    assert await opened.get_attribute("#followup-stored", "data-followup-standing") == "current"

    # Paused in Meta while this page stays open. No reload.
    paused = approved_meta_templates()
    paused[0]["status"] = "PAUSED"
    templates.templates = paused

    await opened.click("#followup-check")
    await opened.wait_for_function(
        "() => document.getElementById('followup-stored').dataset.followupStanding === 'historical'",
        timeout=15_000,
    )
    body = await opened.inner_text("body")
    assert "Состав при этом не пересчитывался" not in body
    assert "НЕ подтверждены заново" in body
    assert "не подтверждена" in body
    # The snapshot itself is still readable as the history it is.
    assert "исключены" in body
    assert "не удалось установить" in body
    classes = await opened.get_attribute("#followup-stored", "class")
    assert "alert-success" not in classes
    assert "alert-warning" in classes

    # A network failure says the same thing. Reload first so the block starts
    # green again, then take the connection away.
    templates.templates = approved_meta_templates()
    await opened.reload()
    assert await opened.get_attribute("#followup-stored", "data-followup-standing") == "current"
    await opened.evaluate("() => { window.fetch = () => Promise.reject(new Error('offline')); }")
    await opened.click("#followup-check")
    await opened.wait_for_function(
        "() => document.getElementById('followup-stored').dataset.followupStanding === 'historical'",
        timeout=15_000,
    )
    assert "Состав при этом не пересчитывался" not in await opened.inner_text("body")

    # And a refresh that really does recalculate still produces a new version.
    await opened.reload()
    await opened.click("#followup-check")
    await opened.wait_for_function(
        "() => document.body.innerText.includes('версия 2')",
        timeout=15_000,
    )
    fresh = await opened.inner_text("body")
    assert "Состав при этом не пересчитывался" in fresh

    await opened.set_viewport_size({"width": 390, "height": 844})
    await opened.reload()
    await opened.evaluate("() => { window.fetch = () => Promise.reject(new Error('offline')); }")
    await opened.click("#followup-check")
    await opened.wait_for_function(
        "() => document.getElementById('followup-stored').dataset.followupStanding === 'historical'",
        timeout=15_000,
    )
    narrow = await opened.inner_text("body")
    assert "НЕ подтверждены заново" in narrow
    for forbidden in ("+4915100", "Person 1", "wamid.", "FOLLOWUP-TEST-CODE"):
        assert forbidden not in narrow, forbidden
    overflow = await opened.evaluate(
        "() => document.documentElement.scrollWidth - document.documentElement.clientWidth"
    )
    assert overflow <= 1, overflow
    assert_no_page_errors(opened)


async def test_followup_saved_composition_is_shown_as_history_not_as_now(page, monkeypatch, session_maker):
    """Review round 3, finding 5, in Chromium and through the real Ops route.

    A composition is saved with one eligible recipient. That person then sends a
    STOP. Nothing the GET re-proves has changed — the batch is open, the snapshot
    is young, the template is still approved — so the block stays green, and the
    question is what green is allowed to SAY.

    It may say that nothing forbids a follow-up and that those three things were
    re-checked. It may not say that the recipients or their number are confirmed
    now, because no consent, reply, artifact or booking was read on this GET.
    The stored figures are printed with the moment they were computed, and only
    an explicit recalculation produces the new one — zero.
    """
    import contextlib as _contextlib

    import altegio_bot.ops.voucher_followup as followup_ops
    from altegio_bot.models.models import (
        CONSENT_COMMAND_STOP,
        CONSENT_SOURCE_INBOUND,
        CONSENT_STATE_OPTED_OUT,
        INBOUND_AUTHENTICITY_SIGNED,
        WhatsAppConsentSuppression,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        TemplateReader,
        person,
        seed_sender_and_template,
        seed_source_batch,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        location_map as followup_location_map,
    )
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader
    from altegio_bot.utils import utcnow

    monkeypatch.setattr(settings_module.settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(
        settings_module.settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False
    )
    monkeypatch.setattr(settings_module.settings, "easyweek_location_map", followup_location_map(), raising=False)

    booking_reader = FakeHistoryReader()
    templates = TemplateReader()

    @_contextlib.asynccontextmanager
    async def fake_client():
        yield booking_reader

    monkeypatch.setattr(followup_ops, "EasyWeekClient", lambda *a, **k: fake_client())
    meta_proof = followup_ops.preview_module.prove_meta_followup_template

    async def meta_with_reader(reader=None):
        return await meta_proof(templates)

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", meta_with_reader)

    await seed_sender_and_template(session_maker, with_followup_template=True)
    batch_id, _ = await seed_source_batch(session_maker, slots=[{"state": "delivered"}])

    opened = watch_for_errors(page)
    await opened.goto(f"/ops/voucher-mailings/{batch_id}/followup")
    await opened.check("#group-delivered_unread")
    await opened.fill("#followup-interval", "14")
    await opened.click("#followup-check")
    await opened.wait_for_function("() => document.body.innerText.includes('Результат проверки')", timeout=15_000)
    saved = await opened.inner_text("body")
    assert "версия 1" in saved
    assert "подходили для повторного сообщения" in saved

    # The person says stop. Nothing the GET re-proves has moved.
    async with session_maker() as session:
        async with session.begin():
            session.add(
                WhatsAppConsentSuppression(
                    wa_address=person(1)["phone"],
                    state=CONSENT_STATE_OPTED_OUT,
                    consent_version=1,
                    decision_command=CONSENT_COMMAND_STOP,
                    decision_source=CONSENT_SOURCE_INBOUND,
                    decision_authenticity=INBOUND_AUTHENTICITY_SIGNED,
                    decided_observed_at=utcnow(),
                    decided_event_at=utcnow(),
                    opted_out_at=utcnow(),
                )
            )

    await opened.reload()
    historical = await opened.inner_text("body")
    # Still green, because the three things a GET can prove are all still true.
    assert await opened.get_attribute("#followup-stored", "data-followup-standing") == "current"
    # And green says only what it proved.
    assert "сама партия, срок действия снимка и контракт текста" in historical
    assert "Состав при этом не пересчитывался" in historical
    assert "Согласие, ответы и записи каждого получателя заново не проверялись" in historical
    assert "текущее количество получателей этим не подтверждается" in historical
    assert "Эти проверки актуальны" not in historical
    assert "подтверждены и сейчас" not in historical
    # The historical one is still readable, with the moment it was computed.
    assert "версия 1" in historical
    stamp = re.search(r"Проверено:\s*(\d{2}\.\d{2}\.\d{4} \d{2}:\d{2} UTC)", historical)
    assert stamp is not None, historical[:400]
    assert historical.count(stamp.group(1)) >= 4

    # Only the explicit recalculation produces the current answer.
    await opened.click("#followup-check")
    await opened.wait_for_function("() => document.body.innerText.includes('версия 2')", timeout=15_000)
    recomputed = await opened.inner_text("body")
    assert "Отказ от сообщений" in recomputed or "отпис" in recomputed.lower()
    async with session_maker() as session:
        rows = (
            await session.scalars(
                select(followup_ops.preview_module.EasyWeekVoucherFollowupPreview.included_count).order_by(
                    followup_ops.preview_module.EasyWeekVoucherFollowupPreview.version
                )
            )
        ).all()
    assert list(rows) == [1, 0]
    for forbidden in ("+4915100", "Person 1", "wamid.", "FOLLOWUP-TEST-CODE"):
        assert forbidden not in recomputed, forbidden
    assert_no_page_errors(opened)


# ---------------------------------------------------------------------------
# §46.6 / §46.8 — the follow-up operator scenario, in a real browser (PR-22.3)
# ---------------------------------------------------------------------------
# Every step below is the operator's: a checkbox they tick, a number they type,
# a button they click, a panel they read, a progress area they watch and a stop
# they press. Nothing here posts to the API to move the workflow along and
# nothing opens a screen by a URL assembled from a database read — the product
# of §46.8 IS the interface, and the API tests prove the contracts behind it.


async def test_followup_real_browser_preview_confirm_execute_and_terminal_stop(page, monkeypatch, session_maker):
    """Groups → interval → preview → separate confirmation → progress → stop.

    The audience is three recipients and they end in three different states, on
    purpose: one accepted, one whose external result is UNKNOWN, and one the
    operator stops before it is started. That is the partial execution §46.9
    asks the browser gate to cover, and it is also the case an operator is most
    likely to misread — so the screen has to show all three apart.
    """
    import contextlib as _contextlib

    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch as followup_dispatch
    from altegio_bot.ops import voucher_followup as followup_ops
    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        TemplateReader,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        location_map as followup_location_map,
    )
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        StubTransports,
        accepted,
        seed_ready_batch,
        unknown,
    )
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader
    from altegio_bot.workers import easyweek_voucher_followup_worker as followup_worker

    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(settings, "easyweek_location_map", followup_location_map(), raising=False)
    # The follow-up's OWN fence, and only it: the primary mailing stays closed,
    # so the scenario below cannot be inheriting its permission.
    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_executor_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_production_mailing_enabled", False, raising=False)

    batch_id = await seed_ready_batch(
        session_maker,
        slots=[{"state": "delivered"}, {"state": "delivered"}, {"state": "delivered"}],
    )
    reader = FakeHistoryReader(batch_id=batch_id)
    templates = TemplateReader()

    @_contextlib.asynccontextmanager
    async def fake_client():
        yield reader

    monkeypatch.setattr(followup_ops, "EasyWeekClient", lambda *a, **k: fake_client())
    original_proof = followup_ops.preview_module.prove_meta_followup_template

    async def meta_with_reader(given=None):
        return await original_proof(templates)

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", meta_with_reader)

    await page.goto(f"/ops/voucher-mailings/{batch_id}/followup")
    # The page must say what it is before anything is clicked.
    assert "Четыре отдельных шага" in await page.inner_text("body")
    assert "устройство может не отправлять отметку о прочтении" in await page.inner_text("body")

    # Step 1 and 2: the operator picks a group and types the interval. Neither
    # has a default, and the page refuses to proceed without them.
    await page.click("#followup-check")
    await page.wait_for_function(
        "document.getElementById('followup-result').textContent.includes('Выберите хотя бы одну группу')"
    )
    await page.check("#group-delivered_unread")
    await page.fill("#followup-interval", "14")

    # Step 3: check the composition. The page reloads with the stored result, and
    # the navigation is waited for explicitly: asserting on the pre-reload
    # document would be asserting on a page that is about to be replaced.
    async with page.expect_navigation(timeout=WAIT_MS):
        await page.click("#followup-check")
    await page.wait_for_selector("#followup-stored", timeout=WAIT_MS)
    assert "подходили для повторного сообщения" in await page.inner_text("body")

    # Step 4: prepare the send. Still nothing sent; the panel states the exact
    # number the next click can produce.
    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    assert (await page.inner_text("#followup-confirm-count")).strip() == "3"
    panel = await page.inner_text("#followup-confirm-panel")
    assert "не создаёт новый ваучер" in panel

    # Cancelling is a real way out, and it spends nothing.
    await page.click("#followup-cancel")
    await page.wait_for_selector("#followup-confirm-panel", state="hidden", timeout=WAIT_MS)
    assert "Ничего не отправлено" in await page.inner_text("#followup-send-result")

    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    await page.click("#followup-confirm")
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('Отправка подтверждена')",
        timeout=WAIT_MS,
    )

    # The executor is the real one and runs between operator actions, exactly as
    # it does in the deployment. Two of the three rows are reached here: one is
    # accepted and one comes back with an unknown external result.
    sender = CountingSender(answers=[accepted("wamid.browser.1"), unknown("meta_timeout")])

    class OneRowAtATime(StubTransports):
        """A sender that stops the run after two rows, by the operator pressing stop.

        The third row is never claimed, which is what makes this a PARTIAL
        execution rather than a finished one — and the tombstone it then gets is
        the terminal stop the screen has to show.
        """

        async def __aenter__(self):  # pragma: no cover - not used as a context
            return self

    transports = OneRowAtATime(reader=reader, sender=sender)
    monkeypatch.setattr(followup_dispatch, "Transports", lambda: transports)

    async def stop_after_two():
        from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger

        while sender.count < 2:
            await asyncio.sleep(0.01)
        run = await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id)
        assert run is not None
        await followup_ledger.request_terminal_stop(session_maker, run_id=run.id, requested_by="ops-operator")

    stopper = asyncio.create_task(stop_after_two())
    await followup_worker.run_once(
        session_maker,
        owner="browser-executor",
        transports=transports,
        heartbeat_interval=60.0,
    )
    await stopper
    assert sender.count == 2

    # The operator watches the result repaint, and the three states are three
    # different words on the screen.
    await page.reload()
    await page.wait_for_selector("#followup-send-table", timeout=WAIT_MS)
    table = await page.inner_text("#followup-send-table")
    assert "принято провайдером" in table
    assert "результат неизвестен" in table
    assert "остановлено" in table
    # And the first message's own status is shown beside it, never instead of it.
    assert "Доставлено, прочтение не подтверждено" in table
    body = await page.inner_text("body")
    assert "Остановлена оператором" in body
    assert "«Принято провайдером» — это не доставка" in body

    # Phone width, with a real run on the page: the per-row result table and the
    # counters have to stay readable and nothing may scroll sideways. §46.8 asks
    # for both widths, and the result table is the part a narrow screen breaks.
    await page.set_viewport_size({"width": 390, "height": 844})
    await page.reload()
    await page.wait_for_selector("#followup-send-table", timeout=WAIT_MS)
    narrow = await page.inner_text("body")
    assert "принято провайдером" in narrow
    assert "результат неизвестен" in narrow
    overflow = await page.evaluate("() => document.documentElement.scrollWidth - document.documentElement.clientWidth")
    assert overflow <= 1, overflow
    # The wide result table scrolls inside its own box rather than taking the
    # page with it. Asserted directly, because the `table-responsive` class does
    # not carry overflow-x in this deployment's stylesheet and the page sets it.
    scrollable = await page.evaluate(
        "() => Array.from(document.querySelectorAll('.table-responsive'))"
        ".every(el => getComputedStyle(el).overflowX === 'auto')"
    )
    assert scrollable is True
    await page.set_viewport_size({"width": 1280, "height": 900})

    # Pressing stop again is honest about having changed nothing.
    if await page.is_visible("#followup-stop"):
        await page.click("#followup-stop")
        await page.wait_for_function(
            "document.getElementById('followup-send-result').textContent.length > 0",
            timeout=WAIT_MS,
        )

    # And the bypass §46.9 names explicitly: a NEW preview and a NEW run must not
    # reopen the stopped recipients. The operator does it from the page.
    await page.goto(f"/ops/voucher-mailings/{batch_id}/followup")
    await page.check("#group-delivered_unread")
    await page.fill("#followup-interval", "14")
    async with page.expect_navigation(timeout=WAIT_MS):
        await page.click("#followup-check")
    await page.wait_for_selector("#followup-stored", timeout=WAIT_MS)
    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    assert (await page.inner_text("#followup-confirm-count")).strip() == "0"
    await page.click("#followup-confirm", timeout=WAIT_MS)
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('Отправка подтверждена')",
        timeout=WAIT_MS,
    )
    second = CountingSender()
    monkeypatch.setattr(followup_dispatch, "Transports", lambda: StubTransports(reader=reader, sender=second))
    await followup_worker.run_once(
        session_maker,
        owner="browser-executor",
        transports=StubTransports(reader=reader, sender=second),
        heartbeat_interval=60.0,
    )
    assert second.count == 0, "a new run must not reopen a spent attempt or a terminal stop"


async def test_followup_first_confirmation_shows_the_run_and_stops_it_in_the_browser(page, monkeypatch, session_maker):
    """§46.8 review R7: the FIRST send on a mailing must appear and be stoppable.

    The defect this is written against: on a mailing that had never been sent
    the page rendered no status badge, no counters and no stop button, and the
    poll only updated elements that already existed. So after a confirmation the
    operator was told the send was queued while the section below still read
    «Отправок по этой рассылке ещё не было» — with no way to stop it.

    Every step here is the operator's, and the stop is pressed IN THE BROWSER:
    calling the ledger directly is exactly how the earlier test hid this.
    """
    import contextlib as _contextlib

    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch as followup_dispatch
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.ops import voucher_followup as followup_ops
    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        TemplateReader,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        location_map as followup_location_map,
    )
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        StubTransports,
        seed_ready_batch,
    )
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader
    from altegio_bot.workers import easyweek_voucher_followup_worker as followup_worker

    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(settings, "easyweek_location_map", followup_location_map(), raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_executor_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_production_mailing_enabled", False, raising=False)

    batch_id = await seed_ready_batch(session_maker, slots=[{"state": "delivered"}, {"state": "delivered"}])
    reader = FakeHistoryReader(batch_id=batch_id)
    templates = TemplateReader()

    @_contextlib.asynccontextmanager
    async def fake_client():
        yield reader

    monkeypatch.setattr(followup_ops, "EasyWeekClient", lambda *a, **k: fake_client())
    original_proof = followup_ops.preview_module.prove_meta_followup_template

    async def meta_with_reader(given=None):
        return await original_proof(templates)

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", meta_with_reader)

    # A mailing with no previous send at all: the state the defect needed.
    await page.goto(f"/ops/voucher-mailings/{batch_id}/followup")
    assert "Отправок по этой рассылке ещё не было" in await page.inner_text("#followup-run")
    assert await page.query_selector("#followup-stop") is None

    await page.check("#group-delivered_unread")
    await page.fill("#followup-interval", "14")
    async with page.expect_navigation(timeout=WAIT_MS):
        await page.click("#followup-check")
    await page.wait_for_selector("#followup-stored", timeout=WAIT_MS)

    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    assert (await page.inner_text("#followup-confirm-count")).strip() == "2"
    await page.click("#followup-confirm")

    # No reload, and no manual navigation: the run, its counters and its stop
    # button have to appear on their own.
    await page.wait_for_selector("#followup-run-status", timeout=WAIT_MS)
    await page.wait_for_selector("#followup-stop", timeout=WAIT_MS)
    await page.wait_for_function("document.getElementById('followup-send-counters') !== null", timeout=WAIT_MS)
    assert "Отправок по этой рассылке ещё не было" not in await page.inner_text("#followup-run")
    run_id = await page.get_attribute("#followup-stop", "data-run-id")
    stored = await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id)
    assert stored is not None
    assert run_id == str(stored.id), "the stop button must address the CURRENT run"

    # The operator stops it before the executor starts, in the browser.
    await page.click("#followup-stop")
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('остановлена окончательно')",
        timeout=WAIT_MS,
    )
    await page.wait_for_selector("#followup-stop", state="detached", timeout=WAIT_MS)
    body = await page.inner_text("body")
    assert "Остановлена оператором" in body
    assert "Уже остановлена" in body

    after_stop = await followup_ledger.load_run(session_maker, run_id=int(run_id))
    assert after_stop is not None and after_stop.stop_requested_at is not None

    # And the executor, run afterwards, reaches nobody.
    sender = CountingSender()
    transports = StubTransports(reader=reader, sender=sender, templates=templates)
    monkeypatch.setattr(followup_dispatch, "Transports", lambda: transports)
    assert (
        await followup_worker.run_once(
            session_maker,
            owner="browser-stop-executor",
            transports=transports,
            heartbeat_interval=60.0,
        )
        is None
    )
    assert sender.count == 0

    # A reload shows the same durable state, and the counters say it.
    await page.reload()
    await page.wait_for_selector("#followup-send-table", timeout=WAIT_MS)
    reloaded = await page.inner_text("body")
    assert "остановлено" in reloaded
    assert "Остановлена оператором" in reloaded

    # A LOST confirm answer is read back from durable state rather than resent.
    # The page is pointed at a prepared offer whose confirmation the browser
    # never sees the answer to: it must show the run that really exists and must
    # not create a second one.
    await page.goto(f"/ops/voucher-mailings/{batch_id}/followup")
    await page.check("#group-delivered_unread")
    await page.fill("#followup-interval", "14")
    async with page.expect_navigation(timeout=WAIT_MS):
        await page.click("#followup-check")
    await page.wait_for_selector("#followup-stored", timeout=WAIT_MS)
    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    # Everyone is tombstoned, so the next allowable run is an honest zero.
    assert (await page.inner_text("#followup-confirm-count")).strip() == "0"

    await page.route("**/followup/confirm", lambda route: route.abort("failed"))
    await page.click("#followup-confirm")
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('Ответ сервера не получен')",
        timeout=WAIT_MS,
    )
    await page.unroute("**/followup/confirm")
    # The aborted request never reached the server, so the durable state is still
    # the stopped run — which is what the page goes and reads.
    await page.wait_for_selector("#followup-run-status", timeout=WAIT_MS)
    from sqlalchemy import func as sql_func

    from altegio_bot.models.models import EasyWeekVoucherFollowupRun

    async with session_maker() as session:
        runs = (await session.execute(select(sql_func.count()).select_from(EasyWeekVoucherFollowupRun))).scalar_one()
    assert int(runs) == 1, "a lost answer must not create a second run"
    assert sender.count == 0


@pytest.mark.parametrize("status_unavailable", [False, True], ids=["status-readable", "status-unreadable"])
async def test_followup_a_lost_confirm_answer_after_the_commit_still_shows_the_run_and_stops_it(
    page, monkeypatch, session_maker, status_unavailable
):
    """§46.8 review R2/F3: an unreadable answer is UNKNOWN, never a refusal.

    The defect: ``response.json()`` failing produced ``data = null``, the page
    said «Отправка не подтверждена» and returned without reconciling. So a
    confirmation that had really committed left a queued run on the server and
    an operator looking at a refusal, with no stop button.

    Reproduced the way it happens in production rather than by aborting before
    the server: the real request is forwarded, the server commits, and only the
    ANSWER is replaced with a proxy's 502 HTML. The browser then has to find the
    stored run and stop it in the browser. If the status read also fails, the
    page must say it is unknown until the operator reloads after recovery.
    """
    import contextlib as _contextlib

    from sqlalchemy import func as sql_func

    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch as followup_dispatch
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.models.models import EasyWeekVoucherFollowupRun
    from altegio_bot.ops import voucher_followup as followup_ops
    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        TemplateReader,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
        location_map as followup_location_map,
    )
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
        CountingSender,
        StubTransports,
        seed_ready_batch,
    )
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader
    from altegio_bot.workers import easyweek_voucher_followup_worker as followup_worker

    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48), raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1", raising=False)
    monkeypatch.setattr(settings, "easyweek_location_map", followup_location_map(), raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_executor_enabled", True, raising=False)
    monkeypatch.setattr(settings, "easyweek_voucher_production_mailing_enabled", False, raising=False)

    batch_id = await seed_ready_batch(session_maker, slots=[{"state": "delivered"}, {"state": "delivered"}])
    reader = FakeHistoryReader(batch_id=batch_id)
    templates = TemplateReader()

    @_contextlib.asynccontextmanager
    async def fake_client():
        yield reader

    monkeypatch.setattr(followup_ops, "EasyWeekClient", lambda *a, **k: fake_client())
    original_proof = followup_ops.preview_module.prove_meta_followup_template

    async def meta_with_reader(given=None):
        return await original_proof(templates)

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", meta_with_reader)

    # The workflow needs the parsed page and its controls, not completion of
    # every document resource. Subsequent waits assert the actual application
    # state; waiting for load here can time out after that state is ready.
    await page.goto(f"/ops/voucher-mailings/{batch_id}/followup", wait_until="domcontentloaded")
    await page.wait_for_selector("#followup-check", timeout=WAIT_MS)
    await page.check("#group-delivered_unread")
    await page.fill("#followup-interval", "14")
    async with page.expect_navigation(wait_until="domcontentloaded", timeout=WAIT_MS):
        await page.click("#followup-check")
    await page.wait_for_selector("#followup-stored", timeout=WAIT_MS)
    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    assert (await page.inner_text("#followup-confirm-count")).strip() == "2"

    # The request IS forwarded and the server DOES commit; only the answer the
    # browser receives is replaced with something it cannot read.
    forwarded: list[int] = []

    async def break_the_answer(route):
        response = await route.fetch()
        forwarded.append(response.status)
        await route.fulfill(
            status=502,
            content_type="text/html; charset=utf-8",
            body="<html><head><title>502</title></head><body>Bad Gateway</body></html>",
        )

    async def break_status_after_commit(route):
        if not forwarded:
            await route.continue_()
            return
        await route.fulfill(status=502, content_type="text/html", body="<html>Status temporarily unavailable</html>")

    if status_unavailable:
        await page.route("**/followup/status", break_status_after_commit)
    await page.route("**/followup/confirm", break_the_answer)
    await page.click("#followup-confirm")
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('неизвестен')",
        timeout=WAIT_MS,
    )
    assert forwarded == [200], "the confirmation must really have reached the server"

    # It must NOT read as a refusal, and the page must have gone and read the
    # durable state: the run and a stop button addressing it.
    result = await page.inner_text("#followup-send-result")
    assert "Отправка не подтверждена" not in result
    assert "Повторное подтверждение не отправляется" in result
    if status_unavailable:
        await page.wait_for_selector("#followup-run-unknown", timeout=WAIT_MS)
        visible_status = await page.inner_text("#followup-run")
        assert "Состояние отправки сейчас прочитать не удалось" in visible_status
        assert "Отправок по этой рассылке ещё не было" not in visible_status
        assert await page.query_selector("#followup-stop") is None
        pending = await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id)
        assert pending is not None and pending.status == "queued"
        assert forwarded == [200], "a failed status read must not repeat confirmation"
        await page.unroute("**/followup/status")
        # Follow the recovery action the page actually offers. This reads the
        # durable run; it must not resubmit the confirmation that created it.
        await page.reload(wait_until="domcontentloaded")
    await page.wait_for_selector("#followup-run-status", timeout=WAIT_MS)
    await page.wait_for_selector("#followup-stop", timeout=WAIT_MS)
    stored = await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id)
    assert stored is not None
    run_id = await page.get_attribute("#followup-stop", "data-run-id")
    assert run_id == str(stored.id)

    # Stopped in the browser as soon as its durable state is available.
    await page.click("#followup-stop")
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('остановлена окончательно')",
        timeout=WAIT_MS,
    )
    await page.wait_for_selector("#followup-stop", state="detached", timeout=WAIT_MS)
    after_stop = await followup_ledger.load_run(session_maker, run_id=int(run_id))
    assert after_stop is not None and after_stop.stop_requested_at is not None

    sender = CountingSender()
    transports = StubTransports(reader=reader, sender=sender, templates=templates)
    monkeypatch.setattr(followup_dispatch, "Transports", lambda: transports)
    assert (
        await followup_worker.run_once(
            session_maker,
            owner="browser-lost-answer",
            transports=transports,
            heartbeat_interval=60.0,
        )
        is None
    )
    assert sender.count == 0

    # One run, not two: an unknown answer is reconciled, never re-confirmed.
    async with session_maker() as session:
        runs = (await session.execute(select(sql_func.count()).select_from(EasyWeekVoucherFollowupRun))).scalar_one()
    assert int(runs) == 1
    assert forwarded == [200], "reconciliation and stopping must not repeat confirmation"
    await page.unroute("**/followup/confirm")

    # And the other half of the same contract: a request that genuinely never
    # reached the server. Also unknown, also reconciled, and it creates nothing.
    await page.goto(f"/ops/voucher-mailings/{batch_id}/followup", wait_until="domcontentloaded")
    await page.wait_for_selector("#followup-check", timeout=WAIT_MS)
    await page.check("#group-delivered_unread")
    await page.fill("#followup-interval", "14")
    async with page.expect_navigation(wait_until="domcontentloaded", timeout=WAIT_MS):
        await page.click("#followup-check")
    await page.wait_for_selector("#followup-stored", timeout=WAIT_MS)
    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    await page.route("**/followup/confirm", lambda route: route.abort("failed"))
    await page.click("#followup-confirm")
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('Ответ сервера не получен')",
        timeout=WAIT_MS,
    )
    await page.unroute("**/followup/confirm")
    await page.wait_for_selector("#followup-run-status", timeout=WAIT_MS)
    async with session_maker() as session:
        runs = (await session.execute(select(sql_func.count()).select_from(EasyWeekVoucherFollowupRun))).scalar_one()
    assert int(runs) == 1, "a request that never arrived must not create a run"
    assert sender.count == 0
    # This status belongs to the older stopped approval, not the lost request.
    assert await page.is_disabled("#followup-prepare")
    await page.wait_for_selector("#followup-confirmation-unknown", timeout=WAIT_MS)
    unresolved = await page.inner_text("#followup-confirmation-unknown")
    assert "текущего подтверждения неизвестен" in unresolved
    assert "предыдущая отправка" in unresolved
    assert "обновите страницу" in unresolved
    await page.dispatch_event("#followup-prepare", "click")
    assert "неизвестен" in await page.inner_text("#followup-send-result")
    assert not await page.is_visible("#followup-confirm-panel")

    # A real, readable server refusal is different from both lost-answer cases.
    # Close the fence only after preparing the offer, so confirm reaches its
    # own guard and returns accepted:false without creating another run.
    await page.reload(wait_until="domcontentloaded")
    await page.wait_for_selector("#followup-prepare", timeout=WAIT_MS)
    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", False)
    async with page.expect_response(lambda response: response.url.endswith("/followup/confirm")) as refusal:
        await page.click("#followup-confirm")
    response = await refusal.value
    assert response.status == 409
    assert (await response.json())["accepted"] is False
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('Отправка не подтверждена')",
        timeout=WAIT_MS,
    )
    assert "неизвестен" not in await page.inner_text("#followup-send-result")
    async with session_maker() as session:
        runs = (await session.execute(select(sql_func.count()).select_from(EasyWeekVoucherFollowupRun))).scalar_one()
    assert int(runs) == 1
    assert sender.count == 0


async def _followup_offer_in_browser(page, monkeypatch, session_maker):
    from altegio_bot.ops import voucher_followup as followup_ops
    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import TemplateReader, location_map
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import seed_ready_batch
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader

    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48))
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1")
    monkeypatch.setattr(settings, "easyweek_location_map", location_map())
    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", True)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_executor_enabled", True)
    monkeypatch.setattr(settings, "easyweek_voucher_production_mailing_enabled", False)
    batch_id = await seed_ready_batch(session_maker, slots=[{"state": "delivered"}, {"state": "delivered"}])
    reader = FakeHistoryReader(batch_id=batch_id)
    templates = TemplateReader()

    @contextlib.asynccontextmanager
    async def fake_client():
        yield reader

    monkeypatch.setattr(followup_ops, "EasyWeekClient", lambda *a, **kw: fake_client())
    original_proof = followup_ops.preview_module.prove_meta_followup_template

    async def prove_template(given=None):
        return await original_proof(templates)

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", prove_template)
    await page.goto(f"/ops/voucher-mailings/{batch_id}/followup", wait_until="domcontentloaded")
    await page.wait_for_selector("#followup-check", timeout=WAIT_MS)
    await page.check("#group-delivered_unread")
    await page.fill("#followup-interval", "14")
    async with page.expect_navigation(wait_until="domcontentloaded", timeout=WAIT_MS):
        await page.click("#followup-check")
    await page.wait_for_selector("#followup-stored", timeout=WAIT_MS)
    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    assert (await page.inner_text("#followup-confirm-count")).strip() == "2"
    return batch_id, reader, templates


async def _followup_stop_in_browser_before_execution(page, session_maker, *, batch_id, reader, templates):
    from sqlalchemy import func as sql_func

    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.models.models import EasyWeekVoucherFollowupRun
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, StubTransports, rows_of
    from altegio_bot.workers import easyweek_voucher_followup_worker as followup_worker

    await page.wait_for_selector("#followup-stop", timeout=WAIT_MS)
    stored = await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id)
    assert stored is not None and stored.status == "queued"
    assert await page.get_attribute("#followup-stop", "data-run-id") == str(stored.id)
    await page.click("#followup-stop")
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('остановлена окончательно')",
        timeout=WAIT_MS,
    )
    stopped = await followup_ledger.load_run(session_maker, run_id=stored.id)
    assert stopped is not None and stopped.stop_requested_at is not None
    sender = CountingSender()
    assert (
        await followup_worker.run_once(
            session_maker,
            owner="browser-confirmation-recovery",
            transports=StubTransports(reader=reader, sender=sender, templates=templates),
            heartbeat_interval=60.0,
        )
        is None
    )
    assert sender.count == 0
    rows = await rows_of(session_maker, run_id=stored.id)
    assert len(rows) == 2
    assert all(row.status == "stopped" and row.attempt_count == 0 for row in rows.values())
    async with session_maker() as session:
        count = (await session.execute(select(sql_func.count()).select_from(EasyWeekVoucherFollowupRun))).scalar_one()
    assert count == 1
    assert_no_page_errors(page)


async def test_followup_cancellation_is_only_available_before_confirmation_starts(page, monkeypatch, session_maker):
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, StubTransports
    from altegio_bot.workers import easyweek_voucher_followup_worker as followup_worker

    batch_id, reader, templates = await _followup_offer_in_browser(page, monkeypatch, session_maker)
    committed = asyncio.Event()
    release = asyncio.Event()
    confirmations: list[int] = []

    async def hold_committed_answer(route):
        response = await route.fetch()
        confirmations.append(response.status)
        committed.set()
        await release.wait()
        await route.fulfill(response=response)

    await page.route("**/followup/confirm", hold_committed_answer)
    await page.click("#followup-cancel")
    assert "Подтверждение отменено" in await page.inner_text("#followup-send-result")
    assert confirmations == []
    assert await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id) is None
    sender = CountingSender()
    assert (
        await followup_worker.run_once(
            session_maker,
            owner="browser-cancel-before-confirm",
            transports=StubTransports(reader=reader, sender=sender, templates=templates),
            heartbeat_interval=60.0,
        )
        is None
    )
    assert sender.count == 0

    await page.click("#followup-prepare")
    await page.wait_for_selector("#followup-confirm-panel:not(.d-none)", timeout=WAIT_MS)
    try:
        await page.click("#followup-confirm")
        await asyncio.wait_for(committed.wait(), timeout=WAIT_MS / 1000)
        assert confirmations == [200]
        run = await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id)
        assert run is not None and run.status == "queued"
        assert await page.is_disabled("#followup-cancel")
        assert await page.is_disabled("#followup-prepare")
        # A queued event must not turn an in-flight request into a local cancellation.
        await page.dispatch_event("#followup-cancel", "click")
        await page.dispatch_event("#followup-confirm", "click")
        await page.dispatch_event("#followup-prepare", "click")
        message = await page.inner_text("#followup-send-result")
        assert message == "Подтверждаем…"
        assert "Подтверждение отменено" not in message
        assert "Ничего не отправлено" not in message
        assert confirmations == [200]
    finally:
        release.set()
    await page.wait_for_function(
        "document.getElementById('followup-send-result').textContent.includes('Отправка подтверждена')",
        timeout=WAIT_MS,
    )
    await _followup_stop_in_browser_before_execution(
        page, session_maker, batch_id=batch_id, reader=reader, templates=templates
    )
    assert confirmations == [200]


@pytest.mark.parametrize("reconciliation_unavailable", [False, True], ids=["recovered", "unknown-then-recovered"])
async def test_followup_lost_commit_acknowledgement_is_reconciled_without_confirm_retry(
    page, monkeypatch, session_maker, reconciliation_unavailable
):
    from asyncpg.exceptions import ConnectionDoesNotExistError
    from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_connection
    from sqlalchemy.exc import SQLAlchemyError

    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger

    batch_id, reader, templates = await _followup_offer_in_browser(page, monkeypatch, session_maker)
    original_commit = AsyncAdapt_asyncpg_connection._commit_and_discard
    lost_ack: list[bool] = []
    confirmations: list[int] = []

    async def lose_commit_ack(connection):
        await original_commit(connection)
        if not lost_ack:
            lost_ack.append(True)
            raise ConnectionDoesNotExistError("synthetic loss of COMMIT acknowledgement")

    async def recovery_unavailable(*args, **kwargs):
        assert lost_ack == [True]
        raise SQLAlchemyError("synthetic unavailable confirmation reconciliation")

    async def unavailable_status(route):
        if not lost_ack:
            await route.continue_()
            return
        await route.fulfill(status=503, content_type="text/html", body="<html>Status unavailable</html>")

    async def count_confirm(route):
        response = await route.fetch()
        confirmations.append(response.status)
        await route.fulfill(response=response)

    monkeypatch.setattr(AsyncAdapt_asyncpg_connection, "_commit_and_discard", lose_commit_ack)
    if reconciliation_unavailable:
        monkeypatch.setattr(followup_ledger, "reconcile_confirmation", recovery_unavailable)
        await page.route("**/followup/status", unavailable_status)
    await page.route("**/followup/confirm", count_confirm)
    async with page.expect_response(lambda response: response.url.endswith("/followup/confirm")) as confirmation:
        await page.click("#followup-confirm")
    response = await confirmation.value
    payload = await response.json()
    assert lost_ack == [True], "the failure must happen after a real database commit"
    stored = await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id)
    assert stored is not None and stored.status == "queued"
    if reconciliation_unavailable:
        assert response.status == 503
        assert payload["accepted"] is None
        assert payload["uncertain"] is True
        await page.wait_for_function(
            "document.getElementById('followup-send-result').textContent.includes('неизвестен')",
            timeout=WAIT_MS,
        )
        message = await page.inner_text("#followup-send-result")
        assert "Отправка не подтверждена" not in message
        assert "Ничего не отправлено" not in message
        await page.wait_for_selector("#followup-run-unknown", timeout=WAIT_MS)
        assert "Отправок по этой рассылке ещё не было" not in await page.inner_text("#followup-run")
        assert await page.query_selector("#followup-stop") is None
        assert await page.is_disabled("#followup-prepare")
        await page.dispatch_event("#followup-prepare", "click")
        await page.dispatch_event("#followup-cancel", "click")
        assert "неизвестен" in await page.inner_text("#followup-send-result")
        assert confirmations == [503]
        await page.unroute("**/followup/status")
        await page.reload(wait_until="domcontentloaded")
    else:
        assert response.status == 200
        assert payload["accepted"] is True
        assert payload["created"] is False
        assert payload["run_id"] == stored.id
    await _followup_stop_in_browser_before_execution(
        page, session_maker, batch_id=batch_id, reader=reader, templates=templates
    )
    assert confirmations == ([503] if reconciliation_unavailable else [200])


async def test_followup_unknown_confirmation_without_a_run_does_not_enable_another_confirm(
    page, monkeypatch, session_maker
):
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger as followup_ledger
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, StubTransports
    from altegio_bot.workers import easyweek_voucher_followup_worker as followup_worker

    batch_id, reader, templates = await _followup_offer_in_browser(page, monkeypatch, session_maker)
    requests: list[str] = []

    async def lose_request(route):
        requests.append(route.request.method)
        await route.abort("failed")

    await page.route("**/followup/confirm", lose_request)
    await page.click("#followup-confirm")
    await page.wait_for_selector("#followup-run-unknown", timeout=WAIT_MS)
    assert "неизвестен" in await page.inner_text("#followup-send-result")
    assert "Отправок по этой рассылке ещё не было" not in await page.inner_text("#followup-run")
    assert await page.is_disabled("#followup-prepare")
    await page.dispatch_event("#followup-prepare", "click")
    await page.dispatch_event("#followup-confirm", "click")
    await page.dispatch_event("#followup-cancel", "click")
    assert requests == ["POST"]
    assert "неизвестен" in await page.inner_text("#followup-send-result")
    assert await followup_ledger.latest_run_for_batch(session_maker, source_batch_id=batch_id) is None
    sender = CountingSender()
    assert (
        await followup_worker.run_once(
            session_maker,
            owner="browser-unknown-no-run",
            transports=StubTransports(reader=reader, sender=sender, templates=templates),
            heartbeat_interval=60.0,
        )
        is None
    )
    assert sender.count == 0
    await page.reload(wait_until="domcontentloaded")
    await page.wait_for_selector("#followup-prepare", timeout=WAIT_MS)
    assert requests == ["POST"]
    assert_no_page_errors(page)


async def test_scheduled_deliver_requires_opt_in_and_displays_the_exact_authorized_rule(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule
    from altegio_bot.ops import voucher_followup as followup_ops
    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import TemplateReader
    from altegio_bot.tests.test_easyweek_voucher_schedule_authorisation import prepare_delivery

    source = await prepare_delivery(session_maker, transports, monkeypatch, count=1)
    await page.goto(f"/ops/voucher-mailings/{source['batch_id']}")
    assert not await page.is_checked("#schedule-enabled")
    await page.wait_for_selector("#btn-stage-deliver:not([disabled])")
    await page.check("#schedule-enabled")
    await page.select_option("#schedule-mode", "delivered_unread")
    await page.fill("#schedule-start", "7")
    await page.fill("#schedule-end", "10")
    await page.click("#btn-stage-deliver")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    summary = await page.inner_text("#confirm-summary")
    assert "Доставлено, прочтение не подтверждено" in summary
    assert "от 7 до 10 суток" in summary
    assert "до 1 повторных сообщений" in summary
    assert "antworten Sie mit STOP." in summary
    await page.fill("#schedule-end", "9")
    assert not await page.is_visible("#btn-confirm")
    await page.click("#btn-stage-deliver")
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    assert "от 7 до 9 суток" in await page.inner_text("#confirm-summary")
    await _press_confirm(page)
    async with session_maker() as db:
        schedule = (await db.scalars(select(EasyWeekVoucherFollowupSchedule))).one()
        assert (schedule.start_days, schedule.end_days) == (7, 9)
    await page.wait_for_selector("#schedule-controls", state="hidden")
    monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", False)
    original_proof = followup_ops.preview_module.prove_meta_followup_template

    async def prove_with_test_template():
        return await original_proof(TemplateReader())

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", prove_with_test_template)
    await page.goto(f"/ops/voucher-mailings/{source['batch_id']}/followup")
    await page.get_by_text("Автоматическая отправка отключена в текущих настройках.").wait_for()
    page.once("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    await page.get_by_role("button", name="Остановить расписание").click()
    await page.get_by_text("Расписание остановлено", exact=True).wait_for()
    async with session_maker() as db:
        report = await followup_ops.schedule_module.schedule_reports(db, batch_id=source["batch_id"])
        assert report[0]["attempts"] == 0
        assert report[0]["counters"] == {"stopped": 1}
    assert_no_page_errors(page)


async def test_scheduled_status_refreshes_after_an_error_until_the_last_post_settles(page, session_maker, monkeypatch):
    from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch
    from altegio_bot.ops import voucher_followup as followup_ops
    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW, TemplateReader, location_map
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, unknown
    from altegio_bot.tests.test_easyweek_scheduled_execution import authorize

    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48))
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1")
    monkeypatch.setattr(settings, "easyweek_location_map", location_map())
    for name in ("send", "executor", "scheduler"):
        monkeypatch.setattr(settings, f"easyweek_voucher_followup_{name}_enabled", True)
    batch, carrier, _ = await authorize(session_maker)
    proof = followup_ops.preview_module.prove_meta_followup_template

    async def template_proof(reader=None):
        return await proof(reader or TemplateReader())

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", template_proof)
    requests = []

    async def fail_second_status(route):
        requests.append(route.request.method)
        if len(requests) == 2:
            await route.fulfill(status=503, json={"detail": "test database unavailable"})
        else:
            await route.continue_()

    await page.clock.install()
    await page.route("**/followup/status", fail_second_status)
    async with page.expect_response(lambda response: response.url.endswith("/followup/status")):
        await page.goto(f"/ops/voucher-mailings/{batch}/followup")
    schedule = page.locator("section.card").filter(has_text="Автоматический follow-up")
    assert "Попыток: 0" in await schedule.inner_text()
    await page.evaluate("window.reviewPageInstance = 'original'")
    entered, release = asyncio.Event(), asyncio.Event()

    class WaitingSender(CountingSender):
        async def send_voucher_template(self, **kwargs):
            result = await super().send_voucher_template(**kwargs)
            entered.set()
            await release.wait()
            return result

    carrier.sender_obj = sender = WaitingSender(answers=[unknown()])
    worker = asyncio.create_task(scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW))
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        await page.get_by_text("Показаны последние полученные данные расписания.", exact=False).wait_for(timeout=6000)
        assert "Попыток: 0" in await schedule.inner_text()
        await schedule.get_by_text("попытка начата", exact=True).wait_for(timeout=6000)
        assert "Попыток: 1" in await schedule.inner_text()
    finally:
        release.set()
        await worker
    await schedule.get_by_text("результат неизвестен", exact=True).wait_for(timeout=6000)
    assert sender.count == 1 and await page.evaluate("window.reviewPageInstance") == "original"
    assert not await page.get_by_text("Показаны последние полученные данные расписания.", exact=False).is_visible()

    # After the final result, further browser time must not cause a new status request.
    reads = len(requests)
    await page.clock.fast_forward(8000)
    status = await page.evaluate("() => fetch(location.pathname + '/status').then(r => r.json())")
    assert status["run"] is None and status["schedules"][0]["rows"][0]["outcome"] == "unknown"
    assert len(requests) == reads + 1
    assert_no_page_errors(page)


# ===========================================================================
# §48 — one page, one confirmation, in a real browser
# ===========================================================================


async def _unified_reader(session_maker, *, count: int):
    from altegio_bot.tests.easyweek_voucher_10eur_fixtures import (
        FakeReader as GiftReader,
    )
    from altegio_bot.tests.easyweek_voucher_10eur_fixtures import (
        seed_template_and_sender as seed_gift_template,
    )
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import approved_meta_templates

    run_id, _ = await seed_production_preview(session_maker, count=count)
    await seed_gift_template(session_maker)
    return run_id, GiftReader(count=count, meta_templates=[meta_template(), *approved_meta_templates()])


async def _enable_followup_for_browser(session_maker, monkeypatch) -> None:
    from altegio_bot.campaigns.easyweek_voucher_followup import followup_template_contract as followup_message
    from altegio_bot.models.models import PROVIDER_EASYWEEK, MessageTemplate
    from altegio_bot.settings import settings
    from altegio_bot.tests.easyweek_voucher_production_fixtures import COMPANY_ID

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
    monkeypatch.setattr(settings, "chatwoot_enabled", False)


async def _drain_chain_through_pay(session_maker, transports, reader, *, count: int) -> int:
    from altegio_bot.tests.easyweek_voucher_10eur_fixtures import marker_orders as gift_orders

    transports.use(reader=reader)
    frozen = await _drain(session_maker)
    assert frozen is not None and frozen.stage == "freeze", frozen
    assert (frozen.status, frozen.outcome_code, frozen.reason_codes) == ("completed", "frozen", ())
    batch_id = int(frozen.batch_id or 0)
    reader.orders.update(await gift_orders(session_maker, batch_id=batch_id))

    transports.use(reader=reader, mutator=FakeMutator(create_sequence=[_ok(i) for i in range(count)]))
    assert await _drain(session_maker) is not None
    settles = await gift_orders(session_maker, batch_id=batch_id, status="paid")
    transports.use(
        reader=reader,
        mutator=FakeMutator(pay_sequence=[_ok(i) for i in range(count)], reader=reader, settles=settles),
    )
    assert await _drain(session_maker) is not None
    return batch_id


async def _drain_chain(session_maker, transports, reader, *, count: int) -> int:
    """Carry a launched chain through all four stages with the real executor."""
    batch_id = await _drain_chain_through_pay(session_maker, transports, reader, count=count)
    transports.use(reader=reader, sender=FakeSender())
    assert await _drain(session_maker) is not None
    # One more pass is what notices DELIVER proved out and closes the chain.
    transports.use(reader=reader)
    await _drain(session_maker)
    assert (await ledger_module.load(session_maker, batch_id=batch_id)).exists
    return batch_id


async def test_the_unified_page_runs_a_whole_mailing_after_one_confirmation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """§48.5 item 1: one page, one explicit confirmation, all four stages, visible progress.

    Every value typed and every element clicked below is the operator's own, and
    the only mutation request the browser ever makes is the single launch POST.
    There is no stage button on this page to press.
    """
    count = 2
    run_id, reader = await _unified_reader(session_maker, count=count)
    await _enable_followup_for_browser(session_maker, monkeypatch)
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
    # The composition check starts BY ITSELF once the preview exists (§48.3).
    await page.wait_for_selector("#composition-table")
    assert (await page.inner_text("#c-count")).strip() == str(count)
    assert f"{count * 10:.2f}" in await page.inner_text("#c-total")
    # The approved terms are on this page, not hidden behind a disclosure.
    terms = await page.inner_text(".voucher-terms")
    assert "10 EUR" in terms and "Одноразовый" in terms

    # The follow-up question is visible from the start and is a BLOCKER until
    # it is answered. "Off" and "unanswered" are not the same thing.
    assert await page.is_visible("#chain-followup")
    await page.wait_for_selector("#chain-blocker-list")
    assert "Выберите follow-up" in await page.inner_text("#chain-blocker-list")
    assert await page.is_disabled("#btn-chain-launch")

    await page.check("#followup-unread")
    await page.fill("#followup-start", "7.5")
    await page.fill("#followup-end", "10")
    assert await page.is_disabled("#btn-chain-launch")
    assert "целыми числами" in await page.inner_text("#chain-blocker-list")
    await page.fill("#followup-start", "7")

    # The summary above the button carries the branch, the period, N, the nominal
    # and the issue price SEPARATELY, and the chosen follow-up.
    await page.wait_for_selector("#chain-summary-table")
    summary = await page.inner_text("#chain-summary-table")
    assert "Karlsruhe 322579" in summary
    assert f"{count * 10:.2f}" in summary
    assert "0.00" in summary and "Aktionsgutscheine" in summary
    assert "Доставлено, прочтение не подтверждено" in summary
    assert "от 7 до 10 дней" in summary

    await page.wait_for_selector("#btn-chain-launch:not([disabled])")
    assert f"Отправить {count} получателям" in (await page.inner_text("#btn-chain-launch"))
    await page.click("#btn-chain-launch")
    await page.wait_for_selector("#chain-state")
    assert "Цепочка выполняется" in await page.inner_text("#chain-state")
    # And the chosen rule stays visible after the launch (§48.3).
    assert "Доставлено, прочтение не подтверждено" in await page.inner_text("#chain-state")

    batch_id = await _drain_chain(session_maker, transports, reader, count=count)

    await page.wait_for_selector('#chain-steps li[data-stage="deliver"][data-state="done"]', timeout=20_000)
    assert "Цепочка завершена" in await page.inner_text("#chain-state")
    # The delivery facts are counted apart from one another, as always.
    await _wait_for_slots_text(page, "provider_accepted")
    facts = await page.inner_text("#delivery-panel")
    assert "Meta приняла" in facts
    await page.wait_for_selector("#followup-progress a")
    assert "Расписание №" in await page.inner_text("#followup-progress")
    assert await page.get_attribute("#followup-progress a", "href") == f"/ops/voucher-mailings/{batch_id}/followup"
    await page.get_by_text("Заметки Chatwoot по получателям", exact=True).click()
    copy_rows = page.locator("#copy-panel details tbody tr")
    assert await copy_rows.count() == count
    assert "Исходное" in await copy_rows.first.inner_text()
    # And exactly one schedule was created, with the window the operator chose.
    async with session_maker() as db:
        schedule = (await db.scalars(select(EasyWeekVoucherFollowupSchedule))).one()
        assert (schedule.audience_mode, schedule.start_days, schedule.end_days) == ("delivered_unread", 7, 10)
        batches = list((await db.scalars(select(EasyWeekVoucherProductionBatch))).all())
    assert [int(row.id) for row in batches] == [batch_id]
    assert_no_page_errors(page)


async def test_the_unified_page_offers_no_follow_up_as_an_explicit_choice(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """§48.5 item 1: the no-follow-up path is a choice, and it creates no schedule."""
    count = 1
    run_id, reader = await _unified_reader(session_maker, count=count)
    await _enable_followup_for_browser(session_maker, monkeypatch)
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-off")
    # Choosing "off" closes the window inputs rather than leaving them to be read.
    await page.wait_for_selector("#followup-window", state="hidden")
    await page.wait_for_selector("#btn-chain-launch:not([disabled])")
    assert "Без follow-up" in await page.inner_text("#chain-summary-table")
    await page.click("#btn-chain-launch")
    await page.wait_for_selector("#chain-state")

    await _drain_chain(session_maker, transports, reader, count=count)
    await page.wait_for_selector('#chain-steps li[data-stage="deliver"][data-state="done"]', timeout=20_000)
    assert "Без follow-up" in await page.inner_text("#chain-state")
    async with session_maker() as db:
        assert list((await db.scalars(select(EasyWeekVoucherFollowupSchedule))).all()) == []
    assert_no_page_errors(page)


async def test_the_unified_page_offers_the_second_follow_up_audience_too(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """§48.5 item 1: both existing audiences are selectable, with their own window."""
    count = 1
    run_id, reader = await _unified_reader(session_maker, count=count)
    await _enable_followup_for_browser(session_maker, monkeypatch)
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-any")
    await page.fill("#followup-start", "5")
    await page.fill("#followup-end", "9")
    await page.wait_for_selector("#btn-chain-launch:not([disabled])")
    assert "Доставлено или прочитано" in await page.inner_text("#chain-summary-table")
    await page.click("#btn-chain-launch")
    await page.wait_for_selector("#chain-state")

    await _drain_chain(session_maker, transports, reader, count=count)
    async with session_maker() as db:
        schedule = (await db.scalars(select(EasyWeekVoucherFollowupSchedule))).one()
        assert (schedule.audience_mode, schedule.start_days, schedule.end_days) == (
            "delivered_unread_or_read",
            5,
            9,
        )
    assert_no_page_errors(page)


async def test_the_unified_page_keeps_the_chosen_follow_up_across_a_reload(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """§48.5 item 1: a refresh does not reset the fields, and creates nothing."""
    run_id, reader = await _unified_reader(session_maker, count=1)
    await _enable_followup_for_browser(session_maker, monkeypatch)
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-unread")
    await page.fill("#followup-start", "8")
    await page.fill("#followup-end", "12")
    await page.wait_for_selector("#btn-chain-launch:not([disabled])")

    await page.reload()
    await page.wait_for_selector("#composition-table")
    assert await page.is_checked("#followup-unread")
    assert await page.input_value("#followup-start") == "8"
    assert await page.input_value("#followup-end") == "12"
    # And the refresh itself authorised and froze nothing.
    async with session_maker() as db:
        assert list((await db.scalars(select(EasyWeekVoucherMailingWorkflow))).all()) == []
        assert list((await db.scalars(select(EasyWeekVoucherProductionBatch))).all()) == []
    assert_no_page_errors(page)


async def test_the_new_unified_preview_keeps_its_followup_draft_and_checks_composition(
    session_maker, easyweek_zero_visit_configuration, page, monkeypatch
):
    from altegio_bot.campaigns import easyweek_segment
    from altegio_bot.models.models import CampaignRun
    from altegio_bot.tests.easyweek_preview_history_fixtures import (
        SyntheticEasyWeek,
        patch_preview_reader,
        patch_preview_sessions,
    )

    monkeypatch.setattr(easyweek_segment, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)
    patch_preview_reader(monkeypatch, SyntheticEasyWeek())
    await page.goto("/ops/voucher-mailings/unified")
    await page.fill("#period-first", "2026-10-01")
    await page.fill("#period-last", "2026-10-31")
    await page.check("#followup-any")
    await page.fill("#followup-start", "8")
    await page.fill("#followup-end", "12")
    async with page.expect_request("**/voucher-mailings/api/composition"):
        await page.click("#btn-create-preview")
    await page.wait_for_url(re.compile(r"/ops/voucher-mailings/unified\?preview_run_id=\d+$"))
    assert await page.is_checked("#followup-any")
    assert await page.input_value("#followup-start") == "8"
    assert await page.input_value("#followup-end") == "12"
    async with page.expect_request("**/voucher-mailings/api/composition"):
        await page.reload()
    assert await page.is_checked("#followup-any")
    await page.goto("/ops/voucher-mailings/unified")
    assert not await page.locator('input[name="followup-mode"]:checked').count()
    for field in ("followup-start", "followup-end"):
        assert await page.input_value(f"#{field}") == ""
    assert await page.input_value("#period-first") == "2026-10-01"
    assert await page.input_value("#period-last") == "2026-10-31"
    async with session_maker() as db:
        snapshot = (await db.scalars(select(CampaignRun))).one()
        assert snapshot.mode == "preview" and snapshot.provider == "easyweek"
        assert not (await db.scalars(select(EasyWeekVoucherMailingWorkflow))).all()
    assert_no_page_errors(page)


async def test_the_unified_page_can_stop_the_batch_it_discovered_without_reloading(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    run_id, reader = await _unified_reader(session_maker, count=1)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-off")
    await page.click("#btn-chain-launch")
    await page.wait_for_selector("#chain-state")
    frozen = await _drain(session_maker)
    assert frozen is not None and frozen.stage == "freeze" and frozen.batch_id is not None
    await page.wait_for_selector("#btn-stop:not(.d-none)")
    page.once("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    async with page.expect_response("**/voucher-mailings/api/chain/stop") as result:
        await page.click("#btn-stop")
    assert (await result.value).ok
    stop = await ledger_module.stop_state(session_maker, batch_id=frozen.batch_id)
    assert stop.as_safe_dict()["stop_terminal"]
    assert await _drain(session_maker) is None
    await page.wait_for_function("document.querySelector('#chain-state').textContent.includes('остановлена')")
    assert_no_page_errors(page)


async def test_a_page_opened_during_queued_freeze_can_stop_the_workflow_terminally(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    run_id, reader = await _unified_reader(session_maker, count=1)
    transports.use(reader=reader)
    path = f"/ops/voucher-mailings/unified?preview_run_id={run_id}"
    await page.goto(path)
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-off")
    async with page.expect_response("**/voucher-mailings/api/chain/launch") as first:
        await page.click("#btn-chain-launch")
    started = await (await first.value).json()
    assert started["workflow"]["batch_id"] is None
    steps = await workflow_module.advance(session_maker, transports=transports)
    assert [(step.stage, step.action) for step in steps] == [("freeze", "derived")]

    # Open a second page with a running workflow but no batch in the rendered response.
    second = watch_for_errors(await page.context.new_page())
    await second.goto(path)
    await second.wait_for_selector("#btn-stop:not(.d-none)")
    assert not await second.is_visible("#launch-panel")
    second.once("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
    async with second.expect_response("**/voucher-mailings/api/chain/stop") as stopped:
        await second.click("#btn-stop")
    assert (await stopped.value).ok
    assert (await (await stopped.value).json())["workflow"]["status"] == "halted"
    await _drain(session_maker)
    assert not (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists

    await second.wait_for_function("document.querySelector('#chain-state').textContent.includes('остановлена')")
    assert "Разрешение на запуск отозвано окончательно" in await second.inner_text("#chain-state")
    assert not await second.is_visible("#launch-panel")
    assert not await second.is_visible("#btn-stop")
    assert_no_page_errors(page)
    assert_no_page_errors(second)


async def test_a_page_opened_during_a_running_workflow_offers_a_new_launch_after_a_freeze_refusal(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    run_id, reader = await _unified_reader(session_maker, count=1)
    transports.use(reader=reader)
    path = f"/ops/voucher-mailings/unified?preview_run_id={run_id}"
    await page.goto(path)
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-off")
    async with page.expect_response("**/voucher-mailings/api/chain/launch") as first:
        await page.click("#btn-chain-launch")
    assert (await first.value).ok
    previous_id = (await first.value).request.post_data_json["confirmation_id"]

    second = watch_for_errors(await page.context.new_page())
    await second.goto(path)
    await second.wait_for_selector("#btn-stop:not(.d-none)")
    assert not await second.is_visible("#launch-panel")
    templates, reader.meta_templates = reader.meta_templates, []
    assert await _drain(session_maker) is None
    reader.meta_templates = templates

    await second.wait_for_selector('#chain-steps li[data-stage="freeze"][data-state="stopped"]')
    await second.wait_for_selector("#composition-table")
    await second.wait_for_selector("#btn-chain-launch:not([disabled])")
    async with second.expect_response("**/voucher-mailings/api/chain/launch") as fresh:
        await second.click("#btn-chain-launch")
    assert (await fresh.value).ok
    assert (await fresh.value).request.post_data_json["confirmation_id"] != previous_id
    assert_no_page_errors(page)
    assert_no_page_errors(second)


async def test_the_unified_page_keeps_the_exact_launch_confirmation_after_an_ambiguous_response(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    run_id, reader = await _unified_reader(session_maker, count=1)
    transports.use(reader=reader)
    launch_url = "**/voucher-mailings/api/chain/launch"
    confirmed = []

    async def lose_first_response(route):
        confirmed.append(route.request.post_data_json)
        if len(confirmed) == 1:
            await route.fulfill(status=502, body="gateway error")
        elif len(confirmed) == 2:
            await route.fulfill(
                status=409,
                json={"accepted": False, "reasons": ["voucher_production_database_unavailable"], "workflow": None},
            )
        else:
            await route.continue_()

    await page.route(launch_url, lose_first_response)
    await page.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-off")
    await page.click("#btn-chain-launch")
    await page.get_by_text("Читаю состояние с сервера.", exact=False).wait_for()
    await page.reload()
    retry = page.get_by_role("button", name="Повторить то же подтверждение")
    await retry.wait_for()
    assert len(confirmed) == 1
    assert await page.is_disabled("#followup-unread")
    await retry.click()
    await page.get_by_text("Исход подтверждения неизвестен.", exact=False).wait_for()
    async with page.expect_response(launch_url) as response:
        await retry.click()
    assert (await response.value).ok
    assert len(confirmed) == 3 and confirmed[0] == confirmed[1] == confirmed[2]
    await page.wait_for_selector("#chain-state")
    assert_no_page_errors(page)


async def test_a_deliver_preparation_refusal_keeps_pay_done_and_links_to_the_refund(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    run_id, reader = await _unified_reader(session_maker, count=1)
    transports.use(reader=reader)
    await page.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-off")
    await page.click("#btn-chain-launch")
    await page.wait_for_selector("#chain-state")
    batch_id = await _drain_chain_through_pay(session_maker, transports, reader, count=1)

    # Meta stopped listing the approved template before the worker prepared DELIVER.
    templates, reader.meta_templates = reader.meta_templates, []
    sender = FakeSender()
    transports.use(reader=reader, sender=sender)
    assert await _drain(session_maker) is None
    assert sender.calls == 0
    await page.wait_for_selector('#chain-steps li[data-stage="deliver"][data-state="stopped"]')
    assert await page.is_visible('#chain-steps li[data-stage="pay"][data-state="done"]')

    reader.meta_templates = templates
    await page.get_by_role("link", name="Возврат в карточке рассылки").click()
    await page.wait_for_url(f"**/ops/voucher-mailings/{batch_id}#slots-panel")
    await page.locator("#slots-table button[data-slot='1']").click()
    await page.wait_for_selector("#confirm-panel:not(.d-none)")
    assert "Synthetic Production 1" in await page.inner_text("#confirm-summary")
    assert_no_page_errors(page)


async def test_the_unified_page_keeps_a_blocking_reason_visible_and_the_button_off(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """§48.5 item 1 and item 3: a blocker stays on screen and nothing can launch.

    The audience cannot be proven, so the page shows why — per row and as a
    batch blocker — and the one button stays disabled however the follow-up is
    answered.
    """
    from altegio_bot.tests.easyweek_voucher_10eur_fixtures import (
        FakeReader as GiftReader,
    )
    from altegio_bot.tests.easyweek_voucher_10eur_fixtures import (
        seed_template_and_sender as seed_gift_template,
    )

    run_id, _ = await seed_production_preview(session_maker, count=1)
    await seed_gift_template(session_maker)
    reader = GiftReader(count=1)
    reader.customers = {}
    transports.use(reader=reader)

    await page.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-off")
    await page.wait_for_selector("#chain-blocker-list")
    assert "Состав не подтверждён" in await page.inner_text("#chain-blocker-list")
    assert await page.is_disabled("#btn-chain-launch")
    # The per-row reason is still there, and so is the blocker, after a refresh.
    await page.reload()
    await page.wait_for_selector("#composition-table")
    await page.wait_for_selector("#chain-blocker-list")
    assert await page.is_disabled("#btn-chain-launch")
    async with session_maker() as db:
        assert list((await db.scalars(select(EasyWeekVoucherMailingWorkflow))).all()) == []
    assert_no_page_errors(page)


async def test_two_unified_tabs_pressing_the_button_launch_one_chain(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, monkeypatch
):
    """§48.5 item 2: two tabs, two presses, one chain and one batch."""
    count = 1
    run_id, reader = await _unified_reader(session_maker, count=count)
    await _enable_followup_for_browser(session_maker, monkeypatch)
    transports.use(reader=reader)

    second = watch_for_errors(await page.context.new_page())
    for tab in (page, second):
        await tab.goto(f"/ops/voucher-mailings/unified?preview_run_id={run_id}")
        await tab.wait_for_selector("#composition-table")
        await tab.check("#followup-off")
        await tab.wait_for_selector("#btn-chain-launch:not([disabled])")

    await asyncio.gather(page.click("#btn-chain-launch"), second.click("#btn-chain-launch"))
    await page.wait_for_selector("#chain-state")
    await second.wait_for_selector("#chain-state")

    async with session_maker() as db:
        chains = list((await db.scalars(select(EasyWeekVoucherMailingWorkflow))).all())
    assert len(chains) == 1

    await _drain_chain(session_maker, transports, reader, count=count)
    async with session_maker() as db:
        assert len(list((await db.scalars(select(EasyWeekVoucherProductionBatch))).all())) == 1
    assert_no_page_errors(page)
    assert_no_page_errors(second)


async def test_stop_is_offered_from_the_launch_on_and_survives_an_unreadable_status(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports
):
    """Review scenario 2: STOP is there when it is needed — and it WORKS there.

    The moments an operator has to be able to stop and previously could not:
    immediately after the confirmed launch, on reopening a page whose chain is
    already running, and while the status read is failing — which is exactly
    when they reach for it, and when a lost answer makes them press again.

    The status endpoint never reports a successful read. In particular, the
    reads after launch and after a lost STOP response remain pending while the
    next operator action is taken.
    """
    count = 1
    run_id, reader = await _unified_reader(session_maker, count=count)
    transports.use(reader=reader)
    path = f"/ops/voucher-mailings/unified?preview_run_id={run_id}"
    release_status = asyncio.Event()
    status_requested = asyncio.Event()

    async def status_unreadable(route):
        status_requested.set()
        await release_status.wait()
        await route.fulfill(status=503, json={"status_known": False, "reasons": ["x"]})

    await page.context.route("**/voucher-mailings/api/status**", status_unreadable)
    await page.goto(path)
    await page.wait_for_selector("#composition-table")
    await page.check("#followup-off")
    await page.wait_for_selector("#btn-chain-launch:not([disabled])")
    assert await page.is_hidden("#btn-stop")

    messages: list[str] = []

    def decline(dialog):
        messages.append(dialog.message)
        return asyncio.ensure_future(dialog.dismiss())

    try:
        # A launch reply alone exposes STOP, before any status read completes.
        async with page.expect_response("**/voucher-mailings/api/chain/launch") as launched:
            await page.click("#btn-chain-launch")
        assert (await launched.value).ok
        await asyncio.wait_for(status_requested.wait(), timeout=WAIT_MS / 1000)
        await page.locator("#alert-area").get_by_text("Рассылка разрешена.", exact=False).wait_for()
        assert await page.is_visible("#btn-stop")
        assert await page.is_enabled("#btn-stop")

        # Declining the warning leaves the running chain available to stop.
        page.once("dialog", decline)
        await page.click("#btn-stop")
        assert messages and "может завершиться успешно" in messages[0]
        assert "EasyWeek" in messages[0] and "Meta" in messages[0]
    finally:
        release_status.set()

    # 2. Reopened with the status read failing for good, so the page never
    #    learns the chain from a poll — only from its own render.
    stops: list[object] = []

    async def lose_the_first_stop(route):
        stops.append(route.request.post_data_json)
        if len(stops) == 1:
            await route.fulfill(status=502, body="gateway error")
        else:
            await route.continue_()

    await page.context.route("**/voucher-mailings/api/chain/stop", lose_the_first_stop)
    await page.goto(path)
    await page.wait_for_selector("#status-unavailable")
    assert await page.is_visible("#btn-stop")
    assert await page.is_enabled("#btn-stop")

    # 3. The press reaches the server even though no status answer ever did —
    #    and the lost answer leaves it pressable for the repeat.
    release_status.clear()
    status_requested.clear()
    try:
        page.once("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
        async with page.expect_response("**/voucher-mailings/api/chain/stop") as first:
            await page.click("#btn-stop")
        assert (await first.value).status == 502
        await asyncio.wait_for(status_requested.wait(), timeout=WAIT_MS / 1000)
        await page.locator("#alert-area").get_by_text("Ответ сервера не распознан", exact=False).wait_for()
        assert await page.is_enabled("#btn-stop")
        page.once("dialog", lambda dialog: asyncio.ensure_future(dialog.accept()))
        async with page.expect_response("**/voucher-mailings/api/chain/stop") as second:
            await page.click("#btn-stop")
        assert (await second.value).ok
    finally:
        release_status.set()
    assert len(stops) == 2 and stops[0] == stops[1]
    assert stops[0]["workflow_id"] > 0

    # The same chain, stopped once — the repeat did not make a second one.
    async with session_maker() as db:
        chains = list((await db.scalars(select(EasyWeekVoucherMailingWorkflow))).all())
    assert len(chains) == 1
    assert chains[0].status == "halted"
    assert int(chains[0].id) == stops[0]["workflow_id"]
    assert not (await ledger_module.load_for_preview(session_maker, campaign_run_id=run_id)).exists
    assert_no_page_errors(page)


@pytest.mark.parametrize("edit_before_create", [True, False], ids=["before-submit", "while-pending"])
async def test_a_second_tabs_newer_follow_up_edit_survives_the_first_tabs_preview_creation(
    session_maker, production_configuration, binding_key, executor_enabled, page, transports, edit_before_create
):
    """The preview inherits the submitting tab's answer and preserves the entire newer draft."""
    run_id, reader = await _unified_reader(session_maker, count=1)
    transports.use(reader=reader)
    release = asyncio.Event()
    requested = asyncio.Event()

    async def hold_then_answer(route):
        requested.set()
        await release.wait()
        await route.fulfill(status=200, json={"id": run_id})

    await page.context.route("**/ops/campaigns/new-clients/preview", hold_then_answer)

    await page.goto("/ops/voucher-mailings/unified")
    await page.check("#followup-unread")
    await page.fill("#followup-start", "7")
    await page.fill("#followup-end", "10")
    await page.fill("#period-first", "2026-09-01")
    await page.fill("#period-last", "2026-09-30")
    second = watch_for_errors(await page.context.new_page())
    await second.goto("/ops/voucher-mailings/unified")
    assert await second.is_checked("#followup-unread")
    if edit_before_create:
        await second.check("#followup-any")
    try:
        await page.click("#btn-create-preview")
        await asyncio.wait_for(requested.wait(), timeout=WAIT_MS / 1000)
        if not edit_before_create:
            await second.check("#followup-any")
        # Only the audience changed. Both dates are still part of the newer answer.
        assert await second.input_value("#followup-start") == "7"
        assert await second.input_value("#followup-end") == "10"
    finally:
        release.set()
    await page.wait_for_url(f"**preview_run_id={run_id}")
    await page.wait_for_selector("#composition-table")

    # The first tab's version reached the new preview's own draft...
    assert await page.is_checked("#followup-unread")
    assert await page.input_value("#followup-start") == "7"
    assert await page.input_value("#followup-end") == "10"

    # ...and the second tab's newer edit is still there, in the shared draft
    # and on its own screen after a reload.
    await second.reload()
    await second.wait_for_selector("#followup-any")
    assert await second.is_checked("#followup-any")
    assert await second.input_value("#followup-start") == "7"
    assert await second.input_value("#followup-end") == "10"
    assert_no_page_errors(page)
    assert_no_page_errors(second)
