"""The new-clients form in a real browser, from the branch to the reason.

Why a browser, when the API tests already pass
----------------------------------------------
Because the product of §47.2 is the form. The API tests prove the contracts
behind it and prove nothing about whether choosing a branch reaches the handler,
whether the dates an operator types arrive, or whether the sentence the server
built is the sentence that appears in the table. The defect §47 exists for was
of exactly that shape: the backend reported two distinct facts and a screen
collapsed them.

What is real here and what is not
---------------------------------
Chromium, the real page, real HTTP, a real operator session, the real
``/ops/campaigns/new-clients/preview`` endpoint, the real segmenter, the real
live-history phase and the real database. Only the EasyWeek workspace is
synthetic — it is read through the phase's own reader factory, so the
pagination, the identity rules and the classification all run.

The endpoint's own answer is deliberately NOT stubbed. A test that faked the
preview response would be testing its own JSON.

Required, not skippable: ``ALTEGIO_REQUIRE_BROWSER_TESTS=1`` makes a missing
browser a failure. See ``easyweek_voucher_mailing_browser_fixtures``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

import altegio_bot.campaigns.easyweek_segment as segment_module
from altegio_bot.campaigns.easyweek_customer_history import HISTORY_COMPLETED_VISITS_NOT_ONE
from altegio_bot.campaigns.easyweek_preview_history import HISTORY_CHECK_ABSENT_TEXT
from altegio_bot.models.models import PROVIDER_ALTEGIO, CampaignRecipient, CampaignRun
from altegio_bot.tests.easyweek_preview_history_fixtures import (
    SyntheticEasyWeek,
    customer_uuid_for,
    patch_preview_reader,
    patch_preview_sessions,
)
from altegio_bot.tests.easyweek_voucher_mailing_browser_fixtures import (
    WAIT_MS,
    assert_no_page_errors,
)
from altegio_bot.tests.easyweek_zero_visit_fixtures import (
    COMPANY_ID,
    LOCATION_UUID,
    OTHER_COMPANY_ID,
    OTHER_LOCATION_UUID,
    STAMP,
    START,
    Person,
    seed_person,
    seed_second_booking,
)

BRANCHES = {COMPANY_ID: LOCATION_UUID, OTHER_COMPANY_ID: OTHER_LOCATION_UUID}
# October 2026: the clocks go back inside it, which is the month whose two ends
# used to sit at different offsets from what the form sent.
FIRST_DAY = "2026-10-01"
LAST_DAY = "2026-10-31"
SECOND_START = START + timedelta(days=1)


@pytest.fixture(autouse=True)
def _configuration(easyweek_zero_visit_configuration: None) -> None:
    """The synthetic branch registry, for the served page and the check alike."""


@pytest.fixture(autouse=True)
def _local_sessions(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """The two modules the shared server fixture does not redirect itself."""
    monkeypatch.setattr(segment_module, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)


async def _two_october_visits(session_maker, *, company_id: int, index: int) -> tuple[Person, Any]:
    """The control case at one branch: two different completed October bookings.

    The second delivery carried ``visits_total=1``, which is what made the local
    pre-selection accept it, and the counter on the card agrees with it. Every
    local check passes; only the provider's own history disagrees.
    """
    person = await seed_person(
        session_maker,
        index,
        # The first delivery carried the integer zero and the second carried 1,
        # and the card's counter is 1 because the second delivery set it. The
        # local evidence for the second booking is therefore a textbook
        # first-visit proof, which is exactly why no local rule catches this.
        visits_total=0,
        local_counter=1,
        local_stamp=STAMP,
        record_company=company_id,
        client_company=company_id,
        payload_location_id=company_id,
        payload_location_uuid=BRANCHES[company_id],
    )
    second = await seed_second_booking(
        session_maker,
        person,
        visits_total=1,
        starts_at=SECOND_START,
        company_id=company_id,
        location_uuid=BRANCHES[company_id],
    )
    return person, second


def _world(person: Person, second: Any, *, location_uuid: str) -> SyntheticEasyWeek:
    api = SyntheticEasyWeek()
    for booking, start in ((person.booking_uuid, START), (second.booking_uuid, SECOND_START)):
        api.visit(
            booking_uuid=booking,
            customer_uuid=customer_uuid_for(person.index),
            location_uuid=location_uuid,
            start_time=start,
        )
    return api


async def _create_preview_in_browser(page: Any, *, company_id: int) -> None:
    """Exactly what an operator does: pick the branch and the dates, press create.

    Then press «Все получатели». The page opens on the eligible rows, which is
    the right default and also means a REFUSED row is not on screen until the
    operator asks for it — so the walk this file is about includes that press.
    """
    await page.goto("/ops/campaigns/new-clients")
    await page.select_option("#f-ew-company", str(company_id))
    await page.fill("#f-period-start", FIRST_DAY)
    await page.fill("#f-period-end", LAST_DAY)
    await page.click("#btn-preview")
    await page.wait_for_selector("#preview-alert .alert", timeout=WAIT_MS)
    await page.click("#btn-all-recip")
    await page.wait_for_selector("#recipients-table table tr td", timeout=WAIT_MS)


@pytest.mark.parametrize("company_id", sorted(BRANCHES))
async def test_the_form_reaches_the_reason_in_the_table(page, session_maker, company_id: int, monkeypatch) -> None:
    """Branch, dates, create — and the row says why it did not pass.

    Two facts, separately: how many completed visits October actually held, and
    that nothing is booked ahead. The defect this suite exists for was a screen
    that reported the second as present with no evidence for it.
    """
    person, second = await _two_october_visits(session_maker, company_id=company_id, index=1)
    patch_preview_reader(monkeypatch, _world(person, second, location_uuid=BRANCHES[company_id]))

    await _create_preview_in_browser(page, company_id=company_id)

    table = await page.inner_text("#recipients-table")
    assert "В периоде кампании — 2 завершённых визита." in table
    assert "Активная будущая запись: нет." in table
    assert HISTORY_COMPLETED_VISITS_NOT_ONE in table
    # And the counters, in the columns the operator reads them in.
    assert "Визитов в периоде" in table
    assert_no_page_errors(page)


async def test_the_period_the_form_sent_is_the_branches_own_month(page, session_maker, monkeypatch) -> None:
    """The dates typed into the form become the branch's October, not UTC's.

    Read off the run the browser's own POST created, so this is the whole path:
    two date inputs, one request, one stored period.
    """
    person, second = await _two_october_visits(session_maker, company_id=COMPANY_ID, index=1)
    patch_preview_reader(monkeypatch, _world(person, second, location_uuid=LOCATION_UUID))

    await _create_preview_in_browser(page, company_id=COMPANY_ID)

    async with session_maker() as session:
        runs = list((await session.execute(CampaignRun.__table__.select())).mappings().all())
    assert len(runs) == 1
    assert runs[0]["period_start"] == datetime(2026, 9, 30, 22, tzinfo=timezone.utc)
    assert runs[0]["period_end"] == datetime(2026, 10, 31, 23, tzinfo=timezone.utc)
    assert_no_page_errors(page)


async def test_a_single_visit_is_admitted_through_the_same_form(page, session_maker, monkeypatch) -> None:
    """The sensitivity control: the same walk, one visit, and the row goes in.

    Without it this file would only prove that nothing gets through the form.
    """
    person = await seed_person(
        session_maker,
        1,
        visits_total=1,
        local_counter=1,
        local_stamp=STAMP,
    )
    api = SyntheticEasyWeek()
    api.visit(
        booking_uuid=person.booking_uuid,
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=START,
    )
    patch_preview_reader(monkeypatch, api)

    await _create_preview_in_browser(page, company_id=COMPANY_ID)

    table = await page.inner_text("#recipients-table")
    assert "Подтверждён ровно один завершённый визит" in table
    assert HISTORY_COMPLETED_VISITS_NOT_ONE not in table
    assert_no_page_errors(page)


# ===========================================================================
# The history of an Altegio mailing stays readable
# ===========================================================================


async def _altegio_mailing(session_maker) -> int:
    """One historical Altegio send-real run with a recipient, as the list shows it."""
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                provider=PROVIDER_ALTEGIO,
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                location_id=1,
                period_start=datetime(2026, 8, 1, tzinfo=timezone.utc),
                period_end=datetime(2026, 8, 31, 23, 59, 59, tzinfo=timezone.utc),
                status="completed",
                total_clients_seen=1,
                candidates_count=1,
            )
            session.add(run)
            await session.flush()
            session.add(
                CampaignRecipient(
                    provider=PROVIDER_ALTEGIO,
                    campaign_run_id=run.id,
                    company_id=758285,
                    altegio_client_id=4242,
                    phone_e164="+381600000001",
                    display_name="Historical Altegio row",
                    status="queued",
                )
            )
            return int(run.id)


async def test_an_old_altegio_mailing_opens_from_the_list_and_by_link(page, session_maker) -> None:
    """Viewing history is untouched: the list, the link, the rows and the report."""
    run_id = await _altegio_mailing(session_maker)

    await page.goto("/ops/campaigns")
    await page.wait_for_selector(f'a[href="/ops/campaigns/{run_id}"]', timeout=WAIT_MS)
    await page.click(f'a[href="/ops/campaigns/{run_id}"]')
    await page.wait_for_url(f"**/ops/campaigns/{run_id}", timeout=WAIT_MS)
    detail = await page.inner_text("body")
    assert "altegio" in detail.lower()

    # And by direct link, which is how a bookmark arrives.
    await page.goto(f"/ops/campaigns/{run_id}/recipients")
    assert "Historical Altegio row" in await page.inner_text("body")
    await page.goto(f"/ops/campaigns/{run_id}/report")
    assert await page.inner_text("body")
    assert_no_page_errors(page)


async def test_the_new_form_cannot_start_an_altegio_mailing_from_history(page, session_maker) -> None:
    """A stale ``?from_preview=`` to an Altegio run explains itself and creates nothing."""
    run_id = await _altegio_mailing(session_maker)

    await page.goto(f"/ops/campaigns/new-clients?from_preview={run_id}")
    await page.wait_for_selector("#preview-alert .alert", timeout=WAIT_MS)
    alert = await page.inner_text("#preview-alert")
    assert "Altegio" in alert
    assert f"/ops/campaigns/{run_id}" in await page.inner_html("#preview-alert")

    async with session_maker() as session:
        runs = list((await session.execute(CampaignRun.__table__.select())).mappings().all())
    assert len(runs) == 1, "a historical Altegio link created a new run"
    assert_no_page_errors(page)


# ===========================================================================
# Review round 2: the branch calendar and the four outcomes, in a real browser
# ===========================================================================


async def test_the_campaign_page_names_the_branch_calendar_period(page, session_maker, monkeypatch) -> None:
    """From the form to the campaign page: full Karlsruhe October reads as 1–31.

    The whole operator path, in one browser: the dates are typed into the form,
    the server resolves them in the branch's zone — so the stored period starts at
    22:00 on 30 September — and the page the operator then opens has to name the
    month they chose rather than the day the instant falls on.
    """
    person, second = await _two_october_visits(session_maker, company_id=COMPANY_ID, index=1)
    patch_preview_reader(monkeypatch, _world(person, second, location_uuid=LOCATION_UUID))

    await _create_preview_in_browser(page, company_id=COMPANY_ID)
    async with session_maker() as session:
        runs = list((await session.execute(CampaignRun.__table__.select())).mappings().all())
    run_id = runs[0]["id"]

    await page.goto(f"/ops/campaigns/{run_id}")
    body = await page.inner_text("body")

    assert "Календарный период филиала" in body
    assert "2026-10-01 — 2026-10-31" in body
    # The instants are still there in full, because a reader checking a boundary
    # needs them; what changed is that they are no longer the only answer.
    assert "2026-09-30" in body
    assert_no_page_errors(page)


async def test_an_arbitrary_range_is_named_as_itself_in_the_browser(page, session_maker, monkeypatch) -> None:
    """Not every period is a month, and a range must not be shown as one."""
    person, second = await _two_october_visits(session_maker, company_id=COMPANY_ID, index=1)
    patch_preview_reader(monkeypatch, _world(person, second, location_uuid=LOCATION_UUID))

    await page.goto("/ops/campaigns/new-clients")
    await page.select_option("#f-ew-company", str(COMPANY_ID))
    await page.fill("#f-period-start", "2026-10-05")
    await page.fill("#f-period-end", "2026-10-09")
    await page.click("#btn-preview")
    await page.wait_for_selector("#preview-alert .alert", timeout=WAIT_MS)

    async with session_maker() as session:
        runs = list((await session.execute(CampaignRun.__table__.select())).mappings().all())
    await page.goto(f"/ops/campaigns/{runs[0]['id']}")
    body = await page.inner_text("body")

    assert "2026-10-05 — 2026-10-09" in body
    assert_no_page_errors(page)


async def test_an_old_snapshot_says_there_is_no_check_data(page, session_maker) -> None:
    """A preview published before the live check, opened the way an operator does.

    Its recipients page has to SAY that there are no historical check data,
    because a blank cell next to a candidate row reads as a clean result — which
    is exactly the substitution §47 exists to remove.
    """
    person = await seed_person(session_maker, 1, visits_total=1, local_counter=1, local_stamp=STAMP)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                provider="easyweek",
                campaign_code="new_clients_monthly",
                mode="preview",
                company_ids=[COMPANY_ID],
                period_start=datetime(2026, 9, 30, 22, tzinfo=timezone.utc),
                period_end=datetime(2026, 10, 31, 23, tzinfo=timezone.utc),
                status="completed",
            )
            session.add(run)
            await session.flush()
            session.add(
                CampaignRecipient(
                    campaign_run_id=run.id,
                    provider="easyweek",
                    company_id=COMPANY_ID,
                    client_id=person.client_id,
                    phone_e164=person.phone,
                    display_name=person.name,
                    status="candidate",
                    recipient_basis="earned_first_visit",
                    source_easyweek_event_id=person.event_ids[0],
                    source_record_id=person.record_id,
                    source_booking_uuid=person.booking_uuid,
                    source_visits_total=1,
                    source_visits_total_updated_at=STAMP,
                )
            )
            run_id = run.id

    await page.goto(f"/ops/campaigns/{run_id}/recipients")
    body = await page.inner_text("body")

    assert HISTORY_CHECK_ABSENT_TEXT in body
    # And it carries no verdict badge in either direction: nothing was checked,
    # so neither "подтверждено" nor "исключено" may be on this row. Asserted on
    # the cell rather than on the page, because «Было исключено автоматически» is
    # a column heading and would match the word on any page.
    rows = await page.locator("table tr").all_inner_texts()
    row = next(text for text in rows if person.phone in text)
    assert "подтверждено" not in row and "исключено" not in row
    assert_no_page_errors(page)
