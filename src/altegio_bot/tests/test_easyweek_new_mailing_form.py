"""§47.2 — the new-mailing form is EasyWeek's, and history stays readable.

Two contracts are asserted here.

**The new form.** A new ``new_clients_monthly`` audience is proven from EasyWeek
data and, since §47.1, from a live read of each candidate's visit history. So
the form opens in EasyWeek mode, the operator picks a branch, and the Altegio
provider choice, branch select, loyalty-card type, follow-up block and Run
button are gone. Removed, not hidden: a hidden control still fires its load-time
requests, and those requests are themselves part of what §47.2 takes away.

**The history.** Every Altegio mailing that exists stays openable — from the
list, by direct link, with its recipients and its report — and none of those
paths may create a new campaign of either provider, or turn an old Altegio
snapshot into a new EasyWeek preview.

How it is asserted
------------------
Through the ordinary HTTP entry points, against the real application and a real
PostgreSQL, with the shipped page script executed under ``node`` against a small
DOM. The recipients the page renders are the JSON the server really produced for
a real preview built over a synthetic EasyWeek — so what the browser prints is
traced back to the provider's own answer rather than to a fixture written to
match the renderer.

Everything is synthetic: no real booking number, phone, name, customer UUID or
captured payload appears anywhere in this file.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

import altegio_bot.campaigns.easyweek_segment as segment_module
import altegio_bot.campaigns.runner as runner_module
import altegio_bot.ops.campaigns_api as campaigns_api_module
import altegio_bot.ops.router as ops_router_module
from altegio_bot.campaigns.easyweek_customer_history import HISTORY_COMPLETED_VISITS_NOT_ONE
from altegio_bot.campaigns.easyweek_preview_history import HISTORY_CHECK_ABSENT_TEXT
from altegio_bot.main import app
from altegio_bot.models.models import PROVIDER_ALTEGIO, CampaignRecipient, CampaignRun, Record
from altegio_bot.ops.auth import require_ops_auth
from altegio_bot.tests.easyweek_preview_history_fixtures import (
    SyntheticEasyWeek,
    customer_uuid_for,
    patch_preview_reader,
    patch_preview_sessions,
    single_visit_world,
)
from altegio_bot.tests.easyweek_zero_visit_fixtures import (
    COMPANY_ID,
    LOCATION_UUID,
    OTHER_COMPANY_ID,
    OTHER_LOCATION_UUID,
    PERIOD_END,
    PERIOD_START,
    STAMP,
    START,
    seed_person,
    seed_second_booking,
)
from altegio_bot.tests.test_easyweek_preview_ui_scope import (
    BROWSER,
    _dom_seed,
    _page_script,
    _run_node,
    needs_node,
)

SECOND_START = START + timedelta(days=1)

# Which branch is which, for the parameterised walk through the whole registry.
_BRANCHES = {COMPANY_ID: LOCATION_UUID, OTHER_COMPANY_ID: OTHER_LOCATION_UUID}

# The branch calendar every EasyWeek wave is measured in.
BERLIN = ZoneInfo("Europe/Berlin")


@pytest.fixture(autouse=True)
def _configuration(easyweek_zero_visit_configuration: None) -> None:
    """The synthetic two-branch registry, for every test in this module."""


@pytest_asyncio.fixture
async def http_client(session_maker, monkeypatch) -> AsyncClient:
    monkeypatch.setattr(ops_router_module, "SessionLocal", session_maker)
    monkeypatch.setattr(campaigns_api_module, "SessionLocal", session_maker)
    monkeypatch.setattr(runner_module, "SessionLocal", session_maker)
    monkeypatch.setattr(segment_module, "SessionLocal", session_maker)
    # The live phase reads the local database too — §44.2's identity rule and its
    # contact route — through its own short sessions. Patched here rather than in
    # each test, because every test in this module drives the real endpoint
    # against this database and a session pointing anywhere else cannot see the
    # rows the test has just written.
    patch_preview_sessions(monkeypatch, session_maker)
    monkeypatch.setitem(app.dependency_overrides, require_ops_auth, lambda: None)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


async def _form(http_client: AsyncClient, query: str = "") -> str:
    response = await http_client.get("/ops/campaigns/new-clients" + query)
    assert response.status_code == 200
    return response.text


async def _browser(http_client: AsyncClient, query: str = "") -> str:
    page = await _form(http_client, query)
    return BROWSER + "\n" + _dom_seed(page) + "\n" + _page_script(page)


async def _create_preview_for_days(
    http_client: AsyncClient,
    *,
    company_id: int,
    first_day: str = "2026-10-01",
    last_day: str = "2026-10-31",
) -> dict[str, Any]:
    """Create a preview with exactly the payload the shipped form sends."""
    response = await http_client.post(
        "/ops/campaigns/new-clients/preview",
        json={
            "provider": "easyweek",
            "company_id": company_id,
            "location_id": None,
            "card_type_id": None,
            "period_first_day": first_day,
            "period_last_day": last_day,
            "period_start": first_day + "T00:00:00Z",
            "period_end": last_day + "T23:59:59Z",
            "followup_enabled": False,
        },
    )
    assert response.status_code == 200, response.text
    return response.json()


async def _create_preview(http_client: AsyncClient, *, company_id: int) -> dict[str, Any]:
    response = await http_client.post(
        "/ops/campaigns/new-clients/preview",
        json={
            "provider": "easyweek",
            "company_id": company_id,
            "location_id": None,
            "card_type_id": None,
            "period_start": PERIOD_START.isoformat(),
            "period_end": (PERIOD_END - timedelta(seconds=1)).isoformat(),
            "followup_enabled": False,
        },
    )
    assert response.status_code == 200, response.text
    return response.json()


# ===========================================================================
# 1. What the form no longer offers
# ===========================================================================

# Every Altegio control the page used to carry, by the exact id or marker the
# old page shipped. Asserted by absence from the whole served document, so a
# control that was merely hidden with `d-none` would still fail.
_GONE = [
    'id="f-provider"',
    'id="f-company"',
    'id="f-card-type"',
    'id="f-attribution"',
    'id="f-followup-enabled"',
    'id="f-followup-delay"',
    'id="f-followup-policy"',
    'id="f-followup-template"',
    'id="btn-run"',
    'id="progress-section"',
    'id="outstanding-cards-section"',
    'id="btn-delete-outstanding"',
    "onProviderChange",
    "loadCardTypes",
    "loadOutstandingCards",
    "deleteOutstandingCards",
    "runCampaign",
    "mayRunFromPreview",
    "applyRunAvailability",
    "/card-types",
    "/outstanding-cards",
    "/bulk-delete-cards",
    "/new-clients/run",
    "/new-clients/template-text",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("marker", _GONE)
async def test_the_new_form_carries_no_altegio_control_or_request(http_client, marker: str) -> None:
    assert marker not in await _form(http_client)


@pytest.mark.asyncio
async def test_the_new_form_states_the_provider_without_a_control(http_client) -> None:
    """There is no provider control to re-enable, and the request says easyweek.

    A hidden ``<select>`` would have been the easy version of this change and
    the wrong one: the value would still be readable, settable from a console,
    and — worse — the page would still issue the Altegio reads that hang off it.
    """
    page = await _form(http_client)
    assert '<select id="f-ew-company"' in page
    assert '<select id="f-provider"' not in page
    script = _page_script(page)
    assert 'provider: "easyweek"' in script
    assert 'getElementById("f-provider")' not in script


@pytest.mark.asyncio
@pytest.mark.parametrize("company_id", sorted(_BRANCHES))
async def test_every_configured_branch_is_offered_and_none_other(http_client, company_id: int) -> None:
    """The branch list is the server's registry, whole and nothing besides."""
    page = await _form(http_client)
    assert f'<option value="{company_id}">' in page
    # And the location UUID never crosses the wire.
    assert _BRANCHES[company_id] not in page


# ===========================================================================
# 2. The page on load: one EasyWeek read, and no Altegio read at all
# ===========================================================================


@needs_node
@pytest.mark.asyncio
async def test_the_page_asks_for_nothing_altegio_when_it_loads(http_client) -> None:
    """Booted as a browser boots it. Every request it makes is recorded.

    This is the check §47.2 calls for in as many words: a hidden control is not
    enough if the request still fires on load.
    """
    driver = """
await boot();
emit({fetched: FETCHES.map((f) => f.url), rejections: REJECTIONS});
"""
    answer = _run_node(await _browser(http_client), driver)

    assert answer["rejections"] == []
    assert answer["fetched"], "the page made no request at all — the branch template is one"
    for url in answer["fetched"]:
        assert "/easyweek-template-status" in url, url


@needs_node
@pytest.mark.asyncio
async def test_the_payload_names_easyweek_and_omits_every_altegio_field(http_client) -> None:
    driver = """
await boot();
el("f-ew-company").value = "%s";
emit({payload: buildPayload()});
""" % str(OTHER_COMPANY_ID)
    answer = _run_node(await _browser(http_client), driver)

    payload = answer["payload"]
    assert payload["provider"] == "easyweek"
    assert payload["company_id"] == OTHER_COMPANY_ID
    assert payload["location_id"] is None
    assert payload["card_type_id"] is None
    assert payload["followup_enabled"] is False


# ===========================================================================
# 3. The whole walk: form → preview → result, for every branch in the registry
# ===========================================================================


@needs_node
@pytest.mark.asyncio
@pytest.mark.parametrize("company_id", sorted(_BRANCHES))
async def test_the_form_reaches_a_result_for_each_registry_branch(
    http_client, session_maker, monkeypatch, company_id: int
) -> None:
    """Pick the branch, press Create Preview, read the table — per branch.

    The preview is created by the real endpoint over a real database and a
    synthetic EasyWeek; the page then renders the JSON the server actually
    produced for it.
    """
    person = await seed_person(
        session_maker,
        1,
        visits_total=1,
        local_counter=1,
        local_stamp=STAMP,
        record_company=company_id,
        client_company=company_id,
        payload_location_id=company_id,
        payload_location_uuid=_BRANCHES[company_id],
    )
    patch_preview_reader(
        monkeypatch,
        single_visit_world([person], location_uuid=_BRANCHES[company_id], start_time=START),
    )

    summary = await _create_preview(http_client, company_id=company_id)
    assert summary["provider"] == "easyweek"
    assert summary["company_ids"] == [company_id]
    assert summary["candidates_count"] == 1
    recipients = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients?limit=500")).json()
    assert recipients["items"][0]["history_check"]["verified"] is True

    driver = """
await boot();
el("f-ew-company").value = "%(company)s";
ROUTES = async (url) => {
  if (url.indexOf("/easyweek-template-status") !== -1) return await defaultRoutes(url);
  if (url.indexOf("/new-clients/preview") !== -1) return {ok: true, body: SUMMARY};
  if (url.indexOf("/recipients") !== -1) return {ok: true, body: RECIPIENTS};
  return {ok: true, body: {}};
};
globalThis.SUMMARY = %(summary)s;
globalThis.RECIPIENTS = %(recipients)s;
await fireEvent("btn-preview", "click");
emit({state: state(), posted: FETCHES.filter((f) => f.url.indexOf("/preview") !== -1)});
""" % {
        "company": company_id,
        "summary": json.dumps(summary),
        "recipients": json.dumps(recipients),
    }
    answer = _run_node(await _browser(http_client), driver)

    posted = answer["posted"]
    assert len(posted) == 1
    assert posted[0]["body"]["provider"] == "easyweek"
    assert posted[0]["body"]["company_id"] == company_id
    assert answer["state"]["resultsHidden"] is False
    assert answer["state"]["previewRunId"] == summary["id"]
    assert "подтверждено" in answer["state"]["recipientsTable"]
    assert "Проверка истории" in answer["state"]["recipientsTable"]


@needs_node
@pytest.mark.asyncio
async def test_two_visits_and_no_future_booking_are_reported_as_those_facts(
    http_client, session_maker, monkeypatch
) -> None:
    """The control case, end to end, as the operator reads it.

    Two completed October visits and nothing booked ahead. Ops must say exactly
    those two things — the count, and that there is no future booking — on the
    preview page, in the recipients JSON and on the campaign detail page.
    """
    person = await seed_person(session_maker, 1, visits_total=0, local_counter=1, local_stamp=STAMP)
    second = await seed_second_booking(session_maker, person, visits_total=1, starts_at=SECOND_START)
    api = SyntheticEasyWeek()
    for booking_uuid, start in ((person.booking_uuid, START), (second.booking_uuid, SECOND_START)):
        api.visit(
            booking_uuid=booking_uuid,
            customer_uuid=customer_uuid_for(person.index),
            location_uuid=LOCATION_UUID,
            start_time=start,
        )
    patch_preview_reader(monkeypatch, api)

    summary = await _create_preview(http_client, company_id=COMPANY_ID)
    assert summary["candidates_count"] == 0
    assert summary["excluded"]["by_reason"] == {HISTORY_COMPLETED_VISITS_NOT_ONE: 1}

    recipients = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients?limit=500")).json()
    check = recipients["items"][0]["history_check"]
    assert check["completed_visits_in_period"] == 2
    assert check["completed_visits_after_period"] == 0
    assert check["future_booking"] == "absent"
    assert check["future_booking_text"] == "нет"
    assert "2 завершённых визита" in check["summary"]
    assert "Активная будущая запись: нет." in check["summary"]

    # The detail page says the same thing, from the same server-side view.
    detail = (await http_client.get(f"/ops/campaigns/{summary['id']}/recipients")).text
    assert "2 завершённых визита" in detail
    assert "будущая запись: нет" in detail
    assert HISTORY_COMPLETED_VISITS_NOT_ONE in detail

    # And so does the preview page, rendering the server's own sentence.
    driver = """
await boot();
ROUTES = async (url) => {
  if (url.indexOf("/easyweek-template-status") !== -1) return await defaultRoutes(url);
  if (url.indexOf("/new-clients/preview") !== -1) return {ok: true, body: SUMMARY};
  if (url.indexOf("/recipients") !== -1) return {ok: true, body: RECIPIENTS};
  return {ok: true, body: {}};
};
globalThis.SUMMARY = %(summary)s;
globalThis.RECIPIENTS = %(recipients)s;
el("f-ew-company").value = %(company)s;
await fireEvent("btn-preview", "click");
emit({table: el("recipients-table").innerHTML, breakdown: el("excluded-breakdown").innerHTML,
      alerts: el("preview-alert").innerHTML, rejections: REJECTIONS,
      fetched: FETCHES.map((f) => f.url)});
""" % {
        "summary": json.dumps(summary),
        "recipients": json.dumps(recipients),
        "company": json.dumps(str(COMPANY_ID)),
    }
    answer = _run_node(await _browser(http_client), driver)

    assert answer["rejections"] == [], answer["alerts"]
    assert "2 завершённых визита" in answer["table"]
    assert "Активная будущая запись: нет." in answer["table"]
    assert HISTORY_COMPLETED_VISITS_NOT_ONE in answer["breakdown"]


@needs_node
@pytest.mark.asyncio
async def test_an_unverifiable_row_is_never_drawn_as_zero_visits(http_client, session_maker, monkeypatch) -> None:
    """The second defect, on screen: "not checked" must not read as "none".

    The provider refuses the read, so no count exists. The table prints an em
    dash and says so in words; the number ``0`` appears nowhere in the row's
    history cell.
    """
    from altegio_bot.easyweek_client import EasyWeekRetryableError

    person = await seed_person(session_maker, 1, visits_total=1, local_counter=1, local_stamp=STAMP)
    api = single_visit_world([person], location_uuid=LOCATION_UUID, start_time=START)
    api.booking_errors[person.booking_uuid] = EasyWeekRetryableError(
        "synthetic", operation="get_booking", status_code=429
    )
    patch_preview_reader(monkeypatch, api)

    summary = await _create_preview(http_client, company_id=COMPANY_ID)
    recipients = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients?limit=500")).json()
    check = recipients["items"][0]["history_check"]

    assert check["completed_visits_in_period"] is None
    assert check["future_booking"] == "unchecked"
    assert "Число завершённых визитов неизвестно" in check["summary"]

    driver = """
await boot();
ROUTES = async (url) => {
  if (url.indexOf("/easyweek-template-status") !== -1) return await defaultRoutes(url);
  if (url.indexOf("/new-clients/preview") !== -1) return {ok: true, body: SUMMARY};
  if (url.indexOf("/recipients") !== -1) return {ok: true, body: RECIPIENTS};
  return {ok: true, body: {}};
};
globalThis.SUMMARY = %(summary)s;
globalThis.RECIPIENTS = %(recipients)s;
el("f-ew-company").value = %(company)s;
await fireEvent("btn-preview", "click");
const html = el("recipients-table").innerHTML;
const start = html.indexOf("<tbody>");
emit({body: html.slice(start), alerts: el("preview-alert").innerHTML, rejections: REJECTIONS,
      fetched: FETCHES.map((f) => f.url)});
""" % {
        "summary": json.dumps(summary),
        "recipients": json.dumps(recipients),
        "company": json.dumps(str(COMPANY_ID)),
    }
    answer = _run_node(await _browser(http_client), driver)

    body = answer["body"]
    assert answer["rejections"] == [], answer
    assert "не проверено" in body, answer
    assert "Число завершённых визитов неизвестно" in body
    assert ">0<" not in body, "an unverified row was drawn with a visit count of zero"


@pytest.mark.asyncio
async def test_a_saved_run_answers_with_its_own_reason_breakdown(http_client, session_maker, monkeypatch) -> None:
    """Opening a saved preview must report the same exclusions it was saved with.

    EasyWeek's reasons have no fixed counter columns — every one of them,
    including §47.1's, is counted from the stored rows — so a run detail without
    the breakdown told the page "nothing was excluded" while its own totals said
    otherwise. The create response and the detail response now answer the same
    thing from the same aggregator.
    """
    person = await seed_person(session_maker, 1, visits_total=0, local_counter=1, local_stamp=STAMP)
    second = await seed_second_booking(session_maker, person, visits_total=1, starts_at=SECOND_START)
    api = SyntheticEasyWeek()
    for booking_uuid, start in ((person.booking_uuid, START), (second.booking_uuid, SECOND_START)):
        api.visit(
            booking_uuid=booking_uuid,
            customer_uuid=customer_uuid_for(person.index),
            location_uuid=LOCATION_UUID,
            start_time=start,
        )
    patch_preview_reader(monkeypatch, api)

    created = await _create_preview(http_client, company_id=COMPANY_ID)
    detail = (await http_client.get(f"/ops/campaigns/runs/{created['id']}")).json()

    assert detail["excluded"]["by_reason"] == created["excluded"]["by_reason"]
    assert detail["excluded"]["by_reason"] == {HISTORY_COMPLETED_VISITS_NOT_ONE: 1}
    assert detail["excluded"]["total"] == 1
    # And the run's own §47.1 totals come back with it, unrecomputed.
    assert detail["meta_live_history_check"]["coverage"]["history_proven_exclusions"] == 1
    assert detail["meta_live_history_check"]["cutoff"] == created["meta_live_history_check"]["cutoff"]


# ===========================================================================
# 4. The history: readable everywhere, startable nowhere
# ===========================================================================


@pytest.mark.asyncio
async def test_a_historical_altegio_mailing_opens_from_the_list_and_by_link(http_client, session_maker) -> None:
    """The list, the detail page, the recipients and the report all still work."""
    from altegio_bot.tests.easyweek_voucher_delivery_fixtures import seed_recipient

    run_id, recipient_id = await seed_recipient(session_maker, provider=PROVIDER_ALTEGIO, run_mode="send-real")
    # An Altegio PREVIEW as well, because the list hides previews by default and
    # §47.2 promises both views still work. Only the run is needed for a list
    # assertion, so it is inserted on its own rather than through the recipient
    # fixture, whose local card and booking uuid would collide with the one above.
    async with session_maker() as session:
        async with session.begin():
            preview = CampaignRun(
                provider=PROVIDER_ALTEGIO,
                campaign_code="new_clients_monthly",
                mode="preview",
                company_ids=[OTHER_COMPANY_ID],
                period_start=PERIOD_START,
                period_end=PERIOD_END,
                status="completed",
            )
            session.add(preview)
            await session.flush()
            preview_id = preview.id

    listing = (await http_client.get("/ops/campaigns?provider=altegio")).text
    assert f'href="/ops/campaigns/{run_id}"' in listing
    # No Run button of any kind: §47.2 removed the only path that started one.
    assert "runFromPreview" not in listing
    assert "Run campaign from this preview" not in listing

    previews = (await http_client.get("/ops/campaigns?provider=altegio&mode=preview")).text
    assert f'href="/ops/campaigns/{preview_id}"' in previews
    assert "runFromPreview" not in previews

    detail = (await http_client.get(f"/ops/campaigns/{run_id}")).text
    assert str(run_id) in detail
    assert "Run from preview" not in detail
    assert "Run again" not in detail
    assert f"/ops/campaigns/new-clients?from_preview={run_id}" not in detail

    recipients = (await http_client.get(f"/ops/campaigns/{run_id}/recipients")).text
    assert str(recipient_id) in recipients
    # The Altegio schema is untouched: its own columns are still there.
    assert "<th>Card #</th>" in recipients

    report = (await http_client.get(f"/ops/campaigns/runs/{run_id}/report")).json()
    assert report
    rows = (await http_client.get(f"/ops/campaigns/runs/{run_id}/recipients?limit=500")).json()
    assert [row["id"] for row in rows["items"]] == [recipient_id]
    # An Altegio row was never part of a live EasyWeek check, and says so.
    assert rows["items"][0]["history_check"] is None


@needs_node
@pytest.mark.asyncio
async def test_an_old_altegio_from_preview_link_opens_its_history_and_creates_nothing(
    http_client,
) -> None:
    """The one link that could still have produced an Altegio campaign.

    A bookmark, a stale tab or a copied URL still arrives here. It must explain
    itself, point at that run's own history, create no preview of either
    provider, and leave the form usable.
    """
    driver = """
RUN = Object.assign({}, RUN, {provider: "altegio", company_ids: [758285]});
await boot();
emit({
  alerts: el("preview-alert").innerHTML,
  state: state(),
  posted: FETCHES.filter((f) => f.url.indexOf("/new-clients/preview") !== -1
    || f.url.indexOf("/new-clients/run") !== -1),
});
"""
    answer = _run_node(await _browser(http_client, "?from_preview=37"), driver)

    assert "Altegio" in answer["alerts"]
    assert 'href="/ops/campaigns/37"' in answer["alerts"]
    assert answer["posted"] == [], "an Altegio link reached a create or a run"
    # Nothing on screen, and the form is not left frozen by a refused link.
    assert answer["state"]["resultsHidden"] is True
    assert answer["state"]["context"] is None
    assert answer["state"]["branchDisabled"] is False
    assert answer["state"]["periodDisabled"] is False


@needs_node
@pytest.mark.asyncio
async def test_an_easyweek_from_preview_link_opens_the_snapshot_read_only(http_client) -> None:
    """The snapshot opens, its fields are frozen, and no new check is started."""
    driver = """
await boot();
emit({
  alerts: el("preview-alert").innerHTML,
  state: state(),
  fetched: FETCHES.map((f) => f.url),
});
"""
    answer = _run_node(await _browser(http_client, "?from_preview=37"), driver)

    assert answer["state"]["context"]["runId"] == 37
    assert answer["state"]["resultsHidden"] is False
    assert answer["state"]["branchDisabled"] is True
    assert answer["state"]["periodDisabled"] is True
    assert "новая проверка истории не выполнялась" in answer["alerts"]
    # Reading the run and its rows, and nothing that creates anything.
    assert not any("/new-clients/preview" in url for url in answer["fetched"])


@needs_node
@pytest.mark.asyncio
async def test_a_from_preview_link_to_a_missing_run_leaves_a_working_page(http_client) -> None:
    """A deleted or mistyped run id: a warning, and an ordinary usable form."""
    driver = """
RUN = Object.assign({}, RUN, {id: 999});
await boot();
const before = state();
const refusal = el("preview-alert").innerHTML;
el("f-ew-company").value = "%s";
await fireEvent("btn-preview", "click");
emit({alerts: refusal, before: before,
      posted: FETCHES.filter((f) => f.url.indexOf("/new-clients/preview") !== -1)});
""" % str(COMPANY_ID)
    answer = _run_node(await _browser(http_client, "?from_preview=37"), driver)

    assert "Не удалось загрузить preview #37" in answer["alerts"]
    assert answer["before"]["resultsHidden"] is True
    assert answer["before"]["branchDisabled"] is False
    # And the page still works: Create Preview goes out normally afterwards.
    assert len(answer["posted"]) == 1
    assert answer["posted"][0]["body"]["provider"] == "easyweek"


@needs_node
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("changes", "marker"),
    [
        pytest.param('{mode: "send-real"}', "режим", id="send-real"),
        pytest.param('{status: "discarded"}', "статус", id="discarded"),
        pytest.param("{company_ids: [1, 2]}", "филиал", id="two-branches"),
        pytest.param("{company_ids: [999999]}", "реестре", id="unknown-branch"),
    ],
)
async def test_a_run_that_is_not_an_openable_easyweek_preview_is_refused(
    http_client, changes: str, marker: str
) -> None:
    driver = (
        """
RUN = Object.assign({}, RUN, %s);
await boot();
emit({alerts: el("preview-alert").innerHTML, state: state()});
"""
        % changes
    )
    answer = _run_node(await _browser(http_client, "?from_preview=37"), driver)

    assert marker in answer["alerts"]
    assert answer["state"]["context"] is None
    assert answer["state"]["resultsHidden"] is True


# ===========================================================================
# 5. The races that still exist on this page
# ===========================================================================


@needs_node
@pytest.mark.asyncio
async def test_a_branch_change_during_a_preview_returns_the_page_to_idle(http_client) -> None:
    """The answer for the branch the operator just left must not paint."""
    driver = """
await boot();
const gate = deferred();
ROUTES = async (url) => {
  if (url.indexOf("/easyweek-template-status") !== -1) return await defaultRoutes(url);
  if (url.indexOf("/new-clients/preview") !== -1) return await gate.promise;
  return {ok: true, body: EMPTY};
};
const pressed = fireEvent("btn-preview", "click");
await settle();
const busy = state();
el("f-ew-company").value = "%s";
await fireEvent("f-ew-company", "change");
const cancelled = state();
gate.resolve({ok: true, body: {id: 101, provider: "easyweek", company_ids: [%s],
  total_clients_seen: 1, candidates_count: 1, excluded: {by_reason: {}}}});
await pressed;
await settle();
emit({busy: busy, cancelled: cancelled, after: state(), alerts: [el("preview-alert").innerHTML]});
""" % (str(OTHER_COMPANY_ID), str(COMPANY_ID))
    answer = _run_node(await _browser(http_client), driver)

    assert answer["busy"]["spinnerHidden"] is False
    for stage in ("cancelled", "after"):
        assert answer[stage]["context"] is None, stage
        assert answer[stage]["previewRunId"] is None, stage
        assert answer[stage]["resultsHidden"] is True, stage
        assert answer[stage]["spinnerHidden"] is True, stage
        assert answer[stage]["previewDisabled"] is False, stage
    assert not any("101" in text for text in answer["alerts"])


@needs_node
@pytest.mark.asyncio
async def test_editing_the_period_during_a_preview_revokes_it(http_client) -> None:
    driver = """
await boot();
const gate = deferred();
ROUTES = async (url) => {
  if (url.indexOf("/easyweek-template-status") !== -1) return await defaultRoutes(url);
  if (url.indexOf("/new-clients/preview") !== -1) return await gate.promise;
  return {ok: true, body: EMPTY};
};
const pressed = fireEvent("btn-preview", "click");
await settle();
el("f-period-end").value = "2026-09-15";
await fireEvent("f-period-end", "change");
const revoked = state();
gate.resolve({ok: true, body: {id: 101, provider: "easyweek", company_ids: [%s],
  total_clients_seen: 1, candidates_count: 1, excluded: {by_reason: {}}}});
await pressed;
await settle();
emit({revoked: revoked, after: state()});
""" % str(COMPANY_ID)
    answer = _run_node(await _browser(http_client), driver)

    for stage in ("revoked", "after"):
        assert answer[stage]["context"] is None, stage
        assert answer[stage]["resultsHidden"] is True, stage


@needs_node
@pytest.mark.asyncio
async def test_only_the_newest_recipients_read_may_write_the_screen(http_client) -> None:
    """Two filter reads finishing backwards leave the newer one on screen.

    The filter buttons call ``loadRecipients`` through their ``onclick``
    attribute, which no DOM harness dispatches, so the driver calls the shipped
    function the same way the attribute does. What is under test is the
    generation rule inside it, not the attribute.
    """
    driver = """
await boot();
el("f-ew-company").value = "%(company)s";
const first = deferred();
const second = deferred();
let seen = 0;
ROUTES = async (url) => {
  if (url.indexOf("/easyweek-template-status") !== -1) return await defaultRoutes(url);
  if (url.indexOf("/new-clients/preview") !== -1) {
    return {ok: true, body: {id: 55, provider: "easyweek", company_ids: [%(company)s],
      total_clients_seen: 1, candidates_count: 1, excluded: {by_reason: {}}}};
  }
  if (url.indexOf("/recipients") !== -1) {
    seen += 1;
    if (seen === 1) return {ok: true, body: EMPTY};
    if (seen === 2) return await first.promise;
    return await second.promise;
  }
  return {ok: true, body: EMPTY};
};
await fireEvent("btn-preview", "click");
const a = loadRecipients(true);
await settle();
const b = loadRecipients(false);
await settle();
second.resolve({ok: true, body: {items: [{id: 2, display_name: "NEWER", status: "candidate",
  segment: {}, history_check: null}], total: 1}});
await b;
await settle();
first.resolve({ok: true, body: {items: [{id: 1, display_name: "OLDER", status: "candidate",
  segment: {}, history_check: null}], total: 1}});
await a;
await settle();
emit({table: el("recipients-table").innerHTML,
      loadingHidden: hidden("recipients-loading")});
""" % {"company": str(COMPANY_ID)}
    answer = _run_node(await _browser(http_client), driver)

    assert "NEWER" in answer["table"]
    assert "OLDER" not in answer["table"]
    assert answer["loadingHidden"] is True


# ===========================================================================
# 8. The period the form actually describes
# ===========================================================================
#
# The old form sent `T00:00:00Z`..`T23:59:59Z`. For a German branch that is two
# in the morning on the first to one in the morning on the first of the next
# month, so a visit just after midnight on 1 November counted as an October
# first visit and one at one in the morning on 1 October did not. The browser
# cannot fix that — the right offset is the branch's, and it differs between the
# two ends of a month that changes to winter time — so the days are sent as days
# and the server resolves them.


@needs_node
@pytest.mark.asyncio
async def test_the_payload_sends_the_calendar_days_the_operator_picked(http_client) -> None:
    driver = """
await boot();
el("f-ew-company").value = "%(company)s";
el("f-period-start").value = "2026-10-01";
el("f-period-end").value = "2026-10-31";
emit({payload: buildPayload()});
""" % {"company": str(COMPANY_ID)}
    answer = _run_node(await _browser(http_client), driver)

    payload = answer["payload"]
    assert payload["period_first_day"] == "2026-10-01"
    assert payload["period_last_day"] == "2026-10-31"


@pytest.mark.asyncio
async def test_the_stored_period_is_the_branches_own_month(http_client, session_maker) -> None:
    """Local midnight to local midnight, with the two offsets October really has."""
    summary = await _create_preview_for_days(http_client, company_id=COMPANY_ID)

    assert summary["period_start"].startswith("2026-09-30T22:00:00")
    assert summary["period_end"].startswith("2026-10-31T23:00:00")
    # And the screen reads the month back as the month, not as 30 September.
    assert summary["period_first_day"] == "2026-10-01"
    assert summary["period_last_day"] == "2026-10-31"

    async with session_maker() as session:
        run = await session.get(CampaignRun, summary["id"])
    assert run is not None
    assert run.period_start == datetime(2026, 9, 30, 22, tzinfo=timezone.utc)
    assert run.period_end == datetime(2026, 10, 31, 23, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_a_request_whose_two_representations_disagree_is_refused(http_client) -> None:
    """One of them would have to be preferred silently, and neither may be."""
    response = await http_client.post(
        "/ops/campaigns/new-clients/preview",
        json={
            "provider": "easyweek",
            "company_id": COMPANY_ID,
            "location_id": None,
            "card_type_id": None,
            "period_first_day": "2026-10-01",
            "period_last_day": "2026-10-31",
            "period_start": "2026-09-01T00:00:00Z",
            "period_end": "2026-09-30T23:59:59Z",
            "followup_enabled": False,
        },
    )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_a_request_without_the_days_keeps_the_contract_it_had(http_client, session_maker) -> None:
    """Every other consumer of this endpoint sends instants, and still may."""
    summary = await _create_preview(http_client, company_id=COMPANY_ID)

    assert summary["period_start"].startswith("2026-10-01T00:00:00")
    async with session_maker() as session:
        run = await session.get(CampaignRun, summary["id"])
    assert run is not None
    assert run.period_start == PERIOD_START


@pytest.mark.asyncio
async def test_a_visit_just_after_midnight_on_the_first_of_november_is_not_october(
    http_client, session_maker, monkeypatch
) -> None:
    """The boundary, through the ordinary form and the ordinary preview.

    Two people, two visits half an hour either side of the branch's own month
    boundary. Under the old bounds the November one was in the audience and the
    October one was not; both answers are now the other way round.
    """
    inside = datetime(2026, 10, 1, 1, 0, tzinfo=BERLIN).astimezone(timezone.utc)
    outside = datetime(2026, 11, 1, 0, 30, tzinfo=BERLIN).astimezone(timezone.utc)
    early = await seed_person(session_maker, 1, visits_total=1, local_counter=1, local_stamp=STAMP, starts_at=inside)
    late = await seed_person(session_maker, 2, visits_total=1, local_counter=1, local_stamp=STAMP, starts_at=outside)
    api = SyntheticEasyWeek()
    for person, start in ((early, inside), (late, outside)):
        api.visit(
            booking_uuid=person.booking_uuid,
            customer_uuid=customer_uuid_for(person.index),
            location_uuid=LOCATION_UUID,
            start_time=start,
        )
    patch_preview_reader(monkeypatch, api)
    patch_preview_sessions(monkeypatch, session_maker)

    summary = await _create_preview_for_days(http_client, company_id=COMPANY_ID)

    rows = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients")).json()["items"]
    by_client = {row["client_id"]: row for row in rows}
    assert early.client_id in by_client
    assert by_client[early.client_id]["excluded_reason"] is None
    # The November visit is not this wave's: whatever row it leaves, it is not in
    # the audience.
    # Not merely absent from the audience: named as outside the period, which is
    # the fact an operator needs and the one the old bounds got wrong.
    assert by_client[late.client_id]["excluded_reason"] == "easyweek_campaign_outside_period"


@needs_node
@pytest.mark.asyncio
async def test_the_form_prefills_an_old_runs_month_rather_than_the_day_before(http_client, session_maker) -> None:
    """A preview stored with correct bounds still shows October in both fields.

    The page used to cut the first ten characters off the stored instant, which
    for a correctly bounded October is 30 September.
    """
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
            run_id = run.id

    detail = await http_client.get(f"/ops/campaigns/runs/{run_id}")
    assert detail.status_code == 200
    # Use this run's actual API response. Start on a different month so
    # the form's defaults can never pass as its saved period.
    driver = """
RUN = %s;
preset({"f-period-start": "2026-11-01", "f-period-end": "2026-11-30"});
await boot();
emit(state());
""" % json.dumps(detail.json())
    answer = _run_node(await _browser(http_client, f"?from_preview={run_id}"), driver)

    assert answer["previewRunId"] == run_id
    assert answer["periodStart"] == "2026-10-01"
    assert answer["periodEnd"] == "2026-10-31"


# ===========================================================================
# 6. Review round 2: the branch calendar on every EasyWeek screen
# ===========================================================================
#
# One wave, one pair of days, everywhere an operator can read it. A correctly
# bounded Karlsruhe October begins at 22:00 on 30 September, so every surface
# that printed the first ten characters of the stored instant named the wrong
# month — and the period itself was right, which is the worst version of this.


@pytest.mark.asyncio
async def test_the_detail_page_names_the_branches_own_calendar_period(http_client, session_maker) -> None:
    """Full Karlsruhe October reads as 1–31 October on the campaign page."""
    summary = await _create_preview_for_days(http_client, company_id=COMPANY_ID)

    page = (await http_client.get(f"/ops/campaigns/{summary['id']}")).text

    assert "Календарный период филиала" in page
    assert "2026-10-01 — 2026-10-31" in page


@pytest.mark.asyncio
async def test_an_arbitrary_range_is_named_as_itself(http_client) -> None:
    """Not rounded to its month, in the JSON or on the page."""
    summary = await _create_preview_for_days(
        http_client, company_id=COMPANY_ID, first_day="2026-10-05", last_day="2026-10-09"
    )

    assert (summary["period_first_day"], summary["period_last_day"]) == ("2026-10-05", "2026-10-09")
    page = (await http_client.get(f"/ops/campaigns/{summary['id']}")).text
    assert "2026-10-05 — 2026-10-09" in page


@pytest.mark.asyncio
async def test_an_altegio_run_is_not_described_by_the_branch_calendar(http_client, session_maker) -> None:
    """The new semantics are EasyWeek's. An Altegio run keeps its instants only.

    Stating a branch calendar about an Altegio run would describe it with a rule
    it was never created under, and its own screens are unchanged — which is also
    what keeps every other consumer of this API reading what it always did.
    """
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                provider=PROVIDER_ALTEGIO,
                campaign_code="new_clients_monthly",
                mode="preview",
                company_ids=[COMPANY_ID],
                period_start=datetime(2026, 10, 1, tzinfo=timezone.utc),
                period_end=datetime(2026, 10, 31, 23, 59, 59, tzinfo=timezone.utc),
                status="completed",
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    page = (await http_client.get(f"/ops/campaigns/{run_id}")).text
    listing = (await http_client.get("/ops/campaigns/runs?limit=50")).json()
    row = next(item for item in listing["items"] if item["id"] == run_id)

    assert "Календарный период филиала" not in page
    assert row["period_first_day"] is None and row["period_last_day"] is None
    assert row["period_start"].startswith("2026-10-01T00:00:00")


# ===========================================================================
# 7. Review round 2: the four outcomes, told apart on every surface
# ===========================================================================


@pytest.mark.asyncio
async def test_a_source_booking_the_history_describes_differently_says_so(
    http_client, session_maker, monkeypatch
) -> None:
    """The concrete reason reaches the screen, not just the counters.

    One completed visit, inside the period, nothing booked ahead — and the
    booking's own response and its row in the history disagree about when it
    started. Every number looks ordinary, so a sentence built from the counters
    alone said nothing at all about why the row was refused.
    """
    person = await seed_person(session_maker, 1, visits_total=1, local_counter=1, local_stamp=STAMP)
    api = single_visit_world([person], location_uuid=LOCATION_UUID, start_time=START)
    direct = api.get_booking

    async def shifted(booking_uuid: str) -> Any:
        payload = dict(await direct(booking_uuid))
        # The same booking, one hour later. Only the direct read moves; the
        # history keeps the original time.
        payload["start_time"] = (START + timedelta(hours=1)).isoformat()
        return payload

    api.get_booking = shifted  # type: ignore[method-assign]
    patch_preview_reader(monkeypatch, api)
    patch_preview_sessions(monkeypatch, session_maker)

    summary = await _create_preview_for_days(http_client, company_id=COMPANY_ID)
    rows = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients")).json()["items"]
    row = next(item for item in rows if item["client_id"] == person.client_id)

    check = row["history_check"]
    assert row["excluded_reason"] == "easyweek_campaign_source_booking_state_mismatch"
    assert check["stage"] == "unverified"
    assert "расходятся по времени или состоянию" in check["summary"]
    # And the history WAS read in full, which is what makes this a fact about the
    # booking rather than a failure to check.
    assert check["history_complete"] is True
    assert check["attempted"] is True


@pytest.mark.asyncio
async def test_an_old_snapshot_without_facts_states_that_there_is_no_check_data(http_client, session_maker) -> None:
    """A preview from before the live check says so, on the page and in the JSON.

    Built as such a snapshot really is: an automatic row with its §33.2 durable
    source proof — the five fields an earned row has always carried — and nothing
    from the live phase, because the live phase did not exist when it was
    published. Silence read as "fine" is the substitution §47 exists to remove,
    so the absence of historical check data is stated rather than left blank.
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

    rows = (await http_client.get(f"/ops/campaigns/runs/{run_id}/recipients")).json()["items"]
    page = (await http_client.get(f"/ops/campaigns/{run_id}/recipients")).text
    detail = (await http_client.get(f"/ops/campaigns/runs/{run_id}")).json()

    assert rows[0]["history_check"] is None
    assert HISTORY_CHECK_ABSENT_TEXT in page
    # The run itself carries no live-check record either, which is what "created
    # before §47" means — as opposed to "the phase ran and found nobody".
    assert detail.get("meta_live_history_check") is None


@pytest.mark.asyncio
async def test_the_totals_and_the_rows_agree_in_ops_and_json(http_client, session_maker, monkeypatch) -> None:
    """Candidates, checked, verified, proven exclusions — reconciled, not restated.

    Two people: one with a single October visit and one who came twice. The
    coverage numbers the run publishes have to add up to the rows the recipients
    endpoint returns, because an operator reads one of them and acts on the other.
    """
    good = await seed_person(session_maker, 1, visits_total=1, local_counter=1, local_stamp=STAMP)
    # The control case §47 exists for: two different October bookings whose
    # deliveries carried counters 0 and 1, so the local selection took the second
    # for a first visit. Only the live read knows there were two.
    twice = await seed_person(session_maker, 2, visits_total=0, local_counter=1, local_stamp=STAMP)
    second = await seed_second_booking(session_maker, twice, visits_total=1, starts_at=SECOND_START)
    api = single_visit_world([good, twice], location_uuid=LOCATION_UUID, start_time=START)
    api.visit(
        booking_uuid=second.booking_uuid,
        customer_uuid=customer_uuid_for(twice.index),
        location_uuid=LOCATION_UUID,
        start_time=SECOND_START,
    )
    patch_preview_reader(monkeypatch, api)
    patch_preview_sessions(monkeypatch, session_maker)

    summary = await _create_preview_for_days(http_client, company_id=COMPANY_ID)
    detail = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}")).json()
    rows = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients")).json()["items"]

    coverage = detail["meta_live_history_check"]["coverage"]
    checks = [row["history_check"] for row in rows if row["history_check"] is not None]
    assert coverage.get("history_candidates", 0) == len(checks)
    assert coverage.get("history_checked_candidates", 0) == sum(1 for check in checks if check["attempted"])
    assert coverage.get("history_verified_first_visit", 0) == sum(1 for check in checks if check["verified"])
    assert coverage.get("history_proven_exclusions", 0) == sum(1 for check in checks if check["proven_exclusion"])
    assert "history_not_attempted" not in coverage
    # And the two rows really are the two different answers this test is about.
    assert sorted(check["stage"] for check in checks) == ["proven_exclusion", "verified"]
    assert {row["excluded_reason"] for row in rows} == {None, HISTORY_COMPLETED_VISITS_NOT_ONE}


# ===========================================================================
# 8. Review round 3: the calendar fields are EasyWeek's, and nothing is substituted
# ===========================================================================


async def _preview_raw(http_client: AsyncClient, body: dict[str, Any]):
    base: dict[str, Any] = {
        "provider": "easyweek",
        "company_id": COMPANY_ID,
        "location_id": None,
        "card_type_id": None,
        "followup_enabled": False,
    }
    base.update(body)
    return await http_client.post("/ops/campaigns/new-clients/preview", json=base)


@pytest.mark.asyncio
async def test_the_old_forms_instants_are_accepted_with_the_days(http_client, session_maker) -> None:
    """``T00:00:00Z``…``T23:59:59Z`` plus the days: the shape the old form sent."""
    response = await _preview_raw(
        http_client,
        {
            "period_first_day": "2026-10-01",
            "period_last_day": "2026-10-31",
            "period_start": "2026-10-01T00:00:00Z",
            "period_end": "2026-10-31T23:59:59Z",
        },
    )

    assert response.status_code == 200, response.text
    summary = response.json()
    assert (summary["period_first_day"], summary["period_last_day"]) == ("2026-10-01", "2026-10-31")
    assert summary["period_start"].startswith("2026-09-30T22:00:00")


@pytest.mark.asyncio
async def test_the_branches_own_instants_are_accepted_with_the_days(http_client) -> None:
    """And so is the interval the server will actually store."""
    response = await _preview_raw(
        http_client,
        {
            "period_first_day": "2026-10-01",
            "period_last_day": "2026-10-31",
            "period_start": "2026-09-30T22:00:00Z",
            "period_end": "2026-10-31T23:00:00Z",
        },
    )

    assert response.status_code == 200, response.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("label", "body"),
    [
        (
            # Plausible and wrong: a UTC-midnight half-open pair is neither shape,
            # and for a German branch it is the two-hour error being fixed.
            "utc-midnights",
            {
                "period_first_day": "2026-10-01",
                "period_last_day": "2026-10-31",
                "period_start": "2026-10-01T00:00:00Z",
                "period_end": "2026-11-01T00:00:00Z",
            },
        ),
        (
            # October changes offset halfway through: an end resolved at the
            # month's STARTING offset is an hour short, and lands a day early.
            "october-offset-change-ignored",
            {
                "period_first_day": "2026-10-01",
                "period_last_day": "2026-10-31",
                "period_start": "2026-09-30T22:00:00Z",
                "period_end": "2026-10-31T22:00:00Z",
            },
        ),
        (
            "different-month",
            {
                "period_first_day": "2026-10-01",
                "period_last_day": "2026-10-31",
                "period_start": "2026-09-01T00:00:00Z",
                "period_end": "2026-09-30T23:59:59Z",
            },
        ),
        (
            "days-reversed",
            {
                "period_first_day": "2026-10-31",
                "period_last_day": "2026-10-01",
                "period_start": "2026-10-01T00:00:00Z",
                "period_end": "2026-10-31T23:59:59Z",
            },
        ),
        (
            "only-one-day-sent",
            {
                "period_first_day": "2026-10-01",
                "period_start": "2026-10-01T00:00:00Z",
                "period_end": "2026-10-31T23:59:59Z",
            },
        ),
    ],
)
async def test_an_interval_the_days_do_not_describe_is_refused(http_client, label: str, body: dict) -> None:
    """Nothing is preferred silently.

    The server resolves the days and stores instants that are not the ones the
    caller sent. That is right for the Ops form, whose instants are a legacy
    courtesy, and it would be a silent substitution for anybody else — so the
    sent interval has to BE the interval those days name, in one of the two
    shapes this campaign has used.
    """
    response = await _preview_raw(http_client, body)

    assert response.status_code == 422, f"{label}: {response.text}"


@pytest.mark.asyncio
async def test_the_calendar_days_are_refused_for_altegio(http_client) -> None:
    """The branch calendar is EasyWeek's, and the Altegio contract is unchanged."""
    response = await _preview_raw(
        http_client,
        {
            "provider": PROVIDER_ALTEGIO,
            "period_first_day": "2026-10-01",
            "period_last_day": "2026-10-31",
            "period_start": "2026-10-01T00:00:00Z",
            "period_end": "2026-10-31T23:59:59Z",
        },
    )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_an_altegio_request_without_the_days_keeps_its_instants(http_client, session_maker) -> None:
    """Exactly what it stored before: no resolution, no branch zone, no change."""
    response = await _preview_raw(
        http_client,
        {
            "provider": PROVIDER_ALTEGIO,
            "company_id": COMPANY_ID,
            # Altegio's own required field, which is part of the contract this
            # test is here to say nothing changed about.
            "location_id": COMPANY_ID,
            "period_start": "2026-10-01T00:00:00Z",
            "period_end": "2026-10-31T23:59:59Z",
        },
    )

    # The Altegio path reaches its own CRM, which this test does not stand up —
    # so the interesting part is that the REQUEST is accepted unchanged, with no
    # calendar resolution applied to it. A validation refusal would mean the
    # contract moved.
    assert response.status_code != 422, response.text


# ===========================================================================
# 6. Review round 3: the original reason and where the fact came from
# ===========================================================================


@pytest.mark.asyncio
async def test_a_locally_known_future_booking_names_itself_without_any_http(
    http_client, session_maker, monkeypatch
) -> None:
    """A booking this workspace already knows about, decided with no request.

    Such a row never reaches the live read, and used to arrive at the operator's
    screen with no history data at all — which the screen then reported as "no
    historical check data", sending whoever read it to look at EasyWeek. The row
    has a definite reason and it came from here.
    """
    person = await seed_person(session_maker, 1, visits_total=1, local_counter=1, local_stamp=STAMP)
    # The future booking, in this workspace's own records, after the visit.
    async with session_maker() as session:
        async with session.begin():
            session.add(
                Record(
                    provider="easyweek",
                    company_id=COMPANY_ID,
                    altegio_record_id=person.booking_id + 5_000,
                    easyweek_booking_uuid=uuid.UUID(int=0x5B00_0000 + 1, version=4),
                    client_id=person.client_id,
                    altegio_client_id=person.customer_id,
                    starts_at=datetime(2027, 3, 1, 10, tzinfo=timezone.utc),
                    is_deleted=False,
                    raw={},
                )
            )
    api = single_visit_world([person], location_uuid=LOCATION_UUID, start_time=START)
    patch_preview_reader(monkeypatch, api)

    summary = await _create_preview_for_days(http_client, company_id=COMPANY_ID)
    rows = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients")).json()["items"]
    row = next(item for item in rows if item["client_id"] == person.client_id)

    assert row["excluded_reason"] == "easyweek_campaign_future_booking_known_locally"
    # Decided locally, so no request went out for this row at all.
    assert api.booking_calls == []
    check = row["history_check"]
    assert check is None or check["fact_source"] == "local"


@pytest.mark.asyncio
async def test_a_single_visit_is_confirmed_and_says_who_confirmed_it(http_client, session_maker, monkeypatch) -> None:
    """The positive control, with the source of the fact named."""
    person = await seed_person(session_maker, 1, visits_total=1, local_counter=1, local_stamp=STAMP)
    api = single_visit_world([person], location_uuid=LOCATION_UUID, start_time=START)
    patch_preview_reader(monkeypatch, api)

    summary = await _create_preview_for_days(http_client, company_id=COMPANY_ID)
    rows = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients")).json()["items"]
    check = next(item for item in rows if item["client_id"] == person.client_id)["history_check"]

    assert check["verified"] is True
    assert check["fact_source"] == "easyweek"
    assert check["attempted"] is True
    assert check["requests_started"] >= 3


@pytest.mark.asyncio
async def test_a_read_that_happened_never_says_no_requests_were_made(http_client, session_maker, monkeypatch) -> None:
    """A row whose history WAS read must never be reported as never asked about.

    The counter was defaulted to zero for every caller that does not watch the
    transport, and the §44.4 re-check is one of them — so a row whose history had
    just been read in full printed "no requests were made for this row".
    """
    # The control case: counters 0 and 1 on two different October bookings, so
    # the local selection offers the row and only the live read knows better.
    person = await seed_person(session_maker, 1, visits_total=0, local_counter=1, local_stamp=STAMP)
    second = await seed_second_booking(session_maker, person, visits_total=1, starts_at=SECOND_START)
    api = single_visit_world([person], location_uuid=LOCATION_UUID, start_time=START)
    api.visit(
        booking_uuid=second.booking_uuid,
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=SECOND_START,
    )
    patch_preview_reader(monkeypatch, api)

    summary = await _create_preview_for_days(http_client, company_id=COMPANY_ID)
    rows = (await http_client.get(f"/ops/campaigns/runs/{summary['id']}/recipients")).json()["items"]
    check = next(item for item in rows if item["client_id"] == person.client_id)["history_check"]

    assert check["attempted"] is True
    assert check["stage"] == "proven_exclusion"
    assert check["fact_source"] == "easyweek"
    assert "не выполнялись" not in check["summary"]
