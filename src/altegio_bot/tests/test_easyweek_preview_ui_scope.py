"""The preview editor's scope and generation rules, executed (§37.1).

A preview on screen describes ONE saved run. Which provider's schema to draw it
with, whether Run may be offered, and whether a late answer may paint at all are
decisions about THAT run — not about whatever the dropdown says at the moment
the answer lands.

Those decisions are small pure functions in the page script, and this file runs
the shipped source of them under `node` rather than re-implementing them here: a
test that reasons over its own copy proves the copy.

`node` is used because it is already on the machine and needs no browser. Where
it is absent the execution tests skip, and the rest of the file — which asserts
on the rendered HTML the server produces — still runs.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

import altegio_bot.campaigns.runner as runner_module
import altegio_bot.ops.campaigns_api as campaigns_api_module
import altegio_bot.ops.router as ops_router_module
from altegio_bot.main import app
from altegio_bot.models.models import (
    PROVIDER_ALTEGIO,
    PROVIDER_EASYWEEK,
    MessageTemplate,
)
from altegio_bot.ops.auth import require_ops_auth
from altegio_bot.tests.easyweek_voucher_delivery_fixtures import (  # noqa: F401 - fixtures
    COMPANY_ID,
    seed_recipient,
)

NODE = shutil.which("node")
needs_node = pytest.mark.skipif(NODE is None, reason="node is not installed; JS execution tests need it")

# Synthetic branches. Only Karlsruhe has an owner-approved voucher contract.
KARLSRUHE = 322579
DURLACH = 308697
RASTATT = 315607


@pytest_asyncio.fixture
async def http_client(session_maker, monkeypatch) -> AsyncClient:
    monkeypatch.setattr(ops_router_module, "SessionLocal", session_maker)
    monkeypatch.setattr(campaigns_api_module, "SessionLocal", session_maker)
    monkeypatch.setattr(runner_module, "SessionLocal", session_maker)
    monkeypatch.setitem(app.dependency_overrides, require_ops_auth, lambda: None)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest.fixture
def three_branches(monkeypatch) -> None:
    """A registry with all three branches, so branch-specific rules are testable."""
    from altegio_bot.settings import settings

    monkeypatch.setattr(
        settings,
        "easyweek_location_map",
        json.dumps(
            {
                "durlach": {
                    "location_id": DURLACH,
                    "location_uuid": "11111111-1111-4111-8111-111111111111",
                    "meta_template_prefix": "du",
                    "booking_page_url": "https://durlach.example.invalid/",
                },
                "rastatt": {
                    "location_id": RASTATT,
                    "location_uuid": "22222222-2222-4222-8222-222222222222",
                    "meta_template_prefix": "ra",
                    "booking_page_url": "https://rastatt.example.invalid/",
                },
                "karlsruhe": {
                    "location_id": KARLSRUHE,
                    "location_uuid": "8395fab6-7ee8-4702-88d9-fd78f92539c1",
                    "meta_template_prefix": "ka",
                    "booking_page_url": "https://karlsruhe.example.invalid/",
                },
            }
        ),
        raising=False,
    )


# ---------------------------------------------------------------------------
# Extracting and running the shipped decisions
# ---------------------------------------------------------------------------


def _page_script(page: str) -> str:
    """The page's own script text, as served."""
    blocks = re.findall(r"<script>(.*?)</script>", page, re.DOTALL)
    assert blocks, "the page serves no script"
    return max(blocks, key=len)


def _function_source(script: str, name: str) -> str:
    """One function declaration, sliced by matching braces.

    Deliberately crude and deliberately exact: it returns the shipped bytes of
    that function, so what runs below is what runs in a browser.
    """
    marker = f"function {name}("
    start = script.find(marker)
    assert start != -1, f"{name} is not in the page script"
    # `async` is part of the declaration; slicing from `function` would hand the
    # test a synchronous copy of an asynchronous function.
    prefix = "async "
    if script[start - len(prefix) : start] == prefix:
        start -= len(prefix)
    open_brace = script.index("{", start)
    depth = 0
    for index in range(open_brace, len(script)):
        if script[index] == "{":
            depth += 1
        elif script[index] == "}":
            depth -= 1
            if depth == 0:
                return script[start : index + 1]
    raise AssertionError(f"unbalanced braces in {name}")


def _run_node(source: str, driver: str) -> Any:
    """Execute shipped functions plus a driver, and read back its JSON."""
    assert NODE is not None
    with tempfile.TemporaryDirectory() as tmp:
        script = Path(tmp) / "case.mjs"
        script.write_text(source + "\n" + driver, encoding="utf-8")
        result = subprocess.run(  # noqa: S603 - fixed interpreter, generated file
            [NODE, str(script)],
            capture_output=True,
            text=True,
            timeout=60,
        )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


async def _decisions(http_client: AsyncClient) -> str:
    """The pure decision functions, as the page ships them.

    §47.2 removed two of them with the controls they were about:
    ``mayRunFromPreview`` (there is no Run button to offer) and
    ``schemaProvider`` (there is one provider, so there is no schema to choose).
    What is left still decides whether a late answer may paint.
    """
    script = _page_script((await http_client.get("/ops/campaigns/new-clients")).text)
    return "\n".join(
        _function_source(script, name) for name in ("scopeMatches", "mayRender", "signatureMatches", "currentScope")
    )


@needs_node
@pytest.mark.asyncio
async def test_duplicate_manual_add_uses_a_warning_not_a_success_alert(
    http_client, session_maker, configuration
) -> None:
    run_id, _ = await seed_recipient(session_maker)
    page = (await http_client.get(f"/ops/campaigns/{run_id}")).text
    source = _function_source(_page_script(page), "submitAddRecipient")
    driver = """
let IS_EASYWEEK = true;
let ADD_RECIPIENT_MODE = "manual";
const EDITOR_CSRF = "synthetic-session-csrf";
const MANUAL_ADD_REASONS = {};
const elements = {
  "add-phone": {value: "+4915100000042"},
  "add-recipient-alert": {innerHTML: ""},
};
globalThis.document = {getElementById: id => elements[id] || null};
let reply = {action: "unchanged", recipient_id: 5002, candidates_count: 1};
const urls = [];
globalThis.fetch = async url => {
  urls.push(url);
  return {ok: true, json: async () => reply};
};
await submitAddRecipient(38);
const duplicate = elements["add-recipient-alert"].innerHTML;
reply = {action: "created", recipient_id: 5003, candidates_count: 2};
await submitAddRecipient(38);
const created = elements["add-recipient-alert"].innerHTML;
ADD_RECIPIENT_MODE = "test";
reply = {action: "unchanged", recipient_id: 5002, candidates_count: 1};
await submitAddRecipient(38);
const testRecipient = elements["add-recipient-alert"].innerHTML;
IS_EASYWEEK = false;
ADD_RECIPIENT_MODE = "manual";
await submitAddRecipient(38);
const altegio = elements["add-recipient-alert"].innerHTML;
console.log(JSON.stringify({duplicate, created, testRecipient, altegio, urls}));
"""

    alerts = _run_node(source, driver)
    assert "alert-warning" in alerts["duplicate"]
    assert "Повторное добавление не изменило список" in alerts["duplicate"]
    assert "alert-success" not in alerts["duplicate"]
    assert "alert-success" in alerts["created"]
    assert "Получатель добавлен" in alerts["created"]
    assert "alert-warning" in alerts["testRecipient"]
    assert "Повторное добавление не изменило список" in alerts["testRecipient"]
    assert "alert-success" in alerts["altegio"]
    assert alerts["urls"] == [
        "/ops/campaigns/runs/38/recipients/add-manual",
        "/ops/campaigns/runs/38/recipients/add-manual",
        "/ops/campaigns/runs/38/recipients/add",
        "/ops/campaigns/runs/38/recipients/add",
    ]


# ---------------------------------------------------------------------------
# The whole page script parses
# ---------------------------------------------------------------------------


@needs_node
@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/ops/campaigns/new-clients"])
async def test_the_embedded_javascript_parses(http_client, path: str) -> None:
    """An f-string built page is one stray brace away from broken JS."""
    assert NODE is not None
    script = _page_script((await http_client.get(path)).text)
    with tempfile.TemporaryDirectory() as tmp:
        target = Path(tmp) / "page.js"
        target.write_text(script, encoding="utf-8")
        result = subprocess.run(  # noqa: S603 - fixed interpreter, generated file
            [NODE, "--check", str(target)],
            capture_output=True,
            text=True,
            timeout=60,
        )
    assert result.returncode == 0, result.stderr


# ---------------------------------------------------------------------------
# Scope and generation, executed
# ---------------------------------------------------------------------------


async def _template_status(http_client: AsyncClient, company_id: int) -> dict[str, Any]:
    resp = await http_client.get(
        "/ops/campaigns/new-clients/easyweek-template-status",
        params={"company_id": company_id},
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


def _row(**changes: Any) -> dict[str, Any]:
    from altegio_bot.campaigns.easyweek_voucher_delivery import template_contract

    fields: dict[str, Any] = {
        "provider": PROVIDER_EASYWEEK,
        "company_id": KARLSRUHE,
        "code": template_contract.VOUCHER_TEMPLATE_CODE,
        "language": template_contract.VOUCHER_TEMPLATE_LANGUAGE,
        "body": template_contract.VOUCHER_TEMPLATE_BODY,
        "meta_template_name": template_contract.VOUCHER_META_TEMPLATE_NAME,
        "is_active": True,
    }
    fields.update(changes)
    return fields


async def _seed_template(session_maker, **changes: Any) -> None:
    async with session_maker() as session:
        async with session.begin():
            session.add(MessageTemplate(**_row(**changes)))


@pytest.mark.asyncio
async def test_a_branch_without_its_own_contract_is_never_green(session_maker, three_branches, http_client) -> None:
    """Karlsruhe's approval is Karlsruhe's. It is not a fallback for anyone."""
    from altegio_bot.campaigns.easyweek_voucher_delivery import template_contract

    await _seed_template(session_maker)

    for branch in (DURLACH, RASTATT):
        status = await _template_status(http_client, branch)
        assert status["configured"] is False
        assert status["reason"] == "branch_contract_not_approved"
        # And the approved name is not handed to them.
        assert template_contract.VOUCHER_META_TEMPLATE_NAME not in json.dumps(status)


@pytest.mark.asyncio
async def test_the_approved_branch_is_green_only_with_an_exact_row(session_maker, three_branches, http_client) -> None:
    from altegio_bot.campaigns.easyweek_voucher_delivery import template_contract

    missing = await _template_status(http_client, KARLSRUHE)
    assert missing["configured"] is False
    assert missing["reason"] == "template_row_missing"

    await _seed_template(session_maker)
    proven = await _template_status(http_client, KARLSRUHE)

    assert proven["configured"] is True
    assert proven["reason"] is None
    assert proven["meta_template_name"] == template_contract.VOUCHER_META_TEMPLATE_NAME
    assert proven["language"] == template_contract.VOUCHER_TEMPLATE_LANGUAGE
    assert proven["provider"] == PROVIDER_EASYWEEK


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes, expected",
    [
        pytest.param({"language": "en"}, "template_row_missing", id="wrong_language"),
        pytest.param({"meta_template_name": "something_else"}, None, id="wrong_name"),
        pytest.param({"body": "a body nobody approved"}, None, id="wrong_body"),
        pytest.param({"is_active": False}, "template_row_missing", id="inactive"),
    ],
)
async def test_a_row_that_does_not_match_the_contract_is_never_green(
    session_maker, three_branches, http_client, changes: dict[str, Any], expected: str | None
) -> None:
    await _seed_template(session_maker, **changes)

    status = await _template_status(http_client, KARLSRUHE)

    assert status["configured"] is False
    if expected is not None:
        assert status["reason"] == expected


@pytest.mark.asyncio
async def test_two_active_rows_are_an_ambiguity_not_a_first_match(session_maker, three_branches, http_client) -> None:
    """A row taken with LIMIT 1 would be a row, not a proof."""
    await _seed_template(session_maker)
    await _seed_template(session_maker)

    status = await _template_status(http_client, KARLSRUHE)

    assert status["configured"] is False
    assert status["reason"] == "template_rows_ambiguous"


@pytest.mark.asyncio
async def test_an_altegio_row_with_the_same_code_proves_nothing(session_maker, three_branches, http_client) -> None:
    await _seed_template(session_maker, provider=PROVIDER_ALTEGIO)

    status = await _template_status(http_client, KARLSRUHE)

    assert status["configured"] is False
    assert status["reason"] == "template_row_missing"


@pytest.mark.asyncio
async def test_the_static_block_asserts_no_template_name(http_client, three_branches) -> None:
    """The name appears only after a branch's row has been proven."""
    page = (await http_client.get("/ops/campaigns/new-clients")).text

    block = page[page.find("Шаблон EasyWeek") : page.find("БЛОК ШАБЛОНА: ALTEGIO")]
    assert 'id="ew-template-name"' in block
    # Not hardcoded into the markup for every branch.
    assert "kitilash_ka_new_client_voucher_v1" not in block


# ---------------------------------------------------------------------------
# What the EasyWeek pages no longer show
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_easyweek_detail_page_drops_the_altegio_only_fields(
    session_maker, configuration, http_client
) -> None:
    run_id, _ = await seed_recipient(session_maker)

    page = (await http_client.get(f"/ops/campaigns/{run_id}")).text

    assert "Card Type ID" not in page
    assert ">Queued<" not in page
    assert "Follow-up eligibility" not in page
    # The snapshot metrics that DO mean something stay.
    assert ">Seen<" in page
    assert ">Candidates<" in page
    assert "Excluded (EasyWeek)" in page


@pytest.mark.asyncio
async def test_the_altegio_detail_page_keeps_them(session_maker, configuration, http_client) -> None:
    run_id, _ = await seed_recipient(session_maker, provider=PROVIDER_ALTEGIO)

    page = (await http_client.get(f"/ops/campaigns/{run_id}")).text

    assert "Card Type ID" in page
    assert ">Queued<" in page
    assert ">Seen<" in page


@pytest.mark.asyncio
async def test_the_easyweek_recipients_page_drops_the_send_path_columns(
    session_maker, configuration, http_client
) -> None:
    run_id, _ = await seed_recipient(session_maker)

    page = (await http_client.get(f"/ops/campaigns/{run_id}/recipients")).text

    for gone in ("Card #", "Msg Job ID", "Sent", "Replied", "Booked", "Followup"):
        assert f"<th>{gone}</th>" not in page
    for kept in ("Basis", "Excluded Reason", "EasyWeek customer"):
        assert f"<th>{kept}</th>" in page
    # The filter offers only the statuses an EasyWeek row can have.
    assert "card_issued" not in page
    assert "cleanup_failed" not in page


@pytest.mark.asyncio
async def test_the_altegio_recipients_page_is_unchanged(session_maker, configuration, http_client) -> None:
    run_id, _ = await seed_recipient(session_maker, provider=PROVIDER_ALTEGIO)

    page = (await http_client.get(f"/ops/campaigns/{run_id}/recipients")).text

    for kept in ("Card #", "Msg Job ID", "Sent", "Read", "Replied", "Booked", "Followup"):
        assert f"<th>{kept}</th>" in page
    assert "card_issued" in page


@pytest.mark.asyncio
async def test_no_easyweek_surface_leaks_a_customer_uuid(session_maker, configuration, http_client) -> None:
    from altegio_bot.tests.test_easyweek_manual_recipient import CUSTOMER_UUID

    run_id, _ = await seed_recipient(session_maker)

    for path in (f"/ops/campaigns/{run_id}", f"/ops/campaigns/{run_id}/recipients"):
        page = (await http_client.get(path)).text
        assert CUSTOMER_UUID not in page
        assert "easyweek_customer_uuid" not in page


@pytest.mark.asyncio
async def test_the_easyweek_send_path_is_still_refused(session_maker, configuration, http_client) -> None:
    """Nothing in this fix opened anything."""
    from sqlalchemy import func, select

    from altegio_bot.models.models import CampaignRun, MessageJob, OutboxMessage

    run_id, _ = await seed_recipient(session_maker)
    async with session_maker() as session:
        before = {
            model.__name__: await session.scalar(select(func.count()).select_from(model))
            for model in (CampaignRun, MessageJob, OutboxMessage)
        }

    resp = await http_client.post(
        "/ops/campaigns/new-clients/run",
        json={
            "provider": "easyweek",
            "company_id": COMPANY_ID,
            "location_id": COMPANY_ID,
            "period_start": "2026-08-01T00:00:00Z",
            "period_end": "2026-08-31T23:59:59Z",
            "source_preview_run_id": run_id,
        },
    )

    assert resp.status_code in (400, 409, 422)
    async with session_maker() as session:
        after = {
            model.__name__: await session.scalar(select(func.count()).select_from(model))
            for model in (CampaignRun, MessageJob, OutboxMessage)
        }
    assert after == before


# ---------------------------------------------------------------------------
# The from_preview lifecycle, executed
# ---------------------------------------------------------------------------


def _dom_harness() -> str:
    """A minimal DOM the page script's decisions can read.

    Only what the shipped functions actually touch: `getElementById` returning
    elements with `value`, `checked` and `classList`. Enough to run the real
    code, far short of a browser.
    """
    return """
const ELEMENTS = {};
function el(id, props) {
  ELEMENTS[id] = Object.assign({
    value: "", checked: false, disabled: false, innerHTML: "",
    options: [], appendChild() {}, addEventListener() {},
    classList: {
      _s: new Set(),
      add(c) { this._s.add(c); },
      remove(c) { this._s.delete(c); },
      toggle(c, on) { if (on) this._s.add(c); else this._s.delete(c); },
      contains(c) { return this._s.has(c); },
    },
  }, props || {});
  return ELEMENTS[id];
}
globalThis.document = {
  getElementById: (id) => ELEMENTS[id] || null,
  querySelectorAll: () => [],
  createElement: () => ({ value: "", text: "" }),
};
el("f-ew-company", {value: "322579"});
el("f-period-start", {value: "2026-10-01"});
el("f-period-end", {value: "2026-10-31"});
el("preview-results");
el("recipients-table");
el("recipients-loading");
el("preview-links");
el("preview-spinner");
el("btn-preview");
el("excluded-breakdown");
el("history-summary");
el("preview-alert");
function setAlert() {}
"""


async def _lifecycle(http_client: AsyncClient, *extra: str) -> str:
    """The shipped signature/scope/availability functions, plus a fake DOM."""
    script = _page_script((await http_client.get("/ops/campaigns/new-clients")).text)
    names = [
        "snapshotSignature",
        "signatureMatches",
        "scopeMatches",
        "mayRender",
        "currentScope",
        "invalidatePreviewContext",
        "resetPreviewSurface",
        "unlockSnapshotFields",
        "setPreviewBusy",
        "setRecipientsLoading",
        "prefillRejection",
        "branchOptionExists",
        *extra,
    ]
    bodies = "\n".join(_function_source(script, name) for name in names)
    # The module-level state the functions read, declared the way the page does.
    state = "let PREVIEW_CONTEXT = null;\nlet PAGE_EPOCH = 0;\n"
    state += "let PREVIEW_IN_FLIGHT = null;\n"
    state += "let RECIPIENTS_GENERATION = 0;\nlet previewRunId = null;\n"
    # `SIGNATURE_FIELDS` is a const the page ships; take it verbatim.
    fields = re.search(r"const SIGNATURE_FIELDS = \[.*?\];", script, re.DOTALL)
    assert fields, "SIGNATURE_FIELDS is not in the page script"
    return _dom_harness() + "\n" + state + fields.group(0) + "\n" + bodies


@pytest.mark.asyncio
async def test_the_easyweek_recipients_page_shows_all_three_audit_facts(
    session_maker, configuration, http_client
) -> None:
    """Basis, current state and the overridden reason are three columns."""
    from altegio_bot.tests.test_easyweek_manual_recipient import (
        CUSTOMER_UUID,
        PHONE,
        _add,
        _auto_excluded,
        _preview,
        _Reader,
    )

    run_id = await _preview(session_maker)
    await _auto_excluded(session_maker, run_id, reason="has_records_before_period")
    await _add(session_maker, run_id, _Reader())

    page = (await http_client.get(f"/ops/campaigns/{run_id}/recipients")).text

    assert "<th>Было исключено автоматически</th>" in page
    # All three facts, separately.
    assert "operator_manual_selection" in page or ">manual<" in page
    assert "has_records_before_period" in page
    # Current exclusion is empty — the row is active again.
    body = page[page.find("<tbody>") : page.find("</tbody>")]
    assert body.count("has_records_before_period") == 1
    # And the identifier is still never rendered.
    assert CUSTOMER_UUID not in page
    assert PHONE in page  # the operator does need to see whom they added


@pytest.mark.asyncio
async def test_the_altegio_recipients_page_has_no_easyweek_audit_column(
    session_maker, configuration, http_client
) -> None:
    run_id, _ = await seed_recipient(session_maker, provider=PROVIDER_ALTEGIO)

    page = (await http_client.get(f"/ops/campaigns/{run_id}/recipients")).text

    assert "<th>Было исключено автоматически</th>" not in page
    assert "<th>Card #</th>" in page


# ---------------------------------------------------------------------------
# The whole page, booted
# ---------------------------------------------------------------------------
#
# Everything above runs individual shipped functions. The lifecycle defects
# this file was extended for live in the ORDER things happen on load — the
# initial provider setup running before the `from_preview` load — so the tests
# below boot the entire served script under `node` against a small DOM and let
# it do what it does in a browser.


BROWSER = """
// A DOM that is small to read and complete enough to run the page. Elements are
// created on demand rather than enumerated, so a new field in the page does not
// silently become `null` here and quietly skip the code under test.
//
// Selects are modelled properly rather than as a string of HTML, because the
// races this file exists to catch are exactly the ones a string cannot show:
// replacing a select's markup replaces its options and moves the selection to
// the first of them, and assigning a value no option carries selects nothing at
// all. A harness that just remembers `innerHTML` reports every one of those as
// a success.
const EVENTS = {};
const ELEMENTS = {};
const ALERTS = [];
const FETCHES = [];
const REJECTIONS = [];

function parseOptions(html) {
  const found = [];
  const pattern = /<option([^>]*)>([\\s\\S]*?)<\\/option>/g;
  let match;
  while ((match = pattern.exec(html)) !== null) {
    const value = match[1].match(/value="([^"]*)"/);
    found.push({value: value ? value[1] : match[2].trim(), text: match[2]});
  }
  return found;
}

function makeElement(id) {
  const element = {
    id: id,
    _value: "",
    _html: "",
    checked: false,
    disabled: false,
    textContent: "",
    className: "",
    options: [],
    classList: {
      _classes: new Set(),
      add(name) { this._classes.add(name); },
      remove(name) { this._classes.delete(name); },
      contains(name) { return this._classes.has(name); },
      toggle(name, on) {
        const next = on === undefined ? !this._classes.has(name) : !!on;
        if (next) this._classes.add(name); else this._classes.delete(name);
        return next;
      },
    },
    appendChild(child) { this.options.push(child); },
    addEventListener(type, handler) {
      EVENTS[id] = EVENTS[id] || {};
      EVENTS[id][type] = (EVENTS[id][type] || []).concat([handler]);
    },
  };
  Object.defineProperty(element, "innerHTML", {
    get() { return this._html; },
    set(html) {
      this._html = String(html);
      const parsed = parseOptions(this._html);
      if (parsed.length || this.options.length) {
        // Rewriting a select's markup rewrites its options, and the browser
        // then selects the first one. This is how a late card-types answer
        // silently replaces a card type a loaded snapshot had fixed.
        this.options = parsed;
        this._value = parsed.length ? parsed[0].value : "";
      }
    },
  });
  Object.defineProperty(element, "value", {
    get() { return this._value; },
    set(next) {
      const wanted = String(next);
      if (this.options.length === 0) { this._value = wanted; return; }
      // A select cannot hold a value none of its options carries.
      this._value = this.options.some((o) => String(o.value) === wanted) ? wanted : "";
    },
  });
  ELEMENTS[id] = element;
  return element;
}

globalThis.el = function (id) { return ELEMENTS[id] || makeElement(id); };
globalThis.hidden = function (id) { return el(id).classList.contains("d-none"); };
globalThis.fireEvent = async function (id, type) {
  for (const handler of ((EVENTS[id] || {})[type] || [])) await handler();
  await settle();
};
// The page as the server rendered it: real options, real defaults.
globalThis.seedSelect = function (id, options, disabled) {
  const element = el(id);
  element.options = options.map((pair) => ({value: pair[0], text: pair[1]}));
  element._value = element.options.length ? element.options[0].value : "";
  element.disabled = !!disabled;
};
globalThis.seedInput = function (id, value, checked, disabled) {
  const element = el(id);
  element._value = String(value);
  element.checked = !!checked;
  element.disabled = !!disabled;
};

const DOM_READY = [];
globalThis.document = {
  getElementById: (id) => el(id),
  // §47.2: the page selects nothing by class any more. The loyalty-card
  // cleanup table that needed `.oc-check` is gone with the Altegio controls, so
  // a harness that still answered it would be describing a page that no longer
  // exists.
  querySelectorAll: () => [],
  createElement: () => ({value: "", text: ""}),
  addEventListener: (type, handler) => {
    if (type === "DOMContentLoaded") DOM_READY.push(handler);
  },
};

// No polling inside a test process, and no browser dialogs.
globalThis.setInterval = () => 0;
globalThis.clearInterval = () => {};
globalThis.alert = (message) => { ALERTS.push(String(message)); };
globalThis.CONFIRMED = [];
globalThis.CONFIRM_ANSWER = true;
globalThis.confirm = (message) => { CONFIRMED.push(String(message)); return CONFIRM_ANSWER; };

// Every request the page makes is recorded; the driver decides what comes back
// and, crucially, WHEN — which is how out-of-order answers are staged.
globalThis.FETCHES = FETCHES;
globalThis.ALERTS = ALERTS;
globalThis.REJECTIONS = REJECTIONS;
globalThis.ROUTES = async () => ({ok: true, body: {}});
globalThis.fetch = async function (url, options) {
  FETCHES.push({url: String(url), body: (options && options.body) ? JSON.parse(options.body) : null});
  const answer = await ROUTES(String(url), options || {});
  if (answer && answer.throw) throw new Error(answer.throw);
  const body = (answer && answer.body !== undefined) ? answer.body : {};
  return {
    ok: !answer || answer.ok !== false,
    status: (answer && answer.status) || ((answer && answer.ok === false) ? 400 : 200),
    statusText: "test",
    // `{malformed: true}` answers with a body that cannot be parsed, which is a
    // different failure from a network error and takes a different branch.
    json: async () => {
      if (answer && answer.malformed) throw new SyntaxError("Unexpected token < in JSON");
      return body;
    },
    text: async () => JSON.stringify(body),
  };
};

process.on("unhandledRejection", (reason) => { REJECTIONS.push(String(reason)); });

globalThis.settle = async function (rounds) {
  for (let index = 0; index < (rounds || 60); index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
};
globalThis.boot = async function () {
  for (const handler of DOM_READY) await handler();
  await settle();
};
globalThis.emit = function (payload) { console.log(JSON.stringify(payload)); };

// A deferred answer: the driver decides when — and whether — it lands.
globalThis.deferred = function () {
  let settleIt;
  const promise = new Promise((resolve) => { settleIt = resolve; });
  return {promise: promise, resolve: (value) => settleIt(value)};
};

// Where a saved EasyWeek preview run starts out; the driver bends single
// fields, including `provider`, which is how the Altegio case is staged.
globalThis.RUN = {
  id: 37,
  mode: "preview",
  status: "completed",
  provider: "easyweek",
  company_ids: [322579],
  period_start: "2026-10-01T00:00:00Z",
  period_end: "2026-10-31T23:59:59Z",
  total_clients_seen: 1,
  candidates_count: 1,
  excluded: {by_reason: {}},
  meta_live_history_check: null,
};
globalThis.EMPTY = {items: [], total: 0, rows: []};

// The default network: the run itself, the branch template status, empty rest.
// There is deliberately no route for Altegio card types, templates or
// outstanding cards — a page that asks for one fails this harness by reaching a
// route that does not exist, which is the point.
globalThis.defaultRoutes = async function (url) {
  if (url.indexOf("/easyweek-template-status") !== -1) {
    return {ok: true, body: {configured: true, provider: "easyweek",
      template_code: "new_client_voucher_10eur_v2",
      meta_template_name: "synthetic_ka_voucher_v2", language: "de"}};
  }
  if (url.indexOf("/recipients") !== -1) return {ok: true, body: EMPTY};
  const match = url.match(/^\\/ops\\/campaigns\\/runs\\/(\\d+)$/);
  if (match) {
    if (String(RUN.id) !== match[1]) return {ok: false, status: 404, body: {detail: "no such run"}};
    return {ok: true, body: RUN};
  }
  return {ok: true, body: EMPTY};
};
globalThis.ROUTES = defaultRoutes;

globalThis.preset = function (values) {
  for (const [id, value] of Object.entries(values)) {
    if (typeof value === "boolean") el(id).checked = value; else el(id).value = value;
  }
};
globalThis.state = function () {
  return {
    context: PREVIEW_CONTEXT,
    previewRunId: previewRunId,
    inFlight: PREVIEW_IN_FLIGHT === null ? null : PREVIEW_IN_FLIGHT.ticket,
    resultsHidden: hidden("preview-results"),
    spinnerHidden: hidden("preview-spinner"),
    previewDisabled: el("btn-preview").disabled,
    table: el("recipients-table").innerHTML,
    branch: el("f-ew-company").value,
    branchDisabled: el("f-ew-company").disabled,
    periodStart: el("f-period-start").value,
    periodEnd: el("f-period-end").value,
    periodDisabled: el("f-period-start").disabled,
    historySummary: el("history-summary").innerHTML,
    recipientsLoadingHidden: hidden("recipients-loading"),
    recipientsTable: el("recipients-table").innerHTML,
    alerts: el("preview-alert").innerHTML,
    rejections: REJECTIONS,
    fetched: FETCHES.map((f) => f.url),
  };
};
"""


_SELECT_RE = re.compile(r'<select id="([\w-]+)"([^>]*)>(.*?)</select>', re.DOTALL)
_OPTION_RE = re.compile(r'<option value="([^"]*)"[^>]*>(.*?)</option>', re.DOTALL)
_INPUT_RE = re.compile(r"<input([^>]*)>")
_ID_RE = re.compile(r'id="([\w-]+)"')
_VALUE_RE = re.compile(r'value="([^"]*)"')


def _dom_seed(page: str) -> str:
    """Seed the harness with the form the SERVER actually rendered.

    Which branches exist, which one is selected by default, whether the card
    select starts shut — all of that is the server's answer, not the test's
    opinion. The Rastatt case in particular is only meaningful if the option
    the page must select is one the server really renders.
    """
    lines = []
    for element_id, attributes, inner in _SELECT_RE.findall(page):
        options = [[value, re.sub(r"\s+", " ", text).strip()] for value, text in _OPTION_RE.findall(inner)]
        shut = json.dumps("disabled" in attributes)
        lines.append(f"seedSelect({json.dumps(element_id)}, {json.dumps(options)}, {shut});")
    for attributes in _INPUT_RE.findall(page):
        found = _ID_RE.search(attributes)
        if not found:
            continue
        value = _VALUE_RE.search(attributes)
        lines.append(
            f"seedInput({json.dumps(found.group(1))}, {json.dumps(value.group(1) if value else '')}, "
            f"{json.dumps('checked' in attributes)}, {json.dumps('disabled' in attributes)});"
        )
    return "\n".join(lines)


async def _page(http_client: AsyncClient, query: str = "") -> str:
    return (await http_client.get("/ops/campaigns/new-clients" + query)).text


async def _browser(http_client: AsyncClient, query: str = "") -> str:
    """The harness, the server's own form, and the page script as served."""
    page = await _page(http_client, query)
    return BROWSER + "\n" + _dom_seed(page) + "\n" + _page_script(page)


def _assert_cancelled_to_idle(answer: dict) -> None:
    """A cancelled preview leaves an idle page and a void answer."""
    assert answer["busy"]["spinnerHidden"] is False, "the request never showed as running"
    assert answer["busy"]["previewDisabled"] is True

    for stage in ("cancelled", "after"):
        assert answer[stage]["spinnerHidden"] is True, f"{stage}: the spinner was left running"
        assert answer[stage]["previewDisabled"] is False, f"{stage}: Create Preview stayed held"
        assert answer[stage]["context"] is None, stage
        assert answer[stage]["previewRunId"] is None, stage
        assert answer[stage]["resultsHidden"] is True, stage
        assert answer[stage]["inFlight"] is None, stage
    assert not any("101" in text for text in answer["alerts"]), "the cancelled answer announced itself"


# Everything a link, a typo or an attacker can put in the query string. Each one
# reaches a <script> block, so each one has to leave it a parseable script that
# does nothing the value asked for.
MALFORMED_FROM_PREVIEW = [
    "abc",
    "-1",
    "0",
    "1.5",
    "1e3",
    "99999999999999",
    "37abc",
    "  ",
    '1";alert("pwned");//',
    "1'};alert('pwned');{'",
    "1</script><script>window.PWNED=1;</script>",
    "1\nwindow.PWNED = 1;",
    "1 + window.PWNED",
    "(function(){window.PWNED=1;})()",
    "٣٧",
]


@pytest.mark.asyncio
async def test_a_malformed_from_preview_never_reaches_the_script(http_client) -> None:
    for raw in MALFORMED_FROM_PREVIEW:
        response = await http_client.get("/ops/campaigns/new-clients", params={"from_preview": raw})
        # A controlled page, not a 500 and not a broken one.
        assert response.status_code == 200, raw
        script = _page_script(response.text)

        declaration = [line.strip() for line in script.splitlines() if "FROM_PREVIEW_ID =" in line]
        assert declaration == ["const FROM_PREVIEW_ID = null;"], (raw, declaration)
        # Not merely escaped somewhere else on the page: absent from the script.
        # The page has `alert(` of its own, so the marker is what to look for.
        assert "pwned" not in script.lower(), raw
        # Short numeric junk like "-1" occurs incidentally in ordinary markup
        # ("me-1"), so only the distinctive payloads are checked verbatim.
        if any(character in raw for character in "(<;\n'\""):
            assert raw.strip() not in script, raw
