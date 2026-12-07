"""The operator's whole voucher mailing, in a browser (§43).

The §48 unified page lets the operator review a preview, select follow-up and
confirm the full mailing in one action. The existing §43 screens retain individual
stage confirmations and recovery.

What an operator never does here
-------------------------------
Run a command. Copy a digest or a timestamp. Type a ``batch_id``, a UUID or a
URL. Edit ``.env``. Restart a container. Choose a staffer. Every one of those was
part of §42's terminal process and none of them is part of this one.

Where the authorisation is
--------------------------
Not on these pages. A page offers; the server decides. Every POST below resolves
the operator from the session cookie, requires this session's CSRF token in a
header, requires a same-origin request, and then hands the work to
:mod:`...dispatch`, which stores an immutable plan and lets the executor rebuild
and re-verify it before anything leaves the process. A GET renders and reads; no
GET here creates, pays, sends or refunds.

The unified workflow derives stage permissions from its single stored authority.
Individual stage approvals continue to permit only the stage they name.

What is never on these pages
----------------------------
A voucher code — the message preview shows an explicit placeholder. A phone
number, a customer name, a customer UUID, an order UUID, a raw Meta id, a staffer
UUID, a key, or the value of any secret. Readiness is reported as reasons, never
as configuration.
"""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from typing import Any, Final
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from altegio_bot.campaigns import easyweek_manual_batch
from altegio_bot.campaigns.easyweek_campaign_period import campaign_period_label
from altegio_bot.campaigns.easyweek_preview_history import HISTORY_CHECK_ABSENT_TEXT
from altegio_bot.campaigns.easyweek_voucher_followup import schedule as followup_schedule
from altegio_bot.campaigns.easyweek_voucher_followup import schedule_authorisation as scheduling
from altegio_bot.campaigns.easyweek_voucher_production import chatwoot_notes, template_contract
from altegio_bot.campaigns.easyweek_voucher_production import dispatch as dispatch_module
from altegio_bot.campaigns.easyweek_voucher_production import ledger as ledger_module
from altegio_bot.campaigns.easyweek_voucher_production import operations as operations_module
from altegio_bot.campaigns.easyweek_voucher_production import runner as production_runner
from altegio_bot.campaigns.easyweek_voucher_production import workflow as workflow_module
from altegio_bot.campaigns.easyweek_voucher_production.identity import (
    API_UNAVAILABLE,
    DATABASE_UNAVAILABLE,
    OPERATION_UNKNOWN,
    OPS_CSRF_INVALID,
    OPS_ORIGIN_REJECTED,
    OPS_SESSION_REQUIRED,
    PRODUCTION_STAGES,
    STAGE_CREATE,
    STOP_TERMINAL,
)
from altegio_bot.campaigns.easyweek_voucher_production.issuer import (
    APPROVED_ISSUER_DISPLAY_NAME,
    APPROVED_ISSUER_DISPLAY_NAME_GENITIVE,
)
from altegio_bot.campaigns.easyweek_zero_visit_history import (
    API_NOT_CONFIGURED as ZERO_VISIT_API_NOT_CONFIGURED,
)
from altegio_bot.campaigns.easyweek_zero_visit_history import LocalDatabaseUnavailable, check_zero_visit_history
from altegio_bot.db import SessionLocal
from altegio_bot.easyweek_client import EasyWeekClient, EasyWeekConfigError, EasyWeekError
from altegio_bot.easyweek_locations import configured_easyweek_locations
from altegio_bot.easyweek_log_redaction import redact_easyweek_url_logging
from altegio_bot.easyweek_voucher_production_contract import (
    NEW_MAILING_SCHEMA_VERSION,
    is_current_fixed_contract,
    new_mailing_contract,
    production_contract,
)
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    RECIPIENT_BASIS_EARNED,
    RECIPIENT_BASIS_MANUAL,
    CampaignRecipient,
    CampaignRun,
    EasyWeekVoucherChatwootNote,
)
from altegio_bot.ops.auth import (
    CSRF_HEADER,
    OpsSessionError,
    csrf_token_for,
    require_csrf,
    require_ops_auth,
    require_same_origin,
    resolve_ops_session,
)
from altegio_bot.ops.router import _esc, _page
from altegio_bot.settings import settings

router = APIRouter(prefix="/ops/voucher-mailings", dependencies=[Depends(require_ops_auth)], tags=["voucher-mailing"])

# What the preview shows where a real code would go. Deliberately not a plausible
# code: a reader must not be able to mistake it for one, and it must be obvious in
# a screenshot that no code was revealed.
VOUCHER_CODE_PLACEHOLDER = "XXXX-XXXX-XXXX"

# What a customer sees where their own name goes.
CLIENT_NAME_PLACEHOLDER = "<Name der Kundin>"

# ---------------------------------------------------------------------------
# Request bodies
# ---------------------------------------------------------------------------
# Deliberately narrow. There is no field here for a staffer, a slot set, a digest,
# a timestamp, a principal or a batch the plan is not about. `staffer_uuid` exists
# ONLY so that a request which tries to name one is refused by name rather than
# silently ignored — silence would leave the next reader unsure.


class PlanRequest(BaseModel):
    schedule: scheduling.ScheduleSelection | None = None
    stage: str
    preview_run_id: int
    batch_id: int | None = None
    slot: int | None = None
    expected_recipient_count: int | None = None
    approved_exposure_minor: int | None = None
    staffer_uuid: str | None = None


class ConfirmRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    confirmed_followup_digest: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    approval_id: int
    # What the operator agreed to for THIS stage. Compared against the stored
    # approval and then discarded: they prove a human said this count and this
    # amount, and they cannot widen anything.
    confirmed_count: int = Field(ge=0)
    confirmed_amount_minor: int = Field(ge=0)


class CompositionRequest(BaseModel):
    preview_run_id: int


class ExcludeRecipientRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    preview_run_id: int = Field(gt=0)
    campaign_recipient_id: int = Field(gt=0)


class ZeroVisitHistoryRequest(BaseModel):
    """Two ids and nothing else.

    ``extra="forbid"`` is load bearing. A request that tried to supply a customer
    UUID, a phone number or a booking UUID is refused by name rather than having
    the extra field ignored, because "ignored" is indistinguishable from
    "accepted" to whoever reads this next.
    """

    model_config = ConfigDict(extra="forbid")

    preview_run_id: int = Field(gt=0)
    campaign_recipient_id: int = Field(gt=0)


class RecipientCheckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    preview_run_id: int = Field(gt=0)
    phones: str = Field(min_length=1, max_length=16384)
    prior_altegio_visit_confirmed: bool
    assign_karlsruhe_confirmed: bool


class RecipientConfirmRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    preview_run_id: int = Field(gt=0)
    plan_id: str = Field(min_length=1, max_length=128)
    confirmed_count: int = Field(gt=0, le=100)


class ChainLaunchRequest(BaseModel):
    """The single confirmation of a whole mailing (§48.2).

    Every number in it is ECHOED, never used: the server re-proves the audience
    live and compares. What they prove is that a human agreed to this exact
    list, this count and this nominal sum — so an audience edited in another tab
    since the check produces a different digest and this launch refuses.

    ``extra="forbid"`` and no defaults, including for ``followup``: a body that
    forgot the follow-up answer is refused by name rather than launching with an
    invented one.
    """

    model_config = ConfigDict(extra="forbid")

    confirmation_id: UUID
    preview_run_id: int = Field(gt=0)
    confirmed_count: int = Field(gt=0)
    confirmed_nominal_minor: int = Field(gt=0)
    composition_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    followup: workflow_module.ChainFollowup


class StopRequest(BaseModel):
    batch_id: int


class ChainStopRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    workflow_id: int = Field(gt=0)


class ReconcileRequest(BaseModel):
    preview_run_id: int
    batch_id: int


class RefundPlanRequest(BaseModel):
    preview_run_id: int
    batch_id: int
    slot: int


# ---------------------------------------------------------------------------
# The stricter door in front of every write
# ---------------------------------------------------------------------------


def _session_error(exc: OpsSessionError) -> JSONResponse:
    """A refusal in this phase's own vocabulary, with nothing leaked."""
    mapping = {
        "ops_csrf_missing": OPS_CSRF_INVALID,
        "ops_csrf_invalid": OPS_CSRF_INVALID,
        "ops_origin_rejected": OPS_ORIGIN_REJECTED,
        "ops_origin_missing": OPS_ORIGIN_REJECTED,
        "ops_origin_unknown": OPS_ORIGIN_REJECTED,
    }
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "accepted": False,
            "reasons": [mapping.get(exc.reason, OPS_SESSION_REQUIRED)],
            # Enough for an operator to know what to do, with no detail about the
            # configuration behind it.
            "detail": exc.reason,
        },
    )


def _principal_or_error(request: Request) -> tuple[operations_module.OpsPrincipal | None, JSONResponse | None]:
    """The authenticated operator, or the response that refuses this request.

    All three checks, in the order that leaks least: the session first, so an
    unauthenticated caller learns nothing about origins or tokens.
    """
    try:
        require_same_origin(request)
        account, fingerprint = resolve_ops_session(request)
        require_csrf(request)
    except OpsSessionError as exc:
        return None, _session_error(exc)
    return (
        operations_module.OpsPrincipal(account=account, session_fingerprint=fingerprint),
        None,
    )


# Diagnostic answers name real people. They are for one authenticated operator, in
# one moment, and must not sit in a shared cache or a browser's back/forward store.
_PRIVATE_HEADERS: Final = {"Cache-Control": "no-store, no-cache, must-revalidate, private", "Pragma": "no-cache"}


def _executor_available() -> bool:
    """Is the dedicated executor expected to be running in this deployment?

    Answered from configuration rather than by probing a process: the executor is
    a container in the deployment stack, and a deployment that did not enable it
    cannot drain a queue. A false answer here refuses a confirmation with a reason
    an operator can read, instead of parking it forever.

    It is deliberately a weak claim, and the UI says so: the setting means "this
    deployment runs one", not "it is alive this second". What catches an executor
    that died is the operation sitting in ``queued`` on the mailing page.
    """
    return bool(settings.easyweek_voucher_production_executor_enabled)


# ---------------------------------------------------------------------------
# Readiness, as reasons
# ---------------------------------------------------------------------------


async def _readiness(schema_version: str = NEW_MAILING_SCHEMA_VERSION) -> dict[str, Any]:
    """Why a mailing could or could not act, without naming a single secret."""
    from altegio_bot.campaigns.easyweek_voucher_production.readiness import prove_prerequisites

    try:
        async with SessionLocal() as session:
            prerequisites = await prove_prerequisites(
                session,
                stage=STAGE_CREATE,
                company_id=production_runner.KARLSRUHE_COMPANY_ID,
                sender_code=dispatch_module.SENDER_CODE,
                # A page render must not make a live EasyWeek call, so the issuer's
                # current MEMBERSHIP of the branch is not asked here — the pin is,
                # because that is a local comparison. The membership is proven when
                # a step is prepared, and the panel says so rather than reporting a
                # blocker nobody checked.
                require_membership=False,
                schema_version=schema_version,
                require_live_meta=False,
            )
        facts = prerequisites.as_safe_dict()
    except SQLAlchemyError:
        facts = {"reasons": ["voucher_production_database_unavailable"]}
    facts["executor_enabled"] = _executor_available()
    facts["issuer_display_name"] = APPROVED_ISSUER_DISPLAY_NAME
    facts["issuer_membership_checked_here"] = False
    return facts


def _message_preview(schema_version: str = NEW_MAILING_SCHEMA_VERSION) -> dict[str, str]:
    """The approved message and the voucher's terms, with a PLACEHOLDER code.

    Rendered from the repository's own named body — the contract the Meta template
    is compared against — rather than from anything a provider returned. The code
    is a placeholder by construction: there is no path from this page to a real
    one, because a real one only exists between a paid order read and one POST.
    """
    message_contract = template_contract.for_schema(schema_version)
    contract = production_contract(schema_version)
    registry = configured_easyweek_locations()
    location = registry.locations.get(production_runner.KARLSRUHE_COMPANY_ID) if registry.ready else None
    booking_link = (location.booking_page_url or "").strip() if location is not None else ""
    body = message_contract.VOUCHER_TEMPLATE_BODY.format(
        client_name=CLIENT_NAME_PLACEHOLDER,
        voucher_code=VOUCHER_CODE_PLACEHOLDER,
        booking_link=booking_link or "<Buchungslink nicht konfiguriert>",
    )
    return {
        "meta_template_name": message_contract.VOUCHER_META_TEMPLATE_NAME,
        "language": message_contract.VOUCHER_TEMPLATE_LANGUAGE,
        "body": body,
        "voucher_code_placeholder": VOUCHER_CODE_PLACEHOLDER,
        "terms": (
            "10 EUR. Одноразовый ваучер. Срок действия — один календарный месяц с активации, "
            "а не с получения WhatsApp-сообщения. Неиспользованный остаток сгорает."
            if is_current_fixed_contract(schema_version)
            else "Исторический ваучер 15 EUR. Исходные условия сохранены."
        ),
        # The customer's terms are identical for both 10 EUR contracts — same face
        # value, same month, same single use. What differs is what issuing costs us,
        # and that is an operator's fact, never part of the message.
        "face_value_minor": contract.face_value_minor,
        "issue_price_minor": contract.issue_price_minor,
        "free_issue": contract.free_issue,
        "payment_account_label": contract.payment_account_label,
    }


# ---------------------------------------------------------------------------
# API — every one of these is a POST, and every one is authorised server side
# ---------------------------------------------------------------------------


@router.post("/api/plan")
async def api_plan(request: Request, payload: PlanRequest) -> JSONResponse:
    """Offer a plan for one stage. Reads, plus one approval row. Sends nothing."""
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))
    if payload.stage not in PRODUCTION_STAGES:
        return JSONResponse(status_code=400, content={"ready": False, "reasons": ["voucher_production_unknown_stage"]})

    offer = await dispatch_module.offer_stage(
        SessionLocal,
        stage=payload.stage,
        principal=principal,
        preview_run_id=payload.preview_run_id,
        batch_id=payload.batch_id,
        slot=payload.slot,
        expected_recipient_count=payload.expected_recipient_count,
        approved_exposure_minor=payload.approved_exposure_minor,
        staffer_uuid_from_client=payload.staffer_uuid,
        schedule=payload.schedule,
    )
    return JSONResponse(status_code=200 if offer.ready else 409, content=offer.as_safe_dict())


@router.post("/api/confirm")
async def api_confirm(request: Request, payload: ConfirmRequest) -> JSONResponse:
    """Spend one approval and queue one durable operation. Idempotent.

    Returns 200 both when this call created the operation and when it found the
    one an earlier identical click created. A double-click, a retried POST, a
    refresh and a second tab must all end with the operator being told the same
    thing about the same operation — never with two.
    """
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))

    outcome = await dispatch_module.confirm_stage(
        SessionLocal,
        approval_id=payload.approval_id,
        principal=principal,
        confirmed_count=payload.confirmed_count,
        confirmed_amount_minor=payload.confirmed_amount_minor,
        executor_available=_executor_available,
        confirmed_followup_digest=payload.confirmed_followup_digest,
    )
    body: dict[str, Any] = {
        "accepted": outcome.accepted,
        "created": outcome.created,
        "reasons": list(outcome.reasons),
        "operation": outcome.operation.as_safe_dict() if outcome.operation is not None else None,
    }
    return JSONResponse(status_code=200 if outcome.accepted else 409, content=body)


@router.post("/api/chain/launch")
async def api_chain_launch(request: Request, payload: ChainLaunchRequest) -> JSONResponse:
    """The ONE explicit confirmation of FREEZE → CREATE → PAY → DELIVER (§48.2).

    What this request does: re-proves the audience on the server, compares it
    against what the operator was shown, and writes one durable authority. What
    it does NOT do: freeze, create, pay, send, or run any stage inside this HTTP
    request. The executor derives each stage from the row this leaves behind, so
    the work neither starts in the browser nor depends on the tab staying open.

    An exact retry of the same confirmation rediscovers its original chain.
    A different confirmation cannot reuse it or start a second active chain.
    """
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))

    outcome = await workflow_module.launch(
        SessionLocal,
        principal=principal,
        confirmation_id=payload.confirmation_id,
        preview_run_id=payload.preview_run_id,
        followup=payload.followup,
        confirmed_count=payload.confirmed_count,
        confirmed_nominal_minor=payload.confirmed_nominal_minor,
        confirmed_composition_digest=payload.composition_digest,
    )
    return JSONResponse(
        status_code=200 if outcome.accepted else 409,
        content=outcome.as_safe_dict(),
        headers=_PRIVATE_HEADERS,
    )


@router.post("/api/chain/stop")
async def api_chain_stop(request: Request, payload: ChainStopRequest) -> JSONResponse:
    """Stop the named workflow, including while FREEZE has yet to bind a batch."""
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))

    outcome = await workflow_module.stop_workflow(SessionLocal, workflow_id=payload.workflow_id, principal=principal)
    return JSONResponse(
        status_code=200 if outcome.accepted else 409,
        content=outcome.as_safe_dict(),
        headers=_PRIVATE_HEADERS,
    )


@router.post("/api/stop")
async def api_stop(request: Request, payload: StopRequest) -> JSONResponse:
    """Stop after the current request, for this batch. Durable, repeatable."""
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))
    state = await dispatch_module.request_stop(SessionLocal, batch_id=payload.batch_id, principal=principal)
    return JSONResponse(status_code=200, content={"accepted": state.active, **state.as_safe_dict()})


@router.post("/api/reconcile")
async def api_reconcile(request: Request, payload: ReconcileRequest) -> JSONResponse:
    """Read the outside world back. Buys nothing, sends nothing, needs no plan."""
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))
    outcome = await dispatch_module.reconcile_batch(
        SessionLocal,
        preview_run_id=payload.preview_run_id,
        batch_id=payload.batch_id,
        principal=principal,
    )
    if outcome.report is None:
        # Named, so an operator can tell "a stage is running, look again shortly"
        # from "EasyWeek is unreachable" (review R2).
        return JSONResponse(
            status_code=409,
            content={"accepted": False, "reasons": list(outcome.reasons) or [API_UNAVAILABLE]},
        )
    return JSONResponse(status_code=200, content={"accepted": True, "report": outcome.report.as_safe_dict()})


@router.get("/api/status")
async def api_status(batch_id: int | None = None, preview_run_id: int | None = None) -> JSONResponse:
    """Progress, for polling. A read: it starts nothing and confirms nothing.

    Available with the fence closed and after a stop, deliberately: the moment an
    operator most needs to know what a halted mailing left behind is exactly when
    everything else is blocked.

    Always scoped (review R5). Before a freeze there is no batch to scope by, and the
    earlier version fell back to listing operations with ``batch_id=None`` — which
    means "every operation of every mailing". A page watching one preview would then
    have shown another preview's work as its own. When there is no batch yet the
    scope is the PREVIEW, and never nothing.
    """
    if batch_id is None and preview_run_id is None:
        return JSONResponse(
            status_code=400,
            content={"status_known": False, "reasons": ["voucher_production_unscoped_status"]},
        )
    try:
        state = await _status_snapshot(batch_id=batch_id, preview_run_id=preview_run_id)
    except SQLAlchemyError:
        # A database that cannot answer is NOT an empty mailing, and this is where the
        # two used to be confused: the reviewed version answered 200 with empty
        # ``batch``, ``batches`` and ``operations``, which is indistinguishable from
        # "this preview has nothing" — so a page that reloaded during a database
        # hiccup threw away the id of a queued FREEZE that was sitting in that very
        # database. The answer now says, in its status code and in one reason code,
        # that the state is UNKNOWN. No SQL, no driver message, no identity: a reader
        # of this answer learns that the mailing could not be read and nothing else.
        return JSONResponse(
            status_code=503,
            content={"status_known": False, "reasons": [DATABASE_UNAVAILABLE]},
        )
    return JSONResponse(status_code=200, content=state)


async def _status_snapshot(*, batch_id: int | None, preview_run_id: int | None) -> dict[str, Any]:
    """The whole scoped status answer, or an exception. Never a half-built one.

    Every read is inside this function so that a failure in any of them — the report,
    the operations, the stop state, the per-slot actions — reaches the caller as a
    failure. The reviewed code guarded only the first read, so a database that died
    between two of them produced either a 500 or, worse, an answer missing the part
    that had failed.
    """
    report = await production_runner.run_status(SessionLocal, batch_id=batch_id, preview_run_id=preview_run_id)
    state = report.as_safe_dict()
    resolved = batch_id if batch_id is not None else (state.get("batch") or {}).get("batch_id")
    # One of the two is always set, so the listing is never global.
    listing_scope: dict[str, Any] = (
        {"batch_id": int(resolved)} if resolved is not None else {"campaign_run_id": int(preview_run_id or 0)}
    )
    operations = await operations_module.list_operations(SessionLocal, limit=20, **listing_scope)
    active = await operations_module.active_operation(SessionLocal, **listing_scope)
    stop = (
        (await ledger_module.stop_state(SessionLocal, batch_id=int(resolved))).as_safe_dict()
        if resolved is not None
        else {"stop_active": False}
    )
    state["operations"] = [entry.as_safe_dict() for entry in operations]
    state["active_operation"] = active.as_safe_dict() if active is not None else None
    state.update(stop)
    state["readiness"] = await _readiness()
    # §48.2–§48.4, on the same scoped answer the page already polls, so the
    # single page shows the chain, its stage and the administrator copies
    # without a second poller that could disagree with this one.
    chain = (
        await workflow_module.latest_for_preview(SessionLocal, preview_run_id=int(preview_run_id))
        if preview_run_id is not None
        else None
    )
    if chain is None and resolved is not None:
        chain = await workflow_module.for_batch(SessionLocal, batch_id=int(resolved))
    state["workflow"] = chain.as_safe_dict() if chain is not None else None
    if chain is not None and chain.followup_selection() is not None:
        reports = []
        if resolved is not None:
            async with SessionLocal() as session:
                reports = await followup_schedule.schedule_reports(session, batch_id=int(resolved))
        state["workflow_schedules"] = [
            {key: report[key] for key in ("id", "stopped_at", "counters", "attempts")} for report in reports
        ]
        state["workflow_scheduling_enabled"] = scheduling.enabled()
    copy_counts = chatwoot_notes.CopyCounts()
    if chain is not None and resolved is not None:
        note = EasyWeekVoucherChatwootNote
        async with SessionLocal() as session:
            copies = await session.execute(
                select(note.source_slot, note.message_kind, note.status, note.last_reason)
                .where(note.workflow_id == chain.id, note.source_batch_id == int(resolved))
                .order_by(note.source_slot, note.id)
            )
            state["workflow_chatwoot_copies"] = copy_rows = [dict(row) for row in copies.mappings()]
        counts = Counter(row["status"] for row in copy_rows)
        copy_counts = chatwoot_notes.CopyCounts(
            pending=counts["pending"], posted=counts["posted"], failed=counts["failed"], unknown=counts["unknown"]
        )
    # Reported SEPARATELY from delivery, deliberately: whether an administrator
    # can see the offer is a different fact from whether the customer got it.
    state.update(copy_counts.as_safe_dict())
    state["chatwoot_copy_blocker"] = chatwoot_notes.configuration_blocker()
    # Which per-item stages each slot is in a state to be planned for, derived from
    # the ledger's own contract rather than re-decided in JavaScript (review R6).
    if resolved is not None:
        snapshot = await ledger_module.load(SessionLocal, batch_id=int(resolved))
        actions = {entry.slot: list(production_runner.available_item_actions(entry)) for entry in snapshot.items}
        for item in state.get("batch", {}).get("items", []):
            item["available_actions"] = actions.get(item.get("slot"), [])
    # Two positive statements, so that a reader can tell a COMPLETE answer about the
    # mailing it asked about from anything else — an error page, a truncated body, a
    # proxy's idea of a response, or a correct answer about a different mailing. A
    # page may conclude "there is no operation" only from an answer carrying both.
    state["status_known"] = True
    state["scope"] = {
        "batch_id": int(resolved) if resolved is not None else None,
        "preview_run_id": int(preview_run_id) if preview_run_id is not None else None,
    }
    return state


@router.get("/api/operation")
async def api_operation(operation_id: int, preview_run_id: int) -> JSONResponse:
    """One operation, for watching a stage that has no batch yet (review R5).

    A FREEZE is confirmed before its batch exists, so the confirmation answers with
    ``batch_id: null`` and the page has nothing to poll by. This is what it polls
    instead: the operation it was given, until the freeze produces a batch.

    Scoped by preview and checked against it, so an id guessed or carried over from
    another mailing answers 404 rather than another preview's progress.
    """
    try:
        operation = await operations_module.load_operation(SessionLocal, operation_id=operation_id)
    except SQLAlchemyError:
        # The 404 below is the page's evidence that an operation is not this
        # preview's, and a page acts on it: it stops watching. So a database that
        # cannot answer must never be able to produce one. It gets its own answer.
        return JSONResponse(
            status_code=503,
            content={"status_known": False, "reasons": [DATABASE_UNAVAILABLE]},
        )
    if operation is None or operation.campaign_run_id != preview_run_id:
        return JSONResponse(status_code=404, content={"status_known": True, "reasons": [OPERATION_UNKNOWN]})
    return JSONResponse(
        status_code=200,
        content={"status_known": True, "operation": operation.as_safe_dict()},
    )


@router.post("/api/composition")
async def api_composition(request: Request, payload: CompositionRequest) -> JSONResponse:
    """The audience of one preview. A READ — it authorises nothing (review R3).

    Separate from the freeze plan on purpose. "Check the list" used to ask for a
    freeze plan, which cannot be ready without the count and the exposure — the very
    numbers the operator was about to read off the list — so the screen dead-ended
    before showing them. This proves the composition and reports it; the operator
    then states the numbers, and the freeze plan still demands them exactly.

    A POST rather than a GET because it reaches EasyWeek to re-prove every member,
    and because it goes through the same authenticated, CSRF-protected door as every
    other action here. It stores no approval, writes no batch and sends nothing.
    """
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))
    view = await dispatch_module.inspect_composition(SessionLocal, preview_run_id=payload.preview_run_id)
    return JSONResponse(status_code=200, content=view.as_ui_dict(), headers=_PRIVATE_HEADERS)


@router.post("/api/exclude-recipient")
async def api_exclude_recipient(request: Request, payload: ExcludeRecipientRequest) -> JSONResponse:
    """Soft-remove one recipient from the preview being checked. Reaches nobody.

    Its own narrow endpoint, behind this module's ``_principal_or_error`` — Ops
    session, CSRF and same-origin — rather than the older campaigns route, whose
    protection contour is a different story and was never reviewed for use as a
    privileged path from this page.

    The browser sends two integers and nothing else: no UUID, no identity proof and
    no claim that a check succeeded. None of those would be permission, and
    accepting them would make the page's state an input to an authorisation
    decision. Everything that decides this is read on the server, under the run's
    row lock.

    It changes one preview's composition. No Client, EasyWeek customer, booking,
    voucher, order, ledger row or entitlement is touched, and no stage is started.
    """
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))
    try:
        outcome = await dispatch_module.exclude_recipient(
            SessionLocal,
            preview_run_id=payload.preview_run_id,
            campaign_recipient_id=payload.campaign_recipient_id,
            principal=principal,
        )
    except SQLAlchemyError:
        # The database, not a decision. Answered as a 503 with no verdict, so the
        # page reports an unknown result and offers a re-read instead of claiming
        # the person was or was not excluded.
        return JSONResponse(
            status_code=503,
            content={"applied": False, "reason": "voucher_production_database_unavailable"},
            headers=_PRIVATE_HEADERS,
        )
    return JSONResponse(
        status_code=200 if outcome.applied else 409,
        content=outcome.as_ui_dict(),
        headers=_PRIVATE_HEADERS,
    )


async def _recipient_request(request: Request, schema: type[BaseModel]) -> BaseModel | None:
    """Bound the actual streamed body, including chunked requests, before parsing."""
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > 24576:
            return None
    try:
        return schema.model_validate_json(body)
    except (ValidationError, ValueError):
        return None


_MANUAL_BATCH_IN_FLIGHT: set[str] = set()


def _claim_manual_slot(account: str) -> bool:
    """Take this operator's single slot, or report that it is taken.

    The check and the take are one step with no ``await`` between them, which on
    a single event loop is what makes them atomic. Splitting them around a body
    read is how two concurrent requests both passed the check and both ran: the
    first one to finish then released the slot the second was still holding, so
    a third request could join as well.

    Only the request that took the slot may release it — see the callers, which
    enter their ``try``/``finally`` only after this returns ``True``.
    """
    if account in _MANUAL_BATCH_IN_FLIGHT:
        return False
    _MANUAL_BATCH_IN_FLIGHT.add(account)
    return True


async def _manual_batch_action(request: Request, *, confirm: bool) -> JSONResponse:
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))
    # One API process is the supported topology. Reject overlap before any API
    # reads, so concurrent requests cannot evade the durable per-minute budget.
    if principal.account in _MANUAL_BATCH_IN_FLIGHT:
        return JSONResponse(status_code=429, content={"ok": False, "reason": "manual_batch_rate_limit"})
    try:
        async with asyncio.timeout(10):
            payload = await _recipient_request(request, RecipientConfirmRequest if confirm else RecipientCheckRequest)
    except TimeoutError:
        payload = None
    if payload is None:
        return JSONResponse(status_code=400, content={"ok": False, "reason": "manual_batch_input_invalid"})
    if not _claim_manual_slot(principal.account):
        return JSONResponse(status_code=429, content={"ok": False, "reason": "manual_batch_rate_limit"})
    redact_easyweek_url_logging()
    try:
        async with EasyWeekClient() as reader:
            common = {
                "run_id": payload.preview_run_id,
                "reader": reader,
                "operator": principal.account,
                "session_fingerprint": principal.session_fingerprint,
            }
            if isinstance(payload, RecipientConfirmRequest):
                result = await easyweek_manual_batch.confirm_manual_recipients(
                    SessionLocal, plan_id=payload.plan_id, confirmed_count=payload.confirmed_count, **common
                )
            else:
                result = await easyweek_manual_batch.check_manual_recipients(
                    SessionLocal,
                    phones=payload.phones,
                    prior_altegio_visit_confirmed=payload.prior_altegio_visit_confirmed,
                    assign_karlsruhe_confirmed=payload.assign_karlsruhe_confirmed,
                    **common,
                )
    except (EasyWeekError, TimeoutError):
        result = {"ok": False, "reason": "manual_batch_provider_unavailable"}
    except SQLAlchemyError:
        result = {"ok": False, "reason": "manual_batch_database_unavailable"}
    finally:
        _MANUAL_BATCH_IN_FLIGHT.discard(principal.account)
    return JSONResponse(
        status_code=200 if result.get("ok") else 409,
        content=result,
        headers={"Cache-Control": "no-store"},
    )


@router.post("/api/recipients/check")
async def api_check_recipients(request: Request) -> JSONResponse:
    """Read provider facts and store an expiring plan; never change the audience."""
    return await _manual_batch_action(request, confirm=False)


@router.post("/api/recipients/confirm")
async def api_confirm_recipients(request: Request) -> JSONResponse:
    """Apply the exact server-owned subset after live revalidation, atomically."""
    return await _manual_batch_action(request, confirm=True)


@router.post("/api/recipients/zero-visit-history")
async def api_zero_visit_history(request: Request) -> JSONResponse:
    """Read what EasyWeek says now about one zero-counter row. Writes nothing.

    Same door as every other action here — session, CSRF, same origin — because
    it spends somebody else's API budget even though it changes nothing locally.
    The answer is facts and a timestamp; it is never an authorisation, and the
    row, its reason, its basis and the audience are untouched by it.
    """
    principal, refusal = _principal_or_error(request)
    if refusal is not None or principal is None:
        return refusal or _session_error(OpsSessionError("ops_session_invalid"))
    if principal.account in _MANUAL_BATCH_IN_FLIGHT:
        return JSONResponse(status_code=429, content={"ok": False, "reason": "manual_batch_rate_limit"})
    try:
        async with asyncio.timeout(10):
            payload = await _recipient_request(request, ZeroVisitHistoryRequest)
    except TimeoutError:
        payload = None
    if not isinstance(payload, ZeroVisitHistoryRequest):
        return JSONResponse(status_code=400, content={"ok": False, "reason": "manual_batch_input_invalid"})
    # Taken AFTER the body read and in the same step as the check, so two
    # concurrent clicks cannot both get through, and released below only by the
    # request that took it.
    if not _claim_manual_slot(principal.account):
        return JSONResponse(status_code=429, content={"ok": False, "reason": "manual_batch_rate_limit"})
    redact_easyweek_url_logging()
    try:
        async with EasyWeekClient() as reader:
            report = await check_zero_visit_history(
                SessionLocal,
                run_id=payload.preview_run_id,
                recipient_id=payload.campaign_recipient_id,
                reader=reader,
            )
        result = report.as_safe_dict()
    except EasyWeekConfigError:
        # The client could not even be built: no API key, no workspace slug, a
        # base URL that is not the EasyWeek API. Nothing was asked of anybody,
        # so "EasyWeek did not answer" would send an operator to look at a
        # branch — and no retry can configure a workspace.
        result = {"ok": False, "reason": ZERO_VISIT_API_NOT_CONFIGURED, "retryable": False}
    except (EasyWeekError, TimeoutError):
        result = {"ok": False, "reason": "manual_batch_provider_unavailable"}
    except (LocalDatabaseUnavailable, SQLAlchemyError):
        # OUR database, not EasyWeek's. The typed one carries the failures that
        # never become a SQLAlchemyError, because they happen while a connection
        # is being opened: a refused endpoint, a connect that timed out, a server
        # answering "too many clients". One answer for all of them — nothing was
        # concluded, and nobody is sent to look at a branch for it.
        result = {"ok": False, "reason": "manual_batch_database_unavailable"}
    finally:
        _MANUAL_BATCH_IN_FLIGHT.discard(principal.account)
    return JSONResponse(
        status_code=200 if result.get("ok") else 409,
        content=result,
        headers={"Cache-Control": "no-store"},
    )


@router.get("/api/recipients")
async def api_recipients(batch_id: int) -> JSONResponse:
    """Slot → recipient for one mailing, for the authorised operator (review R7).

    Its own endpoint, deliberately. A slot number is the right thing for a ledger and
    useless to somebody deciding whether to return a particular person's €15 — but a
    name is exactly what must never enter an operation payload, an audit row or a
    diagnostic report. So the name is served here, to a logged-in operator, and
    nowhere else.
    """
    lines = await dispatch_module.recipient_lines(SessionLocal, batch_id=batch_id)
    return JSONResponse(
        status_code=200,
        content={"batch_id": batch_id, "recipients": [line.as_ui_dict() for line in lines]},
        headers=_PRIVATE_HEADERS,
    )


# ---------------------------------------------------------------------------
# Pages
# ---------------------------------------------------------------------------


def _csrf_for(request: Request) -> str:
    token = request.cookies.get("ops_session", "")
    return csrf_token_for(token) if token else ""


def _money(minor: Any) -> str:
    return f"{int(minor or 0) / 100:.2f} €"


def _reason_rows(reasons: list[str]) -> str:
    if not reasons:
        return "<li class='text-success'>Локальные проверки пройдены.</li>"
    labels = {
        # §45.4. EasyWeek answers for the term, so there is no "proof not
        # implemented" blocker left to explain. What remains is EasyWeek having
        # said this particular voucher is unusable.
        "voucher_production_voucher_expired": "EasyWeek сообщает, что ваучер недействителен — отправка закрыта.",
        "voucher_production_stop_terminal": (
            "Рассылка остановлена оператором. Для этого контракта остановка окончательная: "
            "выпуск, оплата и отправка этой партии больше не возобновляются."
        ),
    }
    return "".join(f"<li>{_esc(labels.get(reason, ''))} <code>{_esc(reason)}</code></li>" for reason in reasons)


def _issuer_banner() -> str:
    """The one sentence §43.9 asks the interface to say."""
    return (
        "<div class='alert alert-info py-2 mb-3'>"
        f"Ваучеры оформляются от <b>{_esc(APPROVED_ISSUER_DISPLAY_NAME_GENITIVE)}</b>. "
        "Мастер задан на сервере и не выбирается для каждой рассылки."
        "</div>"
    )


def _readiness_block(facts: dict[str, Any]) -> str:
    reasons = [str(value) for value in (facts.get("reasons") or [])]
    css = "alert-success" if not reasons else "alert-warning"
    executor = "включён" if facts.get("executor_enabled") else "не включён"
    return f"""
<div class="alert {css}">
  <b>Готовность:</b>
  <ul class="mb-1 mt-1">{_reason_rows(reasons)}</ul>
  <div class="small text-muted">
    Исполнитель стадий: {_esc(executor)}. Значения секретов и UUID здесь не показываются.
    Принадлежность мастера филиалу проверяется живым чтением при подготовке шага.
    Для новых рассылок точный APPROVED-шаблон Meta проверяется живым чтением перед каждым шагом.
    Срок действия и погашение контролируются EasyWeek. Приложение не подтверждает дату активации
    и дату окончания срока каждого выданного кода и не выдаёт такое подтверждение за выполненное.
  </div>
</div>
"""


def _compact_readiness_block(facts: dict[str, Any]) -> str:
    """The same readiness, compact (§48.3).

    What stays VISIBLE is the blocking reason and nothing else dressed up as
    one: a mailing that cannot act says so in a coloured block, exactly as
    before. What moves into "Подробнее" is the standing explanation — which
    checks run live, who answers for the voucher's term, what this application
    does not claim to prove — because it is identical on every load and said at
    full volume it crowds out the one line that changes.

    Nothing is removed. The sentences below are the same ones
    :func:`_readiness_block` prints; they are one click away instead of always
    open, and the refusal codes are never among them.
    """
    reasons = [str(value) for value in (facts.get("reasons") or [])]
    executor = "включён" if facts.get("executor_enabled") else "не включён"
    details = f"""
<details class="small text-muted mt-1">
  <summary>Подробнее о проверках</summary>
  <div class="mt-1">
    Исполнитель стадий: {_esc(executor)}. Значения секретов и UUID здесь не показываются.
    Принадлежность мастера филиалу проверяется живым чтением при подготовке шага.
    Точный APPROVED-шаблон Meta проверяется живым чтением перед каждым шагом.
    Срок действия и погашение контролируются EasyWeek. Приложение не подтверждает дату активации
    и дату окончания срока каждого выданного кода и не выдаёт такое подтверждение за выполненное.
  </div>
</details>"""
    if not reasons:
        return f"""
<div class="small text-muted mb-2" id="readiness-ok">
  Локальные проверки пройдены.
  {details}
</div>"""
    return f"""
<div class="alert alert-warning" id="readiness-blockers">
  <b>Запуск заблокирован:</b>
  <ul class="mb-1 mt-1">{_reason_rows(reasons)}</ul>
  {details}
</div>"""


@router.get("", response_class=HTMLResponse)
async def page_index(request: Request) -> str:
    """Every mailing, plus the previews that could become one.

    This is the entry point §43.3 asks for: an operator arrives from the campaign
    list or the preview and finds a named mailing, not a technical id they have to
    carry somewhere else.
    """
    try:
        report = await production_runner.run_status(SessionLocal, batch_id=None)
        state = report.as_safe_dict()
    except SQLAlchemyError:
        state = {"batches": []}
    batches = state.get("batches") or []

    candidates: list[dict[str, Any]] = []
    try:
        async with SessionLocal() as session:
            runs = list(
                (
                    await session.execute(
                        select(CampaignRun)
                        .where(
                            CampaignRun.provider == PROVIDER_EASYWEEK,
                            CampaignRun.mode == "preview",
                            CampaignRun.status == "completed",
                        )
                        .order_by(CampaignRun.id.desc())
                        .limit(25)
                    )
                )
                .scalars()
                .all()
            )
            for run in runs:
                locked = await ledger_module.preview_is_locked_by_voucher_production(
                    session, campaign_run_id=int(run.id)
                )
                if locked:
                    continue
                active = list(
                    (
                        await session.execute(
                            select(CampaignRecipient.id, CampaignRecipient.recipient_basis).where(
                                CampaignRecipient.campaign_run_id == run.id,
                                CampaignRecipient.provider == PROVIDER_EASYWEEK,
                                CampaignRecipient.status == "candidate",
                            )
                        )
                    ).all()
                )
                if not active:
                    continue
                scope_supported = (
                    run.company_ids == [production_runner.KARLSRUHE_COMPANY_ID]
                    and run.campaign_code == "new_clients_monthly"
                )
                supported_basis = all(
                    row.recipient_basis in {RECIPIENT_BASIS_MANUAL, RECIPIENT_BASIS_EARNED} for row in active
                )
                candidates.append(
                    {
                        "run_id": int(run.id),
                        "count": len(active),
                        "supported_basis": supported_basis,
                        "scope_supported": scope_supported,
                        "automatic": sum(row.recipient_basis == RECIPIENT_BASIS_EARNED for row in active),
                        "manual": sum(row.recipient_basis == RECIPIENT_BASIS_MANUAL for row in active),
                        # The two days the operator picked, in the branch's own
                        # zone. Reading `.date()` off each instant showed a
                        # correctly bounded Karlsruhe October as starting on 30
                        # September, because that is when it starts in UTC.
                        "period": (
                            campaign_period_label(run.period_start, run.period_end)
                            if run.period_start and run.period_end
                            else "—"
                        ),
                    }
                )
    except SQLAlchemyError:
        candidates = []

    batch_rows = "".join(
        "<tr>"
        f"<td><a href='/ops/voucher-mailings/{int(entry.get('batch_id') or 0)}'>"
        f"Рассылка #{_esc(str(entry.get('batch_id')))}</a></td>"
        f"<td>{_esc(str(entry.get('campaign_period') or '—'))}</td>"
        f"<td>{_esc(str(entry.get('recipient_count') or 0))}</td>"
        f"<td>{_esc(_money(entry.get('total_exposure_minor')))}</td>"
        f"<td><code>{_esc(str(entry.get('status') or '—'))}</code></td>"
        f"<td>{_esc('да' if entry.get('reconciliation_required') else 'нет')}</td>"
        f"<td><a class='btn btn-sm btn-outline-primary' "
        f"href='/ops/voucher-mailings/{int(entry.get('batch_id') or 0)}'>Открыть</a> "
        f"<a class='btn btn-sm btn-outline-secondary' "
        f"href='/ops/voucher-mailings/report?batch_id={int(entry.get('batch_id') or 0)}'>Отчёт</a></td>"
        "</tr>"
        for entry in batches
    )
    batch_table = (
        "<table class='table table-sm align-middle'>"
        "<thead><tr><th>Рассылка</th><th>Период кампании</th><th>Получателей</th><th>Сумма</th>"
        "<th>Состояние</th><th>Нужна сверка</th><th></th></tr></thead>"
        f"<tbody>{batch_rows}</tbody></table>"
        if batch_rows
        else "<p class='text-muted'>Рассылок пока нет.</p>"
    )

    candidate_rows = "".join(
        "<tr>"
        f"<td><a href='/ops/campaigns/{entry['run_id']}'>Preview #{entry['run_id']}</a></td>"
        f"<td>{_esc(entry['period'])}</td>"
        f"<td>{entry['count']} (automatic: {entry['automatic']}, manual: {entry['manual']})</td>"
        + (
            "<td><a class='btn btn-sm btn-primary' "
            f"href='/ops/voucher-mailings/unified?preview_run_id={entry['run_id']}'>"
            "Подготовить и отправить</a> "
            "<a class='btn btn-sm btn-outline-secondary' "
            f"href='/ops/voucher-mailings/prepare?preview_run_id={entry['run_id']}'>"
            "Пошагово</a></td>"
            if entry["supported_basis"] and entry["scope_supported"]
            else (
                "<td><span class='text-muted small'>Только Karlsruhe / new_clients_monthly</span></td>"
                if not entry["scope_supported"]
                else "<td><span class='text-muted small'>Есть неподдерживаемое основание (например, test)</span></td>"
            )
        )
        + (
            "<td><a class='btn btn-sm btn-outline-secondary' "
            f"href='/ops/voucher-mailings/report?preview_run_id={entry['run_id']}'>Отчёт</a></td>"
        )
        + "</tr>"
        for entry in candidates
    )
    candidate_table = (
        "<table class='table table-sm align-middle'>"
        "<thead><tr><th>Preview</th><th>Период</th><th>Активных получателей</th><th></th><th></th></tr></thead>"
        f"<tbody>{candidate_rows}</tbody></table>"
        if candidate_rows
        else "<p class='text-muted'>Нет завершённых preview с активными получателями.</p>"
    )

    body = f"""
<h1 class="h4 mb-3">Ваучерные рассылки</h1>
<p>
  <a class="btn btn-sm btn-primary" href="/ops/voucher-mailings/unified">Новая рассылка — одна страница</a>
  <a href="/ops/voucher-gift-test">Изолированный тест бесплатного сертификата</a>
</p>
{_issuer_banner()}
{_readiness_block(await _readiness())}
<h2 class="h5 mt-4">Рассылки</h2>
{batch_table}
<h2 class="h5 mt-4">Можно подготовить</h2>
<p class="text-muted small">
  «Подготовить и отправить» — одна страница с проверкой состава, выбором follow-up и одним
  подтверждением всей цепочки. «Пошагово» — прежний путь с отдельным подтверждением каждого шага.
</p>
{candidate_table}
<div class="alert alert-secondary small mt-4">
  Новые рассылки: подарочный сертификат номиналом
  {_esc(_money(new_mailing_contract().face_value_minor))} на получателя,
  цена выпуска {_esc(_money(new_mailing_contract().issue_price_minor))},
  касса {_esc(new_mailing_contract().payment_account_label)}.
  Одноразовый, срок — один календарный месяц с активации. Потолка получателей нет:
  количество и номинальную сумму оператор подтверждает явно перед фиксацией списка.
  Массовая отправка не разрешена: <code>campaign_send_authorized=false</code>.
</div>
"""
    del request
    return _page("Ваучерные рассылки", body)


@router.get("/prepare", response_class=HTMLResponse)
async def page_prepare(request: Request, preview_run_id: int) -> str:
    """Check the list, the period, the count and the money — then freeze."""
    csrf = _csrf_for(request)
    try:
        existing = await ledger_module.load_for_preview(SessionLocal, campaign_run_id=preview_run_id)
    except SQLAlchemyError:
        return _page("Состояние недоступно", "Не удалось прочитать состояние preview. Обновите страницу.")
    schema_version = existing.schema_version if existing.exists else NEW_MAILING_SCHEMA_VERSION
    stop_is_terminal = is_current_fixed_contract(schema_version)
    contract = production_contract(schema_version)
    message = _message_preview(schema_version)
    body = f"""
<h1 class="h4 mb-3">Подготовка рассылки — preview #{preview_run_id}</h1>
{_issuer_banner()}
{_readiness_block(await _readiness(schema_version))}
<div class="alert alert-secondary">
  Состав редактируется в <a href="/ops/campaigns/{preview_run_id}">редакторе preview</a>:
  там добавляют и исключают получателей. После фиксации состав меняться не может.
</div>
<style>
  /* The spinner only decorates the sentence beside it, so switching the animation
     off leaves a complete indicator rather than a silent one. */
  @media (prefers-reduced-motion: reduce) {{
    #composition-status .spinner-border {{ animation: none; border-right-color: currentColor; }}
  }}
</style>
<div id="composition-panel" class="card mb-3" aria-busy="false">
  <div class="card-header">Состав и сумма</div>
  <div class="card-body">
    <button id="btn-load" class="btn btn-outline-primary btn-sm" onclick="loadComposition()">
      Проверить состав
    </button>
    <!-- The running state, as text, announced on its own: role=status plus
         aria-live means a screen reader hears "Проверяем состав…" without the
         focus moving, and aria-busy on the panel says the numbers below are
         not current. -->
    <div id="composition-status" class="mt-2" role="status" aria-live="polite" aria-atomic="true"></div>
    <div id="composition-summary" class="mt-3"></div>
    <div id="composition-slots" class="mt-3"></div>
  </div>
</div>
<div id="freeze-panel" class="card mb-3 d-none">
  <div class="card-header">Подтверждение количества и суммы</div>
  <div class="card-body">
    <p class="mb-2">
      Введите количество получателей и общую НОМИНАЛЬНУЮ сумму так, как они показаны
      выше. Сервер сравнит их с фактическим составом и откажет при расхождении.
      Номинал подтверждается всегда — в том числе когда цена выпуска равна нулю:
      бесплатный выпуск не отменяет проверку количества и состава.
    </p>
    <div class="row g-2 align-items-end">
      <div class="col-auto">
        <label class="form-label small mb-1" for="f-count">Получателей</label>
        <input id="f-count" type="number" min="1" class="form-control form-control-sm">
      </div>
      <div class="col-auto">
        <div class="small text-muted" id="approval-hint"></div>
      </div>
      <div class="col-auto">
        <label class="form-label small mb-1" for="f-euro">Общая номинальная сумма, €</label>
        <input id="f-euro" type="text" class="form-control form-control-sm" placeholder="например 30.00">
      </div>
      <div class="col-auto">
        <button id="btn-plan-freeze" class="btn btn-primary btn-sm" onclick="planFreeze()">
          Проверить и зафиксировать
        </button>
      </div>
    </div>
  </div>
</div>
<div id="confirm-panel" class="card mb-3 d-none border-warning">
  <div class="card-header bg-warning-subtle">Подтвердите действие</div>
  <div class="card-body">
    <div id="confirm-summary"></div>
    <button id="btn-confirm" class="btn btn-danger btn-sm mt-2" onclick="confirmStage()">Подтвердить</button>
    <button class="btn btn-outline-secondary btn-sm mt-2" onclick="cancelConfirm()">Отмена</button>
  </div>
</div>
<div class="card mb-3">
  <div class="card-header">Сообщение и условия ваучера</div>
  <div class="card-body">
    <p class="small text-muted mb-1">
      Шаблон <code>{_esc(message["meta_template_name"])}</code>, язык
      <code>{_esc(message["language"])}</code>. Вместо реального кода — placeholder
      <code>{_esc(message["voucher_code_placeholder"])}</code>: настоящий код не показывается нигде.
    </p>
    <p class="voucher-terms">{_esc(message["terms"])}</p>
    <pre class="border rounded p-2 bg-white">{_esc(message["body"])}</pre>
  </div>
</div>
<div id="operation-panel"></div>
<div id="alert-area"></div>
<script>
const CSRF = {json.dumps(csrf)};
const PREVIEW_RUN_ID = {int(preview_run_id)};
const BATCH_ID = null;
const UNIT_PRICE_MINOR = {contract.face_value_minor};
/* The two sums, kept apart in the page as they are on the server. */
const ISSUE_PRICE_MINOR = {contract.issue_price_minor};
const PAYMENT_ACCOUNT_LABEL = {json.dumps(contract.payment_account_label)};
const STOP_IS_TERMINAL = {json.dumps(stop_is_terminal)};
/* The page's own waiting limit, from the server's single policy. Deliberately not
   derived from this preview's audience: an audience can change in another tab, and a
   deadline that went stale with it could not be recovered from without a reload. */
const COMPOSITION_BROWSER_WAIT_SECONDS = {dispatch_module.composition_browser_wait_seconds()};
let OFFER = null;
let COMPOSITION = null;
let RECIPIENTS = {{}};
let TRACKED_OPERATION = null;

{_PAGE_SCRIPT}

/* The composition panel says what it knows before anything is pressed: "not checked
   yet", which is not the same statement as an empty mailing (review F1). */
renderComposition();

/* Whatever this preview already has, read from the SERVER (review F2): a queued or
   finished operation, or the mailing a freeze already produced. A fresh login, a new
   tab and a browser with nothing stored all land on the same state, because none of
   them is the thing being asked. */
resumeFromServer();

function loadComposition() {{
  /* A READ of the real audience (review R3). It used to ask for a freeze plan,
     which can never be ready without the count and the exposure — the numbers the
     operator is about to read off this very list — so the screen dead-ended before
     revealing the fields. */
  inspectComposition();
}}

function planFreeze() {{
  if (COMPOSITION_BUSY) return;
  if (COMPOSITION === null || COMPOSITION_STALE || !COMPOSITION_FREEZABLE) {{
    /* Review F1, and now the shown-but-refused case: the numbers are only
       meaningful against a list that was actually proven IN FULL. A composition
       displayed so the operator can find the failing row is not a permission, and
       there is no automatic "allowed subset" to fall back on. */
    setAlert("warning", "Сначала проверьте состав — показанные данные не подтверждены.");
    return;
  }}
  const count = parseInt(document.getElementById("f-count").value, 10);
  const euro = document.getElementById("f-euro").value;
  const minor = euroToMinor(euro);
  if (!Number.isInteger(count) || count < 1 || minor === null) {{
    setAlert("danger", "Введите количество получателей и общую сумму.");
    return;
  }}
  planStage("freeze", {{count: count, minor: minor}});
}}
</script>
"""
    return _page(f"Подготовка рассылки #{preview_run_id}", body)


def _scheduled_followup_inputs() -> str:
    return """
<div id="schedule-controls" class="mb-3 d-none" oninput="scheduleChanged()">
  <label><input id="schedule-enabled" type="checkbox"> Запланировать follow-up</label>
  <fieldset id="schedule-fields" class="mt-2 d-none" disabled>
    <label>Группа
      <select id="schedule-mode" class="form-select form-select-sm">
        <option value="">Выберите группу</option>
        <option value="delivered_unread">Доставлено, прочтение не подтверждено</option>
        <option value="delivered_unread_or_read">Доставлено или прочитано</option>
      </select>
    </label>
    <label>От, дней включительно
      <input id="schedule-start" class="form-control form-control-sm" type="number" min="1" max="364" step="1">
    </label>
    <label>До, дней исключительно
      <input id="schedule-end" class="form-control form-control-sm" type="number" min="2" max="365" step="1">
    </label>
    <div class="form-text">
      Срок отсчитывается от исходной отправки каждому клиенту. Например, от 7 до 10 дней
      означает, что сообщение можно отправить спустя 7 суток и до истечения 10 суток.
      Обычный ответ клиента сохраняет возможность отправки. Отписка или запись её исключает.
    </div>
  </fieldset>
</div>"""


def _unified_followup_block(ready: bool, reason: str | None) -> str:
    """The follow-up question, visible from the very start of preparation (§48.3).

    Its own ids, deliberately NOT the numeric mailing page's
    ``schedule-controls``: that block is hidden until DELIVER is the next stage,
    which is exactly the behaviour §48.3 replaces. Here the choice is asked
    before anything is frozen, because it is bound to the one confirmation.

    An explicit answer is required and there is no pre-selected option: "off"
    and "nobody answered yet" must never look the same.
    """
    blocked = (
        ""
        if ready
        else (
            "<div class='alert alert-warning py-2 small mb-2' id='followup-unavailable'>"
            "Автоматический follow-up недоступен. Выберите «Без follow-up» для запуска без повтора. "
            f"<code>{_esc(reason or '')}</code>"
            "</div>"
        )
    )
    return f"""
<div class="card mb-3" id="chain-followup">
  <div class="card-header">Повторное сообщение (follow-up)</div>
  <div class="card-body" oninput="followupChanged()" onchange="followupChanged()">
    {blocked}
    <div class="form-check">
      <input class="form-check-input" type="radio" name="followup-mode" id="followup-off" value="off">
      <label class="form-check-label" for="followup-off">Без follow-up</label>
    </div>
    <div class="form-check">
      <input class="form-check-input" type="radio" name="followup-mode" id="followup-unread"
             value="delivered_unread">
      <label class="form-check-label" for="followup-unread">Доставлено, прочтение не подтверждено</label>
    </div>
    <div class="form-check">
      <input class="form-check-input" type="radio" name="followup-mode" id="followup-any"
             value="delivered_unread_or_read">
      <label class="form-check-label" for="followup-any">Доставлено или прочитано</label>
    </div>
    <fieldset id="followup-window" class="row g-2 mt-2 d-none">
      <div class="col-auto">
        <label class="form-label small mb-1" for="followup-start">От, дней включительно</label>
        <input id="followup-start" class="form-control form-control-sm" type="number"
               min="1" max="364" step="1">
      </div>
      <div class="col-auto">
        <label class="form-label small mb-1" for="followup-end">До, дней исключительно</label>
        <input id="followup-end" class="form-control form-control-sm" type="number"
               min="2" max="365" step="1">
      </div>
    </fieldset>
    <div id="followup-note" class="small mt-2"></div>
    <details class="mt-2">
      <summary class="small">Подробнее о правилах follow-up</summary>
      <div class="small text-muted mt-1">
        Срок отсчитывается от исходной отправки каждому получателю. От 7 до 10 дней означает,
        что сообщение можно отправить спустя 7 суток и до истечения 10 суток. Обычный ответ клиента
        возможность отправки сохраняет; отписка STOP/СТОП и новая запись — исключают.
        Одна дополнительная попытка на получателя, маршрут и подписанные статусы проверяются заново.
      </div>
    </details>
  </div>
</div>"""


@router.get("/unified", response_class=HTMLResponse)
async def page_unified(request: Request, preview_run_id: int | None = None) -> str:
    """The whole mailing on ONE page (§48.3): parameters, list, follow-up, launch, progress.

    What an operator does here, in one place and in this order: pick the period
    and create the preview, read the audience the server just re-proved with
    every refusal on its own row, answer the follow-up question, read the
    summary, and press one button that authorises FREEZE → CREATE → PAY →
    DELIVER. Then watch the same page.

    What this page does NOT do: orchestrate the stages. There is no JavaScript
    here that confirms a stage, and none that walks two of them — the single
    POST writes one authority and the dedicated executor derives each stage from
    it. Closing the tab, reloading, pressing again or opening a second tab
    therefore cannot lose confirmed work or cause a second effect.

    A GET creates nothing. Reopening with the same ``preview_run_id`` rediscovers
    the same preview, batch and chain from the server rather than from anything
    the browser kept.
    """
    csrf = _csrf_for(request)
    contract = new_mailing_contract()
    message = _message_preview(NEW_MAILING_SCHEMA_VERSION)
    registry = configured_easyweek_locations()
    location = registry.locations.get(production_runner.KARLSRUHE_COMPANY_ID) if registry.ready else None
    branch = (location.name or "Karlsruhe") if location is not None else "Karlsruhe"

    followup_ready = False
    followup_reason: str | None = None
    try:
        async with SessionLocal() as session:
            followup_ready, followup_reason = await workflow_module.followup_available(session)
    except SQLAlchemyError:
        followup_reason = DATABASE_UNAVAILABLE

    chain = None
    batch_id: int | None = None
    period_label = "—"
    if preview_run_id is not None:
        try:
            async with SessionLocal() as session:
                run = await session.get(CampaignRun, preview_run_id)
            if (
                run is None
                or run.mode != "preview"
                or run.provider != PROVIDER_EASYWEEK
                or run.campaign_code != "new_clients_monthly"
                or run.company_ids != [production_runner.KARLSRUHE_COMPANY_ID]
            ):
                return _page(
                    "Preview недоступен",
                    "<p>Выберите preview ваучерной рассылки EasyWeek для Karlsruhe.</p>"
                    "<a href='/ops/voucher-mailings'>Все рассылки</a>",
                )
            chain = await workflow_module.latest_for_preview(SessionLocal, preview_run_id=preview_run_id)
            existing = await ledger_module.load_for_preview(SessionLocal, campaign_run_id=preview_run_id)
            batch_id = existing.batch_id if existing.exists else None
            if run.period_start and run.period_end:
                period_label = campaign_period_label(run.period_start, run.period_end)
        except SQLAlchemyError:
            return _page("Состояние недоступно", "Не удалось прочитать состояние. Обновите страницу.")

    batch_link = (
        f"<a href='/ops/voucher-mailings/{int(batch_id)}'>Карточка рассылки #{int(batch_id)}</a>."
        if batch_id is not None
        else ""
    )
    copy_blocker = chatwoot_notes.configuration_blocker()
    copy_warning = (
        ""
        if copy_blocker is None
        else (
            "<div class='alert alert-warning py-2 small' id='copy-config-blocker'>"
            "Контекст отправок не попадёт администратору в Chatwoot: "
            f"<code>{_esc(copy_blocker)}</code>. Отправку это не блокирует; "
            "состояние копий видно отдельно от доставки."
            "</div>"
        )
    )

    preview_block = (
        f"""
<div class="card mb-3" id="preview-panel">
  <div class="card-header">Период и филиал</div>
  <div class="card-body">
    <p class="small text-muted mb-2">
      Филиал <b>{_esc(branch)}</b>
    </p>
    <div class="row g-2 align-items-end">
      <div class="col-auto">
        <label class="form-label small mb-1" for="period-first">Период, первый день</label>
      <input id="period-first" type="date" class="form-control form-control-sm" onchange="saveDraftDates()">
      </div>
      <div class="col-auto">
        <label class="form-label small mb-1" for="period-last">Период, последний день</label>
      <input id="period-last" type="date" class="form-control form-control-sm" onchange="saveDraftDates()">
      </div>
      <div class="col-auto">
        <button id="btn-create-preview" class="btn btn-primary btn-sm" onclick="createPreview()">
          Создать preview
        </button>
      </div>
    </div>
    <div id="preview-status" class="mt-2 small" role="status" aria-live="polite"></div>
  </div>
</div>"""
        if preview_run_id is None
        else f"""
<div class="card mb-3" id="preview-panel">
  <div class="card-header">Период и филиал</div>
  <div class="card-body">
    <p class="mb-1">
      Preview <a href="/ops/campaigns/{int(preview_run_id)}">#{int(preview_run_id)}</a>,
      филиал <b>{_esc(branch)}</b> ({production_runner.KARLSRUHE_COMPANY_ID}),
      период кампании <b>{_esc(period_label)}</b>.
    </p>
  </div>
</div>"""
    )

    composition_block = (
        ""
        if preview_run_id is None
        else """
<style>
  @media (prefers-reduced-motion: reduce) {
    #composition-status .spinner-border { animation: none; border-right-color: currentColor; }
  }
</style>
<div id="composition-panel" class="card mb-3" aria-busy="false">
  <div class="card-header">Состав и суммы</div>
  <div class="card-body">
    <button id="btn-load" class="btn btn-outline-primary btn-sm" onclick="loadComposition()">
      Перепроверить состав
    </button>
    <a class="btn btn-outline-secondary btn-sm ms-1" id="edit-composition">Редактировать состав</a>
    <div id="composition-status" class="mt-2" role="status" aria-live="polite" aria-atomic="true"></div>
    <div id="composition-summary" class="mt-3"></div>
    <div id="composition-slots" class="mt-3"></div>
  </div>
</div>"""
    )

    # A pre-FREEZE refusal or expiry can be authorised again on the same preview.
    # An operator STOP is final. Once frozen, recovery belongs to the batch.
    workflow_locked = chain is not None and (chain.running or chain.halted_reason == STOP_TERMINAL)
    # §48.2. A chain that is already running can be stopped NOW: the control is
    # rendered available rather than waiting for the first successful poll,
    # because the moment an operator most needs it is the moment the status
    # endpoint is the thing that is failing.
    chain_running_id = int(chain.id) if chain is not None and chain.running else None
    chain_stoppable = chain_running_id is not None or batch_id is not None
    launch_block = (
        ""
        if preview_run_id is None or batch_id is not None
        else f"""
<div class="card mb-3 border-primary{" d-none" if workflow_locked else ""}" id="launch-panel">
  <div class="card-header bg-primary-subtle">Запуск рассылки</div>
  <div class="card-body">
    <div id="chain-summary"></div>
    <button id="btn-chain-launch" class="btn btn-danger" onclick="launchChain()" disabled>
      Отправить
    </button>
    <div id="chain-blockers" class="small mt-2"></div>
    <p class="small text-muted mt-2 mb-0">
      Кнопка подтверждает фиксацию состава, выпуск и оплату ваучеров, отправку и выбранный follow-up.
      Разрешение действует 30 минут.
    </p>
  </div>
</div>"""
    )

    body = f"""
<h1 class="h4 mb-1">Ваучерная рассылка</h1>
<p class="text-muted small mb-3">
  Подготовка и запуск на одной странице. Ваучеры оформляются от
  <b>{_esc(APPROVED_ISSUER_DISPLAY_NAME_GENITIVE)}</b>; мастер задан на сервере.
  {batch_link}
  <a href="/ops/voucher-mailings">Все рассылки</a>.
</p>
<div id="blocking-area"></div>
{copy_warning}
{_compact_readiness_block(await _readiness(NEW_MAILING_SCHEMA_VERSION))}
{preview_block}
{composition_block}
{_unified_followup_block(followup_ready, followup_reason)}
<div class="card mb-3">
  <div class="card-header">Сообщение и условия ваучера</div>
  <div class="card-body">
    <p class="voucher-terms">{_esc(message["terms"])}</p>
    <pre class="border rounded p-2 bg-white mb-2">{_esc(message["body"])}</pre>
    <details>
      <summary class="small">Подробнее: шаблон, placeholder, суммы</summary>
      <div class="small text-muted mt-1">
        Шаблон <code>{_esc(message["meta_template_name"])}</code>, язык
        <code>{_esc(message["language"])}</code>. Вместо реального кода — placeholder
        <code>{_esc(message["voucher_code_placeholder"])}</code>: настоящий код не показывается
        нигде и не сохраняется в заметках, базе и логах.
        Номинал {_esc(_money(contract.face_value_minor))} на получателя, цена выпуска
        {_esc(_money(contract.issue_price_minor))}, касса
        {_esc(contract.payment_account_label)}.
        Срок действия и погашение контролирует EasyWeek.
      </div>
    </details>
  </div>
</div>
{launch_block}
<div id="progress-panel" class="{"" if chain_stoppable else "d-none"}">
  <h2 class="h5 mt-4">Прогресс</h2>
  <div id="stop-banner"></div>
  <div id="chain-progress"></div>
  <div id="followup-progress"></div>
  <div id="operation-panel"></div>
  <div id="delivery-panel"></div>
  <div id="copy-panel"></div>
  <div class="d-flex gap-2 flex-wrap my-3" id="chain-controls">
    <button id="btn-stop" class="btn btn-warning btn-sm{"" if chain_stoppable else " d-none"}"
            onclick="stopUnified()">
      Остановить рассылку окончательно…
    </button>
    <button id="btn-reconcile" class="btn btn-outline-secondary btn-sm d-none" onclick="reconcile(refreshUnified)">
      Сверить с EasyWeek
    </button>
    <a class="btn btn-outline-secondary btn-sm d-none" id="batch-detail">Карточка рассылки</a>
  </div>
  <div id="slots-panel"></div>
</div>
<div id="status-health"></div>
<div id="alert-area"></div>
<script>
const CSRF = {json.dumps(csrf)};
const PREVIEW_RUN_ID = {int(preview_run_id) if preview_run_id is not None else "null"};
let BATCH_ID = {int(batch_id) if batch_id is not None else "null"};
const UNIT_PRICE_MINOR = {contract.face_value_minor};
const ISSUE_PRICE_MINOR = {contract.issue_price_minor};
const PAYMENT_ACCOUNT_LABEL = {json.dumps(contract.payment_account_label)};
const STOP_IS_TERMINAL = true;
const COMPOSITION_BROWSER_WAIT_SECONDS = {dispatch_module.composition_browser_wait_seconds()};
const FOLLOWUP_READY = {json.dumps(followup_ready)};
const INITIAL_WORKFLOW_LOCKED = {json.dumps(workflow_locked)};
const INITIAL_STOP_AVAILABLE = {json.dumps(chain_stoppable)};
const INITIAL_CHAIN_ID = {chain_running_id if chain_running_id is not None else "null"};
const CHAIN_STOP_TERMINAL = {json.dumps(STOP_TERMINAL)};
const CHAIN_DATABASE_UNAVAILABLE = {json.dumps(DATABASE_UNAVAILABLE)};
const CAMPAIGN_COMPANY_ID = {production_runner.KARLSRUHE_COMPANY_ID};
let OFFER = null;
let COMPOSITION = null;
let RECIPIENTS = {{}};
let TRACKED_OPERATION = null;

{_PAGE_SCRIPT}

{_UNIFIED_SCRIPT}

startUnifiedPage();
</script>
"""
    return _page("Ваучерная рассылка", body)


@router.get("/{batch_id}", response_class=HTMLResponse)
async def page_mailing(request: Request, batch_id: int) -> str:
    """One mailing: stages, progress, per-recipient results, recovery."""
    csrf = _csrf_for(request)
    try:
        report = await production_runner.run_status(SessionLocal, batch_id=batch_id)
        state = report.as_safe_dict()
    except SQLAlchemyError:
        state = {"batch": {}}
    batch = state.get("batch") or {}
    if not batch.get("exists"):
        return _page(
            "Рассылка не найдена",
            f"<div class='alert alert-danger'>Рассылка #{_esc(str(batch_id))} не найдена.</div>"
            "<a href='/ops/voucher-mailings'>К списку рассылок</a>",
        )

    preview_run_id = int(batch.get("campaign_run_id") or 0)
    # §48.2. A batch a chain is driving keeps this page for reading, reconciling
    # and stopping, but its per-stage offers are refused: two authorities never
    # act on one mailing. Said here rather than left to a refusal an operator
    # would meet only after pressing a button.
    # Scoped by the PREVIEW rather than by the batch id: a chain binds the batch
    # only on the pass after its FREEZE finished, and this page has to be right
    # in between — which is exactly when an operator is most likely to open it.
    # One batch per preview makes the two the same mailing.
    try:
        chain = await workflow_module.live_for_preview(SessionLocal, preview_run_id=preview_run_id)
    except SQLAlchemyError:
        chain = None
    chain_note = (
        ""
        if chain is None or not chain.running
        else (
            "<div class='alert alert-info py-2' id='chain-owns-batch'>"
            "Эта рассылка выполняется по единому подтверждению на "
            f"<a href='/ops/voucher-mailings/unified?preview_run_id={preview_run_id}'>одной странице</a>. "
            "Отдельные шаги здесь сервер отклонит; чтение, сверка и остановка доступны."
            "</div>"
        )
    )
    schema_version = str(batch.get("schema_version") or "1")
    # §45.4 applies to the fixed €10 contract alone; a historical €15 mailing keeps
    # the §43.6 pause, and this page keeps saying so.
    stop_is_terminal = is_current_fixed_contract(schema_version)
    contract = production_contract(schema_version)
    message = _message_preview(schema_version)
    header_rows = [
        ("Период кампании", batch.get("campaign_period") or "—"),
        ("Получателей (зафиксировано)", str(batch.get("recipient_count") or 0)),
        ("Общая стоимость рассылки", _money(batch.get("total_exposure_minor"))),
        (
            "Подтверждено оператором",
            f"{batch.get('approved_recipient_count') or '—'} / {_money(batch.get('approved_exposure_minor'))}",
        ),
        ("Состояние", batch.get("status") or "—"),
        ("Нужна сверка", "да" if batch.get("reconciliation_required") else "нет"),
        ("Нужно закрыть draft в EasyWeek", "да" if state.get("manual_cleanup_required") else "нет"),
    ]
    header_table = "".join(
        f"<tr><th class='text-nowrap'>{_esc(name)}</th><td>{_esc(str(value))}</td></tr>" for name, value in header_rows
    )

    body = f"""
<h1 class="h4 mb-1">Рассылка #{batch_id}</h1>
<p class="text-muted small mb-3">
  Preview <a href="/ops/campaigns/{preview_run_id}">#{preview_run_id}</a>.
  Период кампании — это волна, за которую положен ваучер, а не месяц отправки.
  <a href="/ops/voucher-mailings/report?batch_id={batch_id}">Компактный отчёт и записи после отправки</a>.
  <a href="/ops/voucher-mailings/{batch_id}/followup">Повторное сообщение: предпросмотр и расписания</a>.
</p>
{_issuer_banner()}
{chain_note}
{_readiness_block(await _readiness(schema_version))}
<table class="table table-sm w-auto">{header_table}</table>

<div id="stop-banner"></div>
<!-- Whether what is shown below is CURRENT. Its own element, so an unreadable
     status can say so without replacing the stop banner or the progress. -->
<div id="status-health"></div>

<h2 class="h5 mt-4">Шаги</h2>
<p class="text-muted small">
  Каждый шаг подтверждается отдельно. Завершение одного шага не разрешает следующий,
  и кнопки, которая прошла бы их подряд, здесь нет.
</p>
{_scheduled_followup_inputs() if stop_is_terminal and scheduling.enabled() else ""}
<div class="d-flex gap-2 flex-wrap mb-3">
  <button id="btn-stage-create" class="btn btn-outline-primary btn-sm" onclick="planStage('create', {{}})">
    Создать ваучеры…
  </button>
  <button id="btn-stage-pay" class="btn btn-outline-danger btn-sm" onclick="planStage('pay', {{}})">
    Оплатить ваучеры…
  </button>
  <button id="btn-stage-deliver" class="btn btn-outline-success btn-sm" onclick="planStage('deliver', {{}})">
    Отправить сообщения…
  </button>
  <button id="btn-stop" class="btn btn-warning btn-sm" onclick="stopBatch()">
    {"Остановить рассылку окончательно…" if stop_is_terminal else "Остановить после текущего запроса"}
  </button>
  <button id="btn-reconcile" class="btn btn-outline-secondary btn-sm" onclick="reconcile()">
    Сверить с EasyWeek
  </button>
</div>

<div id="confirm-panel" class="card mb-3 d-none border-warning">
  <div class="card-header bg-warning-subtle">Подтвердите действие</div>
  <div class="card-body">
    <div id="confirm-summary"></div>
    <button id="btn-confirm" class="btn btn-danger btn-sm mt-2" onclick="confirmStage()">Подтвердить</button>
    <button class="btn btn-outline-secondary btn-sm mt-2" onclick="cancelConfirm()">Отмена</button>
  </div>
</div>

<h2 class="h5 mt-4">Прогресс</h2>
<div id="operation-panel"></div>
<div id="delivery-panel"></div>
<h2 class="h5 mt-4">Получатели</h2>
<div id="slots-panel"></div>

<div class="card mt-4">
  <div class="card-header">Сообщение и условия ваучера</div>
  <div class="card-body">
    <p class="small text-muted mb-1">
      Шаблон <code>{_esc(message["meta_template_name"])}</code>, язык
      <code>{_esc(message["language"])}</code>. Вместо кода — placeholder
      <code>{_esc(message["voucher_code_placeholder"])}</code>.
    </p>
    <p class="voucher-terms">{_esc(message["terms"])}</p>
    <pre class="border rounded p-2 bg-white">{_esc(message["body"])}</pre>
  </div>
</div>

<div id="alert-area"></div>
<script>
const CSRF = {json.dumps(csrf)};
const PREVIEW_RUN_ID = {preview_run_id};
const BATCH_ID = {batch_id};
const UNIT_PRICE_MINOR = {contract.face_value_minor};
/* The two sums, kept apart in the page as they are on the server. */
const ISSUE_PRICE_MINOR = {contract.issue_price_minor};
const PAYMENT_ACCOUNT_LABEL = {json.dumps(contract.payment_account_label)};
/* The shared page script defines its composition wait from this. A mailing page has
   no composition panel, so it only ever needs the constant to exist. */
const COMPOSITION_BROWSER_WAIT_SECONDS = {dispatch_module.composition_browser_wait_seconds()};
/* §45.4, from the batch's own durable schema — never from anything the browser
   could send back. It decides only what this page SAYS; the server refuses a
   terminally stopped stage whatever a payload claims. */
const STOP_IS_TERMINAL = {json.dumps(stop_is_terminal)};
let OFFER = null;
let COMPOSITION = null;
let RECIPIENTS = {{}};
let TRACKED_OPERATION = null;

{_PAGE_SCRIPT}

/* Names first, so the very first render of the slots table can already say whose
   money each row is about (review R7). */
loadRecipients().then(refreshStatus);
setInterval(refreshStatus, 5000);
</script>
"""
    return _page(f"Рассылка #{batch_id}", body)


# ---------------------------------------------------------------------------
# The page script
# ---------------------------------------------------------------------------
# Shared verbatim by both acting pages, so the decisions an operator depends on
# exist once. The small pure functions below are what the browser-level tests
# execute directly out of the served page, rather than re-implementing.

# The one sentence that states an absent live check, interpolated from the Python
# constant rather than retyped here: this script is shared by two pages and read
# verbatim by the browser-level tests, and two copies of a sentence drift.
_PAGE_SCRIPT = r"""
function setAlert(kind, text) {
  const area = document.getElementById("alert-area");
  if (!area) return;
  area.innerHTML = '<div class="alert alert-' + kind + ' mt-3">' + escapeHtml(text) + "</div>";
}

function escapeHtml(value) {
  return String(value === null || value === undefined ? "" : value)
    .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

function moneyLabel(minor) {
  const value = Number(minor || 0) / 100;
  return value.toFixed(2) + " €";
}

function euroToMinor(text) {
  const cleaned = String(text === null || text === undefined ? "" : text).trim().replace(",", ".");
  if (!/^\d+(\.\d{1,2})?$/.test(cleaned)) return null;
  return Math.round(parseFloat(cleaned) * 100);
}

function stageLabel(stage) {
  if (stage === "freeze") return "Зафиксировать список";
  if (stage === "create") return "Создать ваучеры";
  if (stage === "pay") return "Оплатить ваучеры";
  if (stage === "deliver") return "Отправить сообщения";
  if (stage === "refund") return "Вернуть оплату";
  return stage;
}

/* What this click will actually do, stage by stage. Never a batch total unless
   the stage IS the whole batch: an operator confirming a payment has to read how
   many vouchers this press pays for and how much it moves, which after a partial
   run is the remainder. */
function confirmSummary(offer) {
  if (!offer || !offer.targets) return "";
  const t = offer.targets;
  const stage = offer.stage;
  /* ``stage_amount_minor`` is the NOMINAL the operator confirms;
     ``stage_issue_price_minor`` is what the step actually charges. For the paid
     contracts the two are the same number and every sentence below reads as it
     always did. For the free gift certificate they differ, and saying only one of
     them would either ask somebody to approve paying 330 EUR for a giveaway or
     claim the giveaway is worth nothing. The zero money NEVER replaces the count:
     a free step still states how many vouchers it is about. */
  const charged = hasNumber(t.stage_issue_price_minor) ? t.stage_issue_price_minor : t.stage_amount_minor;
  const free = hasNumber(t.stage_issue_price_minor) && t.stage_issue_price_minor !== t.stage_amount_minor;
  const lines = [];
  if (stage === "freeze") {
    lines.push("Зафиксировать " + t.stage_target_count +
               " получателей на " + moneyLabel(t.stage_amount_minor) + (free ? " номинала." : "."));
    if (free) lines.push("Цена выпуска: " + moneyLabel(charged) + ".");
    lines.push("Деньги не списываются и сообщения не отправляются.");
  } else if (stage === "create") {
    lines.push("Будет создано ваучеров: " + t.stage_target_count + ".");
    lines.push(free
      ? "Номинал " + moneyLabel(t.stage_amount_minor) + ", цена выпуска " + moneyLabel(charged) +
        " (оплаты на этом шаге нет)."
      : "На сумму " + moneyLabel(t.stage_amount_minor) + " (оплаты на этом шаге нет).");
  } else if (stage === "pay") {
    lines.push("Будет оплачено ваучеров: " + t.stage_target_count + ".");
    lines.push(free
      ? "Списание " + moneyLabel(charged) + " при номинале " + moneyLabel(t.stage_amount_minor) +
        ": бесплатный выпуск, деньги не списываются."
      : "Списание " + moneyLabel(charged) + " — необратимо после отправки.");
  } else if (stage === "deliver") {
    lines.push("Будет отправлено сообщений: " + t.stage_target_count + ".");
    lines.push("Одна попытка на получателя, повторной не будет.");
    const rule = offer.approval && offer.approval.scheduled_followup;
    if (rule) {
      const group = rule.audience_mode === "delivered_unread" ?
        "Доставлено, прочтение не подтверждено" : "Доставлено или прочитано";
      lines.push("Автоматический follow-up. Группа — " + group + ".");
      lines.push("Окно после исходной отправки каждому получателю — от " + rule.start_days +
        " до " + rule.end_days + " суток, конец не включается.");
      lines.push("Одним подтверждением вы разрешаете до " + rule.authorized_count +
        " повторных сообщений. После проверки в срок фактическое число может быть нулевым.");
      lines.push(rule.template_example);
    }

  } else if (stage === "refund") {
    const slot = (t.target_slots && t.target_slots.length === 1) ? t.target_slots[0] : null;
    lines.push("Возврат " + moneyLabel(charged) + " — " +
      (slot === null ? "по одному получателю." : refundSubject(slot) + "."));
    if (free) lines.push("Выпуск стоил " + moneyLabel(charged) + ": номинал не возвращается.");
  }
  if (stage !== "freeze") {
    const batchCharged = hasNumber(t.batch_issue_price_minor) ? t.batch_issue_price_minor : t.batch_exposure_minor;
    /* The second figure is printed only when it is a DIFFERENT number. For a paid
       contract the nominal IS the money, and repeating it would add an amount to a
       confirmation screen for no reason. */
    lines.push(batchCharged === t.batch_exposure_minor
      ? "Вся рассылка: " + t.batch_recipient_count + " получателей, " +
        moneyLabel(t.batch_exposure_minor) + "."
      : "Вся рассылка: " + t.batch_recipient_count + " получателей, номинал " +
        moneyLabel(t.batch_exposure_minor) + ", денежная сумма выпуска " + moneyLabel(batchCharged) + ".");
  }
  return lines.join("\n");
}

/* Which stage an operator may take next, from the durable state alone. Returns
   one stage, or null. Deliberately conservative: anything in flight, any
   outstanding reconciliation and any halt means the answer is not a stage. */
function nextAction(state) {
  if (!state || !state.batch || !state.batch.exists) return null;
  if (state.active_operation) return null;
  if (state.workflow?.status === "running") return null;
  /* §45.4: a terminally stopped mailing has no next stage, so the page offers
     none. Reconciliation and an allowed pre-send refund are deliberately NOT
     routed through here and stay available below. */
  if (state.stop_terminal) return null;
  if (state.batch.reconciliation_required) return null;
  if (state.batch.halted) return null;
  const counts = slotCounts(state);
  if (counts.planned > 0) return "create";
  if (counts.created > 0) return "pay";
  if (counts.paid > 0) return "deliver";
  return null;
}

function slotCounts(state) {
  const items = (state && state.batch && state.batch.items) || [];
  const counts = {planned: 0, created: 0, paid: 0, sent: 0, unresolved: 0};
  for (const item of items) {
    if (item.status === "planned" || item.status === "create_rejected") counts.planned += 1;
    else if (item.status === "created" || item.status === "pay_rejected") counts.created += 1;
    else if (item.status === "paid") counts.paid += 1;
    else if (item.status === "provider_accepted" || item.status === "delivered" || item.status === "read") {
      counts.sent += 1;
    }
    if (item.reconciliation_required) counts.unresolved += 1;
  }
  return counts;
}

/* A stop is not a halt and an unknown is not a stop. The banner has to say which
   one happened, because the next step differs: a schema 1/2 stop resumes with a
   fresh confirmation, a §45.4 terminal stop never resumes, and an unknown needs a
   readback first.

   What the terminal text must NOT imply: that the vouchers already issued were
   annulled, or that money came back. Execution stopped; the artifacts are exactly
   where they were, which is why reconciliation and an allowed refund stay. */
function stateBanner(state) {
  if (!state || !state.batch) return null;
  if (state.stop_active && state.stop_terminal) {
    return {kind: "danger", text: "Исполнение остановлено оператором окончательно."
      + " Выпуск, оплата и отправка этой партии больше не возобновляются — ни новым подтверждением,"
      + " ни ранее поставленной в очередь операцией."
      + " Это не означает, что уже выпущенные ваучеры аннулированы или деньги возвращены:"
      + " сверка и допустимый возврат до отправки остаются доступны."};
  }
  if (state.stop_active) {
    return {kind: "warning", text: "Остановлено оператором."
      + " Новые запросы не выдаются; продолжение — только по новому подтверждению."};
  }
  if (state.batch.reconciliation_required) {
    return {kind: "danger", text: "Есть неподтверждённый исход. Нужна сверка с EasyWeek — повтор запрещён."};
  }
  if (state.batch.halted) {
    return {kind: "danger", text: "Рассылка остановлена после неудачного шага."};
  }
  return null;
}

/* The four delivery facts, never merged. "Meta accepted" is not "delivered",
   and neither of them is "read". */
function deliveryFacts(state) {
  const batch = (state && state.batch) || {};
  const total = Number(batch.recipient_count || 0);
  return [
    ["Исполнение шагов завершено", batch.execution_completed ? "да" : "нет"],
    ["Meta приняла", (batch.provider_accepted_count || 0) + " из " + total],
    ["Подтверждена доставка", (batch.webhook_delivered_count || 0) + " из " + total],
    ["Прочитано", (batch.webhook_read_count || 0) + " из " + total]
  ];
}

/* May a refund be PREPARED for this slot? Read off the server's own list (review
   R6), never re-derived here.

   The old version kept its own status list and it had drifted both ways: it hid
   `pay_unknown` and `refund_rejected`, where a refund is genuinely allowed, and it
   offered `send_rejected`, where a refund is forbidden because the one attempt was
   already spent. A second copy of a rule is how that happens, so there is no longer
   a second copy — `available_actions` comes from `available_item_actions` in the
   runner, which is derived from the same table the claim enforces.

   Still only about OFFERING the step. The plan, the claim and a CHECK constraint
   remain the things that decide. */
function mayRefund(item) {
  if (!item) return false;
  const actions = item.available_actions || [];
  return actions.indexOf("refund") !== -1;
}

/* Every POST this page makes, classified into the only three things an answer can
   be. The distinction is the whole point:

   * the server DECIDED — it carried the request out, or it refused it for a named
     reason. Either way something is known.
   * the result is UNDECIDED — the answer never arrived, or arrived as something that
     carries no decision: a 502 from a proxy, an HTML error page, a body that stops
     half way, anything that is not a JSON object.

   The reviewed version could only express "the fetch threw". Everything else became
   ``data: {}`` with ``transport: false`` — a well-formed, empty, confident answer —
   and the confirmation then told the operator "Отказ: неизвестно" about a stage that
   was at that moment queued in the database. An absent decision is not a refusal,
   and this is where the two stop being confused. */
/* ``options.timeoutMs`` bounds the wait and is passed ONLY by reads. A stage
   mutation never gets one: giving up on its answer would turn "the server may have
   acted" into a screen that looks decided, which is the one thing this phase never
   does. And even for a read, an aborted request is reported as no answer — the
   browser stopping listening is not the server stopping work. */
async function postJson(path, payload, options) {
  const timeoutMs = (options && options.timeoutMs) || 0;
  const controller = timeoutMs > 0 && typeof AbortController === "function" ? new AbortController() : null;
  /* The deadline covers the HEADERS AND THE BODY. Clearing it after the headers
     arrived left a response whose body never finished with no bound at all: the
     spinner stayed, the controls stayed disabled, and the operator had nothing to
     press. ``fetch`` resolves as soon as the status line is in, so the body read is
     where a stalled stream actually shows up — and it is the same abort signal, so
     one timer covers both halves and is cleared once, in the outer `finally`. */
  const timer = controller ? setTimeout(function () { controller.abort(); }, timeoutMs) : null;
  const abortedByUs = function () {
    return controller !== null && controller.signal.aborted;
  };
  try {
    let response = null;
    try {
      response = await fetch(path, {
        method: "POST",
        headers: {"Content-Type": "application/json", "X-Ops-CSRF": CSRF},
        credentials: "same-origin",
        body: JSON.stringify(payload),
        signal: controller ? controller.signal : undefined
      });
    } catch (err) {
      return {status: 0, transport: true, undecided: true, structured: false, timedOut: abortedByUs(), data: {}};
    }
    let data = null;
    let readable = true;
    let bodyTimedOut = false;
    try {
      data = await response.json();
    } catch (err) {
      readable = false;
      /* An abort while the body was still arriving is the deadline, not a malformed
         payload — and specifically not a successful check or an empty audience. It is
         reported as the same undecided timeout the headers case produces, because
         what the server did with the request is in neither of them. */
      bodyTimedOut = abortedByUs();
    }
    if (bodyTimedOut) {
      return {status: 0, transport: true, undecided: true, structured: false, timedOut: true, data: {}};
    }
    const structured = readable && data !== null && typeof data === "object" && !Array.isArray(data);
    /* A 5xx is the server failing, never its decision about this request, so it is
       undecided even when it happens to carry a JSON body. */
    const undecided = !structured || response.status >= 500;
    return {
      status: response.status,
      transport: false,
      undecided: undecided,
      structured: structured,
      timedOut: false,
      data: structured ? data : {}
    };
  } finally {
    if (timer !== null) clearTimeout(timer);
  }
}

/* WHY the result is undecided, in the operator's words. Two different situations,
   and an operator acts on them differently: nothing came back at all, or something
   came back that says nothing — a gateway's error page, a body that stops half way.
   Neither is a decision, and neither is reported as one. */
function undecidedLabel(result) {
  if (result.timedOut) {
    /* Deliberately not "проверка остановлена": this browser stopped waiting, and
       what the server did with the request is not something the abort established. */
    return "Ответ не получен за отведённое время";
  }
  return result.transport ? "Ответ не получен" : "Ответ сервера не распознан";
}

/* Why a DECIDED answer still refuses this operator. Separated from `undecided`,
   because these have an action attached: log in again, wait, or read the reason. */
function refusalLabel(result) {
  if (result.status === 401 || result.status === 403) {
    return "Сессия Ops недействительна или запрос отклонён проверкой origin/CSRF. Войдите заново.";
  }
  if (result.status === 429) return "Слишком много запросов. Подождите и повторите проверку.";
  return null;
}

/* Which of the three a CONFIRMATION answer is. Anything short of a complete,
   well-formed envelope is "unknown" and never "refused": a refusal is a decision the
   server made about this request, while a truncated body, an error page and an
   "accepted" without an operation to point at are all the absence of one. */
function confirmVerdict(result) {
  if (result.undecided) return "unknown";
  const data = result.data || {};
  if (data.accepted === true) {
    const operation = data.operation;
    const complete = operation !== null && typeof operation === "object" && !Array.isArray(operation)
      && Number.isInteger(operation.operation_id) && typeof operation.status === "string";
    return complete ? "accepted" : "unknown";
  }
  if (data.accepted === false && Array.isArray(data.reasons) && data.reasons.length > 0) {
    return "refused";
  }
  return "unknown";
}

/* ===========================================================================
   The composition READ and the stage OFFER are two different payloads
   ===========================================================================

   Review F1. ``/api/composition`` answers with a composition: ``campaign_period``,
   ``recipient_count``, ``total_exposure_minor``, ``composition_digest``,
   ``recipients``. ``/api/plan`` answers with an offer for one stage: ``ready``,
   ``reasons``, ``approval``, ``targets`` and a PII-free ``plan``. The two shapes
   have not one field in common.

   The reviewed page handed the OFFER to the composition renderer. Every lookup
   missed, so pressing "Проверить и зафиксировать" repainted the list the operator
   had just read as 0 recipients, 0,00 € and "Состав пуст" — while the confirmation
   dialog beside it still said two recipients and 30 €. One of the two was false and
   the screen offered no way to tell which, immediately before the irreversible part
   of the workflow.

   So the composition panel is painted from ONE source: the stored composition read.
   ``renderComposition`` takes no argument, which is what makes the defect
   unrepeatable rather than merely fixed — there is no parameter left to pass the
   wrong payload into. A plan answer can still make the shown list STALE, and then
   the panel says exactly that instead of inventing an empty one. */

/* Why there is no table, when there is none: "not checked yet" and "checked, and
   the audience is empty or unusable" are different facts, and a zeroed table cannot
   say which. */
let COMPOSITION_NOTE = null;

/* The shown composition may no longer hold — a plan refused, or its answer never
   arrived. Said on the panel, and the freeze waits for a fresh check. */
let COMPOSITION_STALE = false;

/* Whether the audience on screen is one a freeze may be built on. Separate from
   "is there an audience on screen at all", which is `COMPOSITION`: a refused
   composition is now SHOWN, because the operator has to see which row failed, and
   showing it must never be mistaken for permission to freeze it. */
let COMPOSITION_FREEZABLE = false;

/* Which state the screen is in. Every answer carries the epoch it was asked in,
   and an answer from an older epoch is dropped: a slow check that lands after the
   operator excluded somebody, or after a newer check, must not restore the list it
   was reading — removed row, old numbers, old confirmation and all. */
let COMPOSITION_EPOCH = 0;
let COMPOSITION_BUSY = false;

/* What the armed offer is for, and which state generation it was built in. A FREEZE
   offer only means anything against the audience that was on screen when it was
   prepared; a CREATE/PAY/DELIVER/REFUND offer is about a frozen batch and has no
   composition behind it at all, so the two are not held to the same test. */
let OFFER_STAGE = null;
let OFFER_EPOCH = -1;

/* Drop the armed offer and everything that identified it, in one place, so no exit
   path can leave a stamp behind for a later check to trust. */
function forgetOffer() {
  OFFER = null;
  OFFER_STAGE = null;
  OFFER_EPOCH = -1;
  hideConfirm();
}

/* May this offer still be confirmed? Read immediately before the request, never
   inferred from what the screen looks like.

   Only a FREEZE is tested against the composition, because only a freeze is an
   approval OF a composition. The stages of an existing batch are deliberately
   exempt: their page has no composition panel, and holding them to one would break
   every mailing that already exists. The server re-proves all of them regardless —
   this is the page refusing to even ask. */
function offerStillFresh() {
  if (!OFFER || !OFFER.approval || !OFFER.targets) return false;
  if (OFFER_EPOCH !== COMPOSITION_EPOCH) return false;
  if (OFFER_STAGE === "deliver") return scheduleMatchesOffer(OFFER);
  if (OFFER_STAGE !== "freeze") return true;
  return COMPOSITION !== null && COMPOSITION_FREEZABLE && !COMPOSITION_STALE;
}

/* How long this page waits for the composition read.
 *
 * NOT a constant of its own, and NOT the budget of any particular composition.
 * ``COMPOSITION_BROWSER_WAIT_SECONDS`` is rendered from the server's own
 * ``composition_browser_wait_seconds`` — the policy's ceiling plus its transport
 * margin — so there is one place the numbers live and nothing here to drift.
 *
 * Why the ceiling rather than this preview's own budget. The page used to wait for
 * the budget it had last been told about, and it was only ever told by a final
 * answer. Open the page at sixteen recipients (68 s, so an 83 s wait), let somebody
 * add eighteen more in the preview editor, and the server's bound for the real
 * audience becomes 122 s — but the page still gives up at 83, receives no answer,
 * therefore learns no new budget, and gives up at 83 again on every retry. Pressing
 * the check could not get the operator out of it; only reloading the page could.
 *
 * The ceiling depends on nothing the audience can change, so it cannot go stale.
 * The READ stays bounded by the budget of the composition in front of it, which is
 * what keeps a small preview answering quickly; this only has to outlast whatever
 * that bound can be. */
function compositionReadTimeoutMs() {
  const seconds = Number(COMPOSITION_BROWSER_WAIT_SECONDS);
  return (Number.isFinite(seconds) && seconds > 0 ? seconds : 1) * 1000;
}

function compositionDigest() {
  return (COMPOSITION && COMPOSITION.composition_digest) || null;
}

/* The actions that must not compete with a running check or with each other. The
   server re-checks everything independently; this only stops an operator starting a
   second thing while the first is still deciding what the audience is. */
function setCompositionBusy(busy, label) {
  COMPOSITION_BUSY = busy;
  const panel = document.getElementById("composition-panel");
  if (panel) panel.setAttribute("aria-busy", busy ? "true" : "false");
  const area = document.getElementById("composition-status");
  if (area) {
    area.innerHTML = busy
      /* The text is the indicator; the spinner only decorates it. Under reduced
         motion the animation is switched off in CSS and this still reads correctly,
         and a screen reader gets it through role=status on the container. */
      ? '<span class="spinner-border spinner-border-sm me-2" aria-hidden="true"></span>' +
        '<span id="composition-progress">' + escapeHtml(label || "Проверяем состав…") + "</span>"
      : "";
  }
  for (const id of ["btn-load", "btn-plan-freeze", "btn-confirm"]) {
    const button = document.getElementById(id);
    if (button) button.disabled = busy;
  }
  for (const button of document.querySelectorAll("button[data-exclude-recipient]")) {
    button.disabled = busy;
  }
  if (typeof renderChainSummary === "function") renderChainSummary();
}

/* The shown result stops being an authorisation, right now, before any answer is
   waited for. Called when a check starts and when a recipient is excluded: in both
   cases what is on screen describes a composition that no longer exists. */
function invalidateShownComposition() {
  /* The running state belongs to the epoch that started it, and this IS the screen
     moving on — so it ends here. Without this, an answer dropped for being stale
     would leave the panel marked busy and its controls disabled with nothing left
     to clear them: the caller that starts work turns it back on immediately, and a
     caller that only invalidates leaves a usable screen behind. */
  setCompositionBusy(false);
  COMPOSITION_EPOCH += 1;
  COMPOSITION_FREEZABLE = false;
  COMPOSITION_STALE = COMPOSITION !== null;
  forgetOffer();
  const panel = document.getElementById("freeze-panel");
  if (panel) panel.classList.add("d-none");
  const hint = document.getElementById("approval-hint");
  if (hint) hint.textContent = "";
  renderComposition();
  return COMPOSITION_EPOCH;
}

/* Review R3, and now F1: this proves and SHOWS the audience, authorises nothing,
   and is the only thing that may fill the composition panel. */
async function inspectComposition() {
  /* One check at a time. A second press while the first is deciding would race two
     answers onto one screen, and the later one is not reliably the newer one. */
  if (COMPOSITION_BUSY) return;
  /* Before anything is awaited: the old result stops being an authorisation and the
     confirmation dialog goes away. An operator must never be able to confirm against
     a list that is currently being re-read. */
  const epoch = invalidateShownComposition();
  /* The audience is re-proven against EasyWeek one recipient at a time, so on a real
     list this is tens of seconds; saying so is the difference between a working
     check and one an operator gives up on and presses again.
     What is stated is the page's OWN limit — the one number here that is true
     whatever the audience turned out to be. A per-composition estimate would be a
     promise about a list that may already have changed in another tab. */
  const label = "Проверяем состав… проверка идёт на сервере, ожидание не более "
    + Math.ceil(Number(COMPOSITION_BROWSER_WAIT_SECONDS) || 0) + " с";
  setCompositionBusy(true, label);
  setAlert("secondary", label);
  let result = null;
  try {
    result = await postJson("/ops/voucher-mailings/api/composition",
      {preview_run_id: PREVIEW_RUN_ID}, {timeoutMs: compositionReadTimeoutMs()});
  } finally {
    /* Whatever happened — success, refusal, 429, 5xx, unreadable body, lost network,
       timeout — the screen stops saying it is working. Only the check that still owns
       the screen clears it, so a late answer cannot unlock a newer one's controls. */
    if (epoch === COMPOSITION_EPOCH) setCompositionBusy(false);
  }
  /* The screen moved on: a newer check, or an exclusion. This answer describes an
     audience that is no longer the question, so it is dropped entirely. */
  if (epoch !== COMPOSITION_EPOCH) return;

  const panel = document.getElementById("freeze-panel");
  if (result.undecided) {
    /* No answer is not an empty audience — and neither is an error page, a body
       that stops half way, or a wait this browser gave up on. What was read earlier
       stays on screen, marked: overwriting it with zeros would turn a lost
       connection into a mailing that looks like it has nobody in it. */
    if (panel) panel.classList.add("d-none");
    COMPOSITION_STALE = COMPOSITION !== null;
    renderComposition();
    setAlert("danger", undecidedLabel(result) + ": состав не прочитан. Повторите проверку.");
    return;
  }
  const refused = refusalLabel(result);
  if (refused !== null) {
    if (panel) panel.classList.add("d-none");
    COMPOSITION_STALE = COMPOSITION !== null;
    renderComposition();
    setAlert("danger", refused);
    return;
  }
  const data = result.data || {};
  /* ``data.read_budget_seconds`` says which bound the server gave this read. It is
     deliberately not fed back into this page's deadline: a deadline learned from
     answers is exactly what cannot survive the answer going missing. */
  if (data.composition_known === false) {
    /* The fence is shut, or EasyWeek or the database could not be reached. The
       answer contains no audience, so it must not replace the one on screen. */
    if (panel) panel.classList.add("d-none");
    COMPOSITION_STALE = COMPOSITION !== null;
    COMPOSITION_NOTE = COMPOSITION === null
      ? "Актуальный состав неизвестен: " + ((data.blockers || data.reasons || []).map(reasonLabel).join(", ")
        || "проверка не выполнена")
      : null;
    renderComposition();
    setAlert("danger", "Актуальный состав неизвестен. Повторите проверку.");
    return;
  }

  /* A refused composition IS shown from here on. The whole point of this screen is
     that an operator can see WHICH row failed and why — a single global error with
     no list was the defect. What a refusal still does not do is arm the freeze. */
  COMPOSITION = data;
  COMPOSITION_NOTE = null;
  COMPOSITION_STALE = false;
  COMPOSITION_FREEZABLE = data.composition_proven === true;
  renderComposition();
  if (COMPOSITION_FREEZABLE) {
    if (panel) panel.classList.remove("d-none");
    prefillApprovalFields(data);
    setAlert("info", "Состав проверен. Подтвердите количество и сумму.");
    return;
  }
  if (panel) panel.classList.add("d-none");
  const problems = Number(data.refused_count || 0) + Number(data.unchecked_count || 0);
  const summary = problems > 0
    ? "Проверку не прошли получателей: " + problems + ". Причины показаны в таблице."
    : "Состав нельзя зафиксировать: " + ((data.blockers || data.reasons || []).map(reasonLabel).join(", ")
      || "состав пуст");
  setAlert("warning", summary);
}

/* The plan's own view of the audience: PII-free, and authoritative about its SIZE
   and IDENTITY. Used to decide whether the screen is stale — never to paint it,
   precisely because it carries no names. */
function plannedComposition(offer) {
  const plan = (offer && offer.plan) || null;
  const snapshot = (plan && plan.snapshot) || null;
  return (snapshot && snapshot.composition) || null;
}

/* The voucher PRODUCT failed its live check, and nothing else did.
 *
 * Three things have to hold together, and each of them is load-bearing:
 *
 * * the product is the ONLY reason. A mixed refusal keeps the old protection —
 *   one of the other reasons may well be about the audience, and a reason code
 *   cannot say which;
 * * the plan's own composition was PROVEN. The plan re-derives the audience live
 *   while it builds itself, so this is the server's current verdict, not the one
 *   the screen is showing;
 * * its digest is a real one and is the one on screen. One member swapped for
 *   another leaves the count and the money identical, so the digest is what can
 *   say "the same list", and an absent or empty digest says nothing at all.
 *
 * The screen's own state is read too: this may leave a proven list proven, never
 * promote a stale one back to usable. */
function voucherSettingsAreTheOnlyRefusal(offer, codes) {
  if (!Array.isArray(codes) || codes.length !== 1) return false;
  if (codes[0] !== "voucher_production_baseline_drift") return false;
  if (COMPOSITION === null || !COMPOSITION_FREEZABLE || COMPOSITION_STALE) return false;
  const planned = plannedComposition(offer);
  const shown = compositionDigest();
  if (!planned || planned.composition_proven !== true) return false;
  if (typeof planned.frozen_digest !== "string" || !/^[0-9a-f]{64}$/.test(planned.frozen_digest)) return false;
  return typeof shown === "string" && shown === planned.frozen_digest;
}

/* WHICH voucher settings failed, by the server's own field names.
 *
 * Names only — the plan carries no observed values and this page must not invent
 * any: an operator compares the named setting against EasyWeek's own screen.
 *
 * The two cases ask for different next moves, so they do not share a closing
 * sentence. Named settings are something to CORRECT in EasyWeek. A product that
 * could not be read is not a product anybody looked at — naming no setting, the
 * page asks for the step to be prepared again, because the next read may well
 * succeed and there is nothing here for an operator to fix. */
function voucherSettingsRefusalText(offer) {
  const plan = (offer && offer.plan) || null;
  const snapshot = (plan && plan.snapshot) || null;
  const baseline = (snapshot && snapshot.baseline) || null;
  const fields = (baseline && Array.isArray(baseline.mismatched_fields)) ? baseline.mismatched_fields : [];
  const kept = " Список и сумма остаются проверенными, подтверждение фиксации недоступно.";
  if (fields.length) {
    return "Проверку не прошли настройки ваучера: " + fields.map(voucherFieldLabel).join(", ") + "." + kept
      + " Исправьте настройки ваучера в EasyWeek и нажмите «Проверить и зафиксировать» снова —"
      + " состав перепроверять не нужно.";
  }
  return "Настройки ваучера не удалось проверить." + kept
    + " Повторите подготовку шага — нажмите «Проверить и зафиксировать» снова;"
    + " состав перепроверять не нужно.";
}

/* One safe field name, with a Russian gloss where there is one.
 *
 * The technical name is always kept: it is what goes into a ticket and what an
 * administrator greps for, and a name this page does not recognise is shown as
 * it came rather than dropped.
 *
 * A gloss states the REQUIREMENT, never a reading. The counters' name is the
 * reason why: it covers an absent count, a count that is not a whole number, a
 * count of zero and two counts that disagree, so "they do not match" would be a
 * guess at which of those happened — and the page is not shown the values. */
function voucherFieldLabel(name) {
  const glossary = {
    uuid: "идентификатор продукта",
    is_enabled: "продукт включён",
    is_online: "продажа онлайн",
    is_single_charge: "одноразовое списание",
    cost: "цена выпуска",
    value: "номинал",
    validity: "срок действия",
    forces_activation: "обязательная активация",
    activate_after: "отсрочка активации",
    activate_at: "дата активации",
    is_connected_all_branches: "все филиалы",
    branches_count: "число подключённых филиалов",
    all_branches_count: "общее число филиалов",
    is_connected_all_services: "все услуги",
    services_count: "число подключённых услуг",
    all_services_count: "общее число услуг",
    goods_count: "число товаров",
    services_count_vs_all_services_count: "счётчики услуг: требуются целые значения больше нуля, равные между собой"
  };
  const gloss = glossary[name];
  return gloss ? gloss + " (" + name + ")" : String(name);
}

/* The composition on screen is no longer known to hold. Says so where the numbers
   are, not only in the alert area, because the numbers are what gets believed. */
function markCompositionStale(text) {
  COMPOSITION_STALE = true;
  COMPOSITION_FREEZABLE = false;
  renderComposition();
  const hint = document.getElementById("approval-hint");
  if (hint) hint.textContent = "";
  setAlert("warning", text);
}

/* The numbers are SHOWN, never submitted for the operator: the fields stay empty
   and they type what they read. Auto-filling them would make the confirmation a
   formality instead of a statement. */
function prefillApprovalFields(data) {
  const hint = document.getElementById("approval-hint");
  if (hint) {
    hint.textContent = "Ожидается: "
      + Number(data.recipient_count || 0) + " / " + moneyLabel(data.total_exposure_minor);
  }
}

function scheduleChanged() {
  const enabled = document.getElementById("schedule-enabled").checked;
  const fields = document.getElementById("schedule-fields");
  fields.disabled = !enabled;
  fields.classList.toggle("d-none", !enabled);
  forgetOffer();
}

function scheduleSelection() {
  const optIn = document.getElementById("schedule-enabled");
  if (!optIn || !optIn.checked) return null;
  return {
    audience_mode: document.getElementById("schedule-mode").value,
    start_days: Number(document.getElementById("schedule-start").value),
    end_days: Number(document.getElementById("schedule-end").value)
  };
}

function scheduleMatchesOffer(offer) {
  const selected = scheduleSelection();
  const rule = offer.approval && offer.approval.scheduled_followup;
  if (!selected || !rule) return !selected && !rule;
  return selected.audience_mode === rule.audience_mode && selected.start_days === rule.start_days &&
    selected.end_days === rule.end_days && rule.authorized_count === offer.targets.stage_target_count &&
    /^[0-9a-f]{64}$/.test(rule.confirmation_digest) && typeof rule.template_example === "string" &&
    rule.template_example.length > 0;
}

async function planStage(stage, options) {
  /* Preparing a step is a competing action, so it takes the same lock a check does.
     Without it an operator could re-read the audience while a freeze plan was still
     on the wire, and the two answers would land on one screen in whichever order
     the network chose. */
  if (COMPOSITION_BUSY) return;
  /* WHICH state this preparation belongs to. The answer is only allowed to arm
     anything if that state is still the current one — see `renderOffer`. */
  const epoch = COMPOSITION_EPOCH;
  const payload = {stage: stage, preview_run_id: PREVIEW_RUN_ID};
  if (BATCH_ID !== null) payload.batch_id = BATCH_ID;
  if (stage === "deliver") {
    const selection = scheduleSelection();
    if (selection) {
      if (!selection.audience_mode || !Number.isInteger(selection.start_days) ||
          !Number.isInteger(selection.end_days) || selection.start_days < 1 ||
          selection.end_days <= selection.start_days || selection.end_days > 365) {
        forgetOffer();
        setAlert("warning", "Выберите группу и окно от 1 до 365 суток. Конец должен быть позже начала.");
        return;
      }
      payload.schedule = selection;
    }
  }
  if (options && options.slot !== undefined) payload.slot = options.slot;
  if (options && options.count !== undefined) {
    payload.expected_recipient_count = options.count;
    payload.approved_exposure_minor = options.minor;
  }
  setCompositionBusy(true, "Готовим шаг…");
  let result = null;
  try {
    result = await postJson("/ops/voucher-mailings/api/plan", payload);
  } finally {
    if (epoch === COMPOSITION_EPOCH) setCompositionBusy(false);
  }
  renderOffer(stage, result, options || {}, epoch);
}

function renderOffer(stage, result, options, epoch) {
  /* An answer about a screen that has moved on arms nothing and says nothing.
     The reported sequence: a freeze plan still in flight, the audience re-read, the
     plan comes back ready, and the re-read then fails — which used to leave an
     enabled confirmation button over a composition marked stale and unfreezable.
     The plan's own readiness is not the question; WHICH list it was about is. */
  if (epoch !== undefined && epoch !== COMPOSITION_EPOCH) return;
  const data = result.data || {};
  if (result.undecided) {
    /* The plan answer carries no decision, so nothing is armed — and for a freeze
       the list on screen is no longer known to be current. */
    forgetOffer();
    if (stage === "freeze") {
      markCompositionStale(undecidedLabel(result) + ". Проверьте состав заново.");
    } else {
      setAlert("danger", undecidedLabel(result) + ". Подготовьте шаг заново.");
    }
    return;
  }
  if (!data.ready) {
    forgetOffer();
    const codes = data.reasons || [];
    const reasons = codes.map(reasonLabel).join(", ");
    const text = reasons
      ? "Действие недоступно: " + reasons
      : "Действие недоступно.";
    if (stage === "freeze") {
      /* The one refusal that says nothing about the audience: the voucher PRODUCT
         did not pass its live check. The server re-proved the composition while
         building this very plan and published its digest, so when that digest is
         the one on screen the list stays proven and the operator does not re-read
         thirty-odd people to clear a setting in EasyWeek. Nothing is armed either
         way — a proven list is not an authorisation. */
      if (voucherSettingsAreTheOnlyRefusal(data, codes)) {
        setAlert("warning", voucherSettingsRefusalText(data));
        return;
      }
      /* Every other refused freeze plan says the audience was not re-proved as the
         operator stated it — a miscount, an edited preview, an opt-out or an
         unreachable EasyWeek. Which of those it was cannot be read off a reason
         code, so the shown list stops counting as current and one press re-proves
         it. The reviewed page instead ZEROED the list here, which looked like an
         answer. */
      markCompositionStale(text + " Проверьте состав заново.");
    } else {
      setAlert("warning", text);
    }
    return;
  }
  if (stage === "freeze") {
    /* The plan re-proved the audience while building itself. If what it proved is
       not what this screen is showing, the screen is stale and nothing is armed
       from a list the operator has not seen: one member exchanged for another
       leaves both the count and the money identical, so the digest is what decides
       and the numbers cannot. */
    const planned = plannedComposition(data);
    const shown = compositionDigest();
    if (planned && shown && planned.frozen_digest && planned.frozen_digest !== shown) {
      forgetOffer();
      markCompositionStale("Состав изменился после проверки. Проверьте список заново.");
      return;
    }
  }
  if (stage === "deliver" && (!data.targets || !scheduleMatchesOffer(data))) {
    forgetOffer();
    setAlert("warning", "Условия автоматического follow-up изменились. Подготовьте отправку заново.");
    return;
  }
  OFFER = data;
  /* What this offer is for, and which state it belongs to. Both are read again
     immediately before the confirmation is sent: a disabled button is a
     convenience, and the check that matters is the one next to the request. */
  OFFER_STAGE = stage;
  OFFER_EPOCH = COMPOSITION_EPOCH;
  const summary = document.getElementById("confirm-summary");
  if (summary) {
    summary.innerHTML = "<b>" + escapeHtml(stageLabel(stage)) + "</b><pre class=\"mb-0\">" +
      escapeHtml(confirmSummary(data)) + "</pre>";
  }
  const panel = document.getElementById("confirm-panel");
  if (panel) panel.classList.remove("d-none");
}

/* Takes no argument ON PURPOSE (review F1): the only composition it can show is
   the one that was read, so no caller can hand it a plan answer and silently zero
   the audience. */
function renderComposition() {
  const data = COMPOSITION;
  const summary = document.getElementById("composition-summary");
  const slotsArea = document.getElementById("composition-slots");
  if (!data) {
    /* Nothing proven in this page load. Said in words, because an empty table reads
       as "this mailing has nobody in it", which is a different statement. */
    if (summary) {
      summary.innerHTML = '<p class="text-muted" id="c-unchecked">' +
        escapeHtml(COMPOSITION_NOTE || "Состав ещё не проверен.") + "</p>";
    }
    if (slotsArea) slotsArea.innerHTML = "";
    if (typeof renderChainSummary === "function") renderChainSummary();
    return;
  }
  const stale = COMPOSITION_STALE
    ? '<div class="alert alert-warning py-2" id="composition-stale">' +
      "Эти данные могли измениться после проверки. Нажмите «Проверить состав» заново." +
      "</div>"
    : "";
  const problems = Number(data.refused_count || 0) + Number(data.unchecked_count || 0);
  if (summary) {
    /* The NOMINAL for what is SHOWN, labelled as such. A problematic composition has
       a figure on screen and that figure is not an approved amount: the freeze takes
       the operator's own statement and re-proves the whole audience first. */
    const nominalLabel = problems > 0 ? "Номинальная сумма показанного состава" : "Общая номинальная сумма";
    const moneyRow = "<tr><th>" + nominalLabel + "</th><td id=\"c-total\">" +
      escapeHtml(moneyLabel(data.total_exposure_minor)) + "</td></tr>" +
      (problems > 0
        ? "<tr><th></th><td class=\"small text-muted\" id=\"c-total-note\">" +
          "Это не разрешённая сумма: зафиксировать можно только состав, прошедший проверку полностью." +
          "</td></tr>"
        : "");
    summary.innerHTML = stale +
      "<table class=\"table table-sm w-auto\">" +
      "<tr><th>Период кампании</th><td id=\"c-period\">" +
      escapeHtml(data.campaign_period || "—") + "</td></tr>" +
      /* §47: which moment this answer describes. A composition check is a fresh
         read of the provider, so on an old preview it may legitimately differ
         from the facts the snapshot was published on — and the operator has to
         be able to tell the two apart. */
      "<tr><th>Проверено</th><td id=\"c-checked-at\">" +
      escapeHtml(data.checked_at || "—") + "</td></tr>" +
      "<tr><th>Получателей</th><td id=\"c-count\">" +
      Number(data.recipient_count || 0) + "</td></tr>" +
      "<tr><th>Активных строк preview</th><td id=\"c-observed\">" +
      Number(data.observed_active_count || 0) + "</td></tr>" +
      "<tr><th>Прошли проверку</th><td id=\"c-proven\">" +
      Number(data.proven_count || 0) + "</td></tr>" +
      "<tr><th>Не прошли / не проверены</th><td id=\"c-problems\">" +
      Number(data.refused_count || 0) + " / " + Number(data.unchecked_count || 0) + "</td></tr>" +
      moneyRow +
      /* The two sums, never merged into one "amount". For the gift certificate the
         nominal is what the recipients get and the issue price is what it costs us:
         a single figure here would either read as a bill for the giveaway or as the
         giveaway being worth nothing. */
      "<tr><th>Номинал одного сертификата</th><td id=\"c-face\">" +
      escapeHtml(moneyLabel(hasNumber(data.unit_price_minor) ? data.unit_price_minor : UNIT_PRICE_MINOR)) +
      "</td></tr>" +
      "<tr><th>Цена выпуска одного</th><td id=\"c-issue\">" +
      escapeHtml(moneyLabel(hasNumber(data.issue_price_minor) ? data.issue_price_minor : ISSUE_PRICE_MINOR)) +
      "</td></tr>" +
      "<tr><th>Денежная сумма выпуска</th><td id=\"c-issue-total\">" +
      escapeHtml(moneyLabel(hasNumber(data.total_issue_price_minor) ? data.total_issue_price_minor : 0)) +
      "</td></tr>" +
      "<tr><th>Касса</th><td id=\"c-account\">" +
      escapeHtml(data.payment_account_label || PAYMENT_ACCOUNT_LABEL) + "</td></tr>" +
      "</table>" + compositionBlockers(data);
  }
  if (slotsArea) {
    const people = data.recipients || [];
    let rows = "";
    for (const person of people) {
      /* The ordinal and the preview row are different things and both are shown:
         confusing them would point an action at the wrong person (review R7). */
      rows += "<tr class=\"" + escapeHtml(stateRowClass(person)) + "\">" +
        "<td>" + escapeHtml(person.slot) + "</td><td>" +
        escapeHtml(person.display_name) + nameSourceNote(person) + "</td><td>" +
        "<a href=\"/ops/campaigns/" + encodeURIComponent(person.preview_run_id) +
        "/recipients\" target=\"_blank\">#" + escapeHtml(person.campaign_recipient_id) + "</a></td><td>" +
        escapeHtml(basisLabel(person)) + "</td><td>" + stateCell(person) + "</td><td>" +
        escapeHtml(moneyLabel(hasNumber(data.unit_price_minor) ? data.unit_price_minor : UNIT_PRICE_MINOR)) +
        "</td><td>" +
        excludeCell(person) + "</td></tr>";
    }
    slotsArea.innerHTML = rows
      ? "<table class=\"table table-sm w-auto\" id=\"composition-table\"><thead><tr><th>№</th>" +
        "<th>Клиент</th><th>Строка preview</th><th>Основание / политика</th>" +
        "<th>Состояние</th><th>Номинал</th><th></th></tr></thead><tbody>" + rows + "</tbody></table>"
      : "<p class=\"text-muted\">Состав пуст.</p>";
  }
  if (typeof renderChainSummary === "function") renderChainSummary();
}

/* The blockers that belong to the BATCH, listed where they cannot be mistaken for
   one person's problem. Never attached to a row: attributing a shared refusal to
   whichever client happened to be first is how an operator excludes the wrong one. */
function compositionBlockers(data) {
  const blockers = data.blockers || [];
  if (!blockers.length) return "";
  let items = "";
  for (const code of blockers) {
    items += "<li>" + escapeHtml(compositionReasonLabel(code)) +
      " <code>" + escapeHtml(code) + "</code></li>";
  }
  return '<div class="alert alert-warning py-2" id="composition-blockers">' +
    "<b>Общие причины отказа, не отнесённые к одной строке:</b><ul class=\"mb-0 mt-1\">" +
    items + "</ul></div>";
}

/* Three states, three appearances — and specifically no green for a row nobody
   checked. A table that coloured "unchecked" like "proven" would be telling the
   operator the opposite of what happened. */
function stateRowClass(person) {
  if (person.state === "refused") return "table-danger";
  if (person.state === "unchecked") return "table-warning";
  return "";
}

/* A number the read actually established, or the word for "we do not know".
   Never a zero standing in for an unread history: that substitution is the whole
   class of defect §47 exists to remove. */
function historyCount(value) {
  return (value === null || value === undefined) ? "неизвестно" : String(Number(value));
}

/* The counters behind the sentence, in the order an operator asks for them. */
function historyCounters(facts) {
  return "Визитов в периоде: " + escapeHtml(historyCount(facts.completed_visits_in_period)) +
    " · После периода: " + escapeHtml(historyCount(facts.completed_visits_after_period)) +
    " · До периода: " + escapeHtml(historyCount(facts.completed_visits_before_period)) +
    " · Будущая запись: " + escapeHtml(String(facts.future_booking_text || "не проверено"));
}

/* One labelled block. The heading is the point of this whole arrangement: three
   different kinds of statement used to be printed as one list, and "our own
   records show a booking ahead" then looked exactly like "EasyWeek says there is
   a booking ahead" — two findings an operator acts on completely differently. */
function detailBlock(title, body) {
  if (!body) return "";
  return "<div class=\"small\"><span class=\"text-muted\">" + escapeHtml(title) + ":</span> " + body + "</div>";
}

/* What the LOCAL chain knows about this row: the durable proof, the stored
   evidence, the composition's own refusals. Never the live read's verdict —
   that one has its own block and its own heading. */
function localEvidenceBlock(person) {
  const codes = person.local_reasons || [];
  if (!codes.length) return "";
  let body = "";
  for (const code of codes) {
    /* The readable explanation first, the technical code after it: the operator acts
       on the sentence, and the code is what goes into a ticket. */
    body += "<div>" + escapeHtml(compositionReasonLabel(code)) +
      " <code>" + escapeHtml(code) + "</code></div>";
  }
  return detailBlock("Известно локально", body);
}

/* WHY this row says what it says, from the live read of this person's own
   history. The sentence is built on the server, once, and shown verbatim here:
   three screens deriving it separately is three chances for one of them to
   print "0 visits" about a history nobody managed to read. */
function easyweekBlock(person) {
  const facts = person.history_check;
  if (!facts) {
    /* A row no live read covered: an old snapshot published before the check
       existed, a manual row, the zero-counter diagnostic. Said out loud. Drawn as
       nothing at all, silence reads as "fine", which is the substitution §47 is
       about. */
    return detailBlock("Проверка истории", escapeHtml(__HISTORY_CHECK_ABSENT_TEXT__));
  }
  if (facts.attempted == null) {
    return detailBlock("Проверка истории", escapeHtml(String(facts.summary || "")));
  }
  if (!facts.attempted) {
    /* No request ever left this process for this row, so there is nothing
       EasyWeek confirmed and nothing it denied. */
    return detailBlock("Не проверялось", escapeHtml(String(facts.summary || "")));
  }
  let body = "<div>" + escapeHtml(String(facts.summary || "")) + "</div>";
  body += "<div class=\"text-muted\">" + historyCounters(facts) + "</div>";
  if (facts.checked_at) {
    /* This read's own moment. On an old preview the live answer may legitimately
       differ from the facts the snapshot was published on, so the screen has to
       say which moment it is showing. */
    body += "<div class=\"text-muted\">Время проверки: " + escapeHtml(String(facts.checked_at)) + "</div>";
  }
  const title = facts.history_complete ? "Подтверждено EasyWeek"
    : (facts.response_received === true ? "EasyWeek ответил не полностью" : "Попытка чтения EasyWeek");
  return detailBlock(title, body);
}

/* What is NOT known, when the live read did start and did not settle everything.
   Separate from the block above so an incomplete answer is never read as a
   negative finding. */
function unknownBlock(person) {
  const facts = person.history_check;
  if (!facts || !facts.attempted || facts.history_complete) return "";
  let body = "Число завершённых визитов не установлено";
  if (facts.stage === "timed_out") {
    body += "; чтение прервано по времени, выполнено запросов: " + escapeHtml(String(facts.requests_started));
  }
  return detailBlock("Не проверено", escapeHtml(body));
}

/* The reason as it was DECIDED, and what decided it. The blocks below translate
   a row into this phase's own vocabulary; this one does not, because the code an
   operator puts in a ticket and the code the runbook explains are the original
   one. Shown first, since it is the answer to "why is this row refused". */
function originBlock(person) {
  const code = person.origin_reason;
  if (!code) return "";
  const where = person.origin_source === "local"
    ? "по локальным данным"
    : (person.origin_source === "easyweek"
        ? "по ответу EasyWeek"
        : (person.origin_source === "unchecked" ? "без ответа EasyWeek на решающем этапе" : ""));
  const facts = person.history_check;
  const label = (facts && facts.reason === code && facts.reason_text) || compositionReasonLabel(code);
  let body = "<div>" + escapeHtml(label) + " <code>" + escapeHtml(code) + "</code></div>";
  if (where) {
    body += "<div class=\"text-muted\">Установлено " + escapeHtml(where) + ".</div>";
  }
  return detailBlock("Причина", body);
}

function historyDetail(person) {
  return originBlock(person) + localEvidenceBlock(person) + easyweekBlock(person) + unknownBlock(person);
}

function stateCell(person) {
  if (person.state === "proven") {
    return '<span class="text-success">Проверен</span>' + historyDetail(person);
  }
  const label = person.state === "unchecked" ? "Не проверен" : "Не прошёл проверку";
  let detail = "";
  if (!(person.reasons || []).length && person.state === "unchecked") {
    detail = "<div class=\"small text-muted\">Проверка остановилась раньше этой строки.</div>";
  }
  return "<b>" + escapeHtml(label) + "</b>" + detail + historyDetail(person);
}

/* Where the name came from, when it did not come from a proof. Shown so nobody
   reads a preview value as evidence that this person was identified. */
function nameSourceNote(person) {
  return person.name_from_preview
    ? ' <span class="small text-muted">(из preview, не из проверки личности)</span>'
    : "";
}

/* The button carries the preview row id and NOTHING else — not the name, not a
   proof, not a "this was checked" flag. The name for the confirmation is looked up
   from the shown composition at press time, so no customer data is ever embedded in
   an HTML attribute or an inline handler. */
function excludeCell(person) {
  if (person.state === "proven") return "";
  const id = Number(person.campaign_recipient_id);
  if (!Number.isInteger(id) || id <= 0) return "";
  return '<button type="button" class="btn btn-outline-danger btn-sm" data-exclude-recipient="' +
    String(id) + '" onclick="excludeRecipient(' + String(id) + ')">Исключить из этого preview</button>';
}

/* The row the shown composition holds for this preview id, or null. */
function shownRecipient(recipientId) {
  const people = (COMPOSITION && COMPOSITION.recipients) || [];
  for (const person of people) {
    if (Number(person.campaign_recipient_id) === Number(recipientId)) return person;
  }
  return null;
}

/* Soft-remove one recipient from THIS preview, from the row the operator is looking
   at. The client card is not deleted and nothing about a voucher is touched — the
   confirmation says so, because "исключить" could otherwise be read as "удалить". */
async function excludeRecipient(recipientId) {
  if (COMPOSITION_BUSY) return;
  const person = shownRecipient(recipientId);
  const who = person ? person.display_name : "строка preview #" + recipientId;
  if (!window.confirm(
      "Исключить получателя из этого preview?\n\n"
      + who + " (строка preview #" + recipientId + ")\n\n"
      + "Карточка клиента не удаляется, записи и ваучеры не затрагиваются —"
      + " меняется только состав этого preview.\n\n"
      + "После исключения нужно будет заново проверить состав: показанный результат"
      + " и подтверждение количества перестанут действовать.")) {
    return;
  }
  /* The shown result stops being an authorisation before the request is even sent,
     so a slow answer cannot leave a confirmable list on screen. */
  const epoch = invalidateShownComposition();
  setCompositionBusy(true, "Исключаем получателя…");
  let result = null;
  try {
    result = await postJson("/ops/voucher-mailings/api/exclude-recipient",
      {preview_run_id: PREVIEW_RUN_ID, campaign_recipient_id: Number(recipientId)});
  } finally {
    if (epoch === COMPOSITION_EPOCH) setCompositionBusy(false);
  }
  if (epoch !== COMPOSITION_EPOCH) return;

  if (result.undecided) {
    /* A mutation whose answer was lost. It may well have been applied, so neither
       outcome is claimed and the operator is sent to re-read the composition. */
    setAlert("warning", undecidedLabel(result) +
      ": неизвестно, применено ли исключение. Проверьте состав заново.");
    return;
  }
  const refused = refusalLabel(result);
  if (refused !== null) {
    setAlert("danger", refused);
    return;
  }
  const data = result.data || {};
  if (data.applied !== true) {
    setAlert("warning", compositionReasonLabel(data.reason || "") ||
      "Исключение не выполнено.");
    return;
  }
  setAlert("info", data.already_excluded
    ? "Получатель уже был исключён. Проверьте состав заново."
    : "Получатель исключён из preview. Проверьте состав заново — количество и сумма изменились.");
}

/* One reason code, in the operator's words. The composition codes an operator can
   actually meet on this screen; anything else falls through to the shared labels and
   then to the raw code, which is still more useful than inventing a sentence. */
function compositionReasonLabel(code) {
  /* The table lives inside the function so the shipped source of this one answer is
     one self-contained unit: the page, and the test that executes it in node, read
     exactly the same bytes. */
  const labels = {
  "manual_recipient_identity_conflict":
    "Локальная карточка клиента не подтверждает филиал или привязку — проверьте карточку Karlsruhe",
  "manual_recipient_local_client_ambiguous":
    "На этот телефон приходится несколько EasyWeek-карточек — неясно, кому отправлять",
  "manual_recipient_opted_out": "Клиент отказался от сообщений WhatsApp",
  "manual_recipient_branch_assignment_required": "Нужно явное назначение филиала Karlsruhe",
  "manual_recipient_history_nonempty": "В EasyWeek есть записи — политика «ноль записей» не выполнена",
  "manual_recipient_history_unproven": "Историю записей EasyWeek не удалось прочитать полностью",
  "voucher_production_recipient_unproven": "Получателя не удалось доказать по текущим данным",
  "voucher_production_recipient_basis_unsupported": "Основание получателя не поддерживается этим контрактом",
  "voucher_production_recipient_not_candidate": "Строка preview больше не активный кандидат",
  "voucher_production_recipient_opted_out": "Клиент отказался от сообщений WhatsApp",
  "voucher_production_customer_uuid_missing": "У получателя нет подтверждённого EasyWeek-клиента",
  "voucher_production_customer_identity_not_current": "EasyWeek-клиент изменился после добавления в preview",
  "voucher_production_customer_phone_not_current": "Телефон в EasyWeek не совпадает с телефоном получателя",
  "voucher_production_customer_name_missing": "В EasyWeek нет пригодного имени для сообщения",
  "voucher_production_customer_ambiguous": "Поиск в EasyWeek вернул несколько клиентов",
  "voucher_production_customer_lookup_undetermined": "Поиск клиента в EasyWeek не дал однозначного ответа",
  "voucher_production_local_client_unproven": "Локальная карточка не совпадает со строкой preview",
  "voucher_production_live_guard_uncertain": "Живая проверка не дала определённого ответа",
  "voucher_production_composition_duplicate_customer":
    "Два получателя указывают на одного человека — оставьте одну строку",
  "voucher_production_composition_mixed_basis": "В составе есть недопустимое основание получателя",
  "voucher_production_composition_empty": "В составе нет активных получателей",
  "voucher_production_run_unproven": "Preview не подходит для этой рассылки",
  "voucher_production_preview_already_consumed": "Этот preview уже использован предыдущей рассылкой",
  "voucher_production_entitlement_already_exists": "Ваучер за этот период уже выдан",
  "voucher_production_preview_already_frozen": "Состав уже зафиксирован — изменить его нельзя",
  "voucher_production_disabled": "Административный доступ к рассылке закрыт",
  "voucher_production_api_unavailable": "EasyWeek недоступен — состав не прочитан",
  "voucher_production_database_unavailable": "База данных недоступна — состав не прочитан",
  "voucher_production_runtime_identity_unusable": "Настройки рассылки на сервере неполны",
  "voucher_production_recipient_not_excludable":
    "Эту строку нельзя исключить: состав уже зафиксирован или preview недоступен для правки",
  /* §47 item 5. Local findings, shown under their own heading: these are OUR
     records, not EasyWeek's answer, and the two used to look alike on screen. */
  "easyweek_campaign_future_booking_known_locally":
    "В локальных записях есть будущая запись этого клиента",
  "easyweek_campaign_durable_source_proof_unproven":
    "Durable-доказательство строки не сходится с текущими локальными данными",
  "easyweek_campaign_event_not_processed": "Исходное событие EasyWeek не обработано",
  "easyweek_campaign_registry_unavailable": "Филиал отсутствует в серверном реестре",
  /* The live vocabulary, so the ORIGINAL reason reads as a sentence too. */
  "easyweek_campaign_completed_visits_not_one": "Завершённых визитов не ровно один",
  "easyweek_campaign_source_visit_outside_period": "Исходный визит не входит в период кампании",
  "easyweek_campaign_active_future_booking": "EasyWeek показывает активную будущую запись",
  "easyweek_campaign_source_booking_state_mismatch":
    "Исходное бронирование и запись в истории расходятся по времени или состоянию",
  "easyweek_campaign_source_booking_owner_changed": "Бронирование принадлежит другому клиенту",
  "easyweek_campaign_booking_uuid_mismatch": "Ответ относится к другому бронированию",
  "customer_phone_unusable": "Номер телефона не подходит для поиска в EasyWeek",
  "easyweek_campaign_source_booking_changed_during_check": "Исходное бронирование изменилось между двумя проверками",
  "easyweek_campaign_candidate_identity_ambiguous": "Идентичность клиента не подтверждена",
  "easyweek_campaign_candidate_identity_listing_incomplete":
    "Поиск клиента в EasyWeek прочитан не полностью — личность не подтверждена",
  "easyweek_campaign_candidate_contact_not_confirmed":
    "Телефон строки не подтверждён карточкой EasyWeek",
  "easyweek_campaign_source_customer_uuid_unproven": "Бронирование не называет клиента",
  "easyweek_campaign_api_quota_exhausted": "Исчерпан лимит запросов к EasyWeek",
  "easyweek_campaign_api_throttled": "EasyWeek просит подождать дольше, чем допускает проверка",
  "easyweek_campaign_api_retryable_uncertainty": "Не удалось завершить чтение EasyWeek",
  "easyweek_campaign_customer_history_unreadable": "Историю клиента не удалось прочитать",
  "easyweek_campaign_history_pagination_incomplete": "История прочитана не полностью",
  "easyweek_campaign_opted_out": "Клиент отказался от сообщений WhatsApp"
};
  return labels[code] || reasonLabel(code);
}

/* A published zero is a number, and ``0 || fallback`` is how a zero price silently
   becomes a paid one. Every money field on this page goes through here. */
function hasNumber(value) {
  return typeof value === "number" && Number.isFinite(value);
}

function basisLabel(person) {
  if (person.recipient_basis === "earned_first_visit") return "Automatic — доказанный первый визит";
  if (person.recipient_basis === "operator_manual_selection") {
    return person.manual_policy === "altegio_visit_zero_easyweek_bookings"
      ? "Manual — заявление о визите Altegio; проверено 0 записей EasyWeek"
      : "Manual — решение оператора; first-visit proof не применяется";
  }
  return person.recipient_basis || "Основание не получено";
}

function hideConfirm() {
  const panel = document.getElementById("confirm-panel");
  if (panel) panel.classList.add("d-none");
}

function cancelConfirm() {
  forgetOffer();
}

async function confirmStage() {
  if (COMPOSITION_BUSY) return;
  if (!offerStillFresh()) {
    /* Checked HERE, next to the request, rather than trusted from the button's
       state: a stale or unproven composition means `/api/confirm` is not sent at
       all. The offer is dropped with it, so there is nothing left to press. */
    forgetOffer();
    setAlert("warning", "Нет актуального плана. Проверьте состав и подготовьте шаг заново.");
    return;
  }
  const button = document.getElementById("btn-confirm");
  if (button) button.disabled = true;
  const result = await postJson("/ops/voucher-mailings/api/confirm", {
    approval_id: OFFER.approval.approval_id,
    confirmed_count: OFFER.targets.stage_target_count,
    confirmed_amount_minor: OFFER.targets.stage_amount_minor,
    ...(OFFER.approval.scheduled_followup ?
      {confirmed_followup_digest: OFFER.approval.scheduled_followup.confirmation_digest} : {})
  });
  /* The approval is spent either way, so the offer is dropped before anything
     else: a second press must not be able to send the same id again. The server
     would answer with the same operation anyway — this just stops asking. */
  forgetOffer();
  if (button) button.disabled = false;
  const verdict = confirmVerdict(result);
  if (verdict === "unknown") {
    /* The request may well have been carried out before the answer went missing or
       arrived unreadable, so the result is not known from here. The one thing that
       must not happen now is a second confirmation: none is sent, no batch is
       invented, and nothing is re-attempted against EasyWeek or Meta. The page asks
       the server what exists instead — and says that it is doing so, rather than
       reporting a refusal nobody issued. */
    setAlert("warning", undecidedLabel(result) + ". Результат не подтверждён —"
      + " повторное подтверждение не отправляется, состояние уточняется на сервере.");
    await resumeFromServer();
    return;
  }
  const data = result.data || {};
  if (verdict === "refused") {
    /* A real decision, with reasons the server named. Shown as the refusal it is. */
    setAlert("warning", "Отказ: " + data.reasons.join(", "));
    await resumeFromServer();
    return;
  }
  /* verdict === "accepted": a complete envelope, naming the operation the server
     created or found. */
  const where = data.operation.batch_id;
  if (where) {
    if (BATCH_ID === null) {
      window.location.href = "/ops/voucher-mailings/" + where;
      return;
    }
    setAlert("info", data.created
      ? "Шаг принят в работу."
      : "Этот шаг уже был принят раньше — повторно ничего не выполняется.");
    refreshStatus();
    return;
  }
  /* A FREEZE is confirmed before its batch exists, so the answer carries no
     batch id (review R5). The page watches the OPERATION until one appears
     instead of giving up — and remembers it, so a refresh resumes watching the
     same operation rather than offering a second freeze. */
  TRACKED_OPERATION = data.operation.operation_id;
  rememberTrackedOperation(TRACKED_OPERATION);
  setAlert("info", data.created
    ? "Шаг принят в работу. Можно закрыть страницу — работа продолжится на сервере."
    : "Этот шаг уже был принят раньше — повторно ничего не выполняется.");
  trackOperation();
  return;
}

function confirmTerminalStop() {
  /* §45.4. On the fixed €10 contract this is not a pause, so the operator is told
     what they are about to make irreversible BEFORE it is written — and told what
     it does not do, so nobody presses it expecting a refund. */
  return !STOP_IS_TERMINAL || window.confirm(
      "Остановить рассылку окончательно?\n\n"
      + "Выпуск, оплата и отправка этой партии больше не возобновятся: ни новым планом,"
      + " ни новым подтверждением, ни ранее поставленной в очередь операцией.\n\n"
      + "Уже выпущенные ваучеры при этом не аннулируются и деньги сами не возвращаются."
      + " Запрос, уже отправленный в EasyWeek или Meta, может завершиться успешно —"
      + " его фактический исход будет показан.\n\n"
      + "Останутся доступны: чтение состояния, webhooks доставки, сверка"
      + " и отдельно подтверждаемый возврат до отправки.");
}

async function stopBatch(onStatus = refreshStatus) {
  if (BATCH_ID === null || !confirmTerminalStop()) return;
  const result = await postJson("/ops/voucher-mailings/api/stop", {batch_id: BATCH_ID});
  if (result.undecided) {
    /* The stop is a durable write, so "no readable answer" must not be reported as
       "not accepted": it may well have been saved. The poll below is what settles it. */
    setAlert("warning", undecidedLabel(result) + ". Результат не подтверждён —"
      + " проверьте состояние ниже.");
    onStatus();
    return;
  }
  const data = result.data || {};
  setAlert(data.stop_active ? "warning" : "secondary",
    data.stop_active
      ? "Запрос на остановку сохранён."
      : "Остановка не принята.");
  onStatus();
}

async function reconcile(onStatus = refreshStatus) {
  if (BATCH_ID === null) return;
  const result = await postJson("/ops/voucher-mailings/api/reconcile",
    {batch_id: BATCH_ID, preview_run_id: PREVIEW_RUN_ID});
  if (result.undecided) {
    /* A readback may have happened. Saying "сверка недоступна" would be a claim about
       the outside world that this answer does not support. */
    setAlert("warning", undecidedLabel(result) + ". Результат сверки не подтверждён.");
    onStatus();
    return;
  }
  const data = result.data || {};
  setAlert(data.accepted ? "info" : "warning", data.accepted
    ? "Сверка выполнена."
    : "Сверка недоступна.");
  onStatus();
}

async function loadRecipients() {
  if (BATCH_ID === null) return;
  let response = null;
  try {
    response = await fetch("/ops/voucher-mailings/api/recipients?batch_id=" +
      encodeURIComponent(BATCH_ID), {credentials: "same-origin"});
  } catch (err) {
    return;
  }
  if (!response.ok) return;
  let data = null;
  try { data = await response.json(); } catch (err) { return; }
  if (!isJsonObject(data) || !Array.isArray(data.recipients)) return;
  /* Replaced only once a complete list has arrived: a failed read must not blank the
     names beside a mailing's slots. */
  const lines = {};
  for (const person of data.recipients) {
    lines[person.slot] = person;
  }
  RECIPIENTS = lines;
}

function reasonLabel(reason) {
  if (reason === "voucher_chain_composition_unproven") return "Состав не подтверждён. Повторите проверку";
  if (reason === "voucher_production_composition_drifted") return "Состав изменился. Повторите проверку";
  if (reason === "voucher_chain_followup_unavailable") return "Выбранный follow-up недоступен";
  if (reason === "voucher_chain_followup_template_unproven") return "Шаблон follow-up не подтверждён";
  if (reason === "voucher_chain_stage_not_proven") return "Успех предыдущего шага не подтверждён";
  if (reason === "voucher_chain_preview_already_frozen") return "Состав уже зафиксирован";
  if (reason === "voucher_chain_confirmation_conflict") {
    return "Сохранённое подтверждение отличается от этого запроса. Проверьте состояние рассылки";
  }
  /* §45.4: the term belongs to EasyWeek, so the only validity answer left is the
     provider having said this voucher is unusable. */
  if (reason === "followup_schedule_disabled") return "Автоматический follow-up отключён";
  if (reason === "followup_schedule_rule_unconfirmed") return "Правило follow-up требует нового подтверждения";
  if (reason === "followup_schedule_source_unproven") return "Исходный состав для расписания не подтверждён";
  if (reason === "followup_schedule_slot_already_authorized") return "Для этих позиций расписание уже подтверждено";
  if (reason === "voucher_production_voucher_expired") {
    return "EasyWeek сообщает, что ваучер недействителен — отправка закрыта";
  }
  if (reason === "voucher_production_stop_terminal") {
    return "Рассылка остановлена окончательно — выпуск, оплата и отправка этой партии не возобновляются";
  }
  return reason;
}

function refundSlot(slot) {
  /* The slot the button carries, and nothing derived from its position in the
     table: re-sorting or re-rendering must not change whose money comes back. */
  planStage("refund", {slot: slot});
}

function refundAction(item) {
  if (!mayRefund(item)) return "";
  if (document.getElementById("chain-controls")) {
    return BATCH_ID === null ? "" : '<a class="btn btn-sm btn-outline-danger" href="/ops/voucher-mailings/' +
      encodeURIComponent(BATCH_ID) + '#slots-panel">Возврат в карточке рассылки</a>';
  }
  return '<button class="btn btn-sm btn-outline-danger" data-slot="' + escapeHtml(item.slot) +
    '" onclick="refundSlot(' + Number(item.slot) + ')">Вернуть оплату</button>';
}

/* Review R7: the individual refund confirmation names the same person. */
function refundSubject(slot) {
  const who = RECIPIENTS[slot] || null;
  if (!who) return "получатель №" + slot;
  return who.display_name + " (№" + slot + ", строка preview #" + who.campaign_recipient_id + ")";
}

/* ===========================================================================
   A CACHE, not the source of truth (review F2)
   ===========================================================================

   The reviewed page resumed only from this store. Everything else therefore looked
   like a mailing nobody had started: a second tab, another browser, a private
   window, a fresh login, a cleared store — and the tab whose confirm response was
   lost on the way back, which had no id to remember in the first place even though
   its operation existed on the server.

   The durable state is in PostgreSQL and the status endpoint is already scoped to
   one preview, so that is what the page asks on load. This store is kept for what
   it is good for: showing something immediately, and having a last known id when
   the server cannot be reached at all. It is never the reason a state is believed.
   Wrapped in try/catch because a private window can throw on access. */
function rememberTrackedOperation(id) {
  try {
    window.sessionStorage.setItem("ew-voucher-op-" + PREVIEW_RUN_ID, String(id));
  } catch (err) { /* storage unavailable: tracking still works for this page load */ }
}

function forgetTrackedOperation() {
  try {
    window.sessionStorage.removeItem("ew-voucher-op-" + PREVIEW_RUN_ID);
  } catch (err) { /* nothing to clean up */ }
}

function recallTrackedOperation() {
  try {
    const raw = window.sessionStorage.getItem("ew-voucher-op-" + PREVIEW_RUN_ID);
    return raw ? parseInt(raw, 10) : null;
  } catch (err) { return null; }
}

function operationLabel(status) {
  if (status === "queued") return "в очереди";
  if (status === "running") return "выполняется";
  if (status === "completed") return "исполнение завершено";
  if (status === "refused") return "отказано";
  if (status === "expired") return "план истёк";
  if (status === "interrupted") return "прервано — нужна сверка";
  return status;
}

/* Does this operation still need watching, or has it settled? */
function operationSettled(operation) {
  if (!operation) return false;
  return ["completed", "refused", "expired", "interrupted"].indexOf(operation.status) !== -1;
}

/* How long between polls, and how many failed reads in a row are tried before the
   page stops and asks for a refresh. Bounded: an unreachable server must not be
   polled forever by a tab somebody left open. */
const TRACK_INTERVAL_MS = 1500;
const TRACK_MAX_FAILURES = 5;
let TRACK_FAILURES = 0;

async function trackOperation() {
  if (TRACKED_OPERATION === null) return;
  let response = null;
  try {
    response = await fetch("/ops/voucher-mailings/api/operation?operation_id=" +
      encodeURIComponent(TRACKED_OPERATION) + "&preview_run_id=" + encodeURIComponent(PREVIEW_RUN_ID),
      {credentials: "same-origin"});
  } catch (err) {
    trackAgainAfterFailure();
    return;
  }
  let body = null;
  try { body = await response.json(); } catch (err) { body = null; }
  if (response.status === 404) {
    /* Authoritative — but only when the application said it, which it marks. This
       endpoint answers 404 for an operation that does not exist or belongs to another
       preview; a database that cannot answer gets a 503, and a proxy's own 404 carries
       no such mark and is treated as a failed read rather than as an answer. */
    if (isJsonObject(body) && body.status_known === true) {
      TRACKED_OPERATION = null;
      forgetTrackedOperation();
      return;
    }
    trackAgainAfterFailure();
    return;
  }
  if (!response.ok) {
    trackAgainAfterFailure();
    return;
  }
  const data = isJsonObject(body) ? body : null;
  const operation = data && data.operation;
  if (!isJsonObject(operation) || !Number.isInteger(operation.operation_id)) {
    trackAgainAfterFailure();
    return;
  }
  /* A read landed, so the connection notice — if there was one — is over. */
  TRACK_FAILURES = 0;
  renderTrackedOperation(operation);
  if (operation.batch_id) {
    /* The freeze produced a batch. Go to it. */
    TRACKED_OPERATION = null;
    forgetTrackedOperation();
    window.location.href = "/ops/voucher-mailings/" + operation.batch_id;
    return;
  }
  if (operationSettled(operation)) {
    TRACKED_OPERATION = null;
    forgetTrackedOperation();
    return;
  }
  setTimeout(trackOperation, TRACK_INTERVAL_MS);
}

/* A read that did not land is a LOST CONNECTION and is never "there is no
   operation" (review F2). The reviewed version returned silently on a network error
   or an unparseable body, which ended the polling for good and left the screen
   looking like a mailing that was never started — while a confirmed stage was in
   fact running on the server.

   So the page says what happened and tries again on a widening delay. The id stays
   in memory and in the cache, so even once the attempts are spent, a reload resumes
   watching the same operation; nothing here re-sends a confirmation or starts
   anything. */
function trackAgainAfterFailure() {
  TRACK_FAILURES += 1;
  if (TRACK_FAILURES >= TRACK_MAX_FAILURES) {
    renderConnectionLost("Связь с сервером потеряна. Шаг продолжает выполняться на сервере"
      + " — обновите страницу, чтобы снова увидеть его состояние.");
    return;
  }
  renderConnectionLost("Связь с сервером потеряна. Повторная попытка…");
  setTimeout(trackOperation, TRACK_INTERVAL_MS * TRACK_FAILURES);
}

/* Not knowing is its own state, and it is not "nothing is happening". */
function renderConnectionLost(text) {
  const area = document.getElementById("operation-panel") || document.getElementById("alert-area");
  if (!area) return;
  area.innerHTML = '<div class="alert alert-warning" id="operation-unreachable">' +
    escapeHtml(text) + "</div>";
}

/* ===========================================================================
   What this page shows comes from the SERVER (review F2)
   ===========================================================================

   Called on load, and after any confirmation whose answer was lost. It reads the
   state of THIS preview from the scoped status endpoint — the one the mailing page
   already polls, rather than a second, narrower cousin that could disagree with it —
   and shows whichever of the three things is true: the mailing already exists, an
   operation is queued or running or has settled, or this preview genuinely has
   nothing. */
async function resumeFromServer() {
  if (BATCH_ID !== null) {
    /* A mailing page already has its scope and its own poll; that IS its resume. */
    await refreshStatus();
    return;
  }
  const read = await readPreviewState();
  if (!read.ok) {
    const cached = recallTrackedOperation();
    if (cached !== null) {
      /* The server is unreachable and this browser has a last known id: watch that,
         while saying plainly that the connection — not the mailing — is the
         problem. */
      TRACKED_OPERATION = cached;
      renderConnectionLost("Связь с сервером потеряна. Повторная попытка…");
      await trackOperation();
      return;
    }
    renderConnectionLost("Состояние на сервере прочитать не удалось."
      + " Это не значит, что шаг не выполняется — обновите страницу.");
    return;
  }
  const state = read.state || {};
  const batch = state.batch || {};
  if (batch.batch_id) {
    /* The freeze finished while nobody was watching, so this is the wrong screen to
       be on: the mailing has its own. */
    forgetTrackedOperation();
    window.location.href = "/ops/voucher-mailings/" + batch.batch_id;
    return;
  }
  const history = state.operations || [];
  const operation = state.active_operation || (history.length ? history[0] : null);
  if (!operation) {
    /* The server says this preview has no operation at all. THAT is when a cached id
       is wrong, and the only time the cache is cleared on a successful read. */
    TRACKED_OPERATION = null;
    forgetTrackedOperation();
    return;
  }
  TRACKED_OPERATION = operation.operation_id;
  rememberTrackedOperation(TRACKED_OPERATION);
  renderTrackedOperation(operation);
  if (!operationSettled(operation)) await trackOperation();
}

/* A JSON object, as opposed to a string, an array, null, or a page of HTML that
   happened to parse. */
function isJsonObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

/* Is this a COMPLETE status answer about the scope that was asked for?

   Everything that concludes "there is nothing here" hangs off this question, so it is
   asked explicitly rather than by reading fields and finding them absent. The server
   states ``status_known`` and the scope it answered about; an error page, a body that
   stops half way, an empty object and a correct answer about a DIFFERENT mailing all
   fail to say either, and none of them is evidence of an empty mailing. */
function answersAbout(state, key, expected) {
  if (!isJsonObject(state)) return false;
  if (state.status_known !== true) return false;
  const scope = state.scope;
  if (!isJsonObject(scope)) return false;
  return Number(scope[key]) === Number(expected);
}

function validPreviewState(state) {
  return answersAbout(state, "preview_run_id", PREVIEW_RUN_ID) && Array.isArray(state.operations);
}

/* This preview's durable state, or an honest failure. Scoped by preview, so one
   preview can never be shown another's work — and never a half-answer passed off as
   one, which is what let a database hiccup erase a queued freeze. */
async function readPreviewState() {
  let response = null;
  try {
    response = await fetch("/ops/voucher-mailings/api/status?preview_run_id=" +
      encodeURIComponent(PREVIEW_RUN_ID), {credentials: "same-origin"});
  } catch (err) {
    return {ok: false};
  }
  if (!response.ok) return {ok: false};
  let state = null;
  try {
    state = await response.json();
  } catch (err) {
    return {ok: false};
  }
  if (!validPreviewState(state)) return {ok: false};
  return {ok: true, state: state};
}

function renderTrackedOperation(operation) {
  const area = document.getElementById("operation-panel") || document.getElementById("alert-area");
  if (!area) return;
  const settled = operationSettled(operation);
  const kind = operation.status === "completed" ? "info"
    : (settled ? "warning" : "primary");
  let text = stageLabel(operation.stage) + ": " + operationLabel(operation.status);
  if (operation.outcome_code) text += " (" + operation.outcome_code + ")";
  if (!settled) text += ". Можно закрыть страницу — работа продолжится на сервере.";
  area.innerHTML = '<div class="alert alert-' + kind + '" id="tracked-operation">' +
    escapeHtml(text) + "</div>";
}

/* The mailing page's poll. An unreadable answer leaves the PROGRESS alone — it is
   the last thing that was actually proven — and says that it may no longer be
   current. Repainting from an unavailable answer would have emptied the slots table
   and zeroed the delivery counters of a mailing that was running. */
async function refreshStatus() {
  if (BATCH_ID === null) return;
  let response = null;
  try {
    response = await fetch("/ops/voucher-mailings/api/status?batch_id=" +
      encodeURIComponent(BATCH_ID), {credentials: "same-origin"});
  } catch (err) {
    renderStatusUnavailable();
    return;
  }
  if (!response.ok) {
    renderStatusUnavailable();
    return;
  }
  let state = null;
  try {
    state = await response.json();
  } catch (err) {
    renderStatusUnavailable();
    return;
  }
  if (!answersAbout(state, "batch_id", BATCH_ID)) {
    renderStatusUnavailable();
    return;
  }
  renderStatus(state);
}

/* Not "nothing is happening" and not "the mailing is empty": the current state is
   unknown, the last known one is still on screen, and the page keeps asking. */
function renderStatusUnavailable() {
  /* The state is unknown, the last known one stays on screen — and anything
     this page already knows it can stop stays stoppable. */
  if (typeof applyStopAvailability === "function") applyStopAvailability(null);
  const area = document.getElementById("status-health");
  if (!area) return;
  area.innerHTML = '<div class="alert alert-warning" id="status-unavailable">' +
    escapeHtml("Состояние сейчас прочитать не удалось. Показано последнее известное —"
      + " страница продолжает опрашивать сервер.") + "</div>";
}

function renderStatus(state) {
  /* Reached only with a complete answer, so the notice — if there was one — is over. */
  const health = document.getElementById("status-health");
  if (health) health.innerHTML = "";
  const banner = stateBanner(state);
  const bannerArea = document.getElementById("stop-banner");
  if (bannerArea) {
    bannerArea.innerHTML = banner
      ? '<div class="alert alert-' + banner.kind + '">' + escapeHtml(banner.text) + "</div>"
      : "";
  }

  const operation = state.active_operation;
  const opArea = document.getElementById("operation-panel");
  if (opArea) {
    if (operation) {
      opArea.innerHTML = '<div class="alert alert-primary">' +
        escapeHtml(stageLabel(operation.stage)) + ": " + escapeHtml(operation.status) +
        ". Можно закрыть страницу — работа продолжится на сервере.</div>";
    } else {
      const history = state.operations || [];
      const last = history.length ? history[0] : null;
      opArea.innerHTML = last
        ? '<p class="small text-muted">Последний шаг: ' +
          escapeHtml(stageLabel(last.stage)) + " — " + escapeHtml(last.status) +
          (last.outcome_code ? " (" + escapeHtml(last.outcome_code) + ")" : "") + "</p>"
        : '<p class="small text-muted">Шагов ещё не было.</p>';
    }
  }

  const deliveryArea = document.getElementById("delivery-panel");
  if (deliveryArea) {
    let rows = "";
    for (const pair of deliveryFacts(state)) {
      rows += "<tr><th class=\"text-nowrap\">" + escapeHtml(pair[0]) + "</th><td>" +
        escapeHtml(pair[1]) + "</td></tr>";
    }
    deliveryArea.innerHTML = "<table class=\"table table-sm w-auto\">" + rows + "</table>";
  }

  const slotsArea = document.getElementById("slots-panel");
  if (slotsArea) {
    const items = (state.batch && state.batch.items) || [];
    let rows = "";
    for (const item of items) {
      /* Review R7: a slot number does not tell an operator whose €15 this is. The
         name comes from the authorised recipients endpoint and is escaped like
         every other value here. */
      const who = RECIPIENTS[item.slot] || null;
      rows += '<tr data-slot="' + escapeHtml(item.slot) + '"><td>' + escapeHtml(item.slot) + "</td><td>" +
        (who ? escapeHtml(who.display_name) : "<span class=\"text-muted\">…</span>") + "</td><td>" +
        (who
          ? '<a href="/ops/campaigns/' + encodeURIComponent(who.preview_run_id) +
            '/recipients" target="_blank">#' + escapeHtml(who.campaign_recipient_id) + "</a>"
          : "—") +
        "</td><td>" + escapeHtml(basisLabel(item)) + "</td><td><code>" + escapeHtml(item.status) +
        "</code></td><td><code>" + escapeHtml(item.reason_code || "—") + "</code></td><td>" +
        escapeHtml(item.send_attempt_count || 0) + "</td><td>" +
        escapeHtml(item.provider_accepted ? "да" : "нет") + "</td><td>" +
        escapeHtml(item.webhook_delivered ? "да" : "нет") + "</td><td>" +
        escapeHtml(item.webhook_read ? "да" : "нет") + "</td><td>" +
        escapeHtml(item.reconciliation_required ? "да" : "нет") + "</td><td>" +
        refundAction(item) + "</td></tr>";
    }
    slotsArea.innerHTML = rows
      ? "<table class=\"table table-sm align-middle\" id=\"slots-table\"><thead><tr><th>№</th>" +
        "<th>Клиент</th><th>Строка preview</th><th>Основание / политика</th><th>Статус</th>" +
        "<th>Причина</th><th>Попыток</th><th>Meta приняла</th>" +
        "<th>Доставлено</th><th>Прочитано</th><th>Сверка</th><th></th>" +
        "</tr></thead><tbody>" + rows + "</tbody></table>"
      : "<p class=\"text-muted\">Получателей нет.</p>";
  }

  applyStageAvailability(state);
}

/* The buttons follow the durable state. This is a convenience, never a control:
   the server re-checks every constraint independently, so an operator who finds
   an enabled button they should not have gets a refusal, not an effect. */
function applyStageAvailability(state) {
  const next = nextAction(state);
  const schedule = document.getElementById("schedule-controls");
  if (schedule) schedule.classList.toggle("d-none", next !== "deliver");
  for (const stage of ["create", "pay", "deliver"]) {
    const button = document.getElementById("btn-stage-" + stage);
    if (button) button.disabled = next !== stage;
  }
  const stop = document.getElementById("btn-stop");
  if (stop) stop.disabled = Boolean(state && state.stop_active);
}
""".replace("__HISTORY_CHECK_ABSENT_TEXT__", json.dumps(HISTORY_CHECK_ABSENT_TEXT))


# ---------------------------------------------------------------------------
# The unified page's own script
# ---------------------------------------------------------------------------
# Only this page loads it, on top of the shared `_PAGE_SCRIPT` used by the
# numeric mailing page and prepare page.
#
# What is here is the chain: the follow-up answer, the launch summary, the one
# confirmation and the progress of a chain the SERVER is running. There is
# deliberately nothing here that confirms a stage, and nothing that walks two
# of them: a single POST writes one authority, and the executor derives each
# stage from it with no browser involved.
_UNIFIED_SCRIPT = r"""
/* Where the page keeps what the operator has typed but not yet confirmed. A
   draft, scoped to this preview, so a refresh or a second tab finds the same
   answer instead of an empty form — and so the follow-up choice is visible
   before the launch summary rather than being asked for at the end. */
function draftKey(name, previewId = PREVIEW_RUN_ID) {
  const scope = previewId === null ? "new" : String(previewId);
  return "voucher-chain:" + scope + ":" + name;
}

function readDraft(name) {
  try {
    return window.localStorage.getItem(draftKey(name));
  } catch (err) {
    return null;
  }
}

function writeDraft(name, value, previewId = PREVIEW_RUN_ID) {
  try {
    if (value === null) window.localStorage.removeItem(draftKey(name, previewId));
    else window.localStorage.setItem(draftKey(name, previewId), value);
  } catch (err) {
    /* A browser with storage switched off still works; it simply forgets the
       draft on reload. Never a reason to block a launch. */
  }
}

/* A lost launch response can be retried from the same tab, even after reload.
   Keep the exact confirmed request apart from editable drafts. */
function pendingLaunchFromStorage() {
  try {
    const raw = window.sessionStorage.getItem(draftKey("pending-launch"));
    const request = JSON.parse(raw);
    return request?.preview_run_id === PREVIEW_RUN_ID && typeof request.confirmation_id === "string"
      ? request : null;
  } catch (err) {
    return null;
  }
}

function rememberPendingLaunch(request) {
  PENDING_LAUNCH = request;
  try {
    const key = draftKey("pending-launch");
    if (request === null) window.sessionStorage.removeItem(key);
    else window.sessionStorage.setItem(key, JSON.stringify(request));
  } catch (err) {
    /* The current tab still holds the exact request until it is closed. */
  }
}

/* The follow-up answer's own draft keys. Named once: the capture, the
   carry-over and the clearing in ``createPreview`` all have to agree about
   what exactly is migrated. */
const FOLLOWUP_DRAFT_KEYS = ["followup-mode", "followup-start", "followup-end"];

/* The operator's follow-up answer, or null when they have not given one.

   Three states and not two: null is "not answered yet", {mode: "off"} is
   "answered, no follow-up". §48.3 forbids treating the first as the second,
   because that would let the page launch a mailing with a choice nobody made. */
function followupSelection() {
  const picked = document.querySelector('input[name="followup-mode"]:checked');
  if (!picked) return null;
  if (picked.value === "off") return {mode: "off", start_days: null, end_days: null};
  const start = document.getElementById("followup-start").valueAsNumber;
  const end = document.getElementById("followup-end").valueAsNumber;
  if (!Number.isInteger(start) || !Number.isInteger(end)) return null;
  if (start < 1 || end > 365 || start >= end) return null;
  return {mode: picked.value, start_days: start, end_days: end};
}

function followupLabel(selection) {
  if (selection === null) return "не выбран";
  if (selection.mode === "off") return "Без follow-up";
  const group = selection.mode === "delivered_unread"
    ? "Доставлено, прочтение не подтверждено"
    : "Доставлено или прочитано";
  return group + ", от " + selection.start_days + " до " + selection.end_days + " дней";
}

function followupChanged() {
  const picked = document.querySelector('input[name="followup-mode"]:checked');
  const window_ = document.getElementById("followup-window");
  const chosen = Boolean(picked) && picked.value !== "off";
  if (window_) window_.classList.toggle("d-none", !chosen);
  writeDraft("followup-mode", picked ? picked.value : null);
  const start = document.getElementById("followup-start");
  const end = document.getElementById("followup-end");
  writeDraft("followup-start", start && start.value ? start.value : null);
  writeDraft("followup-end", end && end.value ? end.value : null);
  const note = document.getElementById("followup-note");
  if (note) {
    const selection = followupSelection();
    /* A chosen-but-unavailable follow-up is NOT quietly turned off: the note
       says the launch will refuse, and the operator either clears the choice
       themselves or fixes the configuration (§48.3). */
    if (selection !== null && selection.mode !== "off" && !FOLLOWUP_READY) {
      note.innerHTML = '<span class="text-danger">' +
        escapeHtml("Эта группа выбрана, но follow-up не настроен — запуск будет отклонён.") + "</span>";
    } else {
      note.innerHTML = '<span class="text-muted">' + escapeHtml("Выбрано: " + followupLabel(selection)) +
        "</span>";
    }
  }
  renderChainSummary();
}

function restoreDrafts() {
  const mode = readDraft("followup-mode");
  if (mode) {
    const input = Array.from(document.querySelectorAll('input[name="followup-mode"]'))
      .find((choice) => choice.value === mode);
    if (input) input.checked = true;
  }
  const start = document.getElementById("followup-start");
  const end = document.getElementById("followup-end");
  if (start && readDraft("followup-start")) start.value = readDraft("followup-start");
  if (end && readDraft("followup-end")) end.value = readDraft("followup-end");
  const first = document.getElementById("period-first");
  const last = document.getElementById("period-last");
  if (first && readDraft("period-first")) first.value = readDraft("period-first");
  if (last && readDraft("period-last")) last.value = readDraft("period-last");
}

function saveDraftDates() {
  for (const id of ["period-first", "period-last"]) {
    const field = document.getElementById(id);
    if (field) writeDraft(id, field.value || null);
  }
}

/* Why this launch cannot happen yet, in the operator's words. Empty means the
   button may be pressed. Pure, so the browser-level harness runs the shipped
   decision rather than a copy of it. */
function chainBlockers(composition, selection) {
  const reasons = [];
  if (chainLocked()) return ["Рассылка уже запущена."];
  if (PENDING_LAUNCH) return [];
  if (composition === null) reasons.push("Состав ещё не проверен.");
  else if (!composition.composition_known) reasons.push("Состав сейчас неизвестен — повторите проверку.");
  else if (!composition.composition_proven)
    reasons.push("Состав не подтверждён: ниже показана причина по каждой строке.");
  else if (COMPOSITION_STALE) reasons.push("Состав изменился после проверки — перепроверьте его.");
  else if (!composition.recipient_count) reasons.push("В составе нет получателей.");
  if (selection === null) {
    const picked = document.querySelector('input[name="followup-mode"]:checked');
    reasons.push(picked
      ? "Укажите границы окна целыми числами от 1 до 365 дней. Конец должен быть позже начала."
      : "Выберите follow-up или «Без follow-up».");
  }
  else if (selection.mode !== "off" && !FOLLOWUP_READY) reasons.push("Выбранный follow-up недоступен.");
  return reasons;
}

/* What the operator reads immediately above the one button (§48.2): the checked
   list, the branch and period, N, the nominal sum, the issue price SEPARATELY,
   the message and the chosen follow-up. */
function chainSummaryRows(composition, selection) {
  if (PENDING_LAUNCH) return [
    ["Получателей в подтверждении", String(PENDING_LAUNCH.confirmed_count)],
    ["Номинальная сумма", moneyLabel(PENDING_LAUNCH.confirmed_nominal_minor)],
    ["Follow-up", followupLabel(selection)]
  ];
  if (composition === null) return [];
  return [
    ["Филиал", "Karlsruhe " + CAMPAIGN_COMPANY_ID],
    ["Период кампании", composition.campaign_period || "—"],
    ["Получателей (проверено)", String(composition.proven_count) + " из " + String(composition.observed_active_count)],
    ["Номинальная сумма", moneyLabel(composition.total_exposure_minor)],
    ["Цена выпуска", moneyLabel(composition.total_issue_price_minor) + " (касса " + PAYMENT_ACCOUNT_LABEL + ")"],
    ["Follow-up", followupLabel(selection)]
  ];
}

function renderChainSummary() {
  const area = document.getElementById("chain-summary");
  const button = document.getElementById("btn-chain-launch");
  const blockerArea = document.getElementById("chain-blockers");
  if (!area || !button) return;
  const selection = PENDING_LAUNCH?.followup || followupSelection();
  for (const field of document.querySelectorAll('input[name="followup-mode"], #followup-window input')) {
    field.disabled = PENDING_LAUNCH !== null;
  }
  let rows = "";
  for (const pair of chainSummaryRows(COMPOSITION, selection)) {
    rows += "<tr><th class=\"text-nowrap\">" + escapeHtml(pair[0]) + "</th><td>" + escapeHtml(pair[1]) +
      "</td></tr>";
  }
  area.innerHTML = rows
    ? "<table class=\"table table-sm w-auto mb-2\" id=\"chain-summary-table\">" + rows + "</table>"
    : "<p class=\"text-muted small\">Проверьте состав, чтобы увидеть сводку.</p>";
  const blockers = chainBlockers(COMPOSITION, selection);
  if (blockerArea) {
    blockerArea.innerHTML = blockers.length
      ? '<ul class="mb-0 text-danger" id="chain-blocker-list"><li>' +
        blockers.map(escapeHtml).join("</li><li>") + "</li></ul>"
      : (PENDING_LAUNCH ? "Можно повторить сохранённое подтверждение той же рассылки." : "");
  }
  const ready = blockers.length === 0 && !COMPOSITION_BUSY && !LAUNCH_IN_FLIGHT;
  button.disabled = !ready;
  if (PENDING_LAUNCH) button.textContent = "Повторить то же подтверждение";
  else button.textContent = COMPOSITION && COMPOSITION.proven_count
    ? "Отправить " + COMPOSITION.proven_count + " получателям" : "Отправить";
}

let LAUNCH_IN_FLIGHT = false;
let CHAIN_STATE = null;
let AWAITING_WORKFLOW_STATE = INITIAL_WORKFLOW_LOCKED;
let PENDING_LAUNCH = PREVIEW_RUN_ID === null ? null : pendingLaunchFromStorage();
let STOP_IN_FLIGHT = false;
/* Whether this page knows an id it could stop. STICKY on purpose: once a
   running chain or a batch has been seen, an unreadable status read must not
   take the control away — a 503 from the status endpoint is exactly when an
   operator reaches for STOP, and the stop endpoint is a different write that
   does not depend on it. It is only ever set to true. */
let STOP_AVAILABLE = INITIAL_STOP_AVAILABLE;

/* Which chain this page could stop right now, or null.

   It does NOT wait for a poll. The page is rendered knowing whether a chain is
   running and which one, because offering a control that silently does nothing
   until the first status answer lands is worse than not offering it: the
   operator presses it and no request leaves the browser. Once a status answer
   HAS arrived it is the better authority, including for saying the chain has
   finished. */
function stoppableChainId() {
  if (CHAIN_STATE !== null) {
    return CHAIN_STATE.status === "running" ? CHAIN_STATE.workflow_id : null;
  }
  return INITIAL_CHAIN_ID;
}

/* Show the control while there is something to stop. Called from the status
   success path with ``known``, from the unreadable path without it, and once at
   start-up, so all three agree.

   ``known`` is the whole distinction. A PROVEN finished chain with no batch has
   nothing left to stop, so the control goes away. An unreadable status proves
   nothing of the sort, so it leaves whatever was last shown exactly where it
   was — that read failing is precisely when an operator reaches for STOP. */
function applyStopAvailability(stopActive, known = false) {
  if (stoppableChainId() !== null || BATCH_ID !== null) STOP_AVAILABLE = true;
  else if (known || CHAIN_STATE !== null) STOP_AVAILABLE = false;
  const button = document.getElementById("btn-stop");
  if (!STOP_AVAILABLE) {
    if (button) button.classList.add("d-none");
    return;
  }
  const panel = document.getElementById("progress-panel");
  if (panel) panel.classList.remove("d-none");
  if (!button) return;
  button.classList.remove("d-none");
  /* Disabled only on a KNOWN active stop. An unreadable status says nothing
     about whether one is in force, so it leaves the button pressable — and a
     second request for the same stop is idempotent by design. */
  button.disabled = STOP_IN_FLIGHT || stopActive === true;
}
let STATUS_SEQUENCE = 0;

function chainLocked() {
  return BATCH_ID !== null || AWAITING_WORKFLOW_STATE || CHAIN_STATE?.status === "running" ||
    CHAIN_STATE?.halted_reason === CHAIN_STOP_TERMINAL;
}

/* The composition READ this page runs itself, plus the summary refresh the
   shared script knows nothing about. */
function loadComposition() {
  return inspectComposition();
}

/* The ONE explicit confirmation. It POSTs the values the operator was shown and
   nothing else; the server re-proves the audience and compares them, so a
   screen that went stale refuses here rather than launching. */
async function launchChain() {
  if (LAUNCH_IN_FLIGHT || COMPOSITION_BUSY) return;
  const selection = followupSelection();
  const blockers = chainBlockers(COMPOSITION, selection);
  if (blockers.length) {
    setAlert("warning", blockers[0]);
    return;
  }
  const request = PENDING_LAUNCH || {
    confirmation_id: window.crypto.randomUUID(),
    preview_run_id: PREVIEW_RUN_ID,
    confirmed_count: COMPOSITION.recipient_count,
    confirmed_nominal_minor: COMPOSITION.total_exposure_minor,
    composition_digest: COMPOSITION.composition_digest,
    followup: selection
  };
  rememberPendingLaunch(request);
  LAUNCH_IN_FLIGHT = true;
  renderChainSummary();
  setAlert("secondary", "Подтверждаем запуск…");
  const result = await postJson("/ops/voucher-mailings/api/chain/launch", request);
  LAUNCH_IN_FLIGHT = false;
  const refusal = refusalLabel(result);
  if (refusal !== null) {
    renderChainSummary();
    setAlert("danger", refusal);
    await refreshUnified();
    return;
  }
  const data = result.data || {};
  const accepted = data.accepted === true && isJsonObject(data.workflow) &&
    Number.isSafeInteger(data.workflow.workflow_id) && data.workflow.campaign_run_id === PREVIEW_RUN_ID;
  const refused = data.accepted === false && Array.isArray(data.reasons) && data.reasons.length > 0;
  if (result.undecided || (!accepted && !refused) || (refused && data.reasons.includes(CHAIN_DATABASE_UNAVAILABLE))) {
    /* Never reported as a refusal: the chain may be running. The page re-reads
       the server, which is the only thing that knows (§48.2). */
    renderChainSummary();
    const message = refused ? "База данных недоступна. Исход подтверждения неизвестен." : undecidedLabel(result) + ".";
    setAlert("warning", message + " Читаю состояние с сервера.");
    await refreshUnified();
    return;
  }
  rememberPendingLaunch(null);
  renderChainSummary();
  if (refused) {
    if (data.reasons.includes("voucher_production_composition_drifted")) invalidateShownComposition();
    setAlert("danger", "Запуск отклонён: " + data.reasons.map(reasonLabel).join(" · "));
    await refreshUnified();
    return;
  }
  if (CHAIN_STATE === null || data.workflow.workflow_id >= CHAIN_STATE.workflow_id) CHAIN_STATE = data.workflow;
  renderChainSummary();
  setAlert(
    "success",
    data.created
      ? "Рассылка разрешена. Можно закрыть страницу — цепочка выполняется на сервере."
      : "Это подтверждение уже было принято: цепочка одна и та же."
  );
  await refreshUnified();
  if (!chainLocked() && COMPOSITION === null) loadComposition();
}

async function stopUnified() {
  if (STOP_IN_FLIGHT) return;
  /* The chain this page can stop, from the server's own render when no status
     answer has arrived yet. Reading it off CHAIN_STATE alone meant that a page
     opened while a chain was running — or one whose status read was failing —
     fell through to the batch path, which returns at once because there is no
     batch, and the press sent nothing at all. */
  const workflowId = stoppableChainId();
  if (workflowId === null) return stopBatch(refreshUnified);
  const confirmed = BATCH_ID === null
    ? window.confirm("Остановить рассылку окончательно?\n\n"
      + "Уже начатая стадия может завершиться, и запрос, уже отправленный в EasyWeek или Meta,"
      + " может завершиться успешно — его фактический исход будет показан."
      + " После остановки выпуск, оплата и отправка этой партии не начнутся и не возобновятся.\n\n"
      + "Останутся доступны: чтение состояния, webhooks доставки и сверка.")
    : confirmTerminalStop();
  if (!confirmed) return;
  const button = document.getElementById("btn-stop");
  if (button) button.disabled = true;
  STOP_IN_FLIGHT = true;
  const result = await postJson("/ops/voucher-mailings/api/chain/stop", {workflow_id: workflowId});
  const data = result.data || {};
  if (result.undecided || (data.accepted === true && data.workflow?.workflow_id !== workflowId)) {
    setAlert("warning", undecidedLabel(result) + ". Проверьте состояние ниже.");
  } else if (data.accepted === true) {
    setAlert("warning", "Запрос на остановку сохранён.");
  } else {
    const reasons = (data.reasons || []).map(reasonLabel).join(" · ");
    setAlert("warning", refusalLabel(result) || "Остановка не принята" + (reasons ? ": " + reasons : "."));
  }
  STOP_IN_FLIGHT = false;
  await refreshUnified();
}

/* Create the preview through the existing endpoint, then REOPEN this page with
   its id. A reload then rediscovers the same preview instead of making another. */
async function createPreview() {
  const first = document.getElementById("period-first");
  const last = document.getElementById("period-last");
  const status = document.getElementById("preview-status");
  const button = document.getElementById("btn-create-preview");
  if (!first || !last) return;
  saveDraftDates();
  if (!first.value || !last.value) {
    if (status) status.innerHTML = '<span class="text-danger">' +
      escapeHtml("Укажите первый и последний день периода.") + "</span>";
    return;
  }
  if (first.value > last.value) {
    status.textContent = "Последний день периода должен быть не раньше первого.";
    return;
  }
  if (button) button.disabled = true;
  if (status) status.innerHTML = escapeHtml("Создаю preview — это читает EasyWeek и может занять минуту…");
  /* The follow-up answer as it stands NOW, captured before the request goes
     out. It is what will be carried over to the new preview, and it is what
     this tab is allowed to clear afterwards — see below. */
  const captured = {};
  for (const name of FOLLOWUP_DRAFT_KEYS) captured[name] = readDraft(name);
  let response = null;
  try {
    response = await fetch("/ops/campaigns/new-clients/preview", {
      method: "POST",
      credentials: "same-origin",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({
        provider: "easyweek",
        company_id: CAMPAIGN_COMPANY_ID,
        period_first_day: first.value,
        period_last_day: last.value,
        period_start: first.value + "T00:00:00Z",
        period_end: last.value + "T23:59:59Z"
      })
    });
  } catch (err) {
    if (button) button.disabled = false;
    if (status) status.innerHTML = '<span class="text-danger">' +
      escapeHtml("Сеть не ответила. Preview мог быть создан — откройте список рассылок.") + "</span>";
    return;
  }
  let data = null;
  try {
    data = await response.json();
  } catch (err) {
    data = null;
  }
  if (!response.ok || !data || !data.id) {
    if (button) button.disabled = false;
    if (status) status.innerHTML = '<span class="text-danger">' +
      escapeHtml("Preview не создан. Проверьте период и готовность филиала.") + "</span>";
    return;
  }
  for (const name of FOLLOWUP_DRAFT_KEYS) {
    writeDraft(name, captured[name], data.id);
    /* Clear ONLY the version that was carried over. The pre-preview draft is
       shared by every tab on this page, so a second tab editing the answer
       while this request was in flight has already replaced it — and wiping
       the key wholesale threw that newer edit away. A value that no longer
       matches what was migrated belongs to that other tab and stays. */
    if (readDraft(name) === captured[name]) writeDraft(name, null);
  }
  window.location.href = "/ops/voucher-mailings/unified?preview_run_id=" + encodeURIComponent(data.id);
}

function chainStatusLabel(status) {
  const labels = {
    running: "выполняется",
    completed: "завершена",
    halted: "остановлена",
    expired: "срок разрешения истёк"
  };
  return labels[status] || status;
}

function chainStageLabel(stage) {
  const labels = {
    freeze: "фиксация списка",
    create: "выпуск ваучеров",
    pay: "оплата",
    deliver: "отправка сообщений"
  };
  return labels[stage] || stage;
}

/* Which stages are done, which one is current and which have not started, as
   the SERVER's chain says. Pure, and derived from one answer, so the page can
   never show a stage as finished because a button looked pressed. */
function chainStageStates(chain) {
  const order = ["freeze", "create", "pay", "deliver"];
  if (!chain) return [];
  const current = chain.blocked_stage || chain.current_stage;
  const index = order.indexOf(current);
  return order.map(function (stage, position) {
    if (chain.status === "completed") return {stage: stage, state: "done"};
    if (index < 0) return {stage: stage, state: "pending"};
    if (position < index) return {stage: stage, state: "done"};
    if (position > index) return {stage: stage, state: "pending"};
    if (chain.status === "running") return {stage: stage, state: "running"};
    return {stage: stage, state: "stopped"};
  });
}

function renderChainProgress(chain) {
  const area = document.getElementById("chain-progress");
  if (!area) return;
  if (!chain) {
    area.innerHTML = '<p class="text-muted small">Рассылка ещё не разрешена.</p>';
    return;
  }
  const marks = {done: "✓", running: "…", pending: "·", stopped: "■"};
  let steps = "";
  for (const entry of chainStageStates(chain)) {
    steps += '<li data-stage="' + escapeHtml(entry.stage) + '" data-state="' + escapeHtml(entry.state) + '">' +
      escapeHtml(marks[entry.state] + " " + chainStageLabel(entry.stage)) + "</li>";
  }
  const kind = chain.status === "running" ? "primary" : (chain.status === "completed" ? "success" : "danger");
  const reason = chain.halted_reason
    ? "<div class=\"mt-1\">" + escapeHtml("Причина остановки: " + (
      chain.halted_reason === CHAIN_STOP_TERMINAL && BATCH_ID === null
        ? "Разрешение на запуск отозвано окончательно" : reasonLabel(chain.halted_reason)
    )) + "</div>"
    : "";
  area.innerHTML = '<div class="alert alert-' + kind + '" id="chain-state">' +
    "<b>" + escapeHtml("Цепочка " + chainStatusLabel(chain.status)) + "</b>" +
    '<ul class="mb-1 mt-1" id="chain-steps">' + steps + "</ul>" +
    escapeHtml("Follow-up: " + followupLabel(
      chain.followup && chain.followup.mode
        ? {mode: chain.followup.mode, start_days: chain.followup.start_days, end_days: chain.followup.end_days}
        : null
    )) +
    "<div class=\"small\">" + escapeHtml("Разрешение действует до " + (chain.expires_at || "—")) + "</div>" +
    reason + "</div>";
}

/* The administrator copies, SEPARATELY from delivery (§48.4). "Не подтверждено"
   is its own line on purpose: it means Chatwoot may or may not hold the note and
   nothing will post a second one to find out. */
function copyStateRows(state) {
  if (!state || !state.chatwoot_copy_total) return [];
  return [
    ["Контекст в Chatwoot — создано", String(state.chatwoot_copy_posted || 0)],
    ["Ожидает записи", String(state.chatwoot_copy_pending || 0)],
    ["Не удалось", String(state.chatwoot_copy_failed || 0)],
    ["Не подтверждено", String(state.chatwoot_copy_unknown || 0)]
  ];
}

function renderCopyState(state) {
  const area = document.getElementById("copy-panel");
  if (!area) return;
  const open = area.querySelector("details")?.open;
  const rows = copyStateRows(state);
  if (!rows.length) {
    area.innerHTML = "";
    return;
  }
  let html = "";
  for (const pair of rows) {
    html += "<tr><th class=\"text-nowrap\">" + escapeHtml(pair[0]) + "</th><td>" + escapeHtml(pair[1]) +
      "</td></tr>";
  }
  area.innerHTML = '<table class="table table-sm w-auto" id="copy-table">' + html + "</table>";
  const copies = state.workflow_chatwoot_copies || [];
  if (copies.length) {
    const statuses = {pending: "Ожидает записи", posted: "Записана", failed: "Не удалось", unknown: "Не подтверждена"};
    const rows = copies.map((copy) => {
      const who = RECIPIENTS[copy.source_slot];
      const label = copy.message_kind === "primary" ? "Исходное" : "Follow-up";
      return "<tr><td>" + escapeHtml(who ? who.display_name : "№" + copy.source_slot) +
        "</td><td>" + label + "</td><td>" + escapeHtml(statuses[copy.status] || copy.status) +
        "</td><td>" + escapeHtml(copy.last_reason || "—") + "</td></tr>";
    }).join("");
    area.insertAdjacentHTML("beforeend",
      "<details" + (open ? " open" : "") + "><summary>Заметки Chatwoot по получателям</summary>" +
      '<table class="table table-sm w-auto"><thead><tr><th>Клиент</th><th>Сообщение</th>' +
      "<th>Заметка</th><th>Причина</th></tr></thead><tbody>" + rows + "</tbody></table></details>");
  }
}

function renderFollowupProgress(state) {
  const area = document.getElementById("followup-progress");
  const rule = CHAIN_STATE && CHAIN_STATE.followup;
  if (!rule || rule.mode === "off") {
    area.textContent = "";
    return;
  }
  const schedules = state.workflow_schedules || [];
  if (schedules.length === 0) {
    area.textContent = CHAIN_STATE.status === "running"
      ? "Расписание появится при подготовке отправки."
      : "Расписание не создано.";
    return;
  }
  const states = {
    waiting: "ожидают", checking: "проверяются", excluded: "исключены",
    unknown: "не определены", expired: "окно истекло", stopped: "остановлены"
  };
  const summary = schedules.map((schedule) => {
    const counts = Object.entries(states)
      .filter(([key]) => schedule.counters[key])
      .map(([key, label]) => label + ": " + Number(schedule.counters[key]));
    counts.push("попыток: " + Number(schedule.attempts));
    const paused = schedule.stopped_at ? "остановлено" :
      (state.workflow_scheduling_enabled ? "" : "автоотправка отключена");
    return "Расписание №" + Number(schedule.id) + " — " + (paused ? paused + " · " : "") + counts.join(" · ");
  });
  area.innerHTML = '<a href="/ops/voucher-mailings/' + encodeURIComponent(BATCH_ID) + '/followup">' +
    escapeHtml(summary.join(" | ")) + "</a>";
}

/* Poll by preview so this page can follow FREEZE before the batch exists. */
async function refreshUnified() {
  if (PREVIEW_RUN_ID === null) return;
  const sequence = ++STATUS_SEQUENCE;
  let response = null;
  try {
    response = await fetch("/ops/voucher-mailings/api/status?preview_run_id=" +
      encodeURIComponent(PREVIEW_RUN_ID), {credentials: "same-origin"});
  } catch (err) {
    if (sequence === STATUS_SEQUENCE) renderStatusUnavailable();
    return;
  }
  if (!response.ok) {
    if (sequence === STATUS_SEQUENCE) renderStatusUnavailable();
    return;
  }
  let state = null;
  try {
    state = await response.json();
  } catch (err) {
    if (sequence === STATUS_SEQUENCE) renderStatusUnavailable();
    return;
  }
  if (sequence !== STATUS_SEQUENCE) return;
  if (!answersAbout(state, "preview_run_id", PREVIEW_RUN_ID)) {
    renderStatusUnavailable();
    return;
  }
  const wasLocked = chainLocked();
  AWAITING_WORKFLOW_STATE = false;
  CHAIN_STATE = state.workflow || CHAIN_STATE;
  const resolved = state.scope.batch_id;
  const newBatch = BATCH_ID === null && Number.isSafeInteger(resolved) && resolved > 0;
  if (newBatch) BATCH_ID = resolved;
  const locked = chainLocked();
  document.getElementById("progress-panel").classList.toggle("d-none", CHAIN_STATE === null && BATCH_ID === null);
  document.getElementById("chain-followup").classList.toggle("d-none", locked);
  const composition = document.getElementById("composition-panel");
  if (composition) composition.classList.toggle("d-none", locked);
  renderStatus(state);
  renderChainProgress(CHAIN_STATE);
  renderFollowupProgress(state);
  renderCopyState(state);
  const reconcileButton = document.getElementById("btn-reconcile");
  const scoped = BATCH_ID !== null;
  applyStopAvailability(Boolean(state.stop_active), true);
  if (reconcileButton) reconcileButton.classList.toggle("d-none", !scoped);
  const detail = document.getElementById("batch-detail");
  if (detail) {
    detail.classList.toggle("d-none", !scoped);
    if (scoped) detail.href = "/ops/voucher-mailings/" + encodeURIComponent(BATCH_ID);
  }
  const launch = document.getElementById("launch-panel");
  if (launch) launch.classList.toggle("d-none", locked);
  renderChainSummary();
  if (launch && wasLocked && !locked) loadComposition();
  if (newBatch) {
    await loadRecipients();
    if (sequence === STATUS_SEQUENCE) {
      renderStatus(state);
      renderCopyState(state);
    }
  }
}

function startUnifiedPage() {
  restoreDrafts();
  followupChanged();
  applyStopAvailability(null);
  if (PREVIEW_RUN_ID === null) return;
  const edit = document.getElementById("edit-composition");
  if (edit) edit.href = "/ops/campaigns/new-clients?from_preview=" + encodeURIComponent(PREVIEW_RUN_ID);
  renderComposition();
  /* The composition check starts by itself as soon as the preview exists
     (§48.3). It is a READ: it freezes nothing and reaches no customer. */
  if (chainLocked()) {
    document.getElementById("chain-followup").classList.add("d-none");
    document.getElementById("composition-panel").classList.add("d-none");
  } else if (PENDING_LAUNCH === null) loadComposition();
  loadRecipients().then(refreshUnified, refreshUnified);
  setInterval(refreshUnified, 5000);
}
"""

__all__ = ["CSRF_HEADER", "VOUCHER_CODE_PLACEHOLDER", "router"]
