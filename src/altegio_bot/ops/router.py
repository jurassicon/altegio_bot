"""Ops-cabinet router – read-only HTML dashboard.

All routes on `router` are protected by require_ops_auth.
`login_router` is public (login / logout pages).
"""

from __future__ import annotations

import json
import logging
import re
import secrets
from datetime import datetime, timedelta, timezone
from typing import Any, Final
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError

from altegio_bot.campaigns.easyweek_campaign_period import campaign_period_days
from altegio_bot.campaigns.easyweek_manual_voucher.ledger import preview_is_locked_by_manual_canary
from altegio_bot.campaigns.easyweek_preview_history import (
    CHECK_STAGE_NOT_ATTEMPTED,
    CHECK_STAGE_PROVEN_EXCLUSION,
    CHECK_STAGE_TIMED_OUT,
    CHECK_STAGE_UNVERIFIED,
    CHECK_STAGE_VERIFIED,
    HISTORY_CHECK_ABSENT_TEXT,
    PREVIEW_HISTORY_META_KEY,
    history_check_view,
)
from altegio_bot.campaigns.easyweek_voucher_batch.ledger import preview_is_locked_by_voucher_batch
from altegio_bot.campaigns.easyweek_voucher_production.identity import (
    UNIT_PRICE_MINOR,
)
from altegio_bot.campaigns.easyweek_voucher_production.ledger import (
    preview_is_locked_by_voucher_production,
    production_batch_id_for_preview,
)
from altegio_bot.campaigns.easyweek_zero_visit import ZERO_VISITS_REPORTED, ZERO_VISITS_REPORTED_TEXT
from altegio_bot.campaigns.followup import (
    FollowupFinalEligibilityResult,
    check_followup_final_eligibility,
    classify_followup_candidate,
    followup_run_at,
)
from altegio_bot.campaigns.preview_freeze import preview_is_locked_by_any_canary
from altegio_bot.campaigns.reports import monthly_dashboard, run_report
from altegio_bot.db import SessionLocal
from altegio_bot.easyweek_locations import configured_easyweek_locations
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    RECIPIENT_BASIS_EARNED,
    RECIPIENT_BASIS_MANUAL,
    RECIPIENT_BASIS_TEST,
    CampaignRecipient,
    CampaignRun,
    EasyWeekCampaignVoucherDeliveryLedger,
    EasyWeekManualVoucherDeliveryLedger,
    MessageJob,
    OutboxMessage,
)
from altegio_bot.ops.easyweek_recipient_editor import manual_batch_editor
from altegio_bot.settings import settings
from altegio_bot.utils import utcnow
from altegio_bot.workers.followup_worker import STALE_PROCESSING_MINUTES

from .auth import (
    SESSION_COOKIE,
    SESSION_MAX_AGE,
    check_session_token,
    csrf_token_for,
    make_session_token,
    require_ops_auth,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/ops", dependencies=[Depends(require_ops_auth)])

# Public router – no auth dependency (login / logout)
login_router = APIRouter(prefix="/ops")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

COMPANIES = {758285: "Karlsruhe", 1271200: "Rastatt"}

MARKETING_JOB_TYPES = (
    "review_3d",
    "repeat_10d",
    "comeback_3d",
    "newsletter_new_clients_monthly",
)


def _local_tz() -> ZoneInfo:
    try:
        return ZoneInfo(settings.ops_local_tz)
    except Exception:
        return ZoneInfo("Europe/Berlin")


def _fmt_dt(dt: datetime | None, tz: ZoneInfo | None = None) -> str:
    if dt is None:
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    utc_str = dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    if tz:
        local = dt.astimezone(tz)
        return f"{utc_str} / {local.strftime('%Y-%m-%d %H:%M')} loc"
    return utc_str


def _ago(dt: datetime | None) -> str:
    """Human readable 'X minutes ago'."""
    if dt is None:
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    delta = datetime.now(timezone.utc) - dt
    secs = int(delta.total_seconds())
    if secs < 0:
        return "in the future"
    if secs < 60:
        return f"{secs}s ago"
    if secs < 3600:
        return f"{secs // 60}m ago"
    if secs < 86400:
        return f"{secs // 3600}h ago"
    return f"{secs // 86400}d ago"


def _esc(s: Any) -> str:
    if s is None:
        return ""
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


def _error_cell(error: str | None) -> str:
    text = (error or "")[:80]
    cell = f'<span class="text-danger small">{_esc(text)}</span>'
    if error and error.startswith("suppressed_131026"):
        badge = '<span class="badge bg-info text-dark me-1">suppressed 131026</span>'
        cell = badge + cell
    return cell


def _excluded_reason_cell(reason: str | None) -> str:
    """The reason an operator reads, with the stable code still available.

    Only the zero-counter reason gets a sentence so far, because it is the only
    exclusion whose next step is an operator action rather than a fact: every
    other code says "this person is not in the audience", and this one says
    "somebody has to look at this card".
    """
    if not reason:
        return "&mdash;"
    if reason == ZERO_VISITS_REPORTED:
        return f'<span class="text-warning-emphasis" title="{_esc(reason)}">{_esc(ZERO_VISITS_REPORTED_TEXT)}</span>'
    return _esc(reason)


def _basis_badge(
    recipient: CampaignRecipient,
    *,
    with_audit_column: bool = False,
    easyweek_proof_note: bool = False,
) -> str:
    """`auto`, `manual` or `test` — plus what an override overrode.

    A manual row that was originally excluded automatically shows both: the
    operator's decision, and the reason it was taken against. Hiding the second
    half would make an override indistinguishable from a clean addition.

    ``easyweek_proof_note`` adds, for an `auto` EasyWeek row, whether the
    durable first-visit proof is actually recorded. `earned_first_visit` is the
    DEFAULT basis and is carried by the segmenter's excluded rows too, so the
    badge on its own must not be read as "a first visit was proven".

    The note names the LOCAL evidence and says so. Since §47 that is no longer
    the whole answer: the segmenter's proof is a claim built from a stored
    delivery, and whether the provider's own history agrees is a separate fact
    with its own column. The two wordings are the ones the inline preview uses,
    so one screen cannot say "proven" where the other says "not verified".
    """
    basis = getattr(recipient, "recipient_basis", None) or RECIPIENT_BASIS_EARNED
    label, style = {
        RECIPIENT_BASIS_EARNED: ("auto", "bg-secondary"),
        RECIPIENT_BASIS_MANUAL: ("manual", "bg-primary"),
        RECIPIENT_BASIS_TEST: ("test", "bg-warning text-dark"),
    }.get(basis, (basis, "bg-light text-dark"))
    badge = f'<span class="badge {style}">{_esc(label)}</span>'
    if easyweek_proof_note and basis == RECIPIENT_BASIS_EARNED:
        proven = getattr(recipient, "source_easyweek_event_id", None) is not None
        note = "локальное доказательство сегментатора" if proven else "локальное доказательство отсутствует"
        badge += f' <span class="text-muted small">{_esc(note)}</span>'
    overrode = getattr(recipient, "auto_excluded_reason", None)
    if overrode and not with_audit_column:
        # The inline preview has no separate audit column, so the badge carries
        # the override there. The full recipients page has one, and repeating it
        # would read as two different facts.
        badge += f' <span class="text-muted small">было: {_esc(overrode)}</span>'
    return badge


def _status_badge(status: str | None) -> str:
    if not status:
        return ""
    colors = {
        "queued": "secondary",
        "processing": "primary",
        "running": "primary",
        "done": "success",
        "sent": "success",
        "delivered": "success",
        "read": "info",
        "failed": "danger",
        "canceled": "warning",
        "received": "secondary",
        "ignored": "warning",
        "processed": "success",
    }
    color = colors.get(status, "secondary")
    return f'<span class="badge bg-{color}">{_esc(status)}</span>'


# Follow-up requires proven original delivery: only "delivered" can be eligible.
_FOLLOWUP_ELIGIBLE_STATUSES_HTML = frozenset({"delivered"})

_FOLLOWUP_STATUS_SKIP_REASON: dict[str, str] = {
    "skipped_booked_after": "booked_after",
    "skipped_read": "read",
    "skipped_replied": "replied",
    "skipped_opted_out": "opted_out",
    "skipped_future_record": "future_record",
    "skipped_not_delivered": "not_delivered",
    "suppressed_131026": "suppressed_131026",
    "suppressed_131049": "suppressed_131049",
    "followup_skipped": "skipped",
}

_FUNNEL_TABLE_LIMIT = 200
_EASYWEEK_SNAPSHOT_TABLE_LIMIT = 50


def _fu_reason(r: CampaignRecipient) -> str:
    """Priority: booked_after > replied > read > queued/planned/processing > skipped/failed > eligible."""
    if r.booked_after_at is not None or r.status == "booked_after_campaign":
        return "booked_after"
    if r.replied_at is not None or r.status == "replied":
        return "replied"
    if r.read_at is not None or r.status == "read":
        return "read"
    fs = r.followup_status
    if fs == "followup_queued":
        return "queued"
    if fs == "followup_planned":
        return "planned"
    if fs == "followup_processing":
        return "processing"
    if fs in _FOLLOWUP_STATUS_SKIP_REASON:
        return _FOLLOWUP_STATUS_SKIP_REASON[fs]
    if fs == "followup_failed":
        return "failed"
    if fs is not None:
        return f"followup_status:{fs}"
    if r.excluded_reason is not None:
        return "not eligible"
    # No follow-up status yet: require proven original delivery. queued /
    # provider_accepted / sent → original delivery not proven → not_delivered.
    if r.status not in _FOLLOWUP_ELIGIBLE_STATUSES_HTML:
        return "not_delivered"
    return "eligible"


def _parse_meta_dt(value: Any) -> datetime | None:
    """Parse an ISO timestamp stored in run.meta into an aware datetime."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value))
    except (ValueError, TypeError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


# Follow-up delivery statuses written by the outbox worker once a follow-up is
# actually being sent. These are real delivery states, NOT skips.
_FOLLOWUP_DELIVERY_STATUSES = frozenset({"sent", "provider_accepted", "delivered", "read"})

# Terminal skip / cancel follow-up statuses.
_FOLLOWUP_SKIPPED_STATUSES = frozenset(
    {
        "followup_skipped",
        "skipped_read",
        "skipped_replied",
        "skipped_booked_after",
        "skipped_opted_out",
        "skipped_future_record",
        "skipped_not_delivered",
        "suppressed_131026",
        "suppressed_131049",
        "canceled",
    }
)

# Sentinel followup_status used only for the read-only Ops candidate preview when
# check_followup_final_eligibility() raises. Never persisted to the DB.
_GUARD_PREVIEW_ERROR = "guard_preview_error"

# Bootstrap table row class per candidate priority bucket.
_CANDIDATE_ROW_CLASS = {
    0: "table-success",  # eligible now
    1: "table-primary",  # planned / processing / queued
    2: "table-info",  # follow-up delivery in progress / delivered / read
    3: "table-danger",  # failed
    4: "table-warning",  # skipped / canceled
    5: "table-warning",  # other / unknown / guard_preview_error
}


def _followup_candidate_view(
    r: CampaignRecipient,
    policy: str | None,
    final_preview: dict[int, FollowupFinalEligibilityResult] | None = None,
) -> tuple[int, str]:
    """Return (sort_priority, fu_reason) for a Follow-up candidates row.

    Priority buckets (lower = shown first):
      0 eligible now
      1 follow-up planned / processing / queued
      2 follow-up delivery (sent / provider_accepted / delivered / read)
      3 follow-up failed
      4 skipped / canceled
      5 other / unknown

    "eligible now" uses final-guard semantics when ``final_preview`` provides a
    precomputed check_followup_final_eligibility() result for this recipient;
    otherwise it falls back to the cheap local classifier.
    """
    fs = r.followup_status
    if fs is not None:
        if fs in ("followup_planned", "followup_processing", "followup_queued"):
            return 1, _fu_reason(r)
        if fs in _FOLLOWUP_DELIVERY_STATUSES:
            return 2, f"followup_{fs}"
        if fs == "followup_failed":
            return 3, "failed"
        if fs in _FOLLOWUP_SKIPPED_STATUSES:
            return 4, _fu_reason(r)
        return 5, _fu_reason(r)

    # No followup_status yet — local pre-check + (optional) final-guard preview.
    prev = (final_preview or {}).get(r.id)
    if prev is not None:
        if prev.eligible:
            return 0, "eligible"
        # Final-guard preview could not be computed for this row. Never show it
        # as eligible — surface the error and sort it away from real candidates.
        if prev.followup_status == _GUARD_PREVIEW_ERROR:
            return 5, _GUARD_PREVIEW_ERROR
        reason = _FOLLOWUP_STATUS_SKIP_REASON.get(prev.followup_status or "", prev.followup_status or "skipped")
        return 4, reason
    if policy and classify_followup_candidate(r, policy).eligible:
        return 0, "eligible"
    return 4, _fu_reason(r)


_NAV = """
<nav class="navbar navbar-expand-lg navbar-dark bg-dark mb-4">
  <div class="container-fluid">
    <a class="navbar-brand fw-bold" href="/ops/monitoring">🤖 Ops</a>
    <button class="navbar-toggler" type="button"
            data-bs-toggle="collapse" data-bs-target="#navmenu"
            aria-controls="navmenu" aria-expanded="false" aria-label="Toggle navigation">
      <span class="navbar-toggler-icon"></span>
    </button>
    <div class="collapse navbar-collapse" id="navmenu">
      <ul class="navbar-nav me-auto">
        <li class="nav-item">
          <a class="nav-link" href="/ops/monitoring">📊 Monitoring</a>
        </li>
        <li class="nav-item">
          <a class="nav-link" href="/ops/queue">📋 Queue</a>
        </li>
        <li class="nav-item">
          <a class="nav-link" href="/ops/history">📨 History</a>
        </li>
        <li class="nav-item">
          <a class="nav-link" href="/ops/whatsapp/inbox">💬 WA Events</a>
        </li>
        <li class="nav-item">
          <a class="nav-link" href="/ops/easyweek">🗓 EasyWeek</a>
        </li>
        <li class="nav-item">
          <a class="nav-link" href="/ops/optouts">🚫 Opt-outs</a>
        </li>
        <li class="nav-item">
          <a class="nav-link" href="/ops/campaigns">📣 Campaigns</a>
        </li>
        <li class="nav-item">
          <a class="nav-link" href="/ops/voucher-mailings">🎁 Ваучеры</a>
        </li>
      </ul>
      <form method="post" action="/ops/logout" class="d-flex">
        <button type="submit" class="btn btn-outline-light btn-sm">Logout</button>
      </form>
    </div>
  </div>
</nav>
"""


def _page(title: str, body: str) -> str:
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{_esc(title)} – Ops</title>
  <link rel="stylesheet"
    href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css"
    integrity="sha384-QWTKZyjpPEjISv5WaRU9OFeRpok6YctnYmDr5pNlyT2bRjXh0JMhjY6hW+ALEwIH"
    crossorigin="anonymous">
  <style>
    /* Bootstrap's own definition, repeated locally on purpose.
     *
     * Every page here shows and hides panels by toggling `d-none`, and that rule
     * arrives from a CDN. On a restricted network, or whenever the pinned bundle is
     * blocked, the class would do nothing and a confirmation dialog meant to be
     * hidden would sit permanently open — which is the worst possible thing for it
     * to do. Identical to the upstream rule, so it changes nothing when the CDN is
     * reachable.
     */
    .d-none {{ display: none !important; }}
    pre {{ white-space: pre-wrap; word-break: break-all; font-size: .8rem; }}
    .table-sm td, .table-sm th {{ font-size: .85rem; }}
    .warn {{ background-color: #fff3cd !important; }}
    .stuck {{ background-color: #f8d7da !important; }}
    .suppressed {{ background-color: #cff4fc !important; }}
  </style>
</head>
<body class="bg-light">
{_NAV}
<div class="container-fluid px-4">
{body}
</div>
<script src="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/js/bootstrap.bundle.min.js"
  integrity="sha384-YvpcrYf0tY3lHB60NNkmXc4s9bIOgUxi8T/jzmYLqgTB2YNVN4VcNXyG3KvFnuD"
  crossorigin="anonymous"></script>
<script>
(function () {{
  if (typeof window.bootstrap !== "undefined") return;
  var btn = document.querySelector(".navbar-toggler");
  var menu = document.getElementById("navmenu");
  if (!btn || !menu) return;
  btn.addEventListener("click", function () {{
    var expanded = btn.getAttribute("aria-expanded") === "true";
    menu.classList.toggle("show", !expanded);
    btn.setAttribute("aria-expanded", String(!expanded));
  }});
}})();
</script>
</body>
</html>"""


def _filter_form(
    action: str,
    fields: list[tuple[str, str, str, str]],
    hidden: dict[str, str] | None = None,
) -> str:
    """
    fields: list of (name, label, type, current_value)
    type: text | select:opt1,opt2,...
    hidden: optional dict of name -> value for hidden inputs (e.g. tab preservation)
    """
    parts = [f'<form method="get" action="{action}" class="row g-2 mb-3 align-items-end">']
    for name, val in (hidden or {}).items():
        parts.append(f'<input type="hidden" name="{_esc(name)}" value="{_esc(val)}">')
    for name, label, ftype, val in fields:
        parts.append('<div class="col-auto">')
        parts.append(f'<label class="form-label small mb-1">{_esc(label)}</label>')
        if ftype.startswith("select:"):
            options_str = ftype[7:]
            options_list = options_str.split(",")
            options = options_list if (options_list and options_list[0] == "") else [""] + options_list
            sel = f'<select name="{name}" class="form-select form-select-sm">'
            for o in options:
                selected = " selected" if o == val else ""
                sel += f'<option value="{_esc(o)}"{selected}>{_esc(o) or "—all—"}</option>'
            sel += "</select>"
            parts.append(sel)
        else:
            parts.append(
                f'<input type="text" name="{name}" class="form-control form-control-sm"'
                f' value="{_esc(val)}" placeholder="{_esc(label)}">'
            )
        parts.append("</div>")
    parts.append('<div class="col-auto"><button type="submit" class="btn btn-primary btn-sm">Filter</button></div>')
    parts.append("</form>")
    return "\n".join(parts)


def _table(cols: list[str], rows: list[list[str]], row_classes: list[str] | None = None) -> str:
    th = "".join(f"<th>{_esc(c)}</th>" for c in cols)
    body_rows = []
    for i, row in enumerate(rows):
        cls = ""
        if row_classes and i < len(row_classes):
            cls = f' class="{row_classes[i]}"'
        cells = "".join(f"<td>{c}</td>" for c in row)
        body_rows.append(f"<tr{cls}>{cells}</tr>")
    body = "\n".join(body_rows)
    return f"""<div class="table-responsive">
<table class="table table-sm table-hover table-bordered align-middle">
  <thead class="table-dark"><tr>{th}</tr></thead>
  <tbody>{body}</tbody>
</table>
</div>"""


def _metric_cards(metrics: list[tuple[str, Any, str]]) -> str:
    """metrics: list of (label, value, color) where color is bootstrap color."""
    cards = []
    for label, value, color in metrics:
        cards.append(
            f'<div class="col-auto">'
            f'<div class="card border-{color} text-center" style="min-width:120px">'
            f'<div class="card-body p-2">'
            f'<div class="fs-4 fw-bold text-{color}">{_esc(str(value))}</div>'
            f'<div class="small text-muted">{_esc(label)}</div>'
            f"</div></div></div>"
        )
    return '<div class="row g-2 mb-3">' + "".join(cards) + "</div>"


_SAFE_IDENTIFIER_RE = __import__("re").compile(r"^[a-zA-Z0-9_]{1,64}$")


def _safe_identifier(value: str) -> bool:
    """Return True if value is safe to use as a SQL identifier/enum value."""
    return bool(_SAFE_IDENTIFIER_RE.match(value))


def _period_params(request: Request) -> tuple[datetime, datetime]:
    """Return (from_dt, to_dt) UTC based on ?period= / ?from_dt= / ?to_dt=."""
    now = datetime.now(timezone.utc)
    period = request.query_params.get("period", "24h")
    from_str = request.query_params.get("from_dt", "")
    to_str = request.query_params.get("to_dt", "")

    if from_str and to_str:
        try:
            from_dt = datetime.fromisoformat(from_str).replace(tzinfo=timezone.utc)
            to_dt = datetime.fromisoformat(to_str).replace(tzinfo=timezone.utc)
            return from_dt, to_dt
        except ValueError:
            pass

    if period == "today":
        from_dt = now.replace(hour=0, minute=0, second=0, microsecond=0)
        return from_dt, now
    if period == "yesterday":
        yesterday = now - timedelta(days=1)
        from_dt = yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
        to_dt = from_dt + timedelta(days=1)
        return from_dt, to_dt
    if period == "last_7d":
        return now - timedelta(days=7), now
    if period == "last_30d":
        return now - timedelta(days=30), now
    if period == "this_week":
        days_since_monday = now.weekday()
        monday = now - timedelta(days=days_since_monday)
        from_dt = monday.replace(hour=0, minute=0, second=0, microsecond=0)
        return from_dt, now
    if period == "last_week":
        days_since_monday = now.weekday()
        this_monday = now - timedelta(days=days_since_monday)
        last_monday = this_monday - timedelta(days=7)
        from_dt = last_monday.replace(hour=0, minute=0, second=0, microsecond=0)
        to_dt = this_monday.replace(hour=0, minute=0, second=0, microsecond=0)
        return from_dt, to_dt
    if period == "this_month":
        from_dt = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        return from_dt, now
    if period == "last_month":
        first_of_this_month = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        last_day_prev_month = first_of_this_month - timedelta(days=1)
        from_dt = last_day_prev_month.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        to_dt = first_of_this_month
        return from_dt, to_dt
    if period == "7d":
        return now - timedelta(days=7), now
    # default: 24h
    return now - timedelta(hours=24), now


# ---------------------------------------------------------------------------
# /ops/queue
# ---------------------------------------------------------------------------


@router.get("/queue", response_class=HTMLResponse)
async def ops_queue(request: Request) -> str:
    company_id = request.query_params.get("company_id", "")
    job_type = request.query_params.get("job_type", "")
    status_filter = request.query_params.get("status", "")
    # view: upcoming_7d (default), upcoming_24h, recent_24h, recent_7d
    view = request.query_params.get("view", "")
    if not view:
        view = "recent_24h" if status_filter in ("processing", "failed") else "upcoming_7d"
    tz = _local_tz()
    now = datetime.now(timezone.utc)

    # Compute time bounds based on view
    is_upcoming = view.startswith("upcoming")
    window_hours = 24 if "24h" in view else 7 * 24
    if is_upcoming:
        from_dt = now
        to_dt = now + timedelta(hours=window_hours)
    else:
        from_dt = now - timedelta(hours=window_hours)
        to_dt = now

    async with SessionLocal() as session:
        # Metrics
        metrics_q = await session.execute(
            text("""
                 SELECT COUNT(*) FILTER (WHERE status = 'queued')     AS queued_cnt,
                        COUNT(*) FILTER (WHERE status = 'processing') AS proc_cnt,
                        COUNT(*) FILTER (WHERE status = 'failed')     AS failed_cnt,
                        COUNT(*) FILTER (
                            WHERE status = 'processing'
                                AND locked_at <
                                    now() - (:stuck_min * interval '1 minute')
                            )                                         AS stuck_cnt
                 FROM message_jobs
                 WHERE status IN ('queued', 'processing', 'failed')
                 """),
            {"stuck_min": settings.ops_stuck_minutes},
        )
        m = metrics_q.fetchone()
        queued_cnt = m.queued_cnt or 0
        proc_cnt = m.proc_cnt or 0
        failed_cnt = m.failed_cnt or 0
        stuck_cnt = m.stuck_cnt or 0

        # NOTE: `filters` contains only hardcoded SQL clauses with named
        # placeholders.  All user input is passed via `params` as bound
        # parameters to text(), so there is no SQL injection risk.
        if is_upcoming:
            # Show future queued jobs by default; apply run_at window
            filters = [
                "mj.run_at >= :from_dt AND mj.run_at < :to_dt",
            ]
            if status_filter and _safe_identifier(status_filter):
                filters.append("mj.status = :status_filter")
            else:
                filters.append("mj.status = 'queued'")
        else:
            # Show recently updated jobs (processing/failed) via updated_at
            filters = [
                "mj.status IN (:s_queued, :s_proc, :s_failed)",
                "mj.updated_at >= :from_dt AND mj.updated_at < :to_dt",
            ]
            if status_filter and _safe_identifier(status_filter):
                filters.append("mj.status = :status_filter")

        params: dict[str, Any] = {
            "s_queued": "queued",
            "s_proc": "processing",
            "s_failed": "failed",
            "from_dt": from_dt,
            "to_dt": to_dt,
            "stuck_min": settings.ops_stuck_minutes,
        }
        if status_filter and _safe_identifier(status_filter):
            params["status_filter"] = status_filter

        if company_id:
            filters.append("mj.company_id = :company_id")
            params["company_id"] = int(company_id)
        if job_type and _safe_identifier(job_type):
            filters.append("mj.job_type = :job_type")
            params["job_type"] = job_type

        where = " AND ".join(filters)
        order = "mj.run_at ASC" if is_upcoming else "mj.updated_at DESC NULLS LAST"
        rows_q = await session.execute(
            text(f"""
                SELECT
                  mj.id, mj.company_id, mj.job_type, mj.status,
                  mj.run_at, mj.updated_at, mj.attempts, mj.max_attempts,
                  mj.locked_at, mj.last_error,
                  c.display_name, c.phone_e164
                FROM message_jobs mj
                LEFT JOIN clients c ON c.id = mj.client_id
                WHERE {where}
                ORDER BY {order}
                LIMIT 200
            """),
            params,
        )
        jobs = rows_q.fetchall()

    metrics_html = _metric_cards(
        [
            ("Queued", queued_cnt, "secondary"),
            ("Processing", proc_cnt, "primary"),
            ("Failed", failed_cnt, "danger"),
            ("Stuck", stuck_cnt, "warning" if stuck_cnt == 0 else "danger"),
        ]
    )

    form = _filter_form(
        "/ops/queue",
        [
            ("company_id", "Company", "select:758285,1271200", company_id),
            ("job_type", "Job type", "text", job_type),
            ("status", "Status", "select:queued,processing,failed", status_filter),
            ("view", "View", "select:upcoming_7d,upcoming_24h,recent_24h,recent_7d", view),
        ],
    )

    view_label = view.replace("_", " ")
    cols = ["ID", "Company", "Type", "Status", "Run At", "Attempts", "Client", "Error"]
    table_rows = []
    row_classes = []
    for j in jobs:
        is_stuck = (
            j.status == "processing"
            and j.locked_at is not None
            and (datetime.now(timezone.utc) - j.locked_at.replace(tzinfo=timezone.utc)).total_seconds()
            > settings.ops_stuck_minutes * 60
        )
        company_name = COMPANIES.get(j.company_id, str(j.company_id))
        client_info = ""
        if j.display_name or j.phone_e164:
            client_info = f"{_esc(j.display_name or '')} {_esc(j.phone_e164 or '')}".strip()
        table_rows.append(
            [
                f'<a href="/ops/job/{j.id}">{j.id}</a>',
                _esc(company_name),
                _esc(j.job_type),
                _status_badge(j.status),
                _esc(_fmt_dt(j.run_at, tz)),
                f"{j.attempts}/{j.max_attempts}",
                client_info,
                f'<span class="text-danger small">{_esc((j.last_error or "")[:80])}</span>',
            ]
        )
        row_classes.append("stuck" if is_stuck else "")

    body = f"""
<h4>📋 Queue</h4>
{metrics_html}
{form}
<p class="text-muted small">Showing {len(jobs)} rows · view: {_esc(view_label)}</p>
{_table(cols, table_rows, row_classes)}
"""
    return _page("Queue", body)


# ---------------------------------------------------------------------------
# /ops/history
# ---------------------------------------------------------------------------


@router.get("/history", response_class=HTMLResponse)
async def ops_history(request: Request) -> str:
    company_id = request.query_params.get("company_id", "")
    template_code = request.query_params.get("template_code", "")
    phone = request.query_params.get("phone_e164", "")
    provider_msg_id = request.query_params.get("provider_message_id", "")
    period = request.query_params.get("period", "today")
    from_dt, to_dt = _period_params(request)
    tz = _local_tz()

    async with SessionLocal() as session:
        # NOTE: `filters` contains only hardcoded SQL clauses; user input
        # is exclusively passed as bound parameters via `params`.
        filters = [
            "COALESCE(om.sent_at, om.scheduled_at) >= :from_dt AND COALESCE(om.sent_at, om.scheduled_at) < :to_dt",
        ]
        params: dict[str, Any] = {
            "from_dt": from_dt,
            "to_dt": to_dt,
        }

        if company_id:
            filters.append("om.company_id = :company_id")
            params["company_id"] = int(company_id)
        if template_code and _safe_identifier(template_code):
            filters.append("om.template_code = :template_code")
            params["template_code"] = template_code
        if phone:
            phone_digits = re.sub(r"\D", "", phone.strip())
            if phone_digits:
                filters.append(
                    "(replace(om.phone_e164, '+', '') ILIKE :phone_pattern "
                    "OR :phone_digits ILIKE '%' || replace(om.phone_e164, '+', '') || '%')"
                )
                params["phone_pattern"] = f"%{phone_digits}%"
                params["phone_digits"] = phone_digits
        if provider_msg_id:
            filters.append("om.provider_message_id ILIKE :pmid")
            params["pmid"] = f"%{provider_msg_id}%"

        where = " AND ".join(filters)

        rows_q = await session.execute(
            text(f"""
                SELECT
                  om.id,
                  COALESCE(om.sent_at, om.scheduled_at) AS ts,
                  om.company_id,
                  om.phone_e164,
                  om.template_code,
                  om.meta ->> 'send_type' AS send_type,
                  om.meta ->> 'template'  AS meta_template,
                  om.status,
                  om.provider_message_id,
                  om.error,
                  -- last delivery status from whatsapp_events
                  ws.wa_status,
                  ws.wa_err_code
                FROM outbox_messages om
                LEFT JOIN LATERAL (
                  SELECT
                    payload #>> '{{entry,0,changes,0,value,statuses,0,status}}' AS wa_status,
                    payload #>> '{{entry,0,changes,0,value,statuses,0,errors,0,code}}' AS wa_err_code
                  FROM whatsapp_events we
                  WHERE
                    payload #>> '{{entry,0,changes,0,value,statuses,0,id}}'
                      = om.provider_message_id
                    AND om.provider_message_id IS NOT NULL
                  ORDER BY we.received_at DESC
                  LIMIT 1
                ) ws ON true
                WHERE {where}
                ORDER BY COALESCE(om.sent_at, om.scheduled_at) DESC
                LIMIT 200
            """),
            params,
        )
        rows = rows_q.fetchall()

    form = _filter_form(
        "/ops/history",
        [
            ("company_id", "Company", "select:758285,1271200", company_id),
            ("template_code", "Template", "text", template_code),
            ("phone_e164", "Phone", "text", phone),
            ("provider_message_id", "Provider Msg ID", "text", provider_msg_id),
            (
                "period",
                "Period",
                "select:today,yesterday,last_7d,last_30d,this_week,last_week,this_month,last_month",
                period,
            ),
        ],
    )

    cols = [
        "ID",
        "Sent At",
        "Company",
        "Phone",
        "Template",
        "Send",
        "Status",
        "WA Delivery",
        "Provider Msg ID",
        "Error",
    ]
    table_rows = []
    row_classes = []
    for r in rows:
        company_name = COMPANIES.get(r.company_id, str(r.company_id))
        wa_delivery = _status_badge(r.wa_status) if r.wa_status else ""
        if r.wa_err_code:
            wa_delivery += f' <span class="text-danger small">{_esc(r.wa_err_code)}</span>'
        row_class = "warn" if r.status == "failed" else ""
        if r.error and r.error.startswith("suppressed_131026"):
            row_class = "suppressed"
        # Show send type badge
        send_type = r.send_type or ""
        send_badge = (
            '<span class="badge bg-primary">tpl</span>'
            if send_type == "template"
            else ('<span class="badge bg-secondary">txt</span>' if send_type == "text" else "")
        )
        # Template column: show job type + meta template name if available
        tpl_cell = _esc(r.template_code or "")
        if r.meta_template:
            tpl_cell += f'<br><span class="text-muted small">{_esc(r.meta_template)}</span>'
        table_rows.append(
            [
                f'<a href="/ops/outbox/{r.id}">{r.id}</a>',
                _esc(_fmt_dt(r.ts, tz)),
                _esc(company_name),
                _esc(r.phone_e164),
                tpl_cell,
                send_badge,
                _status_badge(r.status),
                wa_delivery,
                _esc((r.provider_message_id or "")[:40]),
                _error_cell(r.error),
            ]
        )
        row_classes.append(row_class)

    body = f"""
<h4>📨 Outbox History</h4>
{form}
<p class="text-muted small">Showing {len(rows)} rows · period {_esc(period)}</p>
{_table(cols, table_rows, row_classes)}
"""
    return _page("History", body)


# ---------------------------------------------------------------------------
# /ops/job/{job_id}
# ---------------------------------------------------------------------------


@router.get("/job/{job_id}", response_class=HTMLResponse)
async def ops_job(job_id: int) -> str:
    tz = _local_tz()

    async with SessionLocal() as session:
        job_q = await session.execute(
            text("""
                 SELECT mj.*,
                        c.display_name,
                        c.phone_e164
                 FROM message_jobs mj
                          LEFT JOIN clients c ON c.id = mj.client_id
                 WHERE mj.id = :job_id
                 """),
            {"job_id": job_id},
        )
        job = job_q.fetchone()

        if job is None:
            return _page("Job Not Found", '<div class="alert alert-danger">Job not found.</div>')

        outbox_q = await session.execute(
            text("""
                 SELECT om.id,
                        om.status,
                        om.phone_e164,
                        om.template_code,
                        COALESCE(om.sent_at, om.scheduled_at) AS ts,
                        om.provider_message_id,
                        om.error,
                        ws.wa_status
                 FROM outbox_messages om
                          LEFT JOIN LATERAL (
                     SELECT payload #>>
                            '{entry,0,changes,0,value,statuses,0,status}' AS wa_status
                     FROM whatsapp_events we
                     WHERE
                         payload #>> '{entry,0,changes,0,value,statuses,0,id}'
                             = om.provider_message_id
                       AND om.provider_message_id IS NOT NULL
                     ORDER BY we.received_at DESC
                     LIMIT 1
                     ) ws ON true
                 WHERE om.job_id = :job_id
                 ORDER BY om.id DESC
                 LIMIT 20
                 """),
            {"job_id": job_id},
        )
        outbox_rows = outbox_q.fetchall()

        # --- record history ---
        record_jobs: list = []
        altegio_events: list = []
        altegio_record_id: int | None = None
        if job.record_id:
            rec_q = await session.execute(
                text("SELECT altegio_record_id FROM records WHERE id = :rid"),
                {"rid": job.record_id},
            )
            rec = rec_q.fetchone()
            if rec:
                altegio_record_id = rec.altegio_record_id

            record_jobs_q = await session.execute(
                text("""
                     SELECT mj.id,
                            mj.job_type,
                            mj.status,
                            mj.run_at,
                            mj.created_at,
                            mj.attempts,
                            mj.max_attempts,
                            mj.last_error,
                            c.display_name,
                            c.phone_e164
                     FROM message_jobs mj
                              LEFT JOIN clients c ON c.id = mj.client_id
                     WHERE mj.record_id = :rid
                     ORDER BY mj.created_at ASC
                     """),
                {"rid": job.record_id},
            )
            record_jobs = record_jobs_q.fetchall()

            if altegio_record_id:
                events_q = await session.execute(
                    text("""
                         SELECT id, received_at, event_status, status, error
                         FROM altegio_events
                         WHERE resource = 'record'
                           AND resource_id = :rid
                         ORDER BY received_at ASC
                         """),
                    {"rid": altegio_record_id},
                )
                altegio_events = events_q.fetchall()

    is_stuck = (
        job.status == "processing"
        and job.locked_at is not None
        and (datetime.now(timezone.utc) - job.locked_at.replace(tzinfo=timezone.utc)).total_seconds()
        > settings.ops_stuck_minutes * 60
    )
    company_name = COMPANIES.get(job.company_id, str(job.company_id))

    payload_json = ""
    try:
        payload_json = json.dumps(job.payload, indent=2, ensure_ascii=False)
    except Exception:
        payload_json = str(job.payload)

    stuck_badge = ' <span class="badge bg-danger">STUCK</span>' if is_stuck else ""

    details = f"""
<div class="card mb-3">
  <div class="card-header">
    Job #{job_id} {_status_badge(job.status)}{stuck_badge}
  </div>
  <div class="card-body">
    <dl class="row mb-0">
      <dt class="col-sm-3">Company</dt>
      <dd class="col-sm-9">{_esc(company_name)}</dd>
      <dt class="col-sm-3">Job Type</dt>
      <dd class="col-sm-9">{_esc(job.job_type)}</dd>
      <dt class="col-sm-3">Status</dt>
      <dd class="col-sm-9">{_status_badge(job.status)}</dd>
      <dt class="col-sm-3">Run At</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(job.run_at, tz))}</dd>
      <dt class="col-sm-3">Attempts</dt>
      <dd class="col-sm-9">{job.attempts} / {job.max_attempts}</dd>
      <dt class="col-sm-3">Locked At</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(job.locked_at, tz))}</dd>
      <dt class="col-sm-3">Created At</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(job.created_at, tz))}</dd>
      <dt class="col-sm-3">Updated At</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(job.updated_at, tz))}</dd>
      <dt class="col-sm-3">Client</dt>
      <dd class="col-sm-9">
        {_esc(job.display_name or "")}
        {
        (f'<a href="/ops/history?phone_e164={_esc(job.phone_e164)}">{_esc(job.phone_e164)}</a>')
        if job.phone_e164
        else ""
    }
      </dd>
      <dt class="col-sm-3">Record ID</dt>
      <dd class="col-sm-9">
        {f'<a href="/ops/record/{job.record_id}">{job.record_id}</a>' if job.record_id else ""}
        {(f'<span class="text-muted small">(altegio: {altegio_record_id})</span>') if altegio_record_id else ""}
      </dd>
      <dt class="col-sm-3">Last Error</dt>
      <dd class="col-sm-9 text-danger">{_esc(job.last_error or "")}</dd>
    </dl>
  </div>
</div>
<div class="card mb-3">
  <div class="card-header">Payload</div>
  <div class="card-body">
    <pre>{_esc(payload_json)}</pre>
  </div>
</div>
"""

    cols = ["ID", "Status", "WA Delivery", "Phone", "Template", "Sent At", "Error"]
    outbox_table_rows = []
    for r in outbox_rows:
        outbox_table_rows.append(
            [
                f'<a href="/ops/outbox/{r.id}">{r.id}</a>',
                _status_badge(r.status),
                _status_badge(r.wa_status) if r.wa_status else "",
                _esc(r.phone_e164),
                _esc(r.template_code),
                _esc(_fmt_dt(r.ts, tz)),
                f'<span class="text-danger small">{_esc((r.error or "")[:80])}</span>',
            ]
        )

    outbox_section = f"""
<h5>Related Outbox Messages (last 20)</h5>
{_table(cols, outbox_table_rows) if outbox_table_rows else '<p class="text-muted">No outbox messages.</p>'}
"""

    # --- Record Altegio events section ---
    altegio_events_section = ""
    if altegio_events:
        ev_cols = ["Event ID", "Received At", "Event Status", "Processing Status", "Error"]
        ev_rows = []
        for e in altegio_events:
            ev_rows.append(
                [
                    str(e.id),
                    _esc(_fmt_dt(e.received_at, tz)),
                    _status_badge(e.event_status) if e.event_status else "",
                    _status_badge(e.status),
                    f'<span class="text-danger small">{_esc((e.error or "")[:80])}</span>',
                ]
            )
        altegio_events_section = f"""
<h5>Altegio Events for this Record (altegio_record_id: {_esc(str(altegio_record_id))})</h5>
{_table(ev_cols, ev_rows)}
"""

    # --- All jobs for same record section ---
    record_jobs_section = ""
    if record_jobs:
        rj_cols = ["ID", "Type", "Status", "Run At", "Created At", "Attempts", "Error"]
        rj_rows = []
        rj_classes = []
        for rj in record_jobs:
            row_id = (
                f'<a href="/ops/job/{rj.id}"><strong>{rj.id}</strong></a>'
                if rj.id == job_id
                else f'<a href="/ops/job/{rj.id}">{rj.id}</a>'
            )
            rj_rows.append(
                [
                    row_id,
                    _esc(rj.job_type),
                    _status_badge(rj.status),
                    _esc(_fmt_dt(rj.run_at, tz)),
                    _esc(_fmt_dt(rj.created_at, tz)),
                    f"{rj.attempts}/{rj.max_attempts}",
                    f'<span class="text-danger small">{_esc((rj.last_error or "")[:80])}</span>',
                ]
            )
            rj_classes.append("table-active" if rj.id == job_id else "")
        record_jobs_section = f"""
<h5>All Jobs for this Record</h5>
{_table(rj_cols, rj_rows, rj_classes)}
"""

    body = f"""
<h4>📋 Job #{job_id}</h4>
{details}
{altegio_events_section}
{record_jobs_section}
{outbox_section}
"""
    return _page(f"Job {job_id}", body)


# ---------------------------------------------------------------------------
# /ops/record/{record_id}  – full timeline for a booking record
# ---------------------------------------------------------------------------


@router.get("/record/{record_id}", response_class=HTMLResponse)
async def ops_record(record_id: int) -> str:
    tz = _local_tz()

    async with SessionLocal() as session:
        rec_q = await session.execute(
            text("""
                 SELECT r.*, c.display_name, c.phone_e164
                 FROM records r
                          LEFT JOIN clients c ON c.id = r.client_id
                 WHERE r.id = :rid
                 """),
            {"rid": record_id},
        )
        rec = rec_q.fetchone()

        if rec is None:
            return _page("Record Not Found", '<div class="alert alert-danger">Record not found.</div>')

        events_q = await session.execute(
            text("""
                 SELECT id, received_at, event_status, status, error
                 FROM altegio_events
                 WHERE resource = 'record'
                   AND resource_id = :altegio_rid
                 ORDER BY received_at ASC
                 """),
            {"altegio_rid": rec.altegio_record_id},
        )
        altegio_events = events_q.fetchall()

        jobs_q = await session.execute(
            text("""
                 SELECT mj.id,
                        mj.job_type,
                        mj.status,
                        mj.run_at,
                        mj.created_at,
                        mj.attempts,
                        mj.max_attempts,
                        mj.last_error
                 FROM message_jobs mj
                 WHERE mj.record_id = :rid
                 ORDER BY mj.created_at ASC
                 """),
            {"rid": record_id},
        )
        jobs = jobs_q.fetchall()

        outbox_q = await session.execute(
            text("""
                 SELECT om.id,
                        om.status,
                        om.phone_e164,
                        om.template_code,
                        COALESCE(om.sent_at, om.scheduled_at) AS ts,
                        om.provider_message_id,
                        om.error,
                        ws.wa_status
                 FROM outbox_messages om
                          LEFT JOIN LATERAL (
                     SELECT payload #>>
                            '{entry,0,changes,0,value,statuses,0,status}' AS wa_status
                     FROM whatsapp_events we
                     WHERE
                         payload #>> '{entry,0,changes,0,value,statuses,0,id}'
                             = om.provider_message_id
                       AND om.provider_message_id IS NOT NULL
                     ORDER BY we.received_at DESC
                     LIMIT 1
                     ) ws ON true
                 WHERE om.record_id = :rid
                 ORDER BY om.id DESC
                 LIMIT 50
                 """),
            {"rid": record_id},
        )
        outbox_rows = outbox_q.fetchall()

    company_name = COMPANIES.get(rec.company_id, str(rec.company_id))
    phone_link = (
        f'<a href="/ops/history?phone_e164={_esc(rec.phone_e164)}">{_esc(rec.phone_e164)}</a>' if rec.phone_e164 else ""
    )

    details = f"""
<div class="card mb-3">
  <div class="card-header">Record #{record_id}</div>
  <div class="card-body">
    <dl class="row mb-0">
      <dt class="col-sm-3">Company</dt>
      <dd class="col-sm-9">{_esc(company_name)}</dd>
      <dt class="col-sm-3">Altegio Record ID</dt>
      <dd class="col-sm-9">{_esc(str(rec.altegio_record_id))}</dd>
      <dt class="col-sm-3">Client</dt>
      <dd class="col-sm-9">{_esc(rec.display_name or "")} {phone_link}</dd>
      <dt class="col-sm-3">Starts At</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(rec.starts_at, tz))}</dd>
      <dt class="col-sm-3">Ends At</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(rec.ends_at, tz))}</dd>
      <dt class="col-sm-3">Deleted</dt>
      <dd class="col-sm-9">{"Yes" if rec.is_deleted else "No"}</dd>
      <dt class="col-sm-3">Staff</dt>
      <dd class="col-sm-9">{_esc(rec.staff_name or "")}</dd>
    </dl>
  </div>
</div>
"""

    ev_cols = ["Event ID", "Received At", "Event Status", "Processing Status", "Error"]
    ev_rows = []
    for e in altegio_events:
        ev_rows.append(
            [
                str(e.id),
                _esc(_fmt_dt(e.received_at, tz)),
                _status_badge(e.event_status) if e.event_status else "",
                _status_badge(e.status),
                f'<span class="text-danger small">{_esc((e.error or "")[:80])}</span>',
            ]
        )

    events_section = f"""
<h5>Altegio Events</h5>
{_table(ev_cols, ev_rows) if ev_rows else '<p class="text-muted">No altegio events found.</p>'}
"""

    j_cols = ["ID", "Type", "Status", "Run At", "Created At", "Attempts", "Error"]
    j_rows = []
    for jb in jobs:
        j_rows.append(
            [
                f'<a href="/ops/job/{jb.id}">{jb.id}</a>',
                _esc(jb.job_type),
                _status_badge(jb.status),
                _esc(_fmt_dt(jb.run_at, tz)),
                _esc(_fmt_dt(jb.created_at, tz)),
                f"{jb.attempts}/{jb.max_attempts}",
                f'<span class="text-danger small">{_esc((jb.last_error or "")[:80])}</span>',
            ]
        )

    jobs_section = f"""
<h5>Message Jobs</h5>
{_table(j_cols, j_rows) if j_rows else '<p class="text-muted">No jobs found.</p>'}
"""

    om_cols = ["ID", "Status", "WA Delivery", "Phone", "Template", "Sent At", "Error"]
    om_rows = []
    for r in outbox_rows:
        om_rows.append(
            [
                f'<a href="/ops/outbox/{r.id}">{r.id}</a>',
                _status_badge(r.status),
                _status_badge(r.wa_status) if r.wa_status else "",
                _esc(r.phone_e164),
                _esc(r.template_code),
                _esc(_fmt_dt(r.ts, tz)),
                f'<span class="text-danger small">{_esc((r.error or "")[:80])}</span>',
            ]
        )

    outbox_section = f"""
<h5>Outbox Messages</h5>
{_table(om_cols, om_rows) if om_rows else '<p class="text-muted">No outbox messages.</p>'}
"""

    body = f"""
<h4>📅 Record #{record_id}</h4>
{details}
{events_section}
{jobs_section}
{outbox_section}
"""
    return _page(f"Record {record_id}", body)


# ---------------------------------------------------------------------------
# /ops/outbox/{outbox_id}
# ---------------------------------------------------------------------------


@router.get("/outbox/{outbox_id}", response_class=HTMLResponse)
async def ops_outbox(outbox_id: int) -> str:
    tz = _local_tz()

    async with SessionLocal() as session:
        om_q = await session.execute(
            text("""
                 SELECT om.*, ws.display_phone AS sender_phone
                 FROM outbox_messages om
                          LEFT JOIN whatsapp_senders ws ON ws.id = om.sender_id
                 WHERE om.id = :oid
                 """),
            {"oid": outbox_id},
        )
        om = om_q.fetchone()

        if om is None:
            return _page("Not Found", '<div class="alert alert-danger">Not found.</div>')

        delivery_q = await session.execute(
            text("""
                 SELECT we.id,
                        we.received_at,
                        payload #>>
                        '{entry,0,changes,0,value,statuses,0,status}'                      AS wa_status,
                        payload #>>
                        '{entry,0,changes,0,value,statuses,0,errors,0,code}'               AS err_code,
                        payload #>>
                        '{entry,0,changes,0,value,statuses,0,errors,0,error_data,details}' AS err_details
                 FROM whatsapp_events we
                 WHERE payload #>> '{entry,0,changes,0,value,statuses,0,id}'
                     = :msg_id
                   AND :msg_id IS NOT NULL
                 ORDER BY we.received_at DESC
                 LIMIT 20
                 """),
            {"msg_id": om.provider_message_id},
        )
        deliveries = delivery_q.fetchall()

    company_name = COMPANIES.get(om.company_id, str(om.company_id))

    body_text = ""
    try:
        body_text = om.body[:500] if om.body else ""
    except Exception:
        pass

    meta_json = ""
    meta_dict: dict = {}
    try:
        meta_dict = dict(om.meta) if om.meta else {}
        meta_json = json.dumps(meta_dict, indent=2, ensure_ascii=False)
    except Exception:
        meta_json = str(om.meta)

    send_type = meta_dict.get("send_type", "")
    meta_template = meta_dict.get("template", "")

    details = f"""
<div class="card mb-3">
  <div class="card-header">
    Outbox #{outbox_id} {_status_badge(om.status)}
  </div>
  <div class="card-body">
    <dl class="row mb-0">
      <dt class="col-sm-3">Company</dt>
      <dd class="col-sm-9">{_esc(company_name)}</dd>
      <dt class="col-sm-3">Phone</dt>
      <dd class="col-sm-9">{_esc(om.phone_e164)}</dd>
      <dt class="col-sm-3">Send Type</dt>
      <dd class="col-sm-9">{_esc(send_type) or '<span class="text-muted">—</span>'}</dd>
      <dt class="col-sm-3">Job Template</dt>
      <dd class="col-sm-9">{_esc(om.template_code)}</dd>
      <dt class="col-sm-3">Meta Template</dt>
      <dd class="col-sm-9">{_esc(meta_template) or '<span class="text-muted">—</span>'}</dd>
      <dt class="col-sm-3">Language</dt>
      <dd class="col-sm-9">{_esc(om.language)}</dd>
      <dt class="col-sm-3">Sender</dt>
      <dd class="col-sm-9">{_esc(om.sender_phone or str(om.sender_id or ""))}</dd>
      <dt class="col-sm-3">Status</dt>
      <dd class="col-sm-9">{_status_badge(om.status)}</dd>
      <dt class="col-sm-3">Provider Msg ID</dt>
      <dd class="col-sm-9"><code>{_esc(om.provider_message_id or "")}</code></dd>
      <dt class="col-sm-3">Scheduled At</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(om.scheduled_at, tz))}</dd>
      <dt class="col-sm-3">Sent At</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(om.sent_at, tz))}</dd>
      <dt class="col-sm-3">Error</dt>
      <dd class="col-sm-9 text-danger">{_esc(om.error or "")}</dd>
      <dt class="col-sm-3">Job ID</dt>
      <dd class="col-sm-9">
        {f'<a href="/ops/job/{om.job_id}">{om.job_id}</a>' if om.job_id else ""}
      </dd>
    </dl>
  </div>
</div>
"""

    if body_text:
        details += f"""
<div class="card mb-3">
  <div class="card-header">Message Body</div>
  <div class="card-body"><pre>{_esc(body_text)}</pre></div>
</div>
"""

    if meta_json and meta_json != "{}":
        details += f"""
<div class="card mb-3">
  <div class="card-header">Meta</div>
  <div class="card-body"><pre>{_esc(meta_json)}</pre></div>
</div>
"""

    cols = ["WA Status", "Received At", "Err Code", "Err Details"]
    delivery_rows = []
    for d in deliveries:
        delivery_rows.append(
            [
                _status_badge(d.wa_status) if d.wa_status else "",
                _esc(_fmt_dt(d.received_at, tz)),
                _esc(d.err_code or ""),
                _esc((d.err_details or "")[:120]),
            ]
        )

    delivery_section = f"""
<h5>WhatsApp Delivery Statuses</h5>
{_table(cols, delivery_rows) if delivery_rows else '<p class="text-muted">No delivery events.</p>'}
"""

    body = f"""
<h4>📨 Outbox #{outbox_id}</h4>
{details}
{delivery_section}
"""
    return _page(f"Outbox {outbox_id}", body)


# ---------------------------------------------------------------------------
# /ops/whatsapp/inbox
# ---------------------------------------------------------------------------


def _detect_cmd(payload: dict | None) -> str:
    if not payload:
        return ""
    try:
        entry0 = (payload.get("entry") or [])[0]
        changes0 = (entry0.get("changes") or [])[0]
        value = changes0.get("value") or {}
        messages = value.get("messages") or []
        if not messages:
            return ""
        body = (messages[0].get("text") or {}).get("body") or ""
        body_up = body.strip().upper()
        if body_up == "STOP":
            return "stop"
        if body_up == "START":
            return "start"
    except Exception:
        pass
    return ""


def _wa_tabs_html(active_tab: str, base_params: str) -> str:
    """Render Bootstrap nav-tabs for Inbox / Delivery."""
    tabs = [
        ("inbox", "📥 Inbox", "Входящие сообщения"),
        ("delivery", "📬 Delivery", "Статусы доставки"),
    ]
    items = []
    for tab_id, label, title in tabs:
        params = f"tab={tab_id}"
        if base_params:
            params = f"{base_params}&tab={tab_id}"
        active = " active" if tab_id == active_tab else ""
        items.append(
            f'<li class="nav-item">'
            f'<a class="nav-link{active}" href="/ops/whatsapp/inbox?{params}"'
            f' title="{_esc(title)}">{label}</a>'
            f"</li>"
        )
    return '<ul class="nav nav-tabs mb-3">' + "".join(items) + "</ul>"


@router.get("/whatsapp/inbox", response_class=HTMLResponse)
async def ops_wa_inbox(request: Request) -> str:
    tab = request.query_params.get("tab", "inbox")
    if tab not in ("inbox", "delivery"):
        tab = "inbox"
    pni_filter = request.query_params.get("pni", "")
    from_filter = request.query_params.get("wa_from", "")
    status_filter = request.query_params.get("status", "")
    only_cmds = request.query_params.get("only_commands", "")
    period = request.query_params.get("period", "24h")
    from_dt, to_dt = _period_params(request)
    tz = _local_tz()

    # Build base params string (without tab) for tab links
    base_parts = []
    if pni_filter:
        base_parts.append(f"pni={_esc(pni_filter)}")
    if from_filter:
        base_parts.append(f"wa_from={_esc(from_filter)}")
    if status_filter:
        base_parts.append(f"status={_esc(status_filter)}")
    if only_cmds:
        base_parts.append(f"only_commands={_esc(only_cmds)}")
    if period and period != "24h":
        base_parts.append(f"period={_esc(period)}")
    base_params_str = "&".join(base_parts)

    async with SessionLocal() as session:
        # NOTE: all user inputs go into `params` as bound parameters;
        # `filters` contains only hardcoded SQL clauses.
        filters = ["we.received_at >= :from_dt AND we.received_at < :to_dt"]
        params: dict[str, Any] = {
            "from_dt": from_dt,
            "to_dt": to_dt,
        }

        if pni_filter:
            filters.append("we.payload #>> '{entry,0,changes,0,value,metadata,phone_number_id}' = :pni")
            params["pni"] = pni_filter

        if tab == "inbox":
            # Only inbound messages: messages[0].id must exist
            filters.append("we.payload #> '{entry,0,changes,0,value,messages,0,id}' IS NOT NULL")
            # Exclude Chatwoot-origin echo copies (they mirror real Meta
            # inbound events but originate from Chatwoot webhooks)
            filters.append("we.chatwoot_conversation_id IS NULL")
            if from_filter:
                filters.append("we.payload #>> '{entry,0,changes,0,value,messages,0,from}' ILIKE :wa_from")
                params["wa_from"] = f"%{from_filter}%"
            if status_filter and _safe_identifier(status_filter):
                filters.append("we.status = :status_filter")
                params["status_filter"] = status_filter
            if only_cmds == "1":
                filters.append(
                    "upper(trim(we.payload #>> '{entry,0,changes,0,value,messages,0,text,body}')) IN ('STOP','START')"
                )

            where = " AND ".join(filters)
            rows_q = await session.execute(
                text(f"""
                    SELECT
                      we.id,
                      we.received_at,
                      we.status,
                      we.error,
                      we.payload
                    FROM whatsapp_events we
                    WHERE {where}
                    ORDER BY we.received_at DESC
                    LIMIT 200
                """),
                params,
            )
            rows = rows_q.fetchall()

        else:
            # delivery tab: status events from whatsapp_events + fallback from outbox_messages
            # Базовые фильтры для whatsapp_events (received_at) копируются в wa_filters
            wa_filters = list(filters)
            wa_filters.append("we.payload #> '{entry,0,changes,0,value,statuses,0,id}' IS NOT NULL")

            # Базовые фильтры для outbox_messages (sent_at/scheduled_at)
            om_filters = [
                "COALESCE(om.sent_at, om.scheduled_at) >= :from_dt",
                "COALESCE(om.sent_at, om.scheduled_at) < :to_dt",
                "om.provider_message_id IS NOT NULL",
                "om.status IN ('sent', 'failed')",
            ]

            if pni_filter:
                om_filters.append("ws.phone_number_id = :pni")

            if status_filter and status_filter in {"sent", "delivered", "read", "failed"}:
                wa_filters.append("we.payload #>> '{entry,0,changes,0,value,statuses,0,status}' = :status_filter")
                params["status_filter"] = status_filter
                if status_filter in {"sent", "failed"}:
                    # outbox_messages can represent sent/failed; filter to match
                    om_filters.append("om.status = :status_filter")
                else:
                    # delivered/read only come from webhook statuses, not outbox_messages
                    om_filters.append("FALSE")

            wa_where = " AND ".join(wa_filters)
            om_where = " AND ".join(om_filters)

            rows_q = await session.execute(
                text(f"""
                            WITH wa_statuses AS (
                                SELECT
                                  we.payload #>> '{{entry,0,changes,0,value,statuses,0,id}}' AS status_msg_id,
                                  we.payload #>> '{{entry,0,changes,0,value,statuses,0,status}}' AS status_value,
                                  we.payload #>> '{{entry,0,changes,0,value,metadata,phone_number_id}}' AS pni,
                                  we.payload #>> '{{entry,0,changes,0,value,statuses,0,errors,0,code}}' AS err_code,
                                  we.payload #>> '{{entry,0,changes,0,value,statuses,0,errors,0,title}}' AS err_details,
                                  max(we.received_at) AS received_at,
                                  count(*) AS cnt
                                FROM whatsapp_events we
                                WHERE {wa_where}
                                GROUP BY
                                  status_msg_id,
                                  status_value,
                                  pni,
                                  err_code,
                                  err_details
                            ),
                            om_fallback AS (
                                SELECT
                                  om.provider_message_id AS status_msg_id,
                                  om.status AS status_value,
                                  ws.phone_number_id AS pni,
                                  NULL::text AS err_code,
                                  om.error AS err_details,
                                  COALESCE(om.sent_at, om.scheduled_at) AS received_at,
                                  1::bigint AS cnt
                                FROM outbox_messages om
                                LEFT JOIN whatsapp_senders ws ON ws.id = om.sender_id
                                LEFT JOIN wa_statuses wa ON wa.status_msg_id = om.provider_message_id
                                WHERE {om_where}
                                  AND wa.status_msg_id IS NULL
                            )
                            SELECT * FROM wa_statuses
                            UNION ALL
                            SELECT * FROM om_fallback
                            ORDER BY received_at DESC
                            LIMIT 200
                        """),
                params,
            )
            rows = rows_q.fetchall()

    def _pni_from_payload(p: dict) -> str:
        try:
            return p["entry"][0]["changes"][0]["value"]["metadata"]["phone_number_id"]
        except Exception:
            return ""

    def _from_from_payload(p: dict) -> str:
        try:
            return p["entry"][0]["changes"][0]["value"]["messages"][0]["from"]
        except Exception:
            return ""

    def _body_from_payload(p: dict) -> str:
        try:
            return p["entry"][0]["changes"][0]["value"]["messages"][0]["text"]["body"]
        except Exception:
            return ""

    tabs_html = _wa_tabs_html(tab, base_params_str)

    if tab == "inbox":
        form = _filter_form(
            "/ops/whatsapp/inbox",
            [
                ("pni", "Phone Number ID", "text", pni_filter),
                ("wa_from", "From (phone)", "text", from_filter),
                ("status", "Status", "select:received,ignored,processed,failed", status_filter),
                ("only_commands", "Only STOP/START", "select:,1", only_cmds),
                ("period", "Period", "select:24h,today,7d", period),
            ],
        )
        cols = ["ID", "Received At", "PNI", "From", "Body", "Cmd", "Status", "Error"]
        table_rows = []
        row_classes = []
        for r in rows:
            payload = r.payload or {}
            pni = _pni_from_payload(payload)
            wa_from = _from_from_payload(payload)
            msg_body = _body_from_payload(payload)
            cmd = _detect_cmd(payload)
            cmd_badge = ""
            if cmd == "stop":
                cmd_badge = '<span class="badge bg-danger">STOP</span>'
            elif cmd == "start":
                cmd_badge = '<span class="badge bg-success">START</span>'
            row_class = "warn" if r.status == "ignored" else ("stuck" if r.status == "failed" else "")
            table_rows.append(
                [
                    str(r.id),
                    _esc(_fmt_dt(r.received_at, tz)),
                    _esc(pni[:30]),
                    _esc(wa_from),
                    _esc((msg_body or "")[:60]),
                    cmd_badge,
                    _status_badge(r.status),
                    f'<span class="small text-muted">{_esc((r.error or "")[:80])}</span>',
                ]
            )
            row_classes.append(row_class)

        body = f"""
<h4>💬 WhatsApp Events</h4>
{tabs_html}
{form}
<p class="text-muted small">Showing {len(rows)} rows · period {_esc(period)}</p>
{_table(cols, table_rows, row_classes)}
"""
    else:
        form = _filter_form(
            "/ops/whatsapp/inbox",
            [
                ("pni", "Phone Number ID", "text", pni_filter),
                ("period", "Period", "select:24h,today,7d", period),
            ],
            hidden={"tab": "delivery"},
        )
        cols = ["Status Msg ID", "Status", "PNI", "Err Code", "Err Details", "Last Seen", "Count"]
        table_rows = []
        row_classes = []
        for r in rows:
            status_badge = _status_badge(r.status_value) if r.status_value else ""
            err_html = f'<span class="text-danger small">{_esc(r.err_code or "")}</span>'
            row_class = "stuck" if r.err_code else ""
            table_rows.append(
                [
                    _esc((r.status_msg_id or "")[:60]),
                    status_badge,
                    _esc((r.pni or "")[:30]),
                    err_html,
                    _esc((r.err_details or "")[:80]),
                    _esc(_fmt_dt(r.received_at, tz)),
                    _esc(str(r.cnt)),
                ]
            )
            row_classes.append(row_class)

        body = f"""
<h4>💬 WhatsApp Events</h4>
{tabs_html}
{form}
<p class="text-muted small">Showing {len(rows)} aggregated statuses · period {_esc(period)}</p>
{_table(cols, table_rows, row_classes)}
"""

    return _page("WA Events", body)


# ---------------------------------------------------------------------------
# /ops/easyweek
# ---------------------------------------------------------------------------


@router.get("/easyweek", response_class=HTMLResponse)
async def ops_easyweek() -> str:
    """Provider-scoped, per-location counters for the EasyWeek registry.

    Deliberately small: capture, jobs and sends broken down by status, plus the
    seeded rows the activation depends on. Everything is filtered on
    ``provider = 'easyweek'`` — Altegio shares these tables and one integer
    space for ``company_id``, so an unfiltered count would silently mix branches.

    The flags are labelled as belonging to THIS process rather than presented as
    system state. They are read from the ``altegio-api`` container's own
    environment, and the activation runbook recreates the workers — so right
    after an operator flips ``EASYWEEK_NOTIFICATIONS_ENABLED`` the workers are
    already sending while this page still says ``off``. Recreating the API
    container purely to make a status line agree would restart the live webhook
    endpoint, which is a worse trade than labelling the source. The counters
    below come from the database and are authoritative either way.
    """
    registry = configured_easyweek_locations()
    location_rows: list[list[str]] = []

    async with SessionLocal() as session:
        events = (
            await session.execute(
                text("""
                     SELECT status, COUNT(*) AS n
                     FROM easyweek_events
                     GROUP BY status
                     ORDER BY status
                     """)
            )
        ).fetchall()

        jobs = (
            await session.execute(
                text("""
                     SELECT job_type, status, COUNT(*) AS n
                     FROM message_jobs
                     WHERE provider = 'easyweek'
                     GROUP BY job_type, status
                     ORDER BY job_type, status
                     """)
            )
        ).fetchall()

        # `outbox_messages` has no provider column (deliberately — PR-5 does not
        # add one), so EasyWeek rows are reached through their job.
        sends = (
            await session.execute(
                text("""
                     SELECT o.template_code, o.status, COUNT(*) AS n
                     FROM outbox_messages o
                              JOIN message_jobs j ON j.id = o.job_id
                     WHERE j.provider = 'easyweek'
                     GROUP BY o.template_code, o.status
                     ORDER BY o.template_code, o.status
                     """)
            )
        ).fetchall()

        templates = (
            await session.execute(
                text("""
                     SELECT company_id, code, language, meta_template_name, is_active
                     FROM message_templates
                     WHERE provider = 'easyweek'
                     ORDER BY company_id, code
                     """)
            )
        ).fetchall()

        senders = (
            await session.execute(
                text("""
                     SELECT company_id, sender_code, phone_number_id, is_active
                     FROM whatsapp_senders
                     WHERE provider = 'easyweek'
                     ORDER BY company_id, sender_code
                     """)
            )
        ).fetchall()

        if registry.ready:
            for location in registry.locations.values():
                event_counts = (
                    await session.execute(
                        text("""
                             SELECT status, COUNT(*) AS n
                             FROM easyweek_events
                             WHERE payload -> 'location_id' = to_jsonb(CAST(:company_id AS INTEGER))
                             GROUP BY status
                             ORDER BY status
                             """),
                        {"company_id": location.company_id},
                    )
                ).fetchall()
                job_counts = (
                    await session.execute(
                        text("""
                             SELECT status, COUNT(*) AS n
                             FROM message_jobs
                             WHERE provider = 'easyweek' AND company_id = :company_id
                             GROUP BY status
                             ORDER BY status
                             """),
                        {"company_id": location.company_id},
                    )
                ).fetchall()
                event_summary = ", ".join(f"{row.status}={row.n}" for row in event_counts) or "—"
                job_summary = ", ".join(f"{row.status}={row.n}" for row in job_counts) or "—"
                location_rows.append(
                    [
                        str(location.company_id),
                        _esc(location.name),
                        _esc(event_summary),
                        _esc(job_summary),
                    ]
                )

    notifications_on = bool(getattr(settings, "easyweek_notifications_enabled", False))
    processing_on = bool(getattr(settings, "easyweek_processing_enabled", False))
    parts = [
        "<h4 class='mt-3'>EasyWeek locations</h4>",
        _metric_cards(
            [
                ("capture (api env)", "on" if getattr(settings, "easyweek_enabled", False) else "off", "secondary"),
                (
                    "processing (api env)",
                    "on" if processing_on else "off",
                    "success" if processing_on else "secondary",
                ),
                (
                    "notifications (api env)",
                    "on" if notifications_on else "off",
                    "success" if notifications_on else "secondary",
                ),
                (
                    "location registry (api env)",
                    f"{len(registry.locations)} locations" if registry.ready else "not ready",
                    "success" if registry.ready else "danger",
                ),
            ]
        ),
        "<p class='small text-muted'>Flags above are this API container's own environment, "
        "not the workers'. After flipping a flag the workers are recreated but this container "
        "is not, so a stale <code>off</code> here is expected — trust the counters below.</p>",
        "<h6 class='mt-3'>registry locations: events / jobs by status</h6>",
        _table(["company_id", "name", "events", "jobs"], location_rows),
        "<h6 class='mt-3'>easyweek_events by status</h6>",
        _table(["status", "count"], [[_esc(str(r.status)), str(r.n)] for r in events]),
        "<h6 class='mt-3'>message_jobs by type / status</h6>",
        _table(
            ["job_type", "status", "count"],
            [[_esc(str(r.job_type)), _esc(str(r.status)), str(r.n)] for r in jobs],
        ),
        "<h6 class='mt-3'>outbox_messages by template / status</h6>",
        _table(
            ["template_code", "status", "count"],
            [[_esc(str(r.template_code)), _esc(str(r.status)), str(r.n)] for r in sends],
        ),
        "<h6 class='mt-3'>seeded templates</h6>",
        _table(
            ["company_id", "code", "lang", "meta_template_name", "active"],
            [
                [
                    str(r.company_id),
                    _esc(str(r.code)),
                    _esc(str(r.language)),
                    _esc(str(r.meta_template_name or "—")),
                    "yes" if r.is_active else "no",
                ]
                for r in templates
            ],
        ),
        "<h6 class='mt-3'>seeded senders</h6>",
        _table(
            ["company_id", "sender_code", "phone_number_id", "active"],
            [
                [
                    str(r.company_id),
                    _esc(str(r.sender_code)),
                    _esc(str(r.phone_number_id)),
                    "yes" if r.is_active else "no",
                ]
                for r in senders
            ],
        ),
    ]
    return _page("EasyWeek", "\n".join(parts))


# ---------------------------------------------------------------------------
# /ops/optouts
# ---------------------------------------------------------------------------


@router.get("/optouts", response_class=HTMLResponse)
async def ops_optouts(request: Request) -> str:
    company_id = request.query_params.get("company_id", "")
    phone = request.query_params.get("phone_e164", "")
    period = request.query_params.get("period", "")
    from_dt_raw = request.query_params.get("from_dt", "")
    to_dt_raw = request.query_params.get("to_dt", "")
    tz = _local_tz()

    async with SessionLocal() as session:
        # NOTE: `filters` contains only hardcoded SQL clauses;
        # user input is passed exclusively via bound `params`.
        filters = ["c.wa_opted_out = true"]
        params: dict[str, Any] = {}

        if company_id:
            filters.append("c.company_id = :company_id")
            params["company_id"] = int(company_id)
        if phone:
            phone_digits = re.sub(r"\D", "", phone.strip())
            if phone_digits:
                filters.append(
                    "(replace(c.phone_e164, '+', '') ILIKE :phone_pattern "
                    "OR :phone_digits ILIKE '%' || replace(c.phone_e164, '+', '') || '%')"
                )
                params["phone_pattern"] = f"%{phone_digits}%"
                params["phone_digits"] = phone_digits

        now = datetime.now(timezone.utc)
        if period == "today":
            params["from_dt"] = now.replace(hour=0, minute=0, second=0, microsecond=0)
            params["to_dt"] = now
            filters.append("c.wa_opted_out_at >= :from_dt AND c.wa_opted_out_at < :to_dt")
        elif period == "7d":
            params["from_dt"] = now - timedelta(days=7)
            params["to_dt"] = now
            filters.append("c.wa_opted_out_at >= :from_dt AND c.wa_opted_out_at < :to_dt")
        elif from_dt_raw and to_dt_raw:
            try:
                params["from_dt"] = datetime.fromisoformat(from_dt_raw).replace(tzinfo=timezone.utc)
                params["to_dt"] = datetime.fromisoformat(to_dt_raw).replace(tzinfo=timezone.utc)
                filters.append("c.wa_opted_out_at >= :from_dt AND c.wa_opted_out_at < :to_dt")
            except ValueError:
                pass

        where = " AND ".join(filters)
        rows_q = await session.execute(
            text(f"""
                SELECT * FROM (
                  SELECT DISTINCT ON (c.company_id, c.phone_e164)
                    c.id, c.company_id, c.display_name, c.phone_e164,
                    c.wa_opted_out_at, c.wa_opt_out_reason,
                    -- last STOP command event
                    (
                      SELECT we.id
                      FROM whatsapp_events we
                      WHERE
                        upper(trim(
                          we.payload #>> '{{entry,0,changes,0,value,messages,0,text,body}}'
                        )) = 'STOP'
                        AND we.payload #>> '{{entry,0,changes,0,value,messages,0,from}}'
                            LIKE '%' || replace(c.phone_e164, '+', '') || '%'
                      ORDER BY we.received_at DESC
                      LIMIT 1
                    ) AS last_stop_event_id
                  FROM clients c
                  WHERE {where}
                  ORDER BY c.company_id, c.phone_e164, c.wa_opted_out_at DESC NULLS LAST
                ) sub
                ORDER BY sub.wa_opted_out_at DESC NULLS LAST
                LIMIT 200
            """),
            params,
        )
        rows = rows_q.fetchall()

        # Counts per company
        counts_q = await session.execute(
            text("""
                 SELECT company_id, COUNT(*) AS cnt
                 FROM clients
                 WHERE wa_opted_out = true
                 GROUP BY company_id
                 """)
        )
        counts = counts_q.fetchall()

    counts_html = '<ul class="list-inline">'
    for cnt in counts:
        cname = COMPANIES.get(cnt.company_id, str(cnt.company_id))
        counts_html += f'<li class="list-inline-item"><span class="badge bg-danger">{cname}: {cnt.cnt}</span></li>'
    counts_html += "</ul>"

    form = _filter_form(
        "/ops/optouts",
        [
            ("company_id", "Company", "select:758285,1271200", company_id),
            ("phone_e164", "Phone", "text", phone),
            ("period", "Period", "select:,today,7d", period),
        ],
    )

    cols = [
        "ID",
        "Company",
        "Name",
        "Phone",
        "Opted Out At",
        "Reason",
        "Last STOP Event",
    ]
    table_rows = []
    for r in rows:
        company_name = COMPANIES.get(r.company_id, str(r.company_id))
        stop_link = ""
        if r.last_stop_event_id:
            stop_link = f'<a href="/ops/whatsapp/inbox">#{r.last_stop_event_id}</a>'
        table_rows.append(
            [
                str(r.id),
                _esc(company_name),
                _esc(r.display_name or ""),
                _esc(r.phone_e164 or ""),
                _esc(_fmt_dt(r.wa_opted_out_at, tz)),
                _esc(r.wa_opt_out_reason or ""),
                stop_link,
            ]
        )

    body = f"""
<h4>🚫 Opt-outs</h4>
{counts_html}
{form}
<p class="text-muted small">Showing {len(rows)} opted-out clients</p>
{_table(cols, table_rows)}
"""
    return _page("Opt-outs", body)


# ---------------------------------------------------------------------------
# /ops/monitoring
# ---------------------------------------------------------------------------


@router.get("/monitoring", response_class=HTMLResponse)
async def ops_monitoring() -> str:
    tz = _local_tz()
    now = datetime.now(timezone.utc)
    window_24h = now - timedelta(hours=24)
    window_1h = now - timedelta(hours=1)
    window_15m = now - timedelta(minutes=15)
    window_5m = now - timedelta(minutes=5)
    stuck_threshold = timedelta(minutes=settings.ops_stuck_minutes)

    async with SessionLocal() as session:
        # --- Webhook Ingress ---
        ingress_q = await session.execute(
            text("""
                 SELECT MAX(received_at)                            AS last_altegio,
                        COUNT(*) FILTER (WHERE received_at >= :w5)  AS altegio_5m,
                        COUNT(*) FILTER (WHERE received_at >= :w15) AS altegio_15m,
                        COUNT(*) FILTER (WHERE received_at >= :w1h) AS altegio_1h
                 FROM altegio_events
                 """),
            {"w5": window_5m, "w15": window_15m, "w1h": window_1h},
        )
        altegio_ing = ingress_q.fetchone()

        wa_ingress_q = await session.execute(
            text("""
                 SELECT MAX(received_at) AS last_wa,
                        COUNT(*) FILTER (
                            WHERE received_at >= :w5 AND status != 'ignored'
                            )            AS wa_5m,
                        COUNT(*) FILTER (
                            WHERE received_at >= :w5 AND status = 'ignored'
                            )            AS wa_ignored_5m,
                        COUNT(*) FILTER (
                            WHERE received_at >= :w15 AND status != 'ignored'
                            )            AS wa_15m,
                        COUNT(*) FILTER (
                            WHERE received_at >= :w15 AND status = 'ignored'
                            )            AS wa_ignored_15m,
                        COUNT(*) FILTER (
                            WHERE received_at >= :w1h AND status != 'ignored'
                            )            AS wa_1h,
                        COUNT(*) FILTER (
                            WHERE received_at >= :w1h AND status = 'ignored'
                            )            AS wa_ignored_1h
                 FROM whatsapp_events
                 """),
            {"w5": window_5m, "w15": window_15m, "w1h": window_1h},
        )
        wa_ing = wa_ingress_q.fetchone()

        # Chatwoot-specific ingress metrics
        cw_ingress_q = await session.execute(
            text("""
                 SELECT MAX(received_at)                            AS last_cw,
                        COUNT(*) FILTER (WHERE received_at >= :w5)  AS cw_5m,
                        COUNT(*) FILTER (WHERE received_at >= :w15) AS cw_15m,
                        COUNT(*) FILTER (WHERE received_at >= :w1h) AS cw_1h
                 FROM whatsapp_events
                 WHERE chatwoot_conversation_id IS NOT NULL
                 """),
            {"w5": window_5m, "w15": window_15m, "w1h": window_1h},
        )
        cw_ing = cw_ingress_q.fetchone()

        # --- Queue Health ---
        queue_q = await session.execute(
            text("""
                 SELECT company_id,
                        COUNT(*) FILTER (WHERE status = 'queued')     AS queued_cnt,
                        COUNT(*) FILTER (WHERE status = 'processing') AS proc_cnt,
                        COUNT(*) FILTER (
                            WHERE status = 'failed' AND updated_at >= :w24h
                            )                                         AS failed_24h,
                        COUNT(*) FILTER (
                            WHERE status = 'processing'
                                AND locked_at < :stuck_ts
                            )                                         AS stuck_cnt
                 FROM message_jobs
                 GROUP BY company_id
                 ORDER BY company_id
                 """),
            {
                "w24h": window_24h,
                "stuck_ts": now - stuck_threshold,
            },
        )
        queue_rows = queue_q.fetchall()

        queue_total_q = await session.execute(
            text("""
                 SELECT COUNT(*) FILTER (WHERE status = 'queued')     AS queued_cnt,
                        COUNT(*) FILTER (WHERE status = 'processing') AS proc_cnt,
                        COUNT(*) FILTER (
                            WHERE status = 'failed' AND updated_at >= :w24h
                            )                                         AS failed_24h,
                        COUNT(*) FILTER (
                            WHERE status = 'processing'
                                AND locked_at < :stuck_ts
                            )                                         AS stuck_cnt
                 FROM message_jobs
                 """),
            {
                "w24h": window_24h,
                "stuck_ts": now - stuck_threshold,
            },
        )
        qt = queue_total_q.fetchone()

        # --- Outbox Health ---
        outbox_q = await session.execute(
            text("""
                 SELECT COUNT(*) FILTER (WHERE status = 'sent')   AS sent_cnt,
                        COUNT(*) FILTER (WHERE status = 'failed') AS failed_cnt,
                        COUNT(*)                                  AS total_cnt
                 FROM outbox_messages
                 WHERE created_at >= :w24h
                 """),
            {"w24h": window_24h},
        )
        ob = outbox_q.fetchone()

        # Top outbox errors
        top_errors_q = await session.execute(
            text("""
                 SELECT COALESCE(error, 'unknown') AS err,
                        COUNT(*)                   AS cnt
                 FROM outbox_messages
                 WHERE status = 'failed'
                   AND created_at >= :w24h
                 GROUP BY err
                 ORDER BY cnt DESC
                 LIMIT 5
                 """),
            {"w24h": window_24h},
        )
        top_errors = top_errors_q.fetchall()

        # Top WA delivery errors
        wa_errors_q = await session.execute(
            text("""
                 SELECT payload #>>
                        '{entry,0,changes,0,value,statuses,0,errors,0,code}' AS err_code,
                        COUNT(*)                                             AS cnt
                 FROM whatsapp_events
                 WHERE received_at >= :w24h
                   AND payload #>>
                       '{entry,0,changes,0,value,statuses,0,status}' = 'failed'
                 GROUP BY err_code
                 ORDER BY cnt DESC
                 LIMIT 5
                 """),
            {"w24h": window_24h},
        )
        wa_errors = wa_errors_q.fetchall()

        # --- Opt-out stats ---
        optout_q = await session.execute(
            text("""
                 SELECT company_id, COUNT(*) AS cnt
                 FROM clients
                 WHERE wa_opted_out = true
                 GROUP BY company_id
                 ORDER BY company_id
                 """)
        )
        optout_rows = optout_q.fetchall()

        # Last STOP/START events
        last_cmds_q = await session.execute(
            text("""
                 SELECT we.id,
                        we.received_at,
                        we.status,
                        upper(trim(
                                we.payload #>>
                                '{entry,0,changes,0,value,messages,0,text,body}'
                              ))                                    AS cmd,
                        we.payload #>>
                        '{entry,0,changes,0,value,messages,0,from}' AS wa_from
                 FROM whatsapp_events we
                 WHERE upper(trim(
                         we.payload #>>
                         '{entry,0,changes,0,value,messages,0,text,body}'
                             )) IN ('STOP', 'START')
                 ORDER BY we.received_at DESC
                 LIMIT 20
                 """)
        )
        last_cmds = last_cmds_q.fetchall()

        # --- Queue breakdown by job type ---
        queue_by_type_q = await session.execute(
            text("""
                 SELECT job_type,
                        COUNT(*) FILTER (WHERE status = 'queued')     AS queued_cnt,
                        COUNT(*) FILTER (WHERE status = 'processing') AS proc_cnt,
                        COUNT(*) FILTER (
                            WHERE status = 'failed' AND updated_at >= :w24h
                            )                                         AS failed_24h
                 FROM message_jobs
                 GROUP BY job_type
                 ORDER BY queued_cnt DESC, job_type
                 """),
            {"w24h": window_24h},
        )
        queue_by_type = queue_by_type_q.fetchall()

        # --- Scheduled Reminders (next 15 min) ---
        next_15m = now + timedelta(minutes=15)
        scheduled_q = await session.execute(
            text("""
                 SELECT job_type,
                        COUNT(*)    AS cnt,
                        MIN(run_at) AS next_run
                 FROM message_jobs
                 WHERE status = 'queued'
                   AND run_at >= :now
                   AND run_at <= :next_15m
                 GROUP BY job_type
                 ORDER BY next_run
                 """),
            {"now": now, "next_15m": next_15m},
        )
        scheduled_rows = scheduled_q.fetchall()

        # --- Outbox status distribution (24h) ---
        outbox_status_q = await session.execute(
            text("""
                 SELECT status, COUNT(*) AS cnt
                 FROM outbox_messages
                 WHERE created_at >= :w24h
                 GROUP BY status
                 ORDER BY cnt DESC
                 """),
            {"w24h": window_24h},
        )
        outbox_status_rows = outbox_status_q.fetchall()

        # Outbox throughput (last 1h)
        outbox_speed_q = await session.execute(
            text("""
                 SELECT COUNT(*) AS sent_1h
                 FROM outbox_messages
                 WHERE status IN ('sent', 'delivered', 'read')
                   AND sent_at >= :w1h
                 """),
            {"w1h": window_1h},
        )
        ob_speed = outbox_speed_q.fetchone()

        # --- Upcoming Reminders (next 24h and 7d) ---
        upcoming_reminders_q = await session.execute(
            text("""
                 SELECT company_id,
                        job_type,
                        COUNT(*) FILTER (
                            WHERE run_at >= :now AND run_at < :next_24h
                            ) AS next_24h_cnt,
                        COUNT(*) FILTER (
                            WHERE run_at >= :now AND run_at < :next_7d
                            ) AS next_7d_cnt
                 FROM message_jobs
                 WHERE status = 'queued'
                   AND job_type IN ('reminder_24h', 'reminder_2h')
                 GROUP BY company_id, job_type
                 ORDER BY company_id, job_type
                 """),
            {
                "now": now,
                "next_24h": now + timedelta(hours=24),
                "next_7d": now + timedelta(days=7),
            },
        )
        upcoming_reminder_rows = upcoming_reminders_q.fetchall()

        # --- Missing Reminders ---
        # reminder_24h: records with starts_at in [now+24h, now+8d]
        # without a queued/done reminder_24h job
        missing_24h_q = await session.execute(
            text("""
                 SELECT r.company_id, COUNT(*) AS missing_cnt
                 FROM records r
                 WHERE r.starts_at >= :h24
                   AND r.starts_at < :d8
                   AND r.is_deleted = false
                   AND r.client_id IS NOT NULL
                   AND NOT EXISTS (SELECT 1
                                   FROM message_jobs mj
                                   WHERE mj.record_id = r.id
                                     AND mj.job_type = 'reminder_24h'
                                     AND mj.status IN ('queued', 'done', 'processing'))
                 GROUP BY r.company_id
                 ORDER BY r.company_id
                 """),
            {
                "h24": now + timedelta(hours=24),
                "d8": now + timedelta(days=8),
            },
        )
        missing_24h_rows = missing_24h_q.fetchall()

        # reminder_2h: records with starts_at in [now+2h, now+26h]
        # without a queued/done reminder_2h job
        missing_2h_q = await session.execute(
            text("""
                 SELECT r.company_id, COUNT(*) AS missing_cnt
                 FROM records r
                 WHERE r.starts_at >= :h2
                   AND r.starts_at < :h26
                   AND r.is_deleted = false
                   AND r.client_id IS NOT NULL
                   AND NOT EXISTS (SELECT 1
                                   FROM message_jobs mj
                                   WHERE mj.record_id = r.id
                                     AND mj.job_type = 'reminder_2h'
                                     AND mj.status IN ('queued', 'done', 'processing'))
                 GROUP BY r.company_id
                 ORDER BY r.company_id
                 """),
            {
                "h2": now + timedelta(hours=2),
                "h26": now + timedelta(hours=26),
            },
        )
        missing_2h_rows = missing_2h_q.fetchall()

        # --- Opt-out Impact ---
        optout_impact_q = await session.execute(
            text("""
                 SELECT mj.company_id, COUNT(*) AS optout_queued_cnt
                 FROM message_jobs mj
                          JOIN clients c ON c.id = mj.client_id
                 WHERE mj.status = 'queued'
                   AND mj.job_type = ANY (
                     ARRAY ['review_3d','repeat_10d','comeback_3d',
                         'newsletter_new_clients_monthly']
                     )
                   AND c.wa_opted_out = true
                 GROUP BY mj.company_id
                 ORDER BY mj.company_id
                 """),
        )
        optout_impact_rows = optout_impact_q.fetchall()

        # --- Problematic tasks ---
        overdue_q = await session.execute(
            text("""
                 SELECT COUNT(*) AS overdue_cnt
                 FROM message_jobs
                 WHERE status = 'queued'
                   AND run_at < :now
                 """),
            {"now": now},
        )
        overdue_row = overdue_q.fetchone()

        locked_q = await session.execute(
            text("""
                 SELECT COUNT(*) AS locked_cnt
                 FROM message_jobs
                 WHERE locked_at IS NOT NULL
                   AND status = 'queued'
                 """)
        )
        locked_row = locked_q.fetchone()

        no_outbox_q = await session.execute(
            text("""
                 SELECT COUNT(*) AS no_outbox_cnt
                 FROM message_jobs mj
                 WHERE mj.status = 'done'
                   AND mj.updated_at >= :w24h
                   AND NOT EXISTS (SELECT 1
                                   FROM outbox_messages om
                                   WHERE om.job_id = mj.id)
                 """),
            {"w24h": window_24h},
        )
        no_outbox_row = no_outbox_q.fetchone()

    # ---- Build HTML ----

    # 1) API Health
    health_html = f"""
<div class="card mb-3 border-success">
  <div class="card-header">🟢 API Health</div>
  <div class="card-body">
    <p class="mb-1"><strong>Status:</strong> Running ✓</p>
    <p class="mb-0 text-muted small">Current time (UTC): {now.strftime("%Y-%m-%d %H:%M:%S")}</p>
  </div>
</div>
"""

    # 2) Webhook Ingress
    altegio_last = altegio_ing.last_altegio
    wa_last = wa_ing.last_wa
    altegio_warn = altegio_last is None or (now - altegio_last.replace(tzinfo=timezone.utc)).total_seconds() > 15 * 60
    wa_warn = wa_last is None or (now - wa_last.replace(tzinfo=timezone.utc)).total_seconds() > 15 * 60

    from altegio_bot.settings import settings as _settings

    cw_enabled = _settings.chatwoot_enabled
    cw_last = cw_ing.last_cw if cw_ing else None

    cw_row_html = ""
    if cw_enabled:
        cw_warn = cw_last is None or (now - cw_last.replace(tzinfo=timezone.utc)).total_seconds() > 15 * 60
        cw_row_html = (
            f'<tr class="{"warn" if cw_warn else ""}">'
            f"<td>Chatwoot</td>"
            f"<td>{_esc(_fmt_dt(cw_last, tz))} ({_esc(_ago(cw_last))})</td>"
            f"<td>{cw_ing.cw_5m if cw_ing else 0}</td>"
            f"<td>{cw_ing.cw_15m if cw_ing else 0}</td>"
            f"<td>{cw_ing.cw_1h if cw_ing else 0}</td>"
            f"</tr>"
        )

    ingress_html = f"""
<div class="card mb-3 {"border-warning" if altegio_warn or wa_warn else "border-success"}">
  <div class="card-header">📡 Webhook Ingress</div>
  <div class="card-body">
    <table class="table table-sm mb-0">
      <thead><tr>
        <th>Source</th><th>Last Event</th>
        <th>5m</th><th>15m</th><th>1h</th>
      </tr></thead>
      <tbody>
        <tr class="{"warn" if altegio_warn else ""}">
          <td>Altegio</td>
          <td>{_esc(_fmt_dt(altegio_last, tz))} ({_esc(_ago(altegio_last))})</td>
          <td>{altegio_ing.altegio_5m}</td>
          <td>{altegio_ing.altegio_15m}</td>
          <td>{altegio_ing.altegio_1h}</td>
        </tr>
        <tr class="{"warn" if wa_warn else ""}">
          <td>WhatsApp</td>
          <td>{_esc(_fmt_dt(wa_last, tz))} ({_esc(_ago(wa_last))})</td>
          <td>{wa_ing.wa_5m} (+{wa_ing.wa_ignored_5m} ign)</td>
          <td>{wa_ing.wa_15m} (+{wa_ing.wa_ignored_15m} ign)</td>
          <td>{wa_ing.wa_1h} (+{wa_ing.wa_ignored_1h} ign)</td>
        </tr>
        {cw_row_html}
      </tbody>
    </table>
  </div>
</div>
"""

    # 3) Queue Health
    total_stuck = qt.stuck_cnt or 0
    queue_border = "border-danger" if total_stuck > 0 or (qt.failed_24h or 0) > 0 else "border-success"
    queue_rows_html = ""
    for qr in queue_rows:
        cname = COMPANIES.get(qr.company_id, str(qr.company_id))
        queue_rows_html += (
            f"<tr>"
            f"<td>{_esc(cname)}</td>"
            f"<td>{qr.queued_cnt}</td>"
            f"<td>{qr.proc_cnt}</td>"
            f"<td>{qr.failed_24h}</td>"
            f'<td class="{"text-danger fw-bold" if qr.stuck_cnt > 0 else ""}">'
            f"{qr.stuck_cnt}</td>"
            f"</tr>"
        )
    queue_html = f"""
<div class="card mb-3 {queue_border}">
  <div class="card-header">📋 Queue Health (24h)</div>
  <div class="card-body">
    <table class="table table-sm mb-0">
      <thead><tr>
        <th>Company</th><th>Queued</th><th>Processing</th>
        <th>Failed (24h)</th><th>Stuck</th>
      </tr></thead>
      <tbody>
        {queue_rows_html}
        <tr class="table-secondary fw-bold">
          <td>TOTAL</td>
          <td>{qt.queued_cnt}</td><td>{qt.proc_cnt}</td>
          <td>{qt.failed_24h}</td>
          <td class="{"text-danger" if total_stuck > 0 else ""}">{total_stuck}</td>
        </tr>
      </tbody>
    </table>
  </div>
</div>
"""

    # 3b) Queue breakdown by job type
    queue_by_type_html = ""
    for qt_row in queue_by_type:
        queue_by_type_html += (
            f"<tr>"
            f"<td>{_esc(qt_row.job_type)}</td>"
            f"<td>{qt_row.queued_cnt}</td>"
            f"<td>{qt_row.proc_cnt}</td>"
            f"<td>{qt_row.failed_24h}</td>"
            f"</tr>"
        )
    queue_by_type_section = f"""
<div class="card mb-3">
  <div class="card-header">📊 Queue by Job Type</div>
  <div class="card-body">
    <table class="table table-sm mb-0">
      <thead><tr>
        <th>Job Type</th><th>Queued</th><th>Processing</th><th>Failed (24h)</th>
      </tr></thead>
      <tbody>
        {queue_by_type_html or '<tr><td colspan="4" class="text-muted">No jobs</td></tr>'}
      </tbody>
    </table>
  </div>
</div>
"""

    # 3c) Scheduled Reminders (next 15 min)
    scheduled_html = ""
    for sr in scheduled_rows:
        next_run_str = _fmt_dt(sr.next_run, tz)
        scheduled_html += f"<tr><td>{_esc(sr.job_type)}</td><td>{sr.cnt}</td><td>{_esc(next_run_str)}</td></tr>"
    scheduled_section = f"""
<div class="card mb-3">
  <div class="card-header">⏰ Scheduled Reminders (next 15 min)</div>
  <div class="card-body">
    <table class="table table-sm mb-0">
      <thead><tr>
        <th>Job Type</th><th>Count</th><th>Next Run</th>
      </tr></thead>
      <tbody>
        {
        scheduled_html
        or ('<tr><td colspan="3" class="text-muted">No reminders scheduled in the next 15 minutes</td></tr>')
    }
      </tbody>
    </table>
  </div>
</div>
"""

    # 3d) Upcoming reminders (next 24h / 7d)
    upcoming_rem_html = ""
    for ur in upcoming_reminder_rows:
        cname = COMPANIES.get(ur.company_id, str(ur.company_id))
        upcoming_rem_html += (
            f"<tr>"
            f"<td>{_esc(cname)}</td>"
            f"<td>{_esc(ur.job_type)}</td>"
            f"<td>{ur.next_24h_cnt}</td>"
            f"<td>{ur.next_7d_cnt}</td>"
            f"</tr>"
        )
    upcoming_reminders_section = f"""
<div class="card mb-3">
  <div class="card-header">🔔 Upcoming Reminders</div>
  <div class="card-body">
    <table class="table table-sm mb-0">
      <thead><tr>
        <th>Company</th><th>Job Type</th><th>Next 24h</th><th>Next 7d</th>
      </tr></thead>
      <tbody>
        {upcoming_rem_html or '<tr><td colspan="4" class="text-muted">No upcoming reminders</td></tr>'}
      </tbody>
    </table>
    <p class="mb-0 mt-1">
      <a href="/ops/queue?view=upcoming_7d&job_type=reminder_24h" class="small">
        → View reminder_24h queue
      </a>
      &nbsp;·&nbsp;
      <a href="/ops/queue?view=upcoming_7d&job_type=reminder_2h" class="small">
        → View reminder_2h queue
      </a>
    </p>
  </div>
</div>
"""

    # 3e) Missing reminders
    missing_24h_by_company: dict[int, int] = {r.company_id: r.missing_cnt for r in missing_24h_rows}
    missing_2h_by_company: dict[int, int] = {r.company_id: r.missing_cnt for r in missing_2h_rows}
    all_company_ids = sorted(set(missing_24h_by_company) | set(missing_2h_by_company))
    missing_rem_html = ""
    for cid in all_company_ids:
        cname = COMPANIES.get(cid, str(cid))
        m24 = missing_24h_by_company.get(cid, 0)
        m2 = missing_2h_by_company.get(cid, 0)
        cls24 = "text-danger fw-bold" if m24 > 0 else "text-success"
        cls2 = "text-danger fw-bold" if m2 > 0 else "text-success"
        missing_rem_html += f'<tr><td>{_esc(cname)}</td><td class="{cls24}">{m24}</td><td class="{cls2}">{m2}</td></tr>'
    total_missing_24h = sum(missing_24h_by_company.values())
    total_missing_2h = sum(missing_2h_by_company.values())
    missing_border = "border-danger" if (total_missing_24h > 0 or total_missing_2h > 0) else "border-success"
    missing_reminders_section = f"""
<div class="card mb-3 {missing_border}">
  <div class="card-header">⚠️ Missing Reminders</div>
  <div class="card-body">
    <p class="small text-muted mb-1">
      reminder_24h: records with appointment in 24h–8d without a reminder job.
      reminder_2h: records with appointment in 2h–26h (next 24h window) without a reminder job.
    </p>
    <table class="table table-sm mb-0">
      <thead><tr>
        <th>Company</th>
        <th>Missing reminder_24h (24h–8d)</th>
        <th>Missing reminder_2h (2h–26h)</th>
      </tr></thead>
      <tbody>
        {missing_rem_html or '<tr><td colspan="3" class="text-success">No missing reminders ✓</td></tr>'}
      </tbody>
    </table>
  </div>
</div>
"""

    # 3f) Opt-out impact
    optout_impact_html = ""
    total_impact = 0
    for oi in optout_impact_rows:
        cname = COMPANIES.get(oi.company_id, str(oi.company_id))
        optout_impact_html += (
            f'<li class="list-group-item d-flex justify-content-between align-items-center">'
            f"{_esc(cname)}"
            f'<span class="badge bg-danger rounded-pill">{oi.optout_queued_cnt}</span>'
            f"</li>"
        )
        total_impact += oi.optout_queued_cnt
    optout_impact_border = "border-danger" if total_impact > 0 else "border-success"
    impact_note = (
        '<div class="alert alert-danger mb-2 py-1 small">'
        f"⚠️ {total_impact} queued marketing job(s) for opted-out clients!"
        "</div>"
        if total_impact > 0
        else ""
    )
    optout_impact_section = f"""
<div class="card mb-3 {optout_impact_border}">
  <div class="card-header">🚫 Opt-out Impact (queued marketing jobs)</div>
  <div class="card-body">
    {impact_note}
    <ul class="list-group list-group-flush">
      {
        optout_impact_html
        or '<li class="list-group-item text-success">No marketing jobs queued for opted-out clients ✓</li>'
    }
    </ul>
    <p class="small text-muted mt-1 mb-0">
      Affected job types: review_3d, repeat_10d, comeback_3d, newsletter_new_clients_monthly
    </p>
  </div>
</div>
"""

    # 4) Outbox Health
    ob_total = ob.total_cnt or 0
    ob_sent = ob.sent_cnt or 0
    ob_failed = ob.failed_cnt or 0
    fail_rate = round(ob_failed / ob_total * 100, 1) if ob_total > 0 else 0.0
    ob_warn = ob_failed > settings.ops_failed_warning_threshold
    ob_border = "border-danger" if ob_warn else "border-success"

    top_errors_html = ""
    for e in top_errors:
        top_errors_html += (
            f'<li class="list-group-item d-flex justify-content-between">'
            f'<span class="text-danger small">{_esc(e.err[:80])}</span>'
            f'<span class="badge bg-danger">{e.cnt}</span>'
            f"</li>"
        )

    wa_errors_html = ""
    for e in wa_errors:
        wa_errors_html += (
            f'<li class="list-group-item d-flex justify-content-between">'
            f'<span class="text-danger small">{_esc(e.err_code or "unknown")}</span>'
            f'<span class="badge bg-warning text-dark">{e.cnt}</span>'
            f"</li>"
        )

    _STATUS_BADGE_COLORS = {
        "queued": "secondary",
        "sending": "primary",
        "sent": "success",
        "delivered": "success",
        "read": "info",
        "failed": "danger",
    }
    outbox_status_html = ""
    for row in outbox_status_rows:
        color = _STATUS_BADGE_COLORS.get(row.status, "secondary")
        outbox_status_html += (
            f'<li class="list-group-item d-flex justify-content-between align-items-center">'
            f"{_esc(row.status)}"
            f'<span class="badge bg-{color} rounded-pill">{row.cnt}</span>'
            f"</li>"
        )

    ob_sent_1h = ob_speed.sent_1h if ob_speed else 0

    outbox_html = f"""
<div class="card mb-3 {ob_border}">
  <div class="card-header">📨 Outbox Health (24h)</div>
  <div class="card-body">
    <div class="row g-2 mb-2">
      <div class="col-auto">
        <span class="badge bg-success fs-6">Sent: {ob_sent}</span>
      </div>
      <div class="col-auto">
        <span class="badge bg-danger fs-6">Failed: {ob_failed}</span>
      </div>
      <div class="col-auto">
        <span class="badge bg-secondary fs-6">Total: {ob_total}</span>
      </div>
      <div class="col-auto">
        <span class="badge bg-{"danger" if ob_warn else "info"} fs-6">
          Fail rate: {fail_rate}%
        </span>
      </div>
      <div class="col-auto">
        <span class="badge bg-primary fs-6">Throughput (1h): {ob_sent_1h}</span>
      </div>
    </div>
    <div class="row g-3">
      <div class="col-md-4">
        <p class="fw-bold mb-1">Status Distribution (24h)</p>
        <ul class="list-group list-group-flush">
          {outbox_status_html or '<li class="list-group-item text-muted">No messages</li>'}
        </ul>
      </div>
      <div class="col-md-4">
        <p class="fw-bold mb-1">Top Outbox Errors</p>
        <ul class="list-group list-group-flush">
          {top_errors_html or '<li class="list-group-item text-muted">None</li>'}
        </ul>
      </div>
      <div class="col-md-4">
        <p class="fw-bold mb-1">Top WA Delivery Errors</p>
        <ul class="list-group list-group-flush">
          {wa_errors_html or '<li class="list-group-item text-muted">None</li>'}
        </ul>
      </div>
    </div>
  </div>
</div>
"""

    # 5) Opt-out
    optout_rows_html = ""
    for o in optout_rows:
        cname = COMPANIES.get(o.company_id, str(o.company_id))
        optout_rows_html += (
            f'<li class="list-inline-item"><span class="badge bg-danger">{_esc(cname)}: {o.cnt}</span></li>'
        )

    last_cmds_rows = []
    for cmd in last_cmds:
        badge = (
            '<span class="badge bg-danger">STOP</span>'
            if cmd.cmd == "STOP"
            else '<span class="badge bg-success">START</span>'
        )
        last_cmds_rows.append(
            [
                str(cmd.id),
                _esc(_fmt_dt(cmd.received_at, tz)),
                _esc(cmd.wa_from or ""),
                badge,
                _status_badge(cmd.status),
            ]
        )

    optout_html = f"""
<div class="card mb-3">
  <div class="card-header">🚫 Opt-out Summary</div>
  <div class="card-body">
    <p>
      <strong>Opted out:</strong>
      <ul class="list-inline mb-1">
        {optout_rows_html or '<li class="list-inline-item text-muted">None</li>'}
      </ul>
    </p>
    <p><a href="/ops/optouts">→ View all opt-outs</a></p>
    <h6>Last 20 STOP/START Events</h6>
    {
        _table(["ID", "Received At", "From", "Cmd", "Status"], last_cmds_rows)
        if last_cmds_rows
        else '<p class="text-muted">No commands yet.</p>'
    }
  </div>
</div>
"""

    # 6) Problematic tasks
    overdue_cnt = overdue_row.overdue_cnt if overdue_row else 0
    locked_cnt = locked_row.locked_cnt if locked_row else 0
    no_outbox_cnt = no_outbox_row.no_outbox_cnt if no_outbox_row else 0
    problems_border = "border-danger" if overdue_cnt > 0 or locked_cnt > 0 else "border-success"
    overdue_cls = "bg-danger" if overdue_cnt > 0 else "bg-success"
    locked_cls = "bg-danger" if locked_cnt > 0 else "bg-success"
    no_outbox_cls = "bg-warning text-dark" if no_outbox_cnt > 0 else "bg-success"
    problems_html = f"""
<div class="card mb-3 {problems_border}">
  <div class="card-header">🔍 Problematic Tasks</div>
  <div class="card-body">
    <div class="row g-3">
      <div class="col-auto">
        <span class="badge {overdue_cls} fs-6">
          Overdue (queued past run_at): {overdue_cnt}
        </span>
      </div>
      <div class="col-auto">
        <span class="badge {locked_cls} fs-6">
          Locked (queued + locked_at set): {locked_cnt}
        </span>
      </div>
      <div class="col-auto">
        <span class="badge {no_outbox_cls} fs-6">
          Done without outbox (24h): {no_outbox_cnt}
        </span>
      </div>
    </div>
  </div>
</div>
"""

    warnings = []
    if altegio_warn:
        _al_ts = (
            altegio_last.replace(tzinfo=timezone.utc).astimezone(tz).strftime("%Y-%m-%d %H:%M") if altegio_last else "—"
        )
        warnings.append(f"⚠️ Last Altegio webhook > 15 minutes ago at {_al_ts}")
    if wa_warn:
        _wa_ts = wa_last.replace(tzinfo=timezone.utc).astimezone(tz).strftime("%Y-%m-%d %H:%M") if wa_last else "—"
        warnings.append(f"⚠️ Last WhatsApp webhook > 15 minutes ago at {_wa_ts}")
    if total_stuck > 0:
        warnings.append(f"⚠️ {total_stuck} stuck processing job(s)")
    if ob_warn:
        warnings.append(
            f"⚠️ {ob_failed} failed outbox messages in last 24h (threshold: {settings.ops_failed_warning_threshold})"
        )
    if overdue_cnt > 0:
        warnings.append(f"⚠️ {overdue_cnt} overdue queued job(s) past their run_at")
    if locked_cnt > 0:
        warnings.append(f"⚠️ {locked_cnt} job(s) locked but still in queued status")
    if total_missing_24h > 0:
        warnings.append(f"⚠️ {total_missing_24h} record(s) missing reminder_24h job")
    if total_missing_2h > 0:
        warnings.append(f"⚠️ {total_missing_2h} record(s) missing reminder_2h job")
    if total_impact > 0:
        warnings.append(f"⚠️ {total_impact} queued marketing job(s) for opted-out clients")

    warnings_html = ""
    if warnings:
        items = "".join(f"<li>{w}</li>" for w in warnings)
        warnings_html = f'<div class="alert alert-warning"><ul class="mb-0">{items}</ul></div>'

    body = f"""
<h4>📊 Monitoring</h4>
<p class="text-muted small">
  Refreshed: {now.strftime("%Y-%m-%d %H:%M:%S UTC")} /
  {now.astimezone(tz).strftime("%Y-%m-%d %H:%M")} local
  &nbsp;·&nbsp;
  <a href="/ops/monitoring">🔄 Refresh</a>
</p>
{warnings_html}
{health_html}
{ingress_html}
{queue_html}
{queue_by_type_section}
{scheduled_section}
{upcoming_reminders_section}
{missing_reminders_section}
{optout_impact_section}
{outbox_html}
{problems_html}
{optout_html}
"""
    return _page("Monitoring", body)


# ---------------------------------------------------------------------------
# Campaign helpers
# ---------------------------------------------------------------------------


def _campaign_status_badge(status: str | None) -> str:
    if not status:
        return ""
    colors = {
        "running": "primary",
        "completed": "success",
        "failed": "danger",
        "queued": "secondary",
        "paused": "warning",
        "discarded": "light",
        "deleted": "dark",
    }
    color = colors.get(status, "secondary")
    return f'<span class="badge bg-{color} text-dark">{_esc(status)}</span>'


def _campaign_mode_badge(mode: str | None) -> str:
    if not mode:
        return ""
    color = "info" if mode == "preview" else "dark"
    return f'<span class="badge bg-{color}">{_esc(mode)}</span>'


def _fmt_company_ids(company_ids: list | None) -> str:
    if not company_ids:
        return "—"
    return ", ".join(str(cid) for cid in company_ids)


def _followup_auto_summary(meta: dict | None) -> str:
    if not meta:
        return ""
    status = meta.get("followup_auto_status")
    if not status:
        return ""
    queued = meta.get("followup_auto_queued_count", 0)
    planned = meta.get("followup_auto_planned_count", 0)
    return f"{_esc(status)} (queued {queued}/{planned})"


def _iso_str(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.isoformat()
    return str(val)


# ---------------------------------------------------------------------------
# /ops/campaigns  – список runs
# ---------------------------------------------------------------------------


@router.get("/campaigns", response_class=HTMLResponse)
async def ops_campaigns_list(request: Request) -> str:
    company_id_str = request.query_params.get("company_id", "")
    provider_filter = request.query_params.get("provider", "")
    mode_filter = request.query_params.get("mode", "")
    status_filter = request.query_params.get("status", "")
    limit_str = request.query_params.get("limit", "50")
    try:
        limit = max(1, min(int(limit_str), 500))
    except ValueError:
        limit = 50

    tz = _local_tz()

    async with SessionLocal() as session:
        conditions: list[Any] = []
        if provider_filter in {"altegio", "easyweek"}:
            conditions.append(CampaignRun.provider == provider_filter)
        if company_id_str:
            try:
                conditions.append(CampaignRun.company_ids.contains([int(company_id_str)]))
            except ValueError:
                pass
        if mode_filter:
            conditions.append(CampaignRun.mode == mode_filter)
        else:
            # По умолчанию скрываем preview — они доступны по прямой ссылке
            conditions.append(CampaignRun.mode != "preview")
        if status_filter:
            conditions.append(CampaignRun.status == status_filter)
        else:
            # По умолчанию скрываем soft-deleted runs
            conditions.append(CampaignRun.status != "deleted")

        stmt = select(CampaignRun).where(*conditions).order_by(CampaignRun.created_at.desc()).limit(limit)
        runs = (await session.execute(stmt)).scalars().all()

        total_stmt = select(func.count()).select_from(CampaignRun).where(*conditions)
        total: int = (await session.scalar(total_stmt)) or 0

        # Batch-check which preview runs are already used by a send-real
        preview_ids = {r.id for r in runs if r.mode == "preview"}
        used_as_source_ids: set[int] = set()
        if preview_ids:
            src_stmt = select(CampaignRun.source_preview_run_id).where(
                CampaignRun.source_preview_run_id.in_(preview_ids),
                CampaignRun.provider.in_({r.provider for r in runs}),
                CampaignRun.mode == "send-real",
            )
            used_as_source_ids = {row[0] for row in (await session.execute(src_stmt)).all() if row[0] is not None}

        # Both canaries freeze a preview, for the same reason and with the same
        # consequence, so the list asks about both. A preview held by either one
        # is offered no edit at all.
        canary_locked_ids: set[int] = set()
        if preview_ids:
            for model in (EasyWeekCampaignVoucherDeliveryLedger, EasyWeekManualVoucherDeliveryLedger):
                locked_stmt = select(model.campaign_run_id).where(
                    model.campaign_run_id.in_(preview_ids),
                    model.provider == PROVIDER_EASYWEEK,
                )
                canary_locked_ids |= {
                    row[0] for row in (await session.execute(locked_stmt)).all() if row[0] is not None
                }

    filter_form = _filter_form(
        "/ops/campaigns",
        [
            ("provider", "Provider", "select:altegio,easyweek", provider_filter),
            ("company_id", "Кабинет / филиал (ID)", "text", company_id_str),
            ("mode", "Mode", "select:preview,send-real", mode_filter),
            ("status", "Status", "select:running,completed,failed,queued,discarded,deleted", status_filter),
            ("limit", "Limit", "text", str(limit)),
        ],
    )

    cols = [
        "ID",
        "Created",
        "Completed",
        "Provider",
        "Кабинет",
        "Mode",
        "Status",
        "Seen",
        "Candidates",
        "Queued",
        "Cards",
        "Followup",
        "Last Error",
        "",
    ]
    rows = []
    for run in runs:
        meta = run.meta or {}
        last_error = meta.get("last_error", "")
        # Действия зависят от режима, статуса и признака used_as_source
        is_used = run.id in used_as_source_ids
        if run.mode == "preview" and run.status == "completed" and run.id in canary_locked_ids:
            # Held by the §36 voucher delivery canary: every edit is refused by
            # the backend, so the list offers none of them.
            actions = (
                f'<a href="/ops/campaigns/{run.id}" class="btn btn-sm btn-outline-primary me-1">open</a>'
                f'<span class="badge bg-warning text-dark">canary</span>'
            )
        elif run.mode == "preview" and run.status == "completed" and not is_used:
            # §47.2: no Run button for either provider. EasyWeek never had one —
            # its send path is closed and lives in «Ваучеры» — and Altegio's is
            # gone with the form behind it: a new mailing is created through
            # EasyWeek only, so this column offers reading and snapshot
            # housekeeping and nothing that starts a send.
            actions = (
                f'<a href="/ops/campaigns/{run.id}" class="btn btn-sm btn-outline-primary me-1">open</a>'
                f'<button class="btn btn-sm btn-outline-warning me-1" '
                f'onclick="discardPreview({run.id})" title="Discard this preview">'
                f"⊘ Discard</button>"
                f'<button class="btn btn-sm btn-outline-danger" '
                f'onclick="deletePreview({run.id})" title="Delete this preview">'
                f"🗑 Delete</button>"
            )
        elif run.mode == "preview" and run.status == "completed" and is_used:
            # Used as source — snapshot and discard/delete locked (backend forbids both)
            actions = (
                f'<a href="/ops/campaigns/{run.id}" class="btn btn-sm btn-outline-primary me-1">open</a>'
                f'<span class="text-muted small">used as source</span>'
            )
        elif run.mode == "preview" and run.status == "running":
            # Running — no edit actions; snapshot being built
            actions = (
                f'<a href="/ops/campaigns/{run.id}" class="btn btn-sm btn-outline-primary me-1">open</a>'
                f'<span class="text-muted small">running…</span>'
            )
        elif run.mode == "preview" and run.status == "discarded":
            actions = (
                f'<a href="/ops/campaigns/{run.id}" class="btn btn-sm btn-outline-secondary me-1">open</a>'
                f'<button class="btn btn-sm btn-outline-danger" '
                f'onclick="deletePreview({run.id})" title="Delete this preview">'
                f"🗑 Delete</button>"
            )
        elif run.mode == "preview" and run.status == "deleted":
            actions = f'<a href="/ops/campaigns/{run.id}" class="btn btn-sm btn-outline-secondary">open</a>'
        elif run.mode == "preview":
            # failed / queued / other preview states
            actions = f'<a href="/ops/campaigns/{run.id}" class="btn btn-sm btn-outline-secondary">open</a>'
        else:
            actions = f'<a href="/ops/campaigns/{run.id}" class="btn btn-sm btn-outline-primary">open</a>'
        rows.append(
            [
                str(run.id),
                _esc(_fmt_dt(run.created_at, tz)),
                _esc(_fmt_dt(run.completed_at, tz)),
                _esc(run.provider),
                _esc(_fmt_company_ids(run.company_ids)),
                _campaign_mode_badge(run.mode),
                _campaign_status_badge(run.status),
                str(run.total_clients_seen or 0),
                str(run.candidates_count or 0),
                str(run.queued_count or 0),
                str(run.cards_issued_count or 0),
                "✓" if run.followup_enabled else "",
                f'<span class="text-danger small">{_esc((last_error or "")[:60])}</span>',
                actions,
            ]
        )

    table_html = _table(cols, rows) if rows else '<p class="text-muted">Нет рассылок по заданным фильтрам.</p>'

    body = f"""
<div class="d-flex justify-content-between align-items-center mb-3">
  <h4>📣 Campaign Runs</h4>
  <div>
    <a href="/ops/campaigns/new-clients" class="btn btn-sm btn-success me-2">🚀 Новая рассылка (EasyWeek)</a>
    <a href="/ops/campaigns?provider=easyweek&amp;mode=preview"
       class="btn btn-sm btn-outline-primary me-2">👥 EasyWeek previews</a>
    <a href="/ops/campaigns/dashboard" class="btn btn-sm btn-outline-secondary me-2">📊 Dashboard</a>
    <span class="badge bg-secondary">{total} total</span>
  </div>
</div>
{filter_form}
{table_html}
<div id="list-alert" class="mt-3"></div>
<script>
function setListAlert(type, msg) {{
  const el = document.getElementById("list-alert");
  el.innerHTML = type
    ? '<div class="alert alert-' + type + '">' + msg + '</div>'
    : "";
}}

async function discardPreview(runId) {{
  if (!confirm("Дискардить preview run #" + runId + "? Это действие нельзя отменить.")) return;
  const resp = await fetch("/ops/campaigns/runs/" + runId + "/discard", {{method: "POST"}});
  const data = await resp.json();
  if (resp.ok) {{
    setListAlert("success", "Preview run #" + runId + " помечен как discarded. Обновите страницу.");
  }} else {{
    setListAlert("danger", "Ошибка: " + (data.detail || JSON.stringify(data)));
  }}
}}

async function deletePreview(runId) {{
  if (!confirm("Удалить preview run #" + runId + "? Soft-delete. Данные сохраняются.")) return;
  const resp = await fetch("/ops/campaigns/runs/" + runId + "/delete", {{method: "POST"}});
  const data = await resp.json();
  if (resp.ok) {{
    setListAlert("success", "Preview run #" + runId + " удалён. Обновите страницу.");
  }} else {{
    setListAlert("danger", "Ошибка удаления: " + (data.detail || JSON.stringify(data)));
  }}
}}

</script>
"""
    return _page("Campaigns", body)


# ---------------------------------------------------------------------------
# /ops/campaigns/dashboard  – monthly dashboard
# Важно: этот route ДОЛЖЕН идти ДО /campaigns/{run_id}
# ---------------------------------------------------------------------------


@router.get("/campaigns/dashboard", response_class=HTMLResponse)
async def ops_campaigns_dashboard(request: Request) -> str:
    now = datetime.now(timezone.utc)
    year_str = request.query_params.get("year", str(now.year))
    month_str = request.query_params.get("month", str(now.month))
    company_ids_str = request.query_params.get("company_ids", "")

    try:
        year = int(year_str)
    except ValueError:
        year = now.year
    try:
        month = int(month_str)
        month = max(1, min(12, month))
    except ValueError:
        month = now.month

    cids: list[int] | None = None
    if company_ids_str:
        try:
            cids = [int(x.strip()) for x in company_ids_str.split(",") if x.strip()]
        except ValueError:
            cids = None

    async with SessionLocal() as session:
        data = await monthly_dashboard(session, year=year, month=month, company_ids=cids)

    summary = data.get("summary", {})
    by_company = data.get("by_company", [])

    filter_form = _filter_form(
        "/ops/campaigns/dashboard",
        [
            ("year", "Year", "text", str(year)),
            ("month", "Month", "text", str(month)),
            ("company_ids", "Company IDs (comma)", "text", company_ids_str),
        ],
    )

    metrics = _metric_cards(
        [
            ("Runs", summary.get("runs_count", 0), "primary"),
            ("Seen", summary.get("total_clients_seen", 0), "secondary"),
            ("Candidates", summary.get("candidates_count", 0), "info"),
            ("Queued", summary.get("queued_count", 0), "secondary"),
            ("Delivered", summary.get("delivered_count", 0), "success"),
            ("Read", summary.get("read_count", 0), "info"),
            ("Replied", summary.get("replied_count", 0), "success"),
            ("Booked", summary.get("booked_after_count", 0), "success"),
            ("Cards issued", summary.get("cards_issued_count", 0), "dark"),
            ("Cards deleted", summary.get("cards_deleted_count", 0), "warning"),
            ("Opt-out after", summary.get("opted_out_after_count", 0), "danger"),
        ]
    )

    by_company_html = ""
    if by_company:
        bc_cols = [
            "Company ID",
            "Runs",
            "Seen",
            "Candidates",
            "Queued",
            "Delivered",
            "Read",
            "Replied",
            "Booked",
            "Cards issued",
            "Opt-out after",
        ]
        bc_rows = []
        for row in by_company:
            bc_rows.append(
                [
                    _esc(str(row.get("company_id", ""))),
                    str(row.get("runs_count", 0)),
                    str(row.get("total_clients_seen", 0)),
                    str(row.get("candidates_count", 0)),
                    str(row.get("queued_count", 0)),
                    str(row.get("delivered_count", 0)),
                    str(row.get("read_count", 0)),
                    str(row.get("replied_count", 0)),
                    str(row.get("booked_after_count", 0)),
                    str(row.get("cards_issued_count", 0)),
                    str(row.get("opted_out_after_count", 0)),
                ]
            )
        by_company_html = f"<h5>По филиалам</h5>{_table(bc_cols, bc_rows)}"
    else:
        by_company_html = '<p class="text-muted">Нет данных по филиалам.</p>'

    body = f"""
<div class="d-flex justify-content-between align-items-center mb-3">
  <h4>📊 Campaign Dashboard — {year}/{month:02d}</h4>
  <a href="/ops/campaigns" class="btn btn-sm btn-outline-secondary">← Campaigns</a>
</div>
{filter_form}
{metrics}
{by_company_html}
"""
    return _page("Campaign Dashboard", body)


# ---------------------------------------------------------------------------
# /ops/campaigns/new-clients  – страница запуска кампании новых клиентов
# Важно: этот route ДОЛЖЕН идти ДО /campaigns/{run_id}
# ---------------------------------------------------------------------------

# §47.2: the Altegio template, follow-up template and loyalty-card constants
# this page used are gone with the controls that showed them. The Meta template
# rows, the mapping and every Altegio job type still exist for the paths that
# own them — the planner, the workers and the existing campaign API — and are
# untouched. Nothing here reads them any more because nothing here offers an
# Altegio mailing to create.

# Маппинг location_id → человекочитаемое название филиала
LOCATIONS: dict[int, str] = {758285: "Karlsruhe", 1271200: "Rastatt"}

# `?from_preview=` reaches a <script> block, so it is parsed here and never
# forwarded as text. A run id is a small positive integer; nothing else is a
# legitimate value, so anything else becomes "no preview" rather than something
# to escape. `[0-9]` and not `\d`, because `\d` also matches digits from other
# scripts that `int()` would happily accept.
_FROM_PREVIEW_RE = re.compile(r"^[0-9]{1,10}$")
_MAX_RUN_ID = 2147483647  # a PostgreSQL integer primary key


def _easyweek_calendar_period_row(run: CampaignRun) -> str:
    """The two days an EasyWeek operator picked, beside the instants.

    EasyWeek only, deliberately. The branch calendar is what decides an EasyWeek
    wave; stating it about an Altegio run would describe that run with a rule it
    was never created under, and Altegio's own screens are unchanged.

    The instants above stay exactly as they were: they are the contract, and a
    reader checking a boundary needs them. This row answers the other question —
    which month was chosen — which the instants of a correctly bounded Karlsruhe
    October answer as "30 September".
    """
    if run.provider != PROVIDER_EASYWEEK or run.period_start is None or run.period_end is None:
        return ""
    first_day, last_day = campaign_period_days(run.period_start, run.period_end)
    return (
        '      <dt class="col-sm-3">Календарный период филиала</dt>\n'
        f'      <dd class="col-sm-9">{_esc(first_day.isoformat())} — {_esc(last_day.isoformat())}</dd>'
    )


def _parse_from_preview(raw: str | None) -> int | None:
    """The `from_preview` query parameter as a run id, or None."""
    if raw is None:
        return None
    value = raw.strip()
    if not _FROM_PREVIEW_RE.match(value):
        return None
    number = int(value)
    if number <= 0 or number > _MAX_RUN_ID:
        return None
    return number


@router.get("/docs/manual-voucher-canary", response_class=HTMLResponse)
async def ops_manual_voucher_canary_page() -> str:
    """Read-only status of the §37.2 canary, and where its runbook lives.

    Deliberately a page with nothing to click. The canary is driven one stage at
    a time from a terminal, each stage behind its own freshly approved plan, and
    a button here would be precisely the one-click "pay and send" this phase
    exists to avoid. What an operator needs from a browser is the durable state
    and the name of the document that tells them what to type.
    """
    from altegio_bot.campaigns.easyweek_manual_voucher import runner as manual_runner

    try:
        report = await manual_runner.run_status(SessionLocal)
        state: dict[str, Any] = report.as_safe_dict()
    except SQLAlchemyError:
        # A status page that 500s tells an operator less than one that says the
        # state could not be read. No SQL and no exception text reach the page.
        state = {"ledger": {}, "recipient_basis": None, "first_visit_proof": None}
    ledger = state.get("ledger") or {}

    rows = [
        (
            "Fence (EASYWEEK_MANUAL_VOUCHER_CANARY_ENABLED)",
            "открыт" if settings.easyweek_manual_voucher_canary_enabled else "закрыт",
        ),
        ("Ledger", "есть" if ledger.get("exists") else "нет"),
        ("Статус", ledger.get("status") or "—"),
        ("Basis", state.get("recipient_basis") or "—"),
        ("First-visit proof", state.get("first_visit_proof") or "—"),
        ("Preview run", str(ledger.get("campaign_run_id") or "—")),
        ("Recipient", str(ledger.get("campaign_recipient_id") or "—")),
        ("Baseline", ledger.get("baseline_version") or "—"),
        ("Marker", ledger.get("reconciliation_marker") or "—"),
        ("Заказ записан", "да" if ledger.get("target_order_recorded") else "нет"),
        ("Попыток отправки", str(ledger.get("send_attempt_count", 0))),
        ("Требуется reconcile", "да" if ledger.get("reconciliation_required") else "нет"),
        ("Требуется ручная очистка", "да" if ledger.get("manual_cleanup_required") else "нет"),
    ]
    table = "".join(
        f"<tr><th class='text-nowrap'>{_esc(name)}</th><td><code>{_esc(str(value))}</code></td></tr>"
        for name, value in rows
    )

    body = f"""
<h1 class="h4 mb-3">Controlled manual-basis voucher canary (§37.2)</h1>
<div class="alert alert-secondary">
  Один вручную выбранный получатель, один ваучер €15, одно сообщение.
  Страница только читает состояние: все стадии выполняются из CLI
  <code>easyweek_manual_voucher_canary</code>, каждая — по отдельно
  утверждённому плану.
</div>
<table class="table table-sm w-auto">{table}</table>
<div class="alert alert-warning">
  <b>Инструкция:</b> <code>docs/easyweek/MANUAL_VOUCHER_CANARY_RUNBOOK.md</code> в репозитории.
  Массовая отправка не разрешена: <code>campaign_send_authorized=false</code>,
  <code>bulk_delivery_authorized=false</code>, <code>ready_for_send=false</code>.
</div>
"""
    return _page("Manual voucher canary", body)


@router.get("/docs/voucher-snapshot-batch", response_class=HTMLResponse)
async def ops_voucher_snapshot_batch_page() -> str:
    """Read-only status of the §41 batch, and where its runbook lives.

    Deliberately a page with nothing to click, for the same reason as its §37.2
    sibling and more so: this one can spend up to €75 and message up to five
    real people. It is driven one stage at a time from a terminal, each stage
    behind its own freshly approved plan, and a button here would be precisely
    the one-click "pay and send" this phase exists to avoid. What an operator
    needs from a browser is the durable state and the name of the document that
    tells them what to type.
    """
    from altegio_bot.campaigns.easyweek_voucher_batch import runner as batch_runner

    try:
        report = await batch_runner.run_status(SessionLocal)
        state: dict[str, Any] = report.as_safe_dict()
    except SQLAlchemyError:
        # A status page that 500s tells an operator less than one that says the
        # state could not be read. No SQL and no exception text reach the page.
        state = {"batch": {}, "recipient_basis": None, "first_visit_proof": None}
    batch = state.get("batch") or {}
    items = batch.get("items") or []

    rows = [
        (
            "Fence (EASYWEEK_VOUCHER_SNAPSHOT_BATCH_ENABLED)",
            "открыт" if settings.easyweek_voucher_snapshot_batch_enabled else "закрыт",
        ),
        ("Batch", "есть" if batch.get("exists") else "нет"),
        ("Статус", batch.get("status") or "—"),
        ("Halted", "да" if batch.get("halted") else "нет"),
        ("Причина halt", batch.get("halted_reason_code") or "—"),
        ("Basis", state.get("recipient_basis") or "—"),
        ("First-visit proof", state.get("first_visit_proof") or "—"),
        ("Preview run", str(batch.get("campaign_run_id") or "—")),
        # The entitlement period, not the send date. A transitional August
        # audience mailed in October is still an August entitlement, and an
        # operator reading this page has to be able to see which wave the batch
        # is bound to without opening the CLI.
        ("Период кампании", batch.get("campaign_period") or "—"),
        ("Получателей", f"{batch.get('recipient_count', 0)} из максимум {state.get('max_recipients')}"),
        (
            "Экспозиция",
            f"{int(batch.get('total_exposure_minor') or 0) / 100:.2f} € "
            f"(потолок {int(state.get('max_exposure_minor') or 0) / 100:.2f} €)",
        ),
        ("Frozen digest", batch.get("frozen_digest") or "—"),
        ("Baseline", batch.get("baseline_version") or "—"),
        ("Требуется reconcile", "да" if batch.get("reconciliation_required") else "нет"),
        ("Требуется ручная очистка", "да" if state.get("manual_cleanup_required") else "нет"),
    ]
    table = "".join(
        f"<tr><th class='text-nowrap'>{_esc(name)}</th><td><code>{_esc(str(value))}</code></td></tr>"
        for name, value in rows
    )

    # Per slot: the state a human needs to see, and nothing about the person.
    # No phone, no name, no customer UUID, no order UUID and no voucher code.
    slot_rows = "".join(
        "<tr>"
        f"<td><code>{_esc(str(entry.get('slot')))}</code></td>"
        f"<td><code>{_esc(str(entry.get('status') or '—'))}</code></td>"
        f"<td><code>{_esc(str(entry.get('reason_code') or '—'))}</code></td>"
        f"<td><code>{_esc('да' if entry.get('target_order_recorded') else 'нет')}</code></td>"
        f"<td><code>{_esc(str(entry.get('send_attempt_count', 0)))}</code></td>"
        f"<td><code>{_esc('да' if entry.get('reconciliation_required') else 'нет')}</code></td>"
        "</tr>"
        for entry in items
    )
    slots_table = (
        "<table class='table table-sm w-auto'>"
        "<thead><tr><th>Slot</th><th>Статус</th><th>Причина</th>"
        "<th>Заказ</th><th>Попыток</th><th>Reconcile</th></tr></thead>"
        f"<tbody>{slot_rows}</tbody></table>"
        if slot_rows
        else "<p class='text-muted'>Слотов нет: batch ещё не заморожен.</p>"
    )

    body = f"""
<h1 class="h4 mb-3">Controlled voucher snapshot batch (§41)</h1>
<div class="alert alert-secondary">
  До пяти вручную выбранных получателей, по одному ваучеру €15 на каждого,
  максимум €75. Страница только читает состояние: все стадии выполняются из CLI
  <code>easyweek_voucher_snapshot_batch</code>, каждая — по отдельно
  утверждённому плану. Кнопок здесь нет намеренно.
</div>
<table class="table table-sm w-auto">{table}</table>
{slots_table}
<div class="alert alert-warning">
  <b>Инструкция:</b> <code>docs/easyweek/VOUCHER_SNAPSHOT_BATCH_RUNBOOK.md</code> в репозитории.
  Массовая отправка не разрешена: <code>campaign_send_authorized=false</code>,
  <code>bulk_delivery_authorized=false</code>, <code>ready_for_send=false</code>.
</div>
"""
    return _page("Voucher snapshot batch", body)


@router.get("/docs/voucher-production-mailing", response_class=HTMLResponse)
async def ops_voucher_production_mailing_page(batch_id: int | None = None) -> str:
    """Read-only status of the §42 production mailing, and where its runbook lives.

    Deliberately a page with nothing to click, for the same reason as its §37.2
    and §41 siblings and more so: this one can spend whatever the operator
    approved and message everyone on a real curated list. It is driven one stage
    at a time from a terminal, each stage behind its own freshly approved plan,
    and a button here would be precisely the one-click "pay and send" this phase
    exists to avoid.

    With no ``batch_id`` it lists every mailing so an operator can find the id
    they need to type; with one it shows that mailing in full. Choosing a batch
    is a read here and a typed argument there — never something this page does
    on an operator's behalf.

    The four delivery facts are shown as four separate numbers. "Execution
    completed" means every slot's stage sequence ended; it does not mean the
    messages were delivered, and it certainly does not mean they were read.
    """
    from altegio_bot.campaigns.easyweek_voucher_production import runner as production_runner

    try:
        report = await production_runner.run_status(SessionLocal, batch_id=batch_id)
        state: dict[str, Any] = report.as_safe_dict()
    except SQLAlchemyError:
        # A status page that 500s tells an operator less than one that says the
        # state could not be read. No SQL and no exception text reach the page.
        state = {"batch": {}, "batches": [], "recipient_basis": None, "first_visit_proof": None}
    batch = state.get("batch") or {}
    items = batch.get("items") or []
    batches = state.get("batches") or []

    fence_rows = [
        (
            "Fence (EASYWEEK_VOUCHER_PRODUCTION_MAILING_ENABLED)",
            "открыт" if settings.easyweek_voucher_production_mailing_enabled else "закрыт",
        ),
        ("Ваучер", f"{UNIT_PRICE_MINOR / 100:.2f} € на получателя"),
        ("Потолок получателей", "нет — количество и сумму называет оператор при freeze"),
        ("Всего batches", str(len(batches))),
    ]
    fence_table = "".join(
        f"<tr><th class='text-nowrap'>{_esc(name)}</th><td><code>{_esc(str(value))}</code></td></tr>"
        for name, value in fence_rows
    )

    # Every mailing, so an operator can find the id they then have to type.
    listing_rows = "".join(
        "<tr>"
        f"<td><a href='/ops/docs/voucher-production-mailing?batch_id={int(entry.get('batch_id') or 0)}'>"
        f"<code>{_esc(str(entry.get('batch_id')))}</code></a></td>"
        f"<td><code>{_esc(str(entry.get('campaign_run_id')))}</code></td>"
        f"<td><code>{_esc(str(entry.get('status') or '—'))}</code></td>"
        f"<td><code>{_esc(str(entry.get('campaign_period') or '—'))}</code></td>"
        f"<td><code>{_esc(str(entry.get('recipient_count') or 0))}</code></td>"
        f"<td><code>{int(entry.get('total_exposure_minor') or 0) / 100:.2f} €</code></td>"
        f"<td><code>{_esc('да' if entry.get('reconciliation_required') else 'нет')}</code></td>"
        "</tr>"
        for entry in batches
    )
    listing_table = (
        "<table class='table table-sm w-auto'>"
        "<thead><tr><th>Batch</th><th>Preview</th><th>Статус</th><th>Период</th>"
        "<th>Получателей</th><th>Сумма</th><th>Reconcile</th></tr></thead>"
        f"<tbody>{listing_rows}</tbody></table>"
        if listing_rows
        else "<p class='text-muted'>Batches нет: ни один preview ещё не заморожен.</p>"
    )

    detail = ""
    if batch.get("exists"):
        rows = [
            ("Batch id", str(batch.get("batch_id") or "—")),
            ("Статус исполнения", batch.get("status") or "—"),
            ("Halted", "да" if batch.get("halted") else "нет"),
            ("Причина halt", batch.get("halted_reason_code") or "—"),
            ("Basis", state.get("recipient_basis") or "—"),
            ("First-visit proof", state.get("first_visit_proof") or "—"),
            ("Preview run", str(batch.get("campaign_run_id") or "—")),
            # The entitlement period, not the send date. A transitional August
            # audience mailed in October is still an August entitlement, and an
            # operator reading this page has to be able to see which wave the
            # batch is bound to without opening the CLI.
            ("Период кампании", batch.get("campaign_period") or "—"),
            ("Получателей (заморожено)", str(batch.get("recipient_count") or 0)),
            ("Получателей (подтверждено оператором)", str(batch.get("approved_recipient_count") or "—")),
            (
                "Сумма (заморожено)",
                f"{int(batch.get('total_exposure_minor') or 0) / 100:.2f} €",
            ),
            (
                "Сумма (подтверждено оператором)",
                f"{int(batch.get('approved_exposure_minor') or 0) / 100:.2f} €",
            ),
            ("Арифметика подтверждения", batch.get("approval_arithmetic") or "—"),
            ("Frozen digest", batch.get("frozen_digest") or "—"),
            ("Baseline", batch.get("baseline_version") or "—"),
            ("Требуется reconcile", "да" if batch.get("reconciliation_required") else "нет"),
            ("Требуется ручная очистка", "да" if state.get("manual_cleanup_required") else "нет"),
        ]
        table = "".join(
            f"<tr><th class='text-nowrap'>{_esc(name)}</th><td><code>{_esc(str(value))}</code></td></tr>"
            for name, value in rows
        )

        # The four facts, side by side and never merged. An operator who reads
        # "исполнение завершено" must not conclude that the messages landed.
        total = int(batch.get("recipient_count") or 0)
        delivery_rows = [
            (
                "Исполнение стадий завершено",
                "да" if batch.get("execution_completed") else "нет",
            ),
            ("Meta приняла (provider_accepted)", f"{batch.get('provider_accepted_count', 0)} из {total}"),
            ("Webhook подтвердил delivered", f"{batch.get('webhook_delivered_count', 0)} из {total}"),
            ("Webhook подтвердил read", f"{batch.get('webhook_read_count', 0)} из {total}"),
        ]
        delivery_table = "".join(
            f"<tr><th class='text-nowrap'>{_esc(name)}</th><td><code>{_esc(str(value))}</code></td></tr>"
            for name, value in delivery_rows
        )

        # Per slot: the state a human needs to see, and nothing about the
        # person. No phone, no name, no customer UUID, no order UUID and no
        # voucher code.
        slot_rows = "".join(
            "<tr>"
            f"<td><code>{_esc(str(entry.get('slot')))}</code></td>"
            f"<td><code>{_esc(str(entry.get('status') or '—'))}</code></td>"
            f"<td><code>{_esc(str(entry.get('reason_code') or '—'))}</code></td>"
            f"<td><code>{_esc('да' if entry.get('target_order_recorded') else 'нет')}</code></td>"
            f"<td><code>{_esc(str(entry.get('send_attempt_count', 0)))}</code></td>"
            f"<td><code>{_esc('да' if entry.get('provider_accepted') else 'нет')}</code></td>"
            f"<td><code>{_esc('да' if entry.get('webhook_delivered') else 'нет')}</code></td>"
            f"<td><code>{_esc('да' if entry.get('webhook_read') else 'нет')}</code></td>"
            f"<td><code>{_esc('да' if entry.get('reconciliation_required') else 'нет')}</code></td>"
            "</tr>"
            for entry in items
        )
        slots_table = (
            "<table class='table table-sm w-auto'>"
            "<thead><tr><th>Slot</th><th>Статус</th><th>Причина</th><th>Заказ</th><th>Попыток</th>"
            "<th>Accepted</th><th>Delivered</th><th>Read</th><th>Reconcile</th></tr></thead>"
            f"<tbody>{slot_rows}</tbody></table>"
            if slot_rows
            else "<p class='text-muted'>Слотов нет.</p>"
        )
        detail = f"""
<h2 class="h5 mt-4">Batch #{_esc(str(batch.get("batch_id")))}</h2>
<table class="table table-sm w-auto">{table}</table>
<h2 class="h6 mt-3">Доставка — четыре разных факта</h2>
<div class="alert alert-info">
  «Исполнение завершено» означает, что все стадии отработали. Это
  <b>не</b> значит, что сообщения доставлены, и тем более не значит, что их
  прочитали: <code>delivered</code> и <code>read</code> пишет только webhook.
</div>
<table class="table table-sm w-auto">{delivery_table}</table>
{slots_table}
"""
    elif batch_id is not None:
        detail = f"<div class='alert alert-danger'>Batch <code>{_esc(str(batch_id))}</code> не найден.</div>"

    body = f"""
<h1 class="h4 mb-3">Production voucher mailing — состояние (§42/§43)</h1>
<div class="alert alert-primary">
  <b>Рассылка выполняется в <a href="/ops/voucher-mailings">Ваучерных рассылках</a>.</b>
  Там оператор проверяет состав, фиксирует список и подтверждает каждый шаг
  отдельно. Команды <code>freeze/create/pay/deliver/refund</code> в CLI закрыты
  (§43.6) и отвечают отказом.
</div>
<div class="alert alert-secondary">
  Эта страница — только технический срез состояния. Список готовится в редакторе
  preview, по одному ваучеру €15 на получателя. Потолка получателей нет:
  количество и общую сумму оператор подтверждает явно перед фиксацией, и БД
  требует, чтобы они точно описывали замороженный состав.
</div>
<table class="table table-sm w-auto">{fence_table}</table>
<h2 class="h5 mt-4">Batches</h2>
{listing_table}
{detail}
<div class="alert alert-warning">
  <b>Инструкция:</b> <code>docs/easyweek/VOUCHER_PRODUCTION_MAILING_RUNBOOK.md</code> в репозитории.
  Массовая отправка не разрешена: <code>campaign_send_authorized=false</code>,
  <code>bulk_delivery_authorized=false</code>, <code>ready_for_send=false</code>.
</div>
"""
    return _page("Voucher production mailing", body)


@router.get("/campaigns/new-clients", response_class=HTMLResponse)
async def ops_new_clients_campaign_page(request: Request) -> str:
    """§47.2: the new-mailing form, and it builds EasyWeek previews only.

    What changed, and why it is a removal rather than a hidden field
    ----------------------------------------------------------------
    A new ``new_clients_monthly`` audience is proven from EasyWeek data: the
    source event, the branch registry, the service contract and — since §47.1 —
    a live read of each candidate's own booking history. Altegio has none of
    that, and the Altegio side of this form could still create a real send-real
    campaign from this screen. So the provider choice, the Altegio branch
    select, the loyalty-card type, the follow-up block and the Run button are
    GONE, not hidden: there is no control to re-enable and no request for
    Altegio card types, templates or outstanding cards left to fire on load.
    Hiding them would have left the page asking Altegio for data on every open.

    What is kept
    ------------
    Everything that is about reading history. The campaign list and its provider
    filter, the detail page, the recipients and report JSON, direct links and
    every stored Altegio value are untouched, and an Altegio ``?from_preview=``
    link still opens — as that run's own history, which is what it describes.
    No path from this page creates a new Altegio campaign, and no path turns an
    old Altegio snapshot into a new EasyWeek preview.
    """
    now = datetime.now(timezone.utc)

    # Период по умолчанию — прошлый календарный месяц
    first_of_this_month = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    last_day_prev = first_of_this_month - timedelta(days=1)
    first_of_prev = last_day_prev.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    default_period_start = first_of_prev.strftime("%Y-%m-%d")
    default_period_end = last_day_prev.strftime("%Y-%m-%d")

    # `?from_preview=` reaches a <script> block, so it is parsed here and never
    # forwarded as text.
    from_preview_id = _parse_from_preview(request.query_params.get("from_preview"))
    from_preview_js = json.dumps(from_preview_id)

    # The EasyWeek branches come from the server's own registry and nowhere
    # else. The browser picks among what is configured; it does not get to say
    # what a branch is, and no location UUID crosses the wire.
    ew_registry = configured_easyweek_locations()
    ew_branches = sorted(ew_registry.locations.items()) if ew_registry.ready else []
    easyweek_options = "".join(
        f'<option value="{cid}">{_esc(location.name.title())} ({cid})</option>' for cid, location in ew_branches
    )
    easyweek_registry_note = (
        "Список филиалов задан на сервере; location UUID не передаётся из браузера."
        if ew_branches
        else "EasyWeek location registry не настроен — preview недоступен."
    )
    if not ew_branches:
        easyweek_options = '<option value="">— registry не настроен —</option>'

    body = f"""
<div class="d-flex justify-content-between align-items-center mb-3">
  <h4>🚀 Новая рассылка новым клиентам (EasyWeek)</h4>
  <a href="/ops/campaigns" class="btn btn-sm btn-outline-secondary">← Campaign Runs</a>
</div>

<!-- ========== ФОРМА ========== -->
<div class="card mb-3">
  <div class="card-header fw-bold">⚙️ Параметры preview</div>
  <div class="card-body">
    <div class="row g-3">

      <div class="col-md-4">
        <label class="form-label">Филиал EasyWeek</label>
        <select id="f-ew-company" class="form-select">
          {easyweek_options}
        </select>
        <div class="form-text">{_esc(easyweek_registry_note)}</div>
      </div>

      <div class="col-md-4">
        <label class="form-label">Период с (включительно)</label>
        <input type="date" id="f-period-start" class="form-control" value="{_esc(default_period_start)}">
      </div>

      <div class="col-md-4">
        <label class="form-label">Период по (включительно)</label>
        <input type="date" id="f-period-end" class="form-control" value="{_esc(default_period_end)}">
      </div>

    </div>

    <hr class="my-3">
    <div class="alert alert-warning mb-0">
      <b>Новая рассылка создаётся только через EasyWeek (§47.2).</b>
      Кампания <code>new_clients_monthly</code>, рассылка <code>new_client_voucher_10eur_v2</code>.
      Состав автоматической аудитории проверяется по живой истории визитов клиента на момент
      создания preview (§47.1): ровно один завершённый и неотменённый визит за всю доступную
      историю, и это должен быть исходный визит выбранного периода.
      Возврат в периоде, возврат после периода до момента создания, визит в другом филиале того же
      workspace и активная будущая запись исключают клиента с отдельной причиной.
      Выдача ваучеров и отправка — в разделе <a href="/ops/voucher-mailings">«Ваучеры»</a>
      с отдельными подтверждениями. Наличие preview не разрешает отправку.
      Старые рассылки Altegio доступны для просмотра в <a href="/ops/campaigns">списке рассылок</a>;
      создать новую рассылку Altegio из Ops нельзя.
    </div>
  </div>
</div>

<!-- ========== БЛОК ШАБЛОНА: EASYWEEK ========== -->
<div class="card mb-3">
  <div class="card-header fw-bold">📄 Шаблон EasyWeek (только для просмотра)</div>
  <div class="card-body">
    <dl class="row mb-2">
      <dt class="col-sm-3">Provider</dt>
      <dd class="col-sm-9"><code>easyweek</code></dd>
      <dt class="col-sm-3">Internal code</dt>
      <dd class="col-sm-9"><code>new_client_voucher_10eur_v2</code></dd>
      <dt class="col-sm-3">Meta template</dt>
      <dd class="col-sm-9"><span id="ew-template-name">—</span></dd>
      <dt class="col-sm-3">Язык</dt>
      <dd class="col-sm-9"><span id="ew-template-language">—</span></dd>
    </dl>
    <div id="ew-template-status" class="text-muted small">⏳ Проверка шаблона филиала…</div>
  </div>
</div>

<!-- ========== КНОПКА PREVIEW ========== -->
<div class="mb-3">
  <button id="btn-preview" class="btn btn-primary">
    🔍 Create Preview
  </button>
  <span id="preview-spinner" class="ms-2 text-muted d-none">
    Сегментация и проверка истории визитов…
  </span>
</div>
<div id="preview-alert" class="mb-3"></div>

<!-- ========== РЕЗУЛЬТАТЫ PREVIEW ========== -->
<div id="preview-results" class="d-none">

  <div class="card mb-3">
    <div class="card-header fw-bold d-flex justify-content-between">
      <span>📊 Preview — результаты сегментации</span>
      <div id="preview-links"></div>
    </div>
    <div class="card-body">
      <div id="preview-metrics" class="row g-2 mb-3"></div>
      <div id="history-summary" class="mb-3"></div>
      <div id="excluded-breakdown" class="mb-0"></div>
    </div>
  </div>

  <div class="card mb-3">
    <div class="card-header d-flex justify-content-between align-items-center">
      <span>👥 Получатели preview</span>
      <div class="btn-group btn-group-sm" role="group">
        <button id="btn-eligible" class="btn btn-primary" onclick="loadRecipients(true)">
          ✅ Только eligible
        </button>
        <button id="btn-all-recip" class="btn btn-outline-secondary" onclick="loadRecipients(false)">
          📋 Все записи
        </button>
      </div>
    </div>
    <div class="card-body p-0">
      <div id="recipients-loading" class="text-muted p-3 d-none">Загрузка…</div>
      <div id="recipients-table"></div>
    </div>
  </div>

  <div class="alert alert-secondary mb-3">
    Preview готов к редактированию состава. Для выдачи и отправки перейдите в
    <a href="/ops/voucher-mailings">раздел «Ваучеры»</a>: там показаны readiness,
    administrative fence и executor, и каждая стадия требует отдельного подтверждения.
    Generic campaign send-real, MessageJob/Outbox и follow-up остаются закрытыми.
  </div>

</div>

<script>
// ============================================================
// Состояние страницы
// ============================================================
// Where the page STARTED, when opened as `?from_preview=37`. Read once and
// never rewritten.
const FROM_PREVIEW_ID = {from_preview_js};
let previewRunId = null;

// ---------------------------------------------------------------------------
// One clock for everything asynchronous on this page
// ---------------------------------------------------------------------------
// A request takes a ticket when it starts and may touch the screen only while
// that ticket is still the current one. Anything that makes the screen mean
// something else — a branch change, an edited period, a new preview, an
// explicit invalidation — moves the clock forward, and every older ticket stops
// being valid at that instant.
let PAGE_EPOCH = 0;

function beginOperation() {{
  PAGE_EPOCH += 1;
  return PAGE_EPOCH;
}}

function owns(ticket) {{
  return ticket === PAGE_EPOCH;
}}

// The preview or prefill request that currently owns the busy state, or null.
let PREVIEW_IN_FLIGHT = null;

// Everything on screen describes ONE saved run, and which run that is comes
// from the run itself rather than from whatever the form says now.
let PREVIEW_CONTEXT = null;
let RECIPIENTS_GENERATION = 0;

// -- the decisions, as pure functions ---------------------------------------
// No DOM writes and no fetch, so a test can execute the rule instead of
// re-implementing it.

function currentScope() {{
  const companyEl = document.getElementById("f-ew-company");
  return {{provider: "easyweek", companyId: String((companyEl && companyEl.value) || "")}};
}}

// Everything that defines WHICH snapshot a preview is. Two previews of the same
// branch over different periods are different previews.
function snapshotSignature() {{
  const value = function (id) {{
    const el = document.getElementById(id);
    return el ? String(el.value || "") : "";
  }};
  return {{
    provider: "easyweek",
    companyId: currentScope().companyId,
    periodStart: value("f-period-start"),
    periodEnd: value("f-period-end"),
  }};
}}

const SIGNATURE_FIELDS = ["provider", "companyId", "periodStart", "periodEnd"];

function signatureMatches(a, b) {{
  if (!a || !b) return false;
  for (const field of SIGNATURE_FIELDS) {{
    if (String(a[field]) !== String(b[field])) return false;
  }}
  return true;
}}

function scopeMatches(a, b) {{
  if (!a || !b) return false;
  return a.provider === b.provider && String(a.companyId) === String(b.companyId);
}}

// May an answer that just arrived be drawn?
function mayRender(responseToken, currentToken, responseScope, current) {{
  if (responseToken !== currentToken) return false;
  return scopeMatches(responseScope, current);
}}

// May this saved run be opened in this page at all? §47.2: only an EasyWeek
// preview belongs here. An Altegio run is history — it opens as its own detail
// page and is never turned into a new preview of either provider.
//
// Returns null to accept, or what to show instead.
function prefillRejection(run, runId) {{
  if (!run || Number(run.id) !== Number(runId)) {{
    return {{level: "danger",
      message: "Ответ сервера относится к другому run, а не к preview #" + runId + "."}};
  }}
  if (run.provider !== "easyweek") {{
    return {{level: "warning",
      message: "Рассылка #" + runId + " относится к Altegio. Новая рассылка создаётся только " +
        "через EasyWeek, поэтому здесь она не открывается и заново не запускается. " +
        'История этой рассылки: <a class="alert-link" href="/ops/campaigns/' + runId +
        '">открыть #' + runId + "</a>."}};
  }}
  if (run.mode !== "preview" || run.status !== "completed") {{
    return {{level: "danger",
      message: "Run #" + runId + " имеет режим «" + (run.mode || "?") + "» и статус «" +
        (run.status || "?") + "». Открыть можно только завершённый preview. " +
        'История: <a class="alert-link" href="/ops/campaigns/' + runId + '">открыть #' + runId +
        "</a>."}};
  }}
  const companies = run.company_ids || [];
  if (companies.length !== 1) {{
    return {{level: "danger",
      message: "Preview #" + runId + " охватывает " + companies.length +
        " филиал(ов). Этот экран работает с одним филиалом."}};
  }}
  if (!branchOptionExists(companies[0])) {{
    return {{level: "danger",
      message: "Филиал " + companies[0] + " из preview #" + runId +
        " отсутствует в серверном реестре этого интерфейса."}};
  }}
  return null;
}}

// Does this UI know the branch the saved run was built for? The select is
// rendered from the server's own registry, so an option existing IS the check.
function branchOptionExists(companyId) {{
  const select = document.getElementById("f-ew-company");
  if (!select) return false;
  for (const option of select.options) {{
    if (String(option.value) === String(companyId)) return true;
  }}
  return false;
}}

// ============================================================
// Инициализация
// ============================================================
document.addEventListener("DOMContentLoaded", function () {{
  const branchSelect = document.getElementById("f-ew-company");
  if (branchSelect) {{
    branchSelect.addEventListener("change", function () {{
      // A different branch: the preview on screen is somebody else's snapshot.
      invalidatePreviewContext();
      loadEasyWeekTemplateStatus();
    }});
  }}

  for (const fieldId of ["f-period-start", "f-period-end"]) {{
    const el = document.getElementById(fieldId);
    if (el) el.addEventListener("change", onSnapshotFieldChange);
  }}

  document.getElementById("btn-preview").addEventListener("click", createPreview);

  // The branch template status is the only read this page makes on load, and it
  // is EasyWeek's own. No Altegio card types, templates or outstanding cards.
  loadEasyWeekTemplateStatus();

  if (FROM_PREVIEW_ID) {{
    loadPreviewAndPrefill(FROM_PREVIEW_ID);
  }}
}});

// ============================================================
// Открытие сохранённого preview (from_preview=ID)
// ============================================================
// Reading only. It fills the branch and the period from the run, shows that
// run's stored rows, and starts NO new check: §47.1's live read belongs to
// creating a preview, and opening a historical snapshot must show what it was
// published on.
function hydrateFormFromRun(run) {{
  const companyId = String((run.company_ids || [])[0]);
  const branchSelect = document.getElementById("f-ew-company");
  branchSelect.value = companyId;
  loadEasyWeekTemplateStatus();
  // The branch-local days the server derived, not the first ten characters of
  // an instant: a correctly bounded October starts at 22:00 on 30 September in
  // UTC, and cutting that string showed the operator the wrong month.
  if (run.period_first_day) {{
    document.getElementById("f-period-start").value = run.period_first_day;
  }}
  if (run.period_last_day) {{
    document.getElementById("f-period-end").value = run.period_last_day;
  }}
  // Shut, because they now describe a saved snapshot rather than a choice.
  branchSelect.disabled = true;
  document.getElementById("f-period-start").disabled = true;
  document.getElementById("f-period-end").disabled = true;
}}

async function loadPreviewAndPrefill(runId) {{
  const ticket = beginOperation();
  PREVIEW_IN_FLIGHT = {{ticket: ticket, scope: currentScope(), signature: null}};
  setPreviewBusy(true);
  try {{
    const resp = await fetch("/ops/campaigns/runs/" + runId);
    if (!owns(ticket)) return;
    if (!resp.ok) {{
      setAlert("preview-alert", "warning",
        "Не удалось загрузить preview #" + runId +
        ". Проверьте ссылку. Страница работает как обычно.");
      resetPreviewSurface();
      return;
    }}
    const run = await resp.json();
    if (!owns(ticket)) return;

    const rejection = prefillRejection(run, runId);
    if (rejection) {{
      // The surface comes down but the message stays: it is the explanation.
      setAlert("preview-alert", rejection.level, rejection.message);
      resetPreviewSurface();
      return;
    }}

    hydrateFormFromRun(run);
    if (!owns(ticket)) return;

    PREVIEW_CONTEXT = {{
      runId: run.id,
      provider: run.provider,
      companyId: String((run.company_ids || [])[0] || ""),
      signature: snapshotSignature(),
    }};
    previewRunId = run.id;
    renderPreviewSummary(run);
    document.getElementById("preview-results").classList.remove("d-none");
    loadRecipients(true);
    setAlert("preview-alert", "info",
      "🔒 Открыт сохранённый preview #" + runId +
      " (филиал и период зафиксированы снимком). Показаны данные этого снимка; " +
      "новая проверка истории не выполнялась. Свежая проверка состава — в разделе «Ваучеры».");
  }} catch (e) {{
    if (!owns(ticket)) return;
    setAlert("preview-alert", "danger", "Ошибка загрузки preview: " + e.message);
    resetPreviewSurface();
  }} finally {{
    if (owns(ticket)) {{
      PREVIEW_IN_FLIGHT = null;
      setPreviewBusy(false);
    }}
  }}
}}

// ============================================================
// Создать Preview
// ============================================================
async function createPreview() {{
  const captured = {{payload: buildPayload(), scope: currentScope(), signature: snapshotSignature()}};
  if (!captured.payload) return;

  // Starting B revokes A here, BEFORE the request goes out.
  invalidatePreviewContext();

  const ticket = beginOperation();
  const asked = captured.scope;
  const askedSignature = captured.signature;
  PREVIEW_IN_FLIGHT = {{ticket: ticket, scope: asked, signature: askedSignature}};
  setPreviewBusy(true);

  try {{
    const resp = await fetch("/ops/campaigns/new-clients/preview", {{
      method: "POST",
      headers: {{"Content-Type": "application/json"}},
      body: JSON.stringify(captured.payload),
    }});
    const data = await resp.json();
    if (!owns(ticket)) return;
    if (!scopeMatches(asked, currentScope())) return;
    if (!signatureMatches(askedSignature, snapshotSignature())) return;
    if (!resp.ok) {{
      setAlert("preview-alert", "danger", "Preview ошибка: " + (data.detail || JSON.stringify(data)));
      return;
    }}
    PREVIEW_CONTEXT = {{
      runId: data.id,
      provider: data.provider || asked.provider,
      companyId: String((data.company_ids && data.company_ids[0]) || asked.companyId),
      signature: askedSignature,
    }};
    previewRunId = data.id;
    renderPreviewSummary(data);
    document.getElementById("preview-results").classList.remove("d-none");
    loadRecipients(true);
    setAlert("preview-alert", "success", "Preview готов! Run ID: " + previewRunId);
  }} catch (e) {{
    if (!owns(ticket)) return;
    setAlert("preview-alert", "danger", "Ошибка сети: " + e.message);
  }} finally {{
    if (owns(ticket)) {{
      PREVIEW_IN_FLIGHT = null;
      setPreviewBusy(false);
    }}
  }}
}}

// ============================================================
// Показать результаты Preview
// ============================================================
function renderPreviewSummary(data) {{
  const runId = data.id;
  const metrics = [
    ["Всего найдено", data.total_clients_seen || 0, "secondary"],
    ["Eligible (candidates)", data.candidates_count || 0, "success"],
    ["Исключено", (data.total_clients_seen || 0) - (data.candidates_count || 0), "warning"],
  ];
  document.getElementById("preview-metrics").innerHTML = metrics.map(function(m) {{
    return '<div class="col-auto"><div class="card border-' + m[2] +
      ' text-center" style="min-width:110px"><div class="card-body p-2">' +
      '<div class="fs-5 fw-bold text-' + m[2] + '">' + escHtml(String(m[1])) + '</div>' +
      '<div class="small text-muted">' + escHtml(m[0]) + '</div>' +
      '</div></div></div>';
  }}).join("");

  // §47.1's own totals, served by the run: how many candidates the live read
  // verified, how many it proved out, and how many it could NOT check. The
  // third number is printed separately and on purpose — an unchecked row is
  // not an excluded row, and the two must never be added together.
  const check = (data.meta_live_history_check || null);
  const block = document.getElementById("history-summary");
  if (block) {{
    if (!check) {{
      block.innerHTML = '<div class="text-muted small">Исторических данных о проверке нет: ' +
        'снимок создан до появления живой сверки истории (§47).</div>';
    }} else {{
      const cov = check.coverage || {{}};
      block.innerHTML = '<div class="border rounded p-2 bg-light small">' +
        '<b>Проверка истории визитов (§47.1).</b> ' +
        'Кандидатов: ' + escHtml(String(cov.history_candidates || 0)) + '. ' +
        // Rows a request actually went out for. Deliberately beside the next
        // number rather than merged with it: a row nobody reached was not
        // checked, and a total that added them claimed verification that never
        // happened.
        'Проверено кандидатов: ' + escHtml(String(cov.history_checked_candidates || 0)) + '. ' +
        'Запрос не начинался: ' + escHtml(String(cov.history_not_attempted || 0)) + '. ' +
        'Подтверждён первый визит: ' + escHtml(String(cov.history_verified_first_visit || 0)) + '. ' +
        'Доказанные исключения: ' + escHtml(String(cov.history_proven_exclusions || 0)) + '. ' +
        'Не удалось проверить: ' + escHtml(String(cov.history_unverified_candidates || 0)) + '.' +
        '<div class="text-muted">Момент создания (отсечение): ' + escHtml(String(check.cutoff || "—")) +
        '. Чтение истории: ' + escHtml(String(check.started_at || "—")) + ' — ' +
        escHtml(String(check.finished_at || "—")) + '.</div></div>';
    }}
  }}

  const exc = data.excluded || {{}};
  let breakdownHtml = '<h6 class="fw-bold mt-2">🔍 Причины исключения (breakdown)</h6>';
  breakdownHtml += '<table class="table table-sm table-bordered mb-0" style="max-width:640px">';
  breakdownHtml += '<thead class="table-light"><tr><th>Причина</th>';
  breakdownHtml += '<th class="text-end">Кол-во</th></tr></thead><tbody>';
  const byReason = exc.by_reason || {{}};
  const keys = Object.keys(byReason).sort();
  if (keys.length === 0) {{
    breakdownHtml += '<tr><td colspan="2" class="text-muted">Исключённых получателей нет.</td></tr>';
  }}
  keys.forEach(function(key) {{
    breakdownHtml += '<tr><td><code>' + escHtml(key) + '</code></td>'
      + '<td class="text-end">' + escHtml(String(byReason[key])) + '</td></tr>';
  }});
  breakdownHtml += '</tbody></table>';
  document.getElementById("excluded-breakdown").innerHTML = breakdownHtml;

  const btnCls = "btn btn-sm btn-outline-secondary";
  document.getElementById("preview-links").innerHTML =
    '<a href="/ops/campaigns/' + runId + '" class="' + btnCls + ' me-1" target="_blank">Detail</a>' +
    '<a href="/ops/campaigns/runs/' + runId + '/recipients" class="' + btnCls + ' me-1"' +
    ' target="_blank">JSON recipients</a>' +
    '<a href="/ops/campaigns/runs/' + runId + '/report" class="' + btnCls + '"' +
    ' target="_blank">JSON report</a>';
}}

// ============================================================
// Загрузить получателей preview
// ============================================================
async function loadRecipients(eligibleOnly) {{
  const runId = previewRunId;
  if (!runId) return;
  document.getElementById("btn-eligible").className =
    eligibleOnly ? "btn btn-primary" : "btn btn-outline-secondary";
  document.getElementById("btn-all-recip").className =
    eligibleOnly ? "btn btn-outline-secondary" : "btn btn-primary";

  const table = document.getElementById("recipients-table");
  setRecipientsLoading(true);
  table.innerHTML = "";

  const url = "/ops/campaigns/runs/" + runId + "/recipients" +
    (eligibleOnly ? "?status=candidate&limit=500" : "?limit=500");

  const token = ++RECIPIENTS_GENERATION;
  const asked = PREVIEW_CONTEXT ? {{provider: PREVIEW_CONTEXT.provider, companyId: PREVIEW_CONTEXT.companyId}}
                                : currentScope();

  const mine = function () {{
    return token === RECIPIENTS_GENERATION
      && runId === previewRunId
      && scopeMatches(asked, currentScope());
  }};

  try {{
    const resp = await fetch(url);
    if (!mine()) return;
    let data;
    try {{
      data = await resp.json();
    }} catch (parseError) {{
      if (!mine()) return;
      table.innerHTML =
        '<div class="alert alert-danger m-3">Ответ сервера не удалось разобрать</div>';
      return;
    }}
    if (!mine()) return;
    if (!resp.ok) {{
      table.innerHTML =
        '<div class="alert alert-danger m-3">Ошибка загрузки получателей</div>';
      return;
    }}
    renderRecipientsTable(data.items || [], data.total || 0);
  }} catch (e) {{
    if (!mine()) return;
    table.innerHTML =
      '<div class="alert alert-danger m-3">Ошибка сети: ' + escHtml(e.message) + '</div>';
  }} finally {{
    if (mine()) setRecipientsLoading(false);
  }}
}}

// The sentence for one row's live history check comes from the SERVER, in
// `history_check.summary`, and is printed as given. Deriving it here would be a
// second definition of the rule, and the one thing §47 must never do is let a
// screen say "0 визитов" about a history nobody managed to read.
function historyCell(check) {{
  if (!check) {{
    // An old snapshot, an Altegio row or a manual addition. Said in words, so
    // nobody reads an empty cell as a clean result.
    return '<span class="text-muted">' + escHtml({json.dumps(HISTORY_CHECK_ABSENT_TEXT)}) + '</span>';
  }}
  // The four outcomes §47 requires an operator to tell apart, decided on the
  // server and only drawn here.
  const badge = check.stage === "verified"
    ? '<span class="badge bg-success">подтверждено</span>'
    : (check.stage === "proven_exclusion"
        ? '<span class="badge bg-warning text-dark">исключено</span>'
        : (check.stage === "not_attempted"
            ? '<span class="badge bg-light text-dark">запрос не начинался</span>'
            : (check.stage === "timed_out"
                ? '<span class="badge bg-secondary">чтение прервано</span>'
                : '<span class="badge bg-secondary">не проверено</span>')));
  const code = check.reason ? '<div class="text-muted"><code>' + escHtml(check.reason) + '</code></div>' : "";
  const at = check.checked_at
    ? '<div class="text-muted">время проверки: ' + escHtml(String(check.checked_at)) + '</div>'
    : "";
  return badge + '<div>' + escHtml(String(check.summary || "")) + '</div>' + code + at;
}}

function historyCount(value) {{
  // `null` is "not known", and it is printed as such. Never as zero.
  return (value === null || value === undefined)
    ? '<span class="text-muted">—</span>'
    : escHtml(String(value));
}}

function renderRecipientsTable(items, total) {{
  if (items.length === 0) {{
    document.getElementById("recipients-table").innerHTML =
      '<p class="text-muted p-3">Нет записей по заданному фильтру.</p>';
    return;
  }}
  const cols = ["Имя", "Телефон", "Статус", "Основание", "Причина исключения",
    "Было исключено автоматически", "Проверка истории", "Визитов в периоде",
    "После периода", "До периода", "Будущая запись", "EasyWeek customer", "Лок. клиент"];
  const header = '<tr>' + cols.map(function(c) {{
    return '<th>' + escHtml(c) + '</th>';
  }}).join("") + '</tr>';
  const BASIS_LABELS = {{
    "earned_first_visit": ['<span class="badge bg-secondary">auto</span>', ""],
    "operator_manual_selection": ['<span class="badge bg-primary">manual</span>', "решение оператора (§37.1)"],
    "owner_test_account": ['<span class="badge bg-warning text-dark">test</span>', "тестовый аккаунт canary (§36.11)"],
  }};
  const AUTO_PROOF_LABELS = ["локальное доказательство отсутствует", "локальное доказательство сегментатора"];
  const rows = items.map(function(r) {{
    const seg = r.segment || {{}};
    const check = r.history_check || null;
    const statusColor = r.status === "candidate" ? "success" : "secondary";
    const basis = BASIS_LABELS[r.recipient_basis] || ['<span class="badge bg-light text-dark">'
      + escHtml(String(r.recipient_basis || "—")) + '</span>', ""];
    const basisNote = r.recipient_basis === "earned_first_visit"
      ? AUTO_PROOF_LABELS[r.first_visit_proof_recorded ? 1 : 0]
      : basis[1];
    // Presence only. The UUID itself is never rendered.
    const bound = r.easyweek_customer_recorded ? "✓" : "—";
    return '<tr>' +
      '<td>' + escHtml(r.display_name || "") + '</td>' +
      '<td>' + escHtml(r.phone_e164 || "") + '</td>' +
      '<td><span class="badge bg-' + statusColor + '">' + escHtml(r.status || "") + '</span></td>' +
      '<td>' + basis[0] + '<div class="text-muted small">' + escHtml(basisNote) + '</div></td>' +
      '<td><small>' + escHtml(r.excluded_reason || "—") + '</small></td>' +
      '<td><small>' + escHtml(r.auto_excluded_reason || "—") + '</small></td>' +
      '<td><small>' + historyCell(check) + '</small></td>' +
      '<td>' + historyCount(check ? check.completed_visits_in_period : null) + '</td>' +
      '<td>' + historyCount(check ? check.completed_visits_after_period : null) + '</td>' +
      '<td>' + historyCount(check ? check.completed_visits_before_period : null) + '</td>' +
      '<td><small>' + (check ? escHtml(String(check.future_booking_text)) :
        '<span class="text-muted">не проверено</span>') + '</small></td>' +
      '<td>' + bound + '</td>' +
      '<td>' + (seg.local_client_found ? "✓" : "—") + '</td>' +
      '</tr>';
  }}).join("");
  document.getElementById("recipients-table").innerHTML =
    '<div class="table-responsive">' +
    '<table class="table table-sm table-hover table-bordered align-middle mb-0">' +
    '<thead class="table-dark">' + header + '</thead>' +
    '<tbody>' + rows + '</tbody>' +
    '</table>' +
    '</div>' +
    '<p class="text-muted small p-2 mb-0">Показано ' + items.length + ' из ' + total + ' записей</p>';
}}

// ============================================================
// Шаблон филиала EasyWeek
// ============================================================
let TEMPLATE_GENERATION = 0;

const EW_TEMPLATE_REASONS = {{
  "branch_not_in_registry": "Филиал не настроен на сервере.",
  "branch_contract_not_approved":
    "Для этого филиала нет отдельно утверждённого voucher-контракта. "
    + "Доказанный контракт относится только к Karlsruhe и не переносится на другие филиалы.",
  "template_row_missing": "Шаблон для этого филиала не настроен.",
  "template_rows_ambiguous": "Для этого филиала несколько активных шаблонов — неоднозначно.",
  "voucher_delivery_template_unproven": "Шаблон филиала не доказан.",
  "voucher_production_template_unproven": "Новый шаблон 10 EUR не совпадает с контрактом.",
  "voucher_delivery_template_mismatch": "Строка шаблона не совпадает с контрактом.",
}};

async function loadEasyWeekTemplateStatus() {{
  const el = document.getElementById("ew-template-status");
  const nameEl = document.getElementById("ew-template-name");
  const langEl = document.getElementById("ew-template-language");
  if (!el) return;
  const companyId = currentScope().companyId;
  if (nameEl) nameEl.innerHTML = "—";
  if (langEl) langEl.innerHTML = "—";
  if (!companyId) {{
    el.innerHTML = '<span class="text-danger">Филиал не выбран.</span>';
    return;
  }}
  el.textContent = "⏳ Проверка шаблона филиала…";

  const token = ++TEMPLATE_GENERATION;
  const asked = {{provider: "easyweek", companyId: String(companyId)}};

  let data;
  try {{
    const resp = await fetch(
      "/ops/campaigns/new-clients/easyweek-template-status?contract=production-10eur-v2&company_id="
        + encodeURIComponent(companyId)
    );
    data = resp.ok ? await resp.json() : null;
  }} catch (e) {{
    data = null;
  }}
  if (!mayRender(token, TEMPLATE_GENERATION, asked, currentScope())) return;

  if (!data) {{
    el.innerHTML = '<span class="text-danger">Не удалось проверить шаблон филиала.</span>';
    return;
  }}
  if (data.configured !== true) {{
    const sentence = EW_TEMPLATE_REASONS[data.reason] || "Шаблон для этого филиала не настроен.";
    el.innerHTML = '<span class="text-danger">' + escHtml(sentence) + '</span>'
      + '<div class="text-muted small">Отправка и так закрыта на этом экране; строку добавляет '
      + 'отдельный reconciler после live-проверки Meta.</div>';
    return;
  }}
  if (nameEl) nameEl.innerHTML = '<code>' + escHtml(String(data.meta_template_name)) + '</code>';
  if (langEl) langEl.innerHTML = '<code>' + escHtml(String(data.language)) + '</code>';
  el.innerHTML = '<span class="text-success">Шаблон филиала доказан:</span> <code>'
    + escHtml(String(data.template_code)) + '</code> / provider <code>'
    + escHtml(String(data.provider)) + '</code>';
}}

// ============================================================
// Утилиты
// ============================================================
function setRecipientsLoading(busy) {{
  const loading = document.getElementById("recipients-loading");
  if (loading) loading.classList.toggle("d-none", !busy);
}}

function onSnapshotFieldChange() {{
  const now = snapshotSignature();
  const inFlightStale = PREVIEW_IN_FLIGHT !== null &&
    !(PREVIEW_IN_FLIGHT.signature && signatureMatches(PREVIEW_IN_FLIGHT.signature, now));
  const shownStale = PREVIEW_CONTEXT !== null &&
    !signatureMatches(PREVIEW_CONTEXT.signature, now);
  if (inFlightStale || shownStale) invalidatePreviewContext();
}}

function setPreviewBusy(busy) {{
  const spinner = document.getElementById("preview-spinner");
  if (spinner) spinner.classList.toggle("d-none", !busy);
  const button = document.getElementById("btn-preview");
  if (button) button.disabled = busy;
}}

// The fields a loaded snapshot froze come back when it goes away, or the
// operator is left with a form they cannot edit and nothing to explain why.
function unlockSnapshotFields() {{
  for (const id of ["f-ew-company", "f-period-start", "f-period-end"]) {{
    const el = document.getElementById(id);
    if (el) el.disabled = false;
  }}
}}

function resetPreviewSurface() {{
  PREVIEW_CONTEXT = null;
  previewRunId = null;
  PREVIEW_IN_FLIGHT = null;
  const results = document.getElementById("preview-results");
  if (results) results.classList.add("d-none");
  const table = document.getElementById("recipients-table");
  if (table) table.innerHTML = "";
  const links = document.getElementById("preview-links");
  if (links) links.innerHTML = "";
  const breakdown = document.getElementById("excluded-breakdown");
  if (breakdown) breakdown.innerHTML = "";
  const history = document.getElementById("history-summary");
  if (history) history.innerHTML = "";
  unlockSnapshotFields();
  setPreviewBusy(false);
  RECIPIENTS_GENERATION += 1;
  setRecipientsLoading(false);
}}

// Forget the preview on screen without touching the saved run.
function invalidatePreviewContext() {{
  PAGE_EPOCH += 1;
  resetPreviewSurface();
  setAlert("preview-alert", "", "");
}}

function buildPayload() {{
  // Reads values through JS `.value`, including disabled elements, so a frozen
  // snapshot's own values still reach the request.
  const companyId = parseInt(document.getElementById("f-ew-company").value, 10);
  const periodStartDate = document.getElementById("f-period-start").value;
  const periodEndDate = document.getElementById("f-period-end").value;

  if (!periodStartDate || !periodEndDate) {{
    alert("Укажите период.");
    return null;
  }}
  if (!companyId || isNaN(companyId)) {{
    alert("Выберите филиал EasyWeek.");
    return null;
  }}

  // The provider is stated, not read off a control: there is no control.
  // EasyWeek has no numeric location id and no loyalty card, and follow-up is
  // a separate §46 decision, so none of those are sent.
  //
  // The period is sent as the two calendar DAYS the operator picked, because
  // only the server knows the branch's zone and that the two ends of a month
  // can sit at different offsets. The instants below are the same two days in
  // the shape the endpoint has always accepted; the server resolves the days
  // and refuses the request if the two disagree. What it must not do is take
  // "T00:00:00Z".."T23:59:59Z" literally: for a German branch that period
  // begins at two in the morning on the first and ends an hour into the first
  // of the next month, so a visit just after midnight on 1 November counted as
  // an October first visit.
  return {{
    provider: "easyweek",
    company_id: companyId,
    location_id: null,
    card_type_id: null,
    period_first_day: periodStartDate,
    period_last_day: periodEndDate,
    period_start: periodStartDate + "T00:00:00Z",
    period_end: periodEndDate + "T23:59:59Z",
    followup_enabled: false,
  }};
}}

function setAlert(id, type, msg) {{
  const el = document.getElementById(id);
  if (!type || !msg) {{ el.innerHTML = ""; return; }}
  el.innerHTML = '<div class="alert alert-' + type + ' alert-dismissible">' + msg +
    '<button type="button" class="btn-close" onclick="this.parentElement.remove()"></button></div>';
}}

function escHtml(s) {{
  return String(s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}}
</script>
"""
    return _page("New Clients Campaign", body)


# ---------------------------------------------------------------------------
# /ops/campaigns/{run_id}  – детальная страница run
# ---------------------------------------------------------------------------


@router.get("/campaigns/{run_id}", response_class=HTMLResponse)
async def ops_campaign_run_detail(request: Request, run_id: int) -> str:
    tz = _local_tz()
    token = request.cookies.get(SESSION_COOKIE, "")
    editor_csrf = csrf_token_for(token) if token else ""

    async with SessionLocal() as session:
        run = await session.get(CampaignRun, run_id)
        if run is None:
            return _page(
                "Campaign Run Not Found",
                '<div class="alert alert-danger">Campaign run not found.</div>',
            )

        # Считаем количество получателей по статусам
        recipient_count_stmt = (
            select(CampaignRecipient.status, func.count(CampaignRecipient.id).label("cnt"))
            .where(CampaignRecipient.campaign_run_id == run_id)
            .where(CampaignRecipient.provider == run.provider)
            .group_by(CampaignRecipient.status)
        )
        recipient_rows = (await session.execute(recipient_count_stmt)).all()
        recipients_by_status: dict[str, int] = {row.status: int(row.cnt) for row in recipient_rows}
        recipients_total = sum(recipients_by_status.values())
        basis_counts = dict(
            (
                await session.execute(
                    select(CampaignRecipient.recipient_basis, func.count(CampaignRecipient.id))
                    .where(
                        CampaignRecipient.campaign_run_id == run_id,
                        CampaignRecipient.provider == run.provider,
                        CampaignRecipient.status == "candidate",
                    )
                    .group_by(CampaignRecipient.recipient_basis)
                )
            ).all()
        )

        # The EasyWeek editor needs a human-readable view of the active
        # snapshot near the top of the detail page. The full recipient page
        # remains the place to inspect exclusions and remove rows.
        easyweek_snapshot_recipients: list[CampaignRecipient] = []
        if run.provider == PROVIDER_EASYWEEK and run.mode == "preview" and run.status == "completed":
            snapshot_stmt = (
                select(CampaignRecipient)
                .where(
                    CampaignRecipient.campaign_run_id == run_id,
                    CampaignRecipient.provider == PROVIDER_EASYWEEK,
                    CampaignRecipient.status == "candidate",
                )
                .order_by(CampaignRecipient.id.asc())
                .limit(_EASYWEEK_SNAPSHOT_TABLE_LIMIT)
            )
            easyweek_snapshot_recipients = list((await session.execute(snapshot_stmt)).scalars().all())

        # Проверить, используется ли preview как источник для send-real
        used_as_source = False
        if run.mode == "preview":
            src_count = await session.scalar(
                select(func.count())
                .select_from(CampaignRun)
                .where(
                    CampaignRun.source_preview_run_id == run_id,
                    CampaignRun.provider == run.provider,
                    CampaignRun.mode == "send-real",
                )
            )
            used_as_source = int(src_count or 0) > 0
        # A preview a canary or a batch has attached itself to is frozen. The
        # backend refuses the edits under a row lock; not offering the buttons
        # is how an operator finds out before they click.
        canary_locked = await preview_is_locked_by_any_canary(session, campaign_run_id=run_id)
        # Which one, for the operator reading the page. Four different things
        # can hold a preview and they are driven by different commands and
        # different runbooks, so "a canary" is not enough to act on.
        manual_locked = await preview_is_locked_by_manual_canary(session, campaign_run_id=run_id)
        batch_locked = await preview_is_locked_by_voucher_batch(session, campaign_run_id=run_id)
        production_locked = await preview_is_locked_by_voucher_production(session, campaign_run_id=run_id)
        # The §42 batch this preview became, so an operator can carry the id
        # straight into the CLI instead of hunting for it. Every post-freeze
        # command names it, and there is no "latest batch" to fall back on.
        production_batch_id = (
            await production_batch_id_for_preview(session, campaign_run_id=run_id) if production_locked else None
        )
        if production_locked:
            canary_label = "§42/§43, production mailing"
            canary_runbook_url = "/ops/voucher-mailings"
        elif batch_locked:
            canary_label = "§41, snapshot batch"
            canary_runbook_url = "/ops/docs/voucher-snapshot-batch"
        elif manual_locked:
            canary_label = "§37.2, ручной выбор"
            canary_runbook_url = "/ops/docs/manual-voucher-canary"
        else:
            canary_label = "§36"
            canary_runbook_url = "/ops/docs/manual-voucher-canary"
        if production_batch_id is not None:
            canary_label = f"{canary_label} (batch #{production_batch_id})"
            canary_runbook_url = f"/ops/voucher-mailings/{production_batch_id}"
        # Where the stages actually live now. §43 moved the production mailing into
        # the browser, so a banner that still said "from the operator CLI" would
        # send somebody to a command that refuses.
        canary_actions_note = (
            "Шаги рассылки — на странице рассылки."
            if production_batch_id is not None
            else "Статус и стадии — из операторского CLI соответствующей фазы."
        )

        # Follow-up eligibility aggregation. Not merely hidden for EasyWeek —
        # not computed: it is Altegio follow-up machinery, and running it would
        # spend work deciding something that cannot happen.
        report = None
        try:
            report = await run_report(session, run_id)
            followup_eligibility = {} if run.provider == PROVIDER_EASYWEEK else report.get("followup_eligibility", {})
        except Exception:
            followup_eligibility = {}

        # Funnel recipients (sent pipeline + any with followup_status set)
        _funnel_statuses = ["queued", "provider_accepted", "delivered", "read", "replied", "booked_after_campaign"]
        _funnel_where = (
            CampaignRecipient.campaign_run_id == run_id,
            CampaignRecipient.provider == run.provider,
            CampaignRecipient.status.in_(_funnel_statuses) | CampaignRecipient.followup_status.is_not(None),
        )
        funnel_total: int = (
            await session.scalar(select(func.count()).select_from(CampaignRecipient).where(*_funnel_where))
        ) or 0
        funnel_stmt = (
            select(CampaignRecipient).where(*_funnel_where).order_by(CampaignRecipient.id).limit(_FUNNEL_TABLE_LIMIT)
        )
        funnel_recipients = list((await session.execute(funnel_stmt)).scalars().all())

        # Batch-load outbox statuses
        outbox_ids = [r.outbox_message_id for r in funnel_recipients if r.outbox_message_id]
        outbox_status_map: dict[int, str] = {}
        if outbox_ids:
            ob_rows = (
                await session.execute(
                    select(OutboxMessage.id, OutboxMessage.status).where(OutboxMessage.id.in_(outbox_ids))
                )
            ).all()
            outbox_status_map = {row.id: row.status for row in ob_rows}

        # Batch-load followup job info
        job_ids = [r.followup_message_job_id for r in funnel_recipients if r.followup_message_job_id]
        job_info_map: dict[int, tuple[str, datetime | None]] = {}
        if job_ids:
            job_rows = (
                await session.execute(
                    select(MessageJob.id, MessageJob.status, MessageJob.run_at)
                    .where(MessageJob.id.in_(job_ids))
                    .where(MessageJob.provider == run.provider)
                )
            ).all()
            job_info_map = {row.id: (row.status, row.run_at) for row in job_rows}

        # Final-guard preview for displayed candidates (read-only).
        # For rows with no followup_status that pass the cheap local classifier,
        # run the real check_followup_final_eligibility() so the "eligible now"
        # column honestly reflects opt-out / future-record / post-campaign
        # booking state — the same semantics plan_followup/execute_followup use.
        # Bounded to the displayed funnel set (<= _FUNNEL_TABLE_LIMIT rows).
        candidate_now = utcnow()
        final_preview: dict[int, FollowupFinalEligibilityResult] = {}
        if run.followup_policy and run.provider != PROVIDER_EASYWEEK:
            for _r in funnel_recipients:
                if _r.followup_status is not None:
                    continue
                if not classify_followup_candidate(_r, run.followup_policy).eligible:
                    continue
                try:
                    final_preview[_r.id] = await check_followup_final_eligibility(
                        session=session,
                        recipient=_r,
                        run=run,
                        now=candidate_now,
                    )
                except Exception:
                    # Never break the page on a guard error — but do NOT silently
                    # fall back to the local classifier (which could show this row
                    # as "eligible"). Mark it as a non-eligible preview error so the
                    # UI is honest. Sending logic stays protected by the worker /
                    # outbox final guard regardless of this read-only preview.
                    logger.exception(
                        "followup candidate guard preview failed run_id=%s recipient_id=%s",
                        run_id,
                        _r.id,
                    )
                    final_preview[_r.id] = FollowupFinalEligibilityResult(
                        eligible=False,
                        skip_reason="Follow-up eligibility preview could not be computed",
                        followup_status=_GUARD_PREVIEW_ERROR,
                        booked_after_at=None,
                    )

    meta = run.meta or {}
    last_error = meta.get("last_error")

    error_block = ""
    if last_error:
        error_block = f"""
<div class="alert alert-danger">
  <strong>Last Error:</strong> {_esc(last_error)}
</div>
"""

    # Действия для preview run
    preview_actions_block = ""
    if run.mode == "preview" and run.status == "deleted":
        preview_actions_block = (
            '<div class="alert alert-dark mb-3">'
            "Этот preview-run был удалён (soft-delete). Данные сохранены для аудита."
            "</div>"
        )
    elif run.mode == "preview" and run.status == "running":
        preview_actions_block = (
            '<div class="alert alert-info mb-3">'
            "Preview запускается — snapshot ещё строится. "
            "Редактирование, удаление и добавление получателей недоступны до завершения."
            "</div>"
        )
    elif run.mode == "preview" and run.status == "discarded":
        preview_actions_block = f"""
<div class="alert alert-secondary d-flex align-items-center gap-3 mb-3">
  <span>Этот preview-run был дискарден.</span>
  <button class="btn btn-outline-danger btn-sm"
          onclick="deleteAndRedirect({run_id})">🗑 Удалить окончательно</button>
</div>
"""
    elif run.mode == "preview" and run.status == "completed" and used_as_source:
        # Snapshot used by send-real — discard/delete/edit all forbidden by backend
        # §47.2: no "Run again". A new mailing is created through EasyWeek only,
        # and re-running this snapshot would create an Altegio campaign from Ops.
        # The snapshot itself stays fully readable below.
        preview_actions_block = (
            '<div class="alert alert-warning mb-3">'
            "Preview уже использован для send-real. Редактирование snapshot и удаление заблокированы. "
            "Повторный запуск из Ops недоступен: новая рассылка создаётся только через EasyWeek. "
            "Состав, получатели и отчёт этой рассылки доступны для просмотра ниже."
            "</div>"
        )
    elif run.mode == "preview" and run.status == "completed" and canary_locked:
        # Editing or deleting this preview would not undo a created or paid
        # voucher — it would make the delivery and the refund unprovable and
        # strand a real €15.
        #
        # Read-only on purpose. The canary is driven from a terminal, one stage
        # at a time, each behind its own approved plan; a button here would be
        # exactly the one-click "pay and send" this phase must not have.
        preview_actions_block = f"""
<div class="alert alert-warning d-flex align-items-center gap-3 mb-3 flex-wrap">
  <span>Этот preview занят controlled voucher canary ({_esc(canary_label)}).
        Add, Remove, Discard и Delete заблокированы бэкендом до завершения canary.
        {_esc(canary_actions_note)}</span>
  <a href="{_esc(canary_runbook_url)}" class="btn btn-sm btn-outline-secondary">Инструкция</a>
</div>
"""
    elif run.mode == "preview" and run.status == "completed":
        is_easyweek = run.provider == PROVIDER_EASYWEEK
        # §47.2: neither provider gets a run button here. EasyWeek's send path is
        # closed and lives in «Ваучеры»; Altegio's would create a new campaign
        # from Ops, which this revision removes. An EasyWeek preview can still be
        # opened in the editor — that is reading and editing a snapshot, not
        # starting a send — and an Altegio snapshot stays readable as history.
        run_button = (
            f'<a href="/ops/campaigns/new-clients?from_preview={run_id}"'
            ' class="btn btn-outline-primary btn-sm">Открыть preview</a>'
            if is_easyweek
            else ""
        )
        lead = (
            "Preview создан; состав можно редактировать. Подготовка ваучерной рассылки — в разделе «Ваучеры»."
            if is_easyweek
            else (
                "Это исторический preview-run Altegio. Доступен просмотр состава, получателей и отчёта; "
                "новая рассылка создаётся только через EasyWeek."
            )
        )
        add_label = "➕ Add recipient"
        # §36.11 and §37.1 are two different decisions with two different
        # contracts, so they get two buttons. One "Add" that picked an endpoint
        # by itself would hide which of them an operator just took.
        test_recipient_button = (
            '<button class="btn btn-outline-warning btn-sm" '
            "onclick=\"showAddRecipientForm('test')\">🧪 Add test recipient</button>"
            if is_easyweek
            else ""
        )
        add_header = "➕ Добавить получателя вручную (§37.1)" if is_easyweek else "➕ Добавить получателя в snapshot"
        # Said plainly, because the difference matters: a manual addition is an
        # operator's decision and proves nothing about a first visit.
        add_hint = (
            '<div class="alert alert-secondary small py-2">'
            "Ручное добавление — <b>решение оператора</b>, а не доказательство первого визита. "
            "Введите телефон: сервер сам найдёт клиента в EasyWeek, перепроверит его прямым "
            "чтением и запишет строку с основанием <code>operator_manual_selection</code>. "
            "Customer UUID из браузера не принимается."
            "</div>"
            if is_easyweek
            else ""
        )
        # EasyWeek customers have no Altegio client id, and this path never
        # calls the Altegio CRM. A field that does nothing is a field that
        # invites a wrong value.
        altegio_field = (
            ""
            if is_easyweek
            else """<div class="col-auto">
        <label class="form-label small mb-1">Altegio Client ID</label>
        <input id="add-altegio-cid" type="number" class="form-control form-control-sm" placeholder="необязательно">
      </div>"""
        )
        preview_actions_block = f"""
<div class="alert alert-info d-flex align-items-center gap-3 mb-3 flex-wrap">
  <span>{lead}</span>
  {run_button}
  <button class="btn btn-outline-warning btn-sm"
          onclick="discardAndRefresh({run_id})">⊘ Discard</button>
  <button class="btn btn-outline-danger btn-sm"
          onclick="deleteAndRedirect({run_id})">🗑 Delete</button>
  <button class="btn btn-outline-secondary btn-sm"
          onclick="showAddRecipientForm('manual')">{add_label}</button>
  {test_recipient_button}
</div>
<div id="add-recipient-form" class="card mb-3 d-none">
  <div class="card-header" id="add-recipient-header">{add_header}</div>
  <div class="card-body">
    <div id="add-recipient-hint">{add_hint}</div>
    {
            (
                '<div class="form-check mb-2" id="add-karlsruhe-wrap">'
                '<input id="add-karlsruhe" type="checkbox" class="form-check-input">'
                '<label class="form-check-label" for="add-karlsruhe">Если локальной карточки нет, '
                "явно назначаю клиента в Karlsruhe для этой рассылки. "
                "Это решение оператора; workspace-карточка не доказывает филиал.</label></div>"
            )
            if is_easyweek and run.company_ids == [322579]
            else ""
        }
    <div id="add-recipient-test-hint" class="alert alert-warning small py-2 d-none">
      Добавляется <b>только заранее настроенный тестовый аккаунт</b> controlled voucher
      delivery canary (§36.11). Customer UUID берётся из серверной конфигурации;
      телефон вводится для проверки совпадения. Это test-identity исключение, а не
      доказанный entitlement и не обычный получатель.
    </div>
    <div class="row g-2 align-items-end">
      <div class="col-auto">
        <label class="form-label small mb-1">Phone</label>
        <input id="add-phone" type="text" class="form-control form-control-sm" placeholder="+49...">
      </div>
      {altegio_field}
      <div class="col-auto">
        <button class="btn btn-primary btn-sm" onclick="submitAddRecipient({run_id})">Добавить</button>
        <button class="btn btn-outline-secondary btn-sm ms-1" onclick="hideAddRecipientForm()">Отмена</button>
      </div>
    </div>
    <div id="add-recipient-alert" class="mt-2"></div>
  </div>
</div>
"""
        if is_easyweek and run.company_ids == [322579] and run.campaign_code == "new_clients_monthly":
            preview_actions_block += manual_batch_editor(run_id=run_id, csrf=editor_csrf)
    elif run.mode == "preview":
        # failed / queued / other — no editing, no delete
        preview_actions_block = f"""
<div class="alert alert-secondary mb-3">
  <span>Preview run (status={run.status!r}). Действия недоступны.</span>
</div>
"""

    # Rendered into the page script so the browser never guesses the provider.
    is_easyweek_js = "true" if run.provider == PROVIDER_EASYWEEK else "false"

    # Notice for preview runs: visible on direct link, not in the general list
    preview_notice_block = ""
    if run.mode == "preview":
        preview_notice_block = (
            '<div class="alert alert-light border text-muted small mb-3">'
            "&#x1F441;&#xFE0F; Это превью — скрыто из общего списка рассылок. "
            '<a href="/ops/campaigns">Вернуться к списку</a>'
            "</div>"
        )

    # Recompute button: always available for send-real; blocked for preview
    if run.mode == "send-real":
        recompute_btn = (
            f'<button class="btn btn-sm btn-outline-warning ms-2"'
            f' onclick="recomputeStats({run_id})">'
            f"&#x21BB; Recompute stats</button>"
        )
    else:
        recompute_btn = (
            '<button class="btn btn-sm btn-outline-secondary ms-2"'
            ' disabled title="Recompute не применимо к preview run">'
            "&#x21BB; Recompute stats</button>"
        )

    # --- Summary block ---
    summary_block = f"""
<div class="card mb-3">
  <div class="card-header d-flex justify-content-between">
    <span>Run #{run_id} {_campaign_mode_badge(run.mode)} {_campaign_status_badge(run.status)}</span>
    <div>
      <a href="/ops/campaigns/runs/{
        run_id
    }/report" class="btn btn-sm btn-outline-secondary me-1" target="_blank">JSON report</a>
      <a href="/ops/campaigns/runs/{
        run_id
    }/recipients" class="btn btn-sm btn-outline-secondary me-1" target="_blank">JSON recipients</a>
      <a href="/ops/campaigns/runs/{
        run_id
    }/progress" class="btn btn-sm btn-outline-secondary" target="_blank">JSON progress</a>
      {recompute_btn}
    </div>
  </div>
  <div class="card-body">
    <dl class="row mb-0">
      <dt class="col-sm-3">Кабинет / филиал</dt>
      <dd class="col-sm-9">{_esc(_fmt_company_ids(run.company_ids))}</dd>
      <dt class="col-sm-3">Provider</dt>
      <dd class="col-sm-9">{_esc(run.provider)}</dd>
      <dt class="col-sm-3">Period</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(run.period_start))} → {_esc(_fmt_dt(run.period_end))}</dd>
{_easyweek_calendar_period_row(run)}
      <dt class="col-sm-3">Created</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(run.created_at, tz))}</dd>
      <dt class="col-sm-3">Completed</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(run.completed_at, tz))}</dd>
{
        ""
        if run.provider == PROVIDER_EASYWEEK
        else f'<dt class="col-sm-3">Card Type ID</dt><dd class="col-sm-9">{_esc(str(run.card_type_id or "—"))}</dd>'
    }
      <dt class="col-sm-3">Attribution Window</dt>
      <dd class="col-sm-9">{run.attribution_window_days} days</dd>
{
        f'<dt class="col-sm-3">Связанное превью</dt>'
        f'<dd class="col-sm-9"><a href="/ops/campaigns/{run.source_preview_run_id}">'
        f"Открыть превью #{run.source_preview_run_id}</a></dd>"
        if run.source_preview_run_id
        else ""
    }
    </dl>
  </div>
</div>
"""

    # --- Progress block ---
    progress_metrics = [
        ("Seen", run.total_clients_seen or 0, "secondary"),
        ("Candidates", run.candidates_count or 0, "info"),
    ]
    if run.provider != PROVIDER_EASYWEEK:
        # `Queued` is the first stage of the Altegio delivery pipeline. For
        # EasyWeek that pipeline is closed, and a zero under it reads as a stage
        # that simply has not started yet.
        progress_metrics.append(("Queued", run.queued_count or 0, "primary"))
    progress_block = _metric_cards(progress_metrics)
    progress_block = f"""
<div class="card mb-3">
  <div class="card-header">📈 Progress</div>
  <div class="card-body">
    {progress_block}
  </div>
</div>
"""

    # --- Delivery block ---
    delivery_block = _metric_cards(
        [
            ("Sent", run.sent_count or 0, "success"),
            ("Provider accepted", run.provider_accepted_count or 0, "secondary"),
            ("Delivered", run.delivered_count or 0, "success"),
            ("Read", run.read_count or 0, "info"),
            ("Replied", run.replied_count or 0, "success"),
            ("Booked after", run.booked_after_count or 0, "success"),
            ("Opted-out after", run.opted_out_after_count or 0, "danger"),
        ]
    )
    if run.provider == PROVIDER_EASYWEEK:
        # Delivery counters are the Altegio send path's own. For EasyWeek they
        # would be a row of zeros presented as a working feature, which is worse
        # than saying plainly that the path is closed.
        mailing_url = (
            f"/ops/voucher-mailings/{production_batch_id}"
            if production_batch_id is not None
            else f"/ops/voucher-mailings/prepare?preview_run_id={run_id}"
        )
        scoped = run.company_ids == [322579] and run.campaign_code == "new_clients_monthly"
        supported = all(basis in {RECIPIENT_BASIS_EARNED, RECIPIENT_BASIS_MANUAL} for basis in basis_counts)
        composition_note = (
            "Состав зафиксирован; редактирование закрыто"
            if canary_locked
            else (
                "Preview создан; состав редактируется"
                if run.mode == "preview" and run.status == "completed" and not used_as_source
                else f"Состояние preview: {run.status}; редактирование недоступно"
            )
        )
        identity_note = (
            "Есть неподдерживаемое основание: test или неизвестное. Подготовка откажет."
            if not supported
            else "Живые identity и eligibility не проверены этой страницей. Проверьте состав в разделе «Ваучеры»."
        )
        fence = (
            "открыт" if settings.easyweek_voucher_production_mailing_enabled else "закрыт — новые стадии заблокированы"
        )
        executor = (
            "включён в настройках; состояние процесса здесь не проверяется"
            if settings.easyweek_voucher_production_executor_enabled
            else "выключен — выполнение недоступно"
        )
        voucher_link = (
            f'<a id="preview-vouchers-link" href="{mailing_url}" class="btn btn-primary">Ваучеры</a>'
            if scoped and (not canary_locked or production_batch_id is not None)
            else (
                "Исторический ledger: подготовка новой рассылки недоступна."
                if canary_locked
                else "Ваучерная рассылка доступна только для Karlsruhe / new_clients_monthly."
            )
        )
        delivery_block = f"""
<div id="easyweek-mailing-readiness" class="card mb-3">
  <div class="card-header">📨 Ваучерная рассылка</div>
  <div class="card-body">
    <p>{_esc(composition_note)}.</p>
    <p id="preview-basis-counts">Automatic: {basis_counts.get(RECIPIENT_BASIS_EARNED, 0)};
      manual: {basis_counts.get(RECIPIENT_BASIS_MANUAL, 0)}.</p>
    <p>{_esc(identity_note)}</p>
    <p>Administrative mailing fence: {_esc(fence)}. Executor: {_esc(executor)}.</p>
    <p>Preview сам по себе не разрешает отправку. FREEZE, CREATE, PAY и DELIVER требуют отдельных подтверждений.</p>
    {voucher_link}
    <p class="text-muted small mt-2 mb-0">Generic campaign send-real, MessageJob/Outbox
      и follow-up для EasyWeek закрыты.</p>
  </div>
</div>
"""
    else:
        delivery_block = f"""
<div class="card mb-3">
  <div class="card-header">📨 Delivery</div>
  <div class="card-body">
    {delivery_block}
  </div>
</div>
"""

    # --- Loyalty block ---
    loyalty_block = _metric_cards(
        [
            ("Cards issued", run.cards_issued_count or 0, "dark"),
            ("Cards deleted", run.cards_deleted_count or 0, "warning"),
            ("Cleanup failed", run.cleanup_failed_count or 0, "danger"),
        ]
    )
    if run.provider == PROVIDER_EASYWEEK:
        # Loyalty cards are an Altegio concept: EasyWeek has none to issue,
        # delete or fail at.
        loyalty_block = """
<div class="card mb-3">
  <div class="card-header">🎁 Loyalty — не применяется</div>
  <div class="card-body">
    <p class="text-muted mb-0">Карты лояльности относятся только к Altegio.</p>
  </div>
</div>
"""
    else:
        loyalty_block = f"""
<div class="card mb-3">
  <div class="card-header">🎁 Loyalty</div>
  <div class="card-body">
    {loyalty_block}
  </div>
</div>
"""

    # --- Persistent recompute warning block (from last_recompute meta) ---
    recompute_warning_block = ""
    last_recompute = meta.get("last_recompute") or {}
    lr_failed_count = int(last_recompute.get("booked_after_service_lookup_failed_count") or 0)
    if lr_failed_count > 0:
        lr_svc_ids = last_recompute.get("booked_after_service_lookup_failed_service_ids") or []
        lr_svc_ids_str = _esc(", ".join(str(s) for s in lr_svc_ids)) if lr_svc_ids else "—"
        lr_rec_count = int(last_recompute.get("booked_after_service_lookup_failed_record_count") or 0)
        lr_checked_at = last_recompute.get("booked_after_service_lookup_checked_at", "")
        lr_checked_html = f" (проверено: {_esc(str(lr_checked_at))})" if lr_checked_at else ""
        recompute_warning_block = f"""
<div class="alert alert-warning">
  <strong>&#x26A0; Предупреждение пересчёта:</strong>
  Последний пересчёт завершился с предупреждениями: часть категорий услуг не удалось проверить.
  Booked after может быть занижен{lr_checked_html}.<br>
  <small>Сервисы с ошибкой проверки: {lr_svc_ids_str}. Записей затронуто: {_esc(str(lr_rec_count))}.</small>
</div>
"""

    # --- Excluded block ---
    if run.provider == PROVIDER_EASYWEEK:
        # EasyWeek's reasons are its own and the vocabulary grows. A fixed
        # Altegio list here showed zeros for reasons that cannot happen and hid
        # the ones that did, so this renders whatever the run actually recorded.
        by_reason = dict(((report or {}).get("excluded") or {}).get("by_reason") or {})
        excluded_block = (
            _metric_cards([(code, count, "secondary") for code, count in sorted(by_reason.items())])
            if by_reason
            else '<p class="text-muted mb-0">Исключённых получателей нет.</p>'
        )
        excluded_block = f"""
<div class="card mb-3">
  <div class="card-header">🚫 Excluded (EasyWeek)</div>
  <div class="card-body">
    {excluded_block}
  </div>
</div>
"""
    else:
        excluded_block = _metric_cards(
            [
                ("Opted out", run.excluded_opted_out or 0, "warning"),
                ("No phone", run.excluded_no_phone or 0, "secondary"),
                ("Invalid phone", run.excluded_invalid_phone or 0, "secondary"),
                ("No WA", run.excluded_no_whatsapp or 0, "secondary"),
                ("Multiple lash records", run.excluded_multiple_records or 0, "secondary"),
                ("No confirmed lash", run.excluded_no_confirmed_record or 0, "secondary"),
                ("Has records before", run.excluded_has_records_before or 0, "secondary"),
                ("CRM unavailable", getattr(run, "excluded_crm_unavailable", 0) or 0, "danger"),
            ]
        )
        excluded_block = f"""
<div class="card mb-3">
  <div class="card-header">🚫 Excluded</div>
  <div class="card-body">
    {excluded_block}
  </div>
</div>
"""

    # --- Follow-up schedule / auto-run block ---
    # Single card that answers: when is follow-up due, why hasn't it run yet,
    # and what did the auto-worker do. This is what makes a stuck run obvious.
    now = utcnow()
    fa_status = meta.get("followup_auto_status") or ""
    due_at_iso = followup_run_at(run)
    due_at = _parse_meta_dt(due_at_iso)
    fa_started_at = _parse_meta_dt(meta.get("followup_auto_started_at"))

    # Derive a human schedule status independent of the raw auto status.
    warning_badge = ""
    if not run.followup_enabled:
        schedule_status = "disabled"
        status_color = "secondary"
    elif fa_status == "completed":
        schedule_status = "completed"
        status_color = "success"
    elif fa_status == "skipped_historical":
        # Terminal: auto worker refused to backfill a too-old due run.
        schedule_status = "skipped (historical)"
        status_color = "secondary"
    elif fa_status == "skipped_already_processed":
        # Terminal: run already had follow-up work; auto worker skipped it.
        schedule_status = "skipped (already processed)"
        status_color = "secondary"
    elif fa_status == "failed":
        schedule_status = "failed"
        status_color = "danger"
    elif fa_status == "processing":
        if fa_started_at is not None and now - fa_started_at > timedelta(minutes=STALE_PROCESSING_MINUTES):
            schedule_status = "stale processing"
            status_color = "danger"
        else:
            schedule_status = "processing"
            status_color = "primary"
    elif due_at is None:
        schedule_status = "no schedule"
        status_color = "secondary"
    elif now < due_at:
        schedule_status = "not due yet"
        status_color = "info"
    else:
        # Due, but followup_auto_status is empty → worker has not processed it.
        # This is exactly the Run #23 situation.
        schedule_status = "due now"
        status_color = "warning"
        warning_badge = '<span class="badge bg-warning text-dark ms-2">⚠ Due now, not processed yet</span>'

    status_html = f'<span class="badge bg-{status_color}">{_esc(schedule_status)}</span>{warning_badge}'

    fa_error = meta.get("followup_auto_last_error", "")
    fa_error_html = f'<span class="text-danger">{_esc(fa_error)}</span>' if fa_error else "—"

    fa_skip_reason = meta.get("followup_auto_skip_reason")
    skip_reason_row = (
        f'<dt class="col-sm-3">Auto skip reason</dt><dd class="col-sm-9">{_esc(fa_skip_reason)}</dd>'
        if fa_skip_reason
        else ""
    )

    if run.provider == PROVIDER_EASYWEEK:
        # Follow-up is Altegio job/outbox machinery. Showing its schedule for an
        # EasyWeek run would present a closed path as a configured one.
        followup_block = """
<div class="card mb-3">
  <div class="card-header">🔁 Follow-up — закрыто (§37.1)</div>
  <div class="card-body">
    <p class="text-muted mb-0">Follow-up, retry, resume и scheduling для EasyWeek не открыты.</p>
  </div>
</div>
"""
    else:
        followup_block = f"""
<div class="card mb-3">
  <div class="card-header">🔁 Follow-up schedule / auto-run</div>
  <div class="card-body">
    <dl class="row mb-0">
      <dt class="col-sm-3">Enabled</dt>
      <dd class="col-sm-9">{"✓ Yes" if run.followup_enabled else "No"}</dd>
      <dt class="col-sm-3">Delay</dt>
      <dd class="col-sm-9">{_esc(str(run.followup_delay_days) + " days" if run.followup_delay_days else "—")}</dd>
      <dt class="col-sm-3">Policy</dt>
      <dd class="col-sm-9">{_esc(run.followup_policy or "—")}</dd>
      <dt class="col-sm-3">Template</dt>
      <dd class="col-sm-9">{_esc(run.followup_template_name or "—")}</dd>
      <dt class="col-sm-3">Completed at</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(run.completed_at, tz)) or "—"}</dd>
      <dt class="col-sm-3">Follow-up due at</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(due_at, tz)) or "—"}</dd>
      <dt class="col-sm-3">Current app time</dt>
      <dd class="col-sm-9">{_esc(_fmt_dt(now, tz))}</dd>
      <dt class="col-sm-3">Status</dt>
      <dd class="col-sm-9">{status_html}</dd>
      <dt class="col-sm-3">Auto status (run.meta)</dt>
      <dd class="col-sm-9">{_esc(fa_status) or "—"}</dd>
      {skip_reason_row}
      <dt class="col-sm-3">Auto started</dt>
      <dd class="col-sm-9">{_esc(str(meta.get("followup_auto_started_at") or "—"))}</dd>
      <dt class="col-sm-3">Auto completed</dt>
      <dd class="col-sm-9">{_esc(str(meta.get("followup_auto_completed_at") or "—"))}</dd>
      <dt class="col-sm-3">Planned / Queued / Skipped / Failed</dt>
      <dd class="col-sm-9">
        {meta.get("followup_auto_planned_count", 0)} /
        {meta.get("followup_auto_queued_count", 0)} /
        {meta.get("followup_auto_skipped_count", 0)} /
        {meta.get("followup_auto_failed_count", 0)}
      </dd>
      <dt class="col-sm-3">Auto last error</dt>
      <dd class="col-sm-9">{fa_error_html}</dd>
      <dt class="col-sm-3">Recovered</dt>
      <dd class="col-sm-9">{_esc(str(meta.get("followup_auto_recovered") or "No"))}</dd>
    </dl>
  </div>
</div>
"""

    # --- Follow-up eligibility block ---
    followup_eligibility_block = ""
    if followup_eligibility:
        fe = followup_eligibility
        followup_eligibility_block = f"""
<div class="card mb-3">
  <div class="card-header">📊 Follow-up eligibility</div>
  <div class="card-body">
    {
            _metric_cards(
                [
                    ("Eligible now", fe.get("eligible_now", 0), "success"),
                    ("Queued", fe.get("followup_queued", 0), "primary"),
                    ("Skipped read", fe.get("skipped_read", 0), "info"),
                    ("Skipped booked", fe.get("skipped_booked_after", 0), "success"),
                    ("Skipped replied", fe.get("skipped_replied", 0), "success"),
                    ("Pending", fe.get("pending_unprocessed", 0), "secondary"),
                ]
            )
        }
  </div>
</div>
"""

    # --- Funnel contacts table ---
    funnel_block = ""
    if funnel_recipients:
        funnel_cols = [
            "ID",
            "Name",
            "Phone",
            "Status",
            "Outbox",
            "FU reason",
            "FU status",
            "Read at",
            "Replied at",
            "Booked at",
            "FU job",
            "Job status / run_at",
        ]
        funnel_rows = []
        for r in funnel_recipients:
            ob_status = outbox_status_map.get(r.outbox_message_id or 0, "")
            job_status, job_run_at = job_info_map.get(r.followup_message_job_id or 0, ("", None))
            job_cell = ""
            if r.followup_message_job_id:
                job_cell = (
                    f"{_esc(str(r.followup_message_job_id))} "
                    f"{_status_badge(job_status)} "
                    f"{_esc(_fmt_dt(job_run_at, tz))}"
                )
            funnel_rows.append(
                [
                    _esc(str(r.id)),
                    _esc(r.display_name or ""),
                    _esc(r.phone_e164 or ""),
                    _status_badge(r.status),
                    _status_badge(ob_status),
                    _esc(_fu_reason(r)),
                    _esc(r.followup_status or ""),
                    _esc(_fmt_dt(r.read_at, tz)),
                    _esc(_fmt_dt(r.replied_at, tz)),
                    _esc(_fmt_dt(r.booked_after_at, tz)),
                    _esc(str(r.followup_message_job_id) if r.followup_message_job_id else ""),
                    job_cell,
                ]
            )
        _funnel_header = (
            f"👥 Funnel contacts (showing first {_FUNNEL_TABLE_LIMIT} of {funnel_total})"
            if funnel_total > _FUNNEL_TABLE_LIMIT
            else f"👥 Funnel contacts ({funnel_total})"
        )
        funnel_block = f"""
<div class="card mb-3">
  <div class="card-header">{_funnel_header}</div>
  <div class="card-body p-0">
    {_table(funnel_cols, funnel_rows)}
  </div>
</div>
"""

    # --- Follow-up candidates table ---
    # Candidate-focused view: who would receive follow-up if processed now,
    # who would not, and why. Reuses the funnel recipients (sent pipeline +
    # anyone with a followup_status) but sorts them by candidate priority so the
    # operator does not have to infer eligibility from the mixed funnel table.
    candidates_block = ""
    if funnel_recipients:
        # Precompute (priority, reason) per recipient using the final-guard
        # preview so sorting, FU reason and eligible/skip display all agree.
        cand_views = {r.id: _followup_candidate_view(r, run.followup_policy, final_preview) for r in funnel_recipients}
        sorted_candidates = sorted(
            funnel_recipients,
            key=lambda r: (cand_views[r.id][0], r.id),
        )
        cand_cols = [
            "ID",
            "Name",
            "Phone",
            "Campaign status",
            "Outbox",
            "FU reason",
            "Read at",
            "Replied at",
            "Booked at",
            "FU status",
            "FU job",
            "FU outbox",
            "FU sent at",
        ]
        cand_rows = []
        cand_row_classes = []
        for r in sorted_candidates:
            ob_status = outbox_status_map.get(r.outbox_message_id or 0, "")
            priority, fu_reason = cand_views[r.id]
            cand_rows.append(
                [
                    _esc(str(r.id)),
                    _esc(r.display_name or ""),
                    _esc(r.phone_e164 or ""),
                    _status_badge(r.status),
                    _status_badge(ob_status),
                    _esc(fu_reason),
                    _esc(_fmt_dt(r.read_at, tz)),
                    _esc(_fmt_dt(r.replied_at, tz)),
                    _esc(_fmt_dt(r.booked_after_at, tz)),
                    _esc(r.followup_status or ""),
                    _esc(str(r.followup_message_job_id) if r.followup_message_job_id else ""),
                    _esc(str(r.followup_outbox_id) if r.followup_outbox_id else ""),
                    _esc(_fmt_dt(r.followup_sent_at, tz)),
                ]
            )
            cand_row_classes.append(_CANDIDATE_ROW_CLASS.get(priority, ""))
        _cand_header = (
            f"🎯 Follow-up candidates (showing first {_FUNNEL_TABLE_LIMIT} of {funnel_total})"
            if funnel_total > _FUNNEL_TABLE_LIMIT
            else f"🎯 Follow-up candidates ({funnel_total})"
        )
        candidates_block = f"""
<div class="card mb-3">
  <div class="card-header">{_cand_header}</div>
  <div class="card-body p-0">
    <div class="px-3 pt-2 text-muted small">
      Sorted: eligible first, then planned/queued, then sent/delivered/read, then failed, then skipped.
      "eligible" = would be queued for sending if the follow-up worker ran now (opt-out, future
      bookings and post-campaign records are already accounted for).
      "guard_preview_error" means the UI could not compute the final-eligibility preview for that
      row; sending logic remains protected by the worker / outbox final guard.
    </div>
    {_table(cand_cols, cand_rows, cand_row_classes)}
  </div>
</div>
"""

    # --- Recipients summary block ---
    recip_rows = []
    for st, cnt in sorted(recipients_by_status.items()):
        recip_rows.append([_status_badge(st), str(cnt)])
    recipients_summary = f"""
<div class="card mb-3">
  <div class="card-header d-flex justify-content-between">
    <span>👥 Recipients ({recipients_total} total)</span>
    <a href="/ops/campaigns/{run_id}/recipients" class="btn btn-sm btn-outline-primary">View all</a>
  </div>
  <div class="card-body">
    {_table(["Status", "Count"], recip_rows) if recip_rows else '<p class="text-muted">Нет получателей.</p>'}
  </div>
</div>
"""

    easyweek_snapshot_block = ""
    if run.provider == PROVIDER_EASYWEEK and run.mode == "preview" and run.status == "completed":
        candidate_count = recipients_by_status.get("candidate", 0)
        snapshot_rows = [
            [
                _esc(str(recipient.id)),
                _esc(recipient.display_name or ""),
                _esc(recipient.phone_e164 or ""),
                _basis_badge(recipient),
            ]
            for recipient in easyweek_snapshot_recipients
        ]
        shown_note = (
            f'<p class="text-muted small mb-2">Показаны первые {_EASYWEEK_SNAPSHOT_TABLE_LIMIT} '
            f"из {candidate_count} активных строк. В списке получателей можно увеличить лимит до 1000.</p>"
            if candidate_count > _EASYWEEK_SNAPSHOT_TABLE_LIMIT
            else ""
        )
        snapshot_table_html = (
            _table(["ID", "Имя", "Телефон", "Основание"], snapshot_rows)
            if snapshot_rows
            else '<p class="text-muted mb-0">Активных получателей нет.</p>'
        )
        easyweek_snapshot_block = f"""
<div class="card mb-3" id="easyweek-active-snapshot">
  <div class="card-header d-flex justify-content-between align-items-center">
    <span>👥 Активные получатели EasyWeek snapshot ({candidate_count})</span>
    <a href="/ops/campaigns/{run_id}/recipients?status=candidate"
       class="btn btn-sm btn-outline-primary">Открыть список / исключить получателя</a>
  </div>
  <div class="card-body">
    <p class="text-muted small mb-2">Это кандидаты текущего preview, а не подтверждённая отправка.
      EasyWeek send-real по §37.1 остаётся закрытым.</p>
    {shown_note}
    {snapshot_table_html}
  </div>
</div>
"""

    body = f"""
<div class="d-flex justify-content-between align-items-center mb-3">
  <h4>📣 Campaign Run #{run_id}</h4>
  <a href="/ops/campaigns" class="btn btn-sm btn-outline-secondary">← Back</a>
</div>
{preview_notice_block}
{preview_actions_block}
{error_block}
{summary_block}
{easyweek_snapshot_block}
{progress_block}
{delivery_block}
{recompute_warning_block}
{loyalty_block}
{excluded_block}
{followup_block}
{followup_eligibility_block}
{candidates_block}
{funnel_block}
{recipients_summary}
<div id="detail-alert" class="mt-3"></div>
<script>
async function discardAndRefresh(runId) {{
  if (!confirm("Дискардить preview run #" + runId + "?")) return;
  const el = document.getElementById("detail-alert");
  const resp = await fetch("/ops/campaigns/runs/" + runId + "/discard", {{method: "POST"}});
  const data = await resp.json();
  if (resp.ok) {{
    el.innerHTML = '<div class="alert alert-success">Run дискарден. <a href="">Обновите страницу.</a></div>';
  }} else {{
    el.innerHTML = '<div class="alert alert-danger">Ошибка: ' +
      (data.detail || JSON.stringify(data)) + '</div>';
  }}
}}

async function deleteAndRedirect(runId) {{
  if (!confirm("Удалить preview run #" + runId + "? Run скроется из списка. Данные сохранятся для аудита.")) return;
  const el = document.getElementById("detail-alert");
  const resp = await fetch("/ops/campaigns/runs/" + runId + "/delete", {{method: "POST"}});
  const data = await resp.json();
  if (resp.ok) {{
    el.innerHTML = '<div class="alert alert-success">Run удалён. '
      + '<a href="/ops/campaigns">Вернуться в список.</a></div>';
  }} else {{
    el.innerHTML = '<div class="alert alert-danger">Ошибка удаления: ' +
      (data.detail || JSON.stringify(data)) + '</div>';
  }}
}}

// Which of the two contracts the operator asked for. Never inferred: §37.1
// adds whoever they typed on an explicitly weaker basis, §36.11 adds the one
// configured canary account, and an endpoint chosen automatically would hide
// which of those just happened.
let ADD_RECIPIENT_MODE = "manual";

function showAddRecipientForm(mode) {{
  ADD_RECIPIENT_MODE = (mode === "test") ? "test" : "manual";
  const isTest = ADD_RECIPIENT_MODE === "test";
  const header = document.getElementById("add-recipient-header");
  if (header) {{
    header.textContent = isTest
      ? "🧪 Добавить настроенный test recipient (§36.11)"
      : "➕ Добавить получателя вручную (§37.1)";
  }}
  const manualHint = document.getElementById("add-recipient-hint");
  const testHint = document.getElementById("add-recipient-test-hint");
  if (manualHint) manualHint.classList.toggle("d-none", isTest);
  if (testHint) testHint.classList.toggle("d-none", !isTest);
  const assignment = document.getElementById("add-karlsruhe-wrap");
  if (assignment) assignment.classList.toggle("d-none", isTest);
  document.getElementById("add-recipient-alert").innerHTML = "";
  document.getElementById("add-recipient-form").classList.remove("d-none");
}}
function hideAddRecipientForm() {{
  document.getElementById("add-recipient-form").classList.add("d-none");
  document.getElementById("add-recipient-alert").innerHTML = "";
}}

// Which contract this page's Add button follows. Rendered by the server so the
// browser never has to guess the provider from a URL.
const IS_EASYWEEK = {is_easyweek_js};
const EDITOR_CSRF = {json.dumps(editor_csrf)};

// Stable reason codes turned into sentences. The codes are what a wrapper
// branches on; an operator should not have to read them.
const MANUAL_ADD_REASONS = {{
  "manual_recipient_phone_unusable": "Телефон не распознан. Введите номер в международном формате.",
  "manual_recipient_run_not_found": "Preview не найден.",
  "manual_recipient_run_not_easyweek": "Этот preview не относится к EasyWeek.",
  "manual_recipient_run_not_editable": "Preview больше нельзя редактировать.",
  "manual_recipient_branch_unknown": "Филиал этого preview не настроен на сервере.",
  "manual_recipient_preview_frozen": "Preview занят voucher ledger — редактирование закрыто.",
  "manual_recipient_customer_absent": "В EasyWeek нет клиента с таким номером. Клиент не создаётся автоматически.",
  "manual_recipient_customer_ambiguous": "На этот номер в EasyWeek приходится несколько клиентов.",
  "manual_recipient_customer_unproven": "EasyWeek не подтвердил клиента. Повторите позже.",
  "manual_recipient_customer_name_missing": "У клиента в EasyWeek не заполнено имя — оно нужно для шаблона.",
  "manual_recipient_local_client_absent":
    "Локальной карточки нет. Для Karlsruhe требуется явное назначение филиала оператором.",
  "manual_recipient_local_client_ambiguous": "В локальной базе несколько клиентов с этим номером.",
  "manual_recipient_opted_out": "Клиент отказался от сообщений WhatsApp.",
  "manual_recipient_rows_ambiguous": "В snapshot уже есть конфликтующие строки для этого клиента.",
  "manual_recipient_branch_assignment_required":
    "Локальной карточки нет. Подтвердите назначение Karlsruhe перед добавлением.",
  "manual_recipient_branch_conflict": "Конфликт филиала / identity — клиент не переносится автоматически.",
  "manual_recipient_identity_conflict": "Конфликт identity или телефона.",
  "manual_recipient_identity_not_accepted": "Идентификатор клиента из браузера не принимается.",
}};

async function submitAddRecipient(runId) {{
  const phone = document.getElementById("add-phone").value.trim();
  // Absent for EasyWeek: that path takes the customer from server configuration
  // and refuses a client id outright rather than ignoring it.
  const cidEl = document.getElementById("add-altegio-cid");
  const cid = cidEl ? cidEl.value.trim() : "";
  const alertEl = document.getElementById("add-recipient-alert");
  if (!phone && !cid) {{
    alertEl.innerHTML = '<div class="alert alert-warning py-1 mb-0">Укажите phone или altegio_client_id</div>';
    return;
  }}
  const body = {{}};
  if (phone) body.phone = phone;
  const assignment = document.getElementById("add-karlsruhe");
  if (IS_EASYWEEK && ADD_RECIPIENT_MODE === "manual" && assignment && assignment.checked) body.assign_karlsruhe = true;
  if (cid) body.altegio_client_id = parseInt(cid);
  // §37.1 for EasyWeek: a separate endpoint from the §36.11 canary one, which
  // adds only the configured test account and must keep refusing everything
  // else. Altegio keeps its own long-standing contract.
  const endpoint = (IS_EASYWEEK && ADD_RECIPIENT_MODE === "manual")
    ? "/ops/campaigns/runs/" + runId + "/recipients/add-manual"
    : "/ops/campaigns/runs/" + runId + "/recipients/add";
  const resp = await fetch(endpoint, {{
    method: "POST",
    headers: {{"Content-Type": "application/json", "X-Ops-CSRF": EDITOR_CSRF}},
    body: JSON.stringify(body),
  }});
  const data = await resp.json();
  if (resp.ok) {{
    const rid = (data.recipient && data.recipient.id) || data.recipient_id;
    const count = (data.candidates_count === undefined || data.candidates_count === null)
      ? ''
      : ' Активных получателей: ' + data.candidates_count + '.';
    if (IS_EASYWEEK && data.action === "unchanged") {{
      alertEl.innerHTML = '<div class="alert alert-warning py-1 mb-0">Получатель уже есть в preview (id=' +
        rid + '). Повторное добавление не изменило список.' + count +
        ' <a href="/ops/campaigns/' + runId + '/recipients?status=candidate">Откройте список.</a></div>';
      return;
    }}
    const what = data.action ? (' (' + data.action + ')') : '';
    alertEl.innerHTML = '<div class="alert alert-success py-1 mb-0">Получатель добавлен (id=' +
      rid + ')' + what + '.' + count + ' <a href="">Обновите страницу.</a></div>';
  }} else {{
    // The EasyWeek path answers with a stable reason code and never with a
    // phone number, a name or a customer UUID.
    const code = (typeof data.detail === "object" && data.detail) ? data.detail.reason : null;
    const detail = MANUAL_ADD_REASONS[code]
      || code
      || (typeof data.detail === "object"
          ? (data.detail.message || JSON.stringify(data.detail))
          : (data.detail || JSON.stringify(data)));
    const safe = String(detail).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
    alertEl.innerHTML = '<div class="alert alert-danger py-1 mb-0">Ошибка: ' + safe + '</div>';
  }}
}}

async function recomputeStats(runId) {{
  const el = document.getElementById("detail-alert");
  el.innerHTML = '<div class="alert alert-info">Пересчёт статистики…</div>';
  try {{
    const resp = await fetch(
      "/ops/campaigns/runs/" + runId + "/recompute",
      {{method: "POST"}}
    );
    const data = await resp.json();
    if (resp.ok) {{
      const failedCount = (data.stats || {{}}).booked_after_service_lookup_failed_count || 0;
      if (failedCount > 0) {{
        const s = data.stats;
        const svcIds = (s.booked_after_service_lookup_failed_service_ids || []).join(", ") || "—";
        const recCount = s.booked_after_service_lookup_failed_record_count || 0;
        el.innerHTML =
          '<div class="alert alert-warning">' +
          'Recompute completed with service lookup warnings. ' +
          'Booked-after count may be undercounted. ' +
          'Failed services: ' + svcIds + '. ' +
          'Failed records: ' + recCount + '. ' +
          'Обновление страницы…' +
          '</div>';
      }} else {{
        el.innerHTML =
          '<div class="alert alert-success">' +
          'Статистика пересчитана. Обновление страницы…' +
          '</div>';
      }}
      setTimeout(() => location.reload(), 800);
    }} else {{
      el.innerHTML =
        '<div class="alert alert-danger">Ошибка: ' +
        (data.detail || JSON.stringify(data)) + '</div>';
    }}
  }} catch (err) {{
    el.innerHTML =
      '<div class="alert alert-danger">Сетевая ошибка: ' + err + '</div>';
  }}
}}
</script>
"""
    return _page(f"Campaign Run {run_id}", body)


# ---------------------------------------------------------------------------
# /ops/campaigns/{run_id}/recipients  – таблица получателей
# ---------------------------------------------------------------------------


# The four §47 outcomes as badges. A table rather than a chain of conditions,
# because the page and the recipients JSON must agree about which of the four a
# row is in, and the server decides that once in `history_check_view`.
_HISTORY_STAGE_BADGE: Final = {
    CHECK_STAGE_VERIFIED: '<span class="badge bg-success">подтверждено</span>',
    CHECK_STAGE_PROVEN_EXCLUSION: '<span class="badge bg-warning text-dark">исключено</span>',
    CHECK_STAGE_TIMED_OUT: '<span class="badge bg-secondary">чтение прервано</span>',
    CHECK_STAGE_NOT_ATTEMPTED: '<span class="badge bg-light text-dark">запрос не начинался</span>',
    CHECK_STAGE_UNVERIFIED: '<span class="badge bg-secondary">не проверено</span>',
}


def _history_check_cell(recipient: CampaignRecipient) -> str:
    """One row's §47.1 live history check, as the operator reads it.

    The sentence itself is built by the server-side view shared with the
    recipients JSON and the preview page, so three surfaces cannot come to
    disagree about what a row's history says. A count that was never proven
    prints as an em dash; it is never shown as zero, and "not checked" is never
    shown in the colour of "checked and refused".
    """
    view = history_check_view((recipient.meta or {}).get(PREVIEW_HISTORY_META_KEY))
    if view is None:
        return f'<span class="text-muted small">{_esc(HISTORY_CHECK_ABSENT_TEXT)}</span>'
    badge = _HISTORY_STAGE_BADGE.get(str(view["stage"]), '<span class="badge bg-secondary">не проверено</span>')

    def number(key: str) -> str:
        value = view[key]
        return "—" if value is None else str(value)

    counts = (
        f'<div class="small text-muted">в периоде: {number("completed_visits_in_period")}'
        f" · после периода: {number('completed_visits_after_period')}"
        f" · до периода: {number('completed_visits_before_period')}"
        f" · будущая запись: {_esc(str(view['future_booking_text']))}</div>"
    )
    code = f'<div class="small text-muted"><code>{_esc(str(view["reason"]))}</code></div>' if view["reason"] else ""
    read_at = (
        f'<div class="small text-muted">время проверки: {_esc(str(view["checked_at"]))}</div>'
        if view["checked_at"]
        else ""
    )
    return f'{badge}<div class="small">{_esc(str(view["summary"]))}</div>{counts}{code}{read_at}'


@router.get("/campaigns/{run_id}/recipients", response_class=HTMLResponse)
async def ops_campaign_recipients(request: Request, run_id: int) -> str:
    tz = _local_tz()
    session_token = request.cookies.get(SESSION_COOKIE, "")
    page_csrf = csrf_token_for(session_token) if session_token else ""
    status_filter = request.query_params.get("status", "")
    excluded_reason_filter = request.query_params.get("excluded_reason", "")
    limit_str = request.query_params.get("limit", "100")
    try:
        limit = max(1, min(int(limit_str), 1000))
    except ValueError:
        limit = 100

    async with SessionLocal() as session:
        run = await session.get(CampaignRun, run_id)
        if run is None:
            return _page(
                "Not Found",
                '<div class="alert alert-danger">Campaign run not found.</div>',
            )

        # Check if snapshot is still editable (not used by send-real)
        used_as_source = False
        if run.mode == "preview":
            src_count = await session.scalar(
                select(func.count())
                .select_from(CampaignRun)
                .where(
                    CampaignRun.source_preview_run_id == run_id,
                    CampaignRun.provider == run.provider,
                    CampaignRun.mode == "send-real",
                )
            )
            used_as_source = int(src_count or 0) > 0
        canary_locked = await preview_is_locked_by_any_canary(session, campaign_run_id=run_id)

        conditions: list[Any] = [
            CampaignRecipient.campaign_run_id == run_id,
            CampaignRecipient.provider == run.provider,
        ]
        if status_filter:
            conditions.append(CampaignRecipient.status == status_filter)
        if excluded_reason_filter:
            conditions.append(CampaignRecipient.excluded_reason == excluded_reason_filter)

        total_stmt = select(func.count()).select_from(CampaignRecipient).where(*conditions)
        total: int = (await session.scalar(total_stmt)) or 0

        stmt = select(CampaignRecipient).where(*conditions).order_by(CampaignRecipient.id.asc()).limit(limit)
        recipients = (await session.execute(stmt)).scalars().all()

    filter_form = _filter_form(
        f"/ops/campaigns/{run_id}/recipients",
        [
            (
                "status",
                "Status",
                # EasyWeek rows are only ever candidates or skipped: the other
                # statuses are stages of a delivery pipeline it does not have.
                "select:candidate,skipped"
                if run.provider == PROVIDER_EASYWEEK
                else "select:candidate,card_issued,skipped,queued,cleanup_failed",
                status_filter,
            ),
            ("excluded_reason", "Excluded Reason", "text", excluded_reason_filter),
            ("limit", "Limit", "text", str(limit)),
        ],
    )

    # Remove button только для completed preview, не используемого send-real,
    # и не занятого controlled voucher delivery canary.
    is_editable_preview = (
        run.mode == "preview" and run.status == "completed" and not used_as_source and not canary_locked
    )
    # Retry button доступен для send-real runs (не для preview). EasyWeek has no
    # send path to retry into.
    is_send_real = run.mode == "send-real" and run.provider != PROVIDER_EASYWEEK

    is_easyweek_run = run.provider == PROVIDER_EASYWEEK
    if is_easyweek_run:
        # Cards, jobs and the delivery timestamps belong to the Altegio send
        # path. For EasyWeek every one of them is permanently empty, and a
        # column of dashes reads as "not yet" rather than "not applicable".
        base_cols = [
            "ID",
            "Client ID",
            "Name",
            "Phone",
            "Status",
            "Basis",
            "Excluded Reason",
            # Kept apart from the two above on purpose: the basis says how the
            # row got here, `Excluded Reason` says what it is now, and this says
            # what the segmenter had decided before an operator overrode it.
            # Collapsing any two of them would lose which is which.
            "Было исключено автоматически",
            # §47.1. What the live read of this row's own booking history found
            # when the snapshot was created: the visit counts, whether anything
            # was booked ahead, or the named reason it could not be checked.
            # Read back from the row, never recomputed — opening a historical
            # snapshot must not start a new check.
            "Проверка истории",
            "EasyWeek customer",
            "Лок. клиент",
        ]
    else:
        base_cols = [
            "ID",
            "Client ID",
            "Name",
            "Phone",
            "Status",
            # §37.1: on what grounds this row is here. `auto` was proven by the
            # segmenter, `manual` is an operator's decision, `test` is the one
            # approved canary account — three different things that would
            # otherwise look identical in a list.
            "Basis",
            "Excluded Reason",
            "Card #",
            "Msg Job ID",
            "Sent",
            "Read",
            "Replied",
            "Booked",
            "Followup",
        ]
    # The zero-counter rows are the only ones an operator has to go and
    # check somewhere else, so the check lives on the row rather than in a form
    # that would need the person identified by hand all over again.
    show_zero_visit_check = is_easyweek_run and run.mode == "preview" and run.status == "completed"
    extra_cols: list[str] = []
    if show_zero_visit_check:
        extra_cols.append("Сверка истории")
    if is_editable_preview:
        extra_cols.append("")
    if is_send_real:
        extra_cols.append("Actions")
    cols = base_cols + extra_cols

    rows = []
    for r in recipients:
        if is_easyweek_run:
            row = [
                str(r.id),
                str(r.client_id or ""),
                _esc(r.display_name or ""),
                _esc(r.phone_e164 or ""),
                _status_badge(r.status),
                _basis_badge(r, with_audit_column=True, easyweek_proof_note=True),
                _excluded_reason_cell(r.excluded_reason),
                _excluded_reason_cell(r.auto_excluded_reason),
                _history_check_cell(r),
                # Presence only: the customer UUID is never rendered.
                "✓" if r.easyweek_customer_uuid is not None else "—",
                "✓" if r.local_client_found else "—",
            ]
        else:
            row = [
                str(r.id),
                str(r.client_id or ""),
                _esc(r.display_name or ""),
                _esc(r.phone_e164 or ""),
                _status_badge(r.status),
                _basis_badge(r),
                _esc(r.excluded_reason or ""),
                _esc(r.loyalty_card_number or ""),
                str(r.message_job_id or ""),
                _esc(_fmt_dt(r.sent_at, tz)),
                _esc(_fmt_dt(r.read_at, tz)),
                _esc(_fmt_dt(r.replied_at, tz)),
                _esc(_fmt_dt(r.booked_after_at, tz)),
                _esc(r.followup_status or ""),
            ]
        if show_zero_visit_check:
            if r.excluded_reason == ZERO_VISITS_REPORTED:
                row.append(
                    f'<button class="btn btn-sm btn-outline-info" '
                    f'onclick="checkZeroVisitHistory({run_id},{r.id})">'
                    f"&#x1F50E; Проверить историю</button>"
                    f'<div class="small mt-1" id="zero-visit-{r.id}" role="status"></div>'
                )
            else:
                row.append('<span class="text-muted small">—</span>')
        if is_editable_preview:
            # Remove is for ACTIVE candidates. A row the segmenter already
            # excluded has nothing to remove, and offering the button would
            # invite an operator to overwrite the reason it was excluded for.
            if r.excluded_reason == "manual_removed":
                row.append('<span class="text-muted small">removed</span>')
            elif r.excluded_reason:
                row.append(f'<span class="text-muted small">excluded: {_esc(r.excluded_reason)}</span>')
            elif r.status != "candidate":
                row.append(f'<span class="text-muted small">{_esc(r.status or "")}</span>')
            else:
                row.append(
                    f'<button class="btn btn-sm btn-outline-danger" '
                    f'onclick="removeRecipient({run_id},{r.id})">'
                    f"✕ Remove</button>"
                )
        if is_send_real:
            if r.message_job_id:
                row.append(
                    f'<button class="btn btn-sm btn-outline-warning" '
                    f'onclick="retryRecipient({run_id},{r.id})">'
                    f"↩ Retry</button>"
                )
            else:
                row.append('<span class="text-muted small">no job</span>')
        rows.append(row)

    table_html = _table(cols, rows) if rows else '<p class="text-muted">Нет получателей по заданным фильтрам.</p>'

    remove_js = ""
    if is_editable_preview:
        remove_js = """
<script>
async function removeRecipient(runId, recipientId) {
  if (!confirm("Исключить получателя #" + recipientId + " из snapshot? (soft-remove)")) return;
  const resp = await fetch(
    "/ops/campaigns/runs/" + runId + "/recipients/" + recipientId + "/remove",
    {method: "POST"}
  );
  const data = await resp.json();
  if (resp.ok) {
    location.reload();
  } else {
    alert("Ошибка: " + (data.detail || JSON.stringify(data)));
  }
}
</script>"""

    retry_js = ""
    if is_send_real:
        retry_js = """
<script>
async function retryRecipient(runId, recipientId) {
  if (!confirm("Retry message job for recipient #" + recipientId + "?")) return;
  const resp = await fetch(
    "/ops/campaigns/runs/" + runId + "/recipients/" + recipientId + "/retry",
    {method: "POST"}
  );
  const data = await resp.json();
  if (!resp.ok) {
    alert("Error: " + (data.detail || JSON.stringify(data)));
    return;
  }
  const outcome = data.outcome;
  if (outcome === "retried") {
    alert(
      "Retried! Job #" + data.job_id + " reset to queued.\\n" +
      "Previous status: " + data.prev_status +
      ", attempts: " + data.prev_attempts +
      ".\\nAuto-sync will update run stats after send."
    );
    location.reload();
  } else if (outcome === "already_sent") {
    alert(
      "Already sent (outbox #" + data.outbox_id + "). Retry not allowed."
    );
  } else if (outcome === "no_message_job") {
    alert("No message job found for this recipient.");
  } else if (outcome === "wrong_job_type") {
    alert("Job type " + data.job_type + " cannot be retried here.");
  } else if (outcome === "not_retryable") {
    alert("Job status '" + data.job_status + "' is not retryable.");
  } else {
    alert("Outcome: " + outcome + "\\n" + JSON.stringify(data));
  }
}
</script>"""

    zero_visit_js = ""
    if show_zero_visit_check:
        zero_visit_js = (
            """
<script>
const ZERO_VISIT_CSRF = """
            + json.dumps(page_csrf)
            + """;

// Stable codes turned into sentences. Three families, deliberately distinct:
// "не удалось подтвердить" says we will not claim whose history this is,
// "не удалось проверить" says the history itself could not be trusted, and
// "временно недоступно" says nothing is wrong with the data — only a retry is
// worth suggesting there. An unread history is never shown as 0 visits.
const ZERO_VISIT_REASONS = {
  "zero_visit_check_run_not_found": "Preview не найден.",
  "zero_visit_check_run_not_completed_easyweek_preview":
    "Это не завершённый EasyWeek preview.",
  "zero_visit_check_branch_unknown": "Филиал не настроен на сервере.",
  "zero_visit_check_recipient_not_found": "Строка не найдена в этом preview.",
  "zero_visit_check_row_not_zero_diagnostic":
    "Эта строка не является строкой со счётчиком 0.",
  "zero_visit_check_row_already_decided":
    "По этой строке уже принято решение оператора. Обновите страницу.",
  "zero_visit_check_source_not_established":
    "Источник не установлен: для этой строки не сохранена привязка к событию.",
  "zero_visit_check_source_event_unproven":
    "Не удалось подтвердить: исходное событие больше не относится к этому клиенту.",
  "zero_visit_check_source_event_ambiguous":
    "Не удалось подтвердить: для карточки несколько разных событий со счётчиком 0.",
  "zero_visit_check_customer_identity_unproven":
    "Не удалось подтвердить: личность клиента в EasyWeek не доказана.",
  "zero_visit_check_customer_identity_ambiguous":
    "Не удалось подтвердить: по этому контакту больше одной карточки.",
  "zero_visit_check_identity_uuid_conflict":
    "Не удалось подтвердить: конфликт идентификаторов клиента в EasyWeek.",
  "zero_visit_check_booking_reassigned":
    "Не удалось подтвердить: бронирование переназначено другому клиенту.",
  "zero_visit_check_history_unverified":
    "Не удалось проверить историю: ответ API неполный или некорректный.",
  "zero_visit_check_temporarily_unavailable":
    "Временно не удалось проверить историю: EasyWeek не ответил.",
  // A permanent 4xx. Deliberately NOT in the temporary family: an operator
  // told to retry a 403 would retry it forever.
  "zero_visit_check_api_refused":
    "Не удалось проверить историю: EasyWeek отказал в запросе.",
  "zero_visit_check_api_response_malformed":
    "Не удалось проверить историю: EasyWeek вернул ответ неожидаемого формата.",
  // Ours, not theirs: no key, no workspace, an unusable base URL. Nobody was
  // asked anything, so a retry changes nothing until the server is configured.
  "zero_visit_check_api_not_configured":
    "Проверка недоступна: интеграция с EasyWeek не настроена на сервере.",
  // The row holds no proof that exactly one contact was captured for this
  // booking — a row created before that proof existed. Its own sentence,
  // because an operator must not read it as "this person is unknown".
  "zero_visit_check_contact_evidence_missing":
    "Не удалось подтвердить: в строке нет доказательства единственности контакта.",
  // The identity rested on the number the delivery captured, and the card has
  // since said that number is not its own. No number and no UUID in the text.
  "zero_visit_check_contact_proof_stale":
    "Не удалось подтвердить: контакт клиента в EasyWeek изменился, прежнее совпадение больше не доказывает личность.",
  // The deadline expired on OUR rows, before EasyWeek was asked at all. Saying
  // "EasyWeek did not answer" here would send somebody to the wrong system.
  "zero_visit_check_local_deadline":
    "Проверка не успела завершиться на нашей стороне; EasyWeek не запрашивался.",
  // EasyWeek answered, and then our own phase ran out of time. Neutral on
  // purpose: blaming EasyWeek would be wrong, and so would a confirmation.
  "zero_visit_check_deadline_after_api_read":
    "Проверка не успела завершиться на нашей стороне после ответа EasyWeek.",
  "manual_batch_rate_limit": "Предыдущая проверка ещё выполняется.",
  "manual_batch_input_invalid": "Некорректный запрос.",
  "manual_batch_provider_unavailable":
    "Временно не удалось проверить историю: EasyWeek не ответил.",
  "manual_batch_database_unavailable": "База недоступна: результат не подтверждён.",
};

// Present in the history and counted as a completed visit are two facts, so a
// canceled or unfinished source booking is not reported as "не найдена".
const ZERO_VISIT_SOURCE_STATES = {
  "completed_visit": "найдена, завершена и не отменена (учтена в числе визитов)",
  "canceled": "найдена, но отменена (в числе визитов не учтена)",
  "not_completed": "найдена, но не завершена (в числе визитов не учтена)",
  "absent": "в истории не найдена",
};

function zeroVisitReason(data) {
  const code = data.reason || (data.reasons || [])[0] || "";
  let text = ZERO_VISIT_REASONS[code] || code || "Не удалось проверить историю.";
  if (data.retryable) text += " Можно повторить проверку позже.";
  return text;
}

async function checkZeroVisitHistory(runId, recipientId) {
  const box = document.getElementById("zero-visit-" + recipientId);
  box.textContent = "Читаем историю EasyWeek. Состав preview не меняется…";
  let data;
  try {
    const resp = await fetch("/ops/voucher-mailings/api/recipients/zero-visit-history", {
      method: "POST",
      credentials: "same-origin",
      headers: {"Content-Type": "application/json", "X-Ops-CSRF": ZERO_VISIT_CSRF},
      // Two ids. The server re-derives the client, the branch, the period and
      // the source booking itself; this page never names a customer.
      body: JSON.stringify({preview_run_id: runId, campaign_recipient_id: recipientId})
    });
    data = await resp.json();
  } catch (err) {
    box.textContent = "Сетевая ошибка: не удалось проверить историю. Состав preview не изменён.";
    return;
  }
  if (!data.ok) {
    // Never "строка осталась исключённой" here. This tab may have been open
    // while another one included the person, and the refusal above says so in
    // its own words; asserting the old state would contradict the server.
    box.textContent = zeroVisitReason(data) + " Эта проверка ничего не изменила.";
    return;
  }
  const sourceState = ZERO_VISIT_SOURCE_STATES[data.source_booking_state] ||
    String(data.source_booking_state || "не определено");
  const parts = [
    "Счётчик из события: " + data.event_visits_total + ".",
    "Завершённых неотменённых визитов по истории API: " + data.completed_visit_count + ".",
    "Исходная запись: " + sourceState + ".",
    "Активная будущая запись: " + (data.active_future_booking ? "есть" : "нет") + ".",
    "Проверено: " + data.checked_at + ".",
    // The row's state as the SERVER read it while checking, not as this page
    // assumed when it drew the button.
    "Состояние строки на момент проверки: исключена.",
    "Просмотр не меняет состав preview и не даёт права на выдачу ваучера."
  ];
  box.textContent = parts.join(" ");
}
</script>"""
        )

    body = f"""
<div class="d-flex justify-content-between align-items-center mb-3">
  <h4>👥 Recipients — Run #{run_id}</h4>
  <div>
    <a href="/ops/campaigns/{run_id}" class="btn btn-sm btn-outline-secondary me-2">← Run detail</a>
    <span class="badge bg-secondary">{total} total</span>
  </div>
</div>
{filter_form}
{table_html}
{remove_js}
{retry_js}
{zero_visit_js}
"""
    return _page(f"Recipients — Run {run_id}", body)


# ---------------------------------------------------------------------------
# /ops/ → redirect to monitoring
# ---------------------------------------------------------------------------


@router.get("", response_class=HTMLResponse)
@router.get("/", response_class=HTMLResponse)
async def ops_index() -> HTMLResponse:
    return HTMLResponse(
        '<meta http-equiv="refresh" content="0;url=/ops/monitoring">',
        status_code=302,
        headers={"Location": "/ops/monitoring"},
    )


# ---------------------------------------------------------------------------
# /ops/login  /ops/logout  (public – no auth dependency)
# ---------------------------------------------------------------------------


def _login_page(error: str = "") -> str:
    error_html = f'<div class="alert alert-danger mt-3">{_esc(error)}</div>' if error else ""
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Ops Login</title>
  <link rel="stylesheet"
    href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css"
    integrity="sha384-QWTKZyjpPEjISv5WaRU9OFeRpok6YctnYmDr5pNlyT2bRjXh0JMhjY6hW+ALEwIH"
    crossorigin="anonymous">
</head>
<body class="bg-light d-flex justify-content-center align-items-center min-vh-100">
  <div class="card shadow-sm p-4" style="min-width:320px">
    <h5 class="card-title mb-3 text-center">🤖 Ops Login</h5>
    {error_html}
    <form method="post" action="/ops/login">
      <div class="mb-3">
        <label class="form-label">Username</label>
        <input type="text" name="username" class="form-control"
               autocomplete="username" required autofocus>
      </div>
      <div class="mb-3">
        <label class="form-label">Password</label>
        <input type="password" name="password" class="form-control"
               autocomplete="current-password" required>
      </div>
      <button type="submit" class="btn btn-primary w-100">Login</button>
    </form>
  </div>
</body>
</html>"""


@login_router.get("/login", response_class=HTMLResponse)
async def ops_login_get(request: Request) -> Response:
    ops_user = settings.ops_user
    ops_pass = settings.ops_pass
    signing_key = settings.ops_secret or ops_pass
    # If already authenticated via session cookie, skip the login page
    if ops_user:
        session = request.cookies.get(SESSION_COOKIE, "")
        if session and check_session_token(session, ops_user, signing_key):
            return RedirectResponse("/ops/monitoring", status_code=302)
    return HTMLResponse(_login_page())


@login_router.post("/login", response_class=HTMLResponse)
async def ops_login_post(
    request: Request,
    username: str = Form(...),
    password: str = Form(...),
) -> Response:
    import posixpath

    ops_user = settings.ops_user
    ops_pass = settings.ops_pass
    signing_key = settings.ops_secret or ops_pass

    next_url = request.query_params.get("next", "/ops/monitoring")
    # Prevent open-redirect: normalise and allow only /ops/* paths
    next_url = posixpath.normpath(next_url)
    if not next_url.startswith("/ops/"):
        next_url = "/ops/monitoring"

    valid = bool(
        ops_user
        and secrets.compare_digest(username.encode(), ops_user.encode())
        and secrets.compare_digest(password.encode(), ops_pass.encode())
    )

    if not valid:
        return HTMLResponse(_login_page(error="Invalid username or password"), status_code=401)

    token = make_session_token(ops_user, signing_key)
    response: Response = RedirectResponse(next_url, status_code=303)
    response.set_cookie(
        SESSION_COOKIE,
        token,
        max_age=SESSION_MAX_AGE,
        httponly=True,
        samesite="lax",
        secure=settings.env != "dev",
    )
    return response


@login_router.post("/logout")
async def ops_logout() -> Response:
    response: Response = RedirectResponse("/ops/login", status_code=303)
    response.delete_cookie(SESSION_COOKIE)
    return response
