"""§47.1 — the live history check a new EasyWeek preview's audience must pass.

The defect this exists for
--------------------------
Two different completed October bookings for one customer. EasyWeek delivered
``booking-succeeded`` for the first with ``visits_total=0`` and for the second
with ``visits_total=1``. Both deliveries were stored, and the local
pre-selection — which can only read what arrived — took the second one for a
first visit and published the row. The customer's full EasyWeek history showed
two completed visits and nothing booked ahead. The voucher exists to bring a
one-time visitor back, so that row should never have been in the audience.

No local rule can close this. A counter in a webhook is a claim about a moment
that has passed; the number of visits a person has made is a property of the
whole history, and only the provider holds that. So before the automatic
audience is written, every preliminary candidate is re-proven against a
read-only GET of its own source booking and of its customer's complete booking
list.

What this module is and is not
------------------------------
It is a bounded, strictly read-only phase between segmentation and persistence.
It opens no transaction, takes no lock and writes nothing: the caller runs it
with no session held and then saves the rows and the counters atomically in one
short transaction of its own.

It is not a second eligibility rule. The local checks — the source event, the
branch, the service, the identity, the phone, the opt-out — all still apply and
are unchanged; a candidate must pass them first to be offered here at all.
And it is not permission to send: a verified composition still faces the §44.4
re-check, the fences and the separate send authorisation.

Limits, and why there are three of them
---------------------------------------
``MAX_CONCURRENT_CANDIDATE_READS`` bounds one preview. ``_workspace_slots``
bounds the whole process, because the EasyWeek quota is one workspace's quota:
two operators creating previews for two different branches at the same time
share it, and a per-preview limit alone would let them multiply. A deadline
bounds the phase in time, and a per-candidate timeout stops one slow card from
spending the whole budget. ``Retry-After``, the retry schedule and the
per-request timeout belong to :class:`EasyWeekClient` and are not restated here.

Uncertainty is not a verdict
----------------------------
A 429, a timeout, a 5xx, an incomplete pagination, a mismatched identity and an
unfinished deadline all mean the same thing for the audience: the row is not
published. They do NOT mean the same thing to an operator, so each keeps its own
stable reason and its own disposition, and a technical failure is never reported
as a proven business exclusion — nor as zero visits.
"""

from __future__ import annotations

import asyncio
import uuid
from collections import Counter
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import AsyncIterator, Awaitable, Callable, Final, Sequence

from altegio_bot.campaigns.easyweek_candidate_owner import owner_refusal
from altegio_bot.campaigns.easyweek_customer_history import (
    API_CONFIGURATION_UNAVAILABLE,
    API_QUOTA_EXHAUSTED,
    CANDIDATE_IDENTITY_AMBIGUOUS,
    SOURCE_BOOKING_OWNER_CHANGED,
    CustomerHistoryReader,
    FirstVisitHistoryFacts,
    FutureBookingState,
    LiveProofDisposition,
    classify_read_failure,
    prove_first_visit_composition,
)
from altegio_bot.campaigns.easyweek_read_quota import (
    QuotaExhausted,
    QuotaLimitedReader,
    ReadQuota,
    workspace_read_quota,
)
from altegio_bot.db import SessionLocal
from altegio_bot.easyweek_client import EasyWeekClient, EasyWeekConfigError, EasyWeekError
from altegio_bot.easyweek_locations import EasyWeekLocation
from altegio_bot.easyweek_log_redaction import redact_easyweek_url_logging
from altegio_bot.utils import utcnow

# The durable, PII-free record of this phase's answer for one row. Stored on the
# recipient so an excluded row can be investigated later without re-reading
# anybody's history, and so a historical snapshot keeps the facts it was
# published from.
PREVIEW_HISTORY_META_KEY: Final = "easyweek_preview_history"

# This phase's own two reasons. Everything else it reports comes from the shared
# history vocabulary, so the codes an operator sees here and on the voucher
# screens are the same codes.
HISTORY_CHECK_NOT_ATTEMPTED: Final = "easyweek_campaign_history_check_not_attempted"
HISTORY_CHECK_DEADLINE: Final = "easyweek_campaign_history_check_deadline"

# One preview's concurrency. Two, like the manual batch reader: enough to hide
# per-request latency, small enough that one preview cannot be the reason a
# webhook retry is rate-limited.
MAX_CONCURRENT_CANDIDATE_READS: Final = 2
# The whole process's concurrency against one EasyWeek workspace, whatever is
# running: previews for different branches, and anything else that borrows this
# gate. Deliberately not per-branch — the quota is not per-branch.
WORKSPACE_CONCURRENT_READS: Final = 4
# One candidate's own bound. Three reads plus pacing, generously; past this the
# card is uncertain rather than slow.
PER_CANDIDATE_TIMEOUT_SECONDS: Final = 30.0
# The phase's bound, scaled to the audience it is actually about so a one-person
# preview does not inherit a three-minute allowance.
FIXED_BUDGET_SECONDS: Final = 15.0
PER_CANDIDATE_BUDGET_SECONDS: Final = 8.0
BUDGET_CEILING_SECONDS: Final = 240.0
# Between reads of one card, as the §33 live guard paces its own.
READ_PAUSE_SECONDS: Final = 0.2

_workspace_slots: asyncio.Semaphore | None = None


def _slots() -> asyncio.Semaphore:
    """The process-wide gate, created on the running loop and then reused.

    Built lazily rather than at import: a module-level ``Semaphore`` binds to
    whichever loop imported the module, which in tests is not the loop the
    checks run on.
    """
    global _workspace_slots
    if _workspace_slots is None:
        _workspace_slots = asyncio.Semaphore(WORKSPACE_CONCURRENT_READS)
    return _workspace_slots


def check_budget_seconds(candidates: int) -> float:
    """The bound this phase gives one preview with *candidates* rows to verify."""
    counted = max(0, int(candidates))
    return min(FIXED_BUDGET_SECONDS + PER_CANDIDATE_BUDGET_SECONDS * counted, BUDGET_CEILING_SECONDS)


@dataclass(frozen=True)
class PreviewCandidate:
    """One preliminary automatic candidate, by the identity its proof names.

    ``client_id`` is the key the segmenter already made unique per preview, and
    ``booking_uuid`` is the source booking that row was proven from.

    The two identity fields are the local card's own binding, carried so the
    provider's answer can be held against it. A booking is mutable: EasyWeek can
    move it to a different customer after the delivery that proved this
    candidate was stored, and without this the check would read the NEW owner's
    card and history and publish THIS client's row on them. ``stored_customer_uuid``
    is the card's proven UUID where it has one; ``numeric_customer_id`` is the
    external customer id every EasyWeek card carries, which is what an older
    card not yet reached by the UUID bridge is identified by.

    No phone and no name: neither identifies anybody here, and matching on
    either is the guess §44.2 forbids.
    """

    client_id: int
    booking_uuid: uuid.UUID
    stored_customer_uuid: uuid.UUID | None = None
    numeric_customer_id: int | None = None


@dataclass
class PreviewHistoryOutcome:
    """Every candidate's facts, plus the two moments §47.1 keeps apart."""

    # The one server moment that defines this preview. Every candidate's rule is
    # applied against it, so the snapshot is reproducible and two rows cannot be
    # judged against two different "nows".
    cutoff: datetime
    # When the live phase ran. A separate field on purpose: an operator reading a
    # row has to know both when the rule was applied and when the data was seen.
    started_at: datetime
    finished_at: datetime
    facts: dict[int, FirstVisitHistoryFacts] = field(default_factory=dict)
    coverage: Counter[str] = field(default_factory=Counter)
    reason_counts: Counter[str] = field(default_factory=Counter)

    def safe_meta(self) -> dict[str, object]:
        return {
            "cutoff": self.cutoff.isoformat(),
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat(),
            "coverage": {key: int(value) for key, value in sorted(self.coverage.items())},
            "reason_counts": dict(sorted(self.reason_counts.items())),
        }


@asynccontextmanager
async def default_reader() -> AsyncIterator[CustomerHistoryReader]:
    """The production reader: one client for the whole phase, closed after it.

    The log redaction is installed BEFORE the client is constructed, not merely
    before the first request: ``httpx`` logs the full URL at INFO, the web
    application runs at INFO, and every URL this phase builds names a human —
    ``/bookings/{uuid}``, ``/customers/{uuid}``, ``?customer_uuid=...``. A
    container log is not somewhere an identifier can be taken back out of, and a
    client can log while it connects.
    """
    redact_easyweek_url_logging()
    async with EasyWeekClient() as client:
        yield client


# How the phase gets its reader: a zero-argument factory returning an async
# context manager. Production passes none and gets :func:`default_reader`; a
# test passes its own synthetic reader, which is the only way the control case
# can be reproduced without touching a real workspace.
ReaderFactory = Callable[[], AbstractAsyncContextManager[CustomerHistoryReader]]

# Given a candidate and the customer the provider says its booking belongs to
# NOW, is that the candidate's own client? ``None`` for yes, a stable reason code
# for no or for "cannot be told".
OwnerResolver = Callable[[PreviewCandidate, uuid.UUID], Awaitable[str | None]]


async def default_owner_resolver(candidate: PreviewCandidate, observed: uuid.UUID) -> str | None:
    """The production resolver: §44.2's identity rule, read in its own session.

    A SHORT read-only session per question, opened after the booking has been
    read and closed before the next request goes out. This phase must never hold
    a transaction across HTTP, and it does not: there is no transaction here,
    only two indexed lookups.
    """
    async with SessionLocal() as session:
        return await owner_refusal(
            session,
            stored_customer_uuid=candidate.stored_customer_uuid,
            numeric_customer_id=candidate.numeric_customer_id,
            observed_customer_uuid=observed,
        )


def _unavailable(exc: BaseException) -> FirstVisitHistoryFacts:
    """A reader that could not even be opened, as one candidate's facts."""
    if isinstance(exc, EasyWeekConfigError):
        reason, disposition = API_CONFIGURATION_UNAVAILABLE, LiveProofDisposition.PERMANENT_REFUSAL
    elif isinstance(exc, EasyWeekError):
        reason, disposition = classify_read_failure(exc, stage="source")
    else:
        reason, disposition = API_CONFIGURATION_UNAVAILABLE, LiveProofDisposition.PERMANENT_REFUSAL
    return FirstVisitHistoryFacts(disposition=disposition, reason=reason, checked_at=utcnow())


def _not_attempted(reason: str, *, checked_at: datetime) -> FirstVisitHistoryFacts:
    """A candidate this phase never got to. Uncertainty, never an exclusion."""
    return FirstVisitHistoryFacts(
        disposition=LiveProofDisposition.RETRYABLE_UNCERTAINTY,
        reason=reason,
        future_booking=FutureBookingState.UNCHECKED,
        checked_at=checked_at,
    )


# The two reasons that mean no request was ever made for this row. They are not
# findings about anybody, and counting them among the rows that were checked is
# how a total comes to claim more verification than actually happened.
_NOT_ATTEMPTED_REASONS: Final = frozenset({HISTORY_CHECK_NOT_ATTEMPTED, HISTORY_CHECK_DEADLINE})


def _count(outcome: PreviewHistoryOutcome, facts: FirstVisitHistoryFacts) -> None:
    outcome.coverage["history_candidates"] += 1
    attempted = facts.reason not in _NOT_ATTEMPTED_REASONS
    if attempted:
        # "Checked" means a request went out and an answer came back for THIS
        # row. A row the phase never reached is counted below instead, so
        # `history_checked_candidates` can be read as what it says.
        outcome.coverage["history_checked_candidates"] += 1
    else:
        outcome.coverage["history_not_attempted"] += 1
    if facts.ready:
        outcome.coverage["history_verified_first_visit"] += 1
        return
    if facts.proven_business_exclusion:
        outcome.coverage["history_proven_exclusions"] += 1
    elif attempted:
        # A refusal nobody can act on as a fact about the customer. Counted apart
        # so the totals never present "we could not check" as "we checked".
        outcome.coverage["history_unverified_candidates"] += 1
    if facts.reason is not None:
        outcome.reason_counts[facts.reason] += 1


async def verify_preview_candidates(
    candidates: Sequence[PreviewCandidate],
    *,
    location: EasyWeekLocation,
    period_start: datetime,
    period_end: datetime,
    cutoff: datetime,
    reader_factory: ReaderFactory | None = None,
    owner_resolver: OwnerResolver | None = None,
    quota: ReadQuota | None = None,
    pause: Callable[[float], Awaitable[None]] | None = None,
    budget_seconds: float | None = None,
) -> PreviewHistoryOutcome:
    """Re-prove every preliminary candidate live, bounded, and report the facts.

    Deterministic in what it returns: candidates are read in a fixed order and
    the result is keyed by client id, so two runs over the same data produce the
    same answer in the same order whatever the network did.

    Never raises for a provider failure. A candidate whose check failed, timed
    out or was never reached comes back with its own reason and an ``UNCHECKED``
    future-booking state — the caller excludes it from the automatic audience and
    keeps the facts on the row.
    """
    started = utcnow()
    ordered = sorted(candidates, key=lambda item: (item.client_id, str(item.booking_uuid)))
    outcome = PreviewHistoryOutcome(cutoff=cutoff, started_at=started, finished_at=started)
    if not ordered:
        outcome.finished_at = utcnow()
        return outcome

    budget = check_budget_seconds(len(ordered)) if budget_seconds is None else budget_seconds
    factory = reader_factory or default_reader
    resolver = owner_resolver or default_owner_resolver
    permits = quota if quota is not None else workspace_read_quota()
    # The instant past which neither a quota wait nor a read is worth starting.
    # Read off the quota's own clock, so the two agree about what "too late"
    # means — and so a test that controls the window also controls the deadline.
    quota_deadline = permits.now() + budget
    sleeper = pause or asyncio.sleep
    local = asyncio.Semaphore(MAX_CONCURRENT_CANDIDATE_READS)
    timed_out = False
    shared = _slots()
    facts: dict[int, FirstVisitHistoryFacts] = {}

    async def one(reader: CustomerHistoryReader, candidate: PreviewCandidate) -> None:
        async def owner_check(observed: uuid.UUID) -> str | None:
            return await resolver(candidate, observed)

        # Both gates, the shared one outermost: a preview waiting for workspace
        # budget must not also be holding one of its own two slots.
        async with shared, local:
            try:
                async with asyncio.timeout(PER_CANDIDATE_TIMEOUT_SECONDS):
                    result = await prove_first_visit_composition(
                        reader,
                        expected_booking_uuid=candidate.booking_uuid,
                        location=location,
                        period_start=period_start,
                        period_end=period_end,
                        cutoff=cutoff,
                        checked_at=utcnow(),
                        owner_check=owner_check,
                        pause=sleeper,
                        pause_sec=READ_PAUSE_SECONDS,
                    )
            except TimeoutError:
                result = _not_attempted(HISTORY_CHECK_DEADLINE, checked_at=utcnow())
            except QuotaExhausted:
                # Reached only when the permit could not be taken outside a read
                # — the reads themselves answer this with the same code through
                # `classify_read_failure`. Uncertainty either way: the row is not
                # published and nothing is claimed about the customer.
                result = _not_attempted(API_QUOTA_EXHAUSTED, checked_at=utcnow())
            except EasyWeekError as exc:
                reason, disposition = classify_read_failure(exc, stage="source")
                result = FirstVisitHistoryFacts(disposition=disposition, reason=reason, checked_at=utcnow())
        # Written after the gates are released, and only ever by this task for
        # this candidate: a cancelled sibling leaves no partial entry behind.
        facts[candidate.client_id] = result

    try:
        async with factory() as opened:
            # Every GET of this phase takes a permit, the client's own retries
            # included. The wrapper is where that happens, so no caller of the
            # reader has to remember to ask.
            reader = QuotaLimitedReader(opened, quota=permits, deadline=quota_deadline)
            tasks = [asyncio.create_task(one(reader, candidate)) for candidate in ordered]
            try:
                async with asyncio.timeout(budget):
                    await asyncio.gather(*tasks)
            except TimeoutError:
                # The phase ran out of time. What finished is kept — those reads
                # were paid for and answered — and what did not gets the
                # deadline's own reason rather than the generic one, so an
                # operator can tell "we ran out of time" from "we never asked".
                timed_out = True
            finally:
                for task in tasks:
                    if not task.done():
                        task.cancel()
                # Joined before the reader closes, so no provider request can
                # outlive this phase and overlap the write transaction.
                await asyncio.gather(*tasks, return_exceptions=True)
    except (EasyWeekError, OSError) as exc:
        # The reader itself could not be opened or died outside a candidate's
        # own read. Every candidate is unverified, with one honest reason.
        shared_failure = _unavailable(exc)
        for candidate in ordered:
            facts.setdefault(candidate.client_id, shared_failure)

    checked_at = utcnow()
    for candidate in ordered:
        result = facts.get(candidate.client_id)
        if result is None:
            result = _not_attempted(
                HISTORY_CHECK_DEADLINE if timed_out else HISTORY_CHECK_NOT_ATTEMPTED,
                checked_at=checked_at,
            )
        outcome.facts[candidate.client_id] = result
        _count(outcome, result)
    outcome.finished_at = utcnow()
    return outcome


__all__ = [
    "HISTORY_CHECK_DEADLINE",
    "HISTORY_CHECK_NOT_ATTEMPTED",
    "MAX_CONCURRENT_CANDIDATE_READS",
    "PREVIEW_HISTORY_META_KEY",
    "WORKSPACE_CONCURRENT_READS",
    "OwnerResolver",
    "PreviewCandidate",
    "PreviewHistoryOutcome",
    "check_budget_seconds",
    "default_owner_resolver",
    "default_reader",
    "history_check_view",
    "verify_preview_candidates",
]


# ---------------------------------------------------------------------------
# §47.1 / §47 FIX 2 — the same facts, as the sentence an operator reads
# ---------------------------------------------------------------------------
#
# Built on the server, from the row's own stored facts, and served to every
# surface: the preview page, the campaign detail page and the recipients JSON.
# Deliberately NOT re-derived in the browser. Three screens deriving the same
# sentence is three chances for one of them to say "0 visits" about a history
# nobody managed to read, which is the whole class of defect §47 is about.
#
# A historical snapshot is served by the very same function, because it reads
# the dict that was SAVED with the row rather than anything recomputed: opening
# an old preview shows what it was published on and starts no new check.

_FUTURE_BOOKING_TEXT: Final = {
    FutureBookingState.PRESENT.value: "есть",
    FutureBookingState.ABSENT.value: "нет",
    FutureBookingState.UNCHECKED.value: "не проверено",
}

# Why each reason stopped this row, in the operator's words. Codes stay stable
# and are shown as well, because a runbook and a report speak in codes.
_REASON_TEXT: Final = {
    "easyweek_campaign_completed_visits_not_one": "Завершённых визитов не ровно один",
    "easyweek_campaign_source_visit_outside_period": "Исходный визит не входит в период кампании",
    "easyweek_campaign_active_future_booking": "Есть активная будущая запись",
    "easyweek_campaign_source_booking_canceled": "Исходное бронирование отменено",
    "easyweek_campaign_source_booking_not_completed": "Исходное бронирование не завершено",
    "easyweek_campaign_source_booking_absent_from_history": "Исходной записи нет в истории клиента",
    "easyweek_campaign_source_booking_state_mismatch": "Состояние исходной записи не совпадает с историей",
    "easyweek_campaign_booking_uuid_mismatch": "Ответ относится к другому бронированию",
    "easyweek_campaign_booking_location_mismatch": "Бронирование относится к другому филиалу",
    "easyweek_campaign_booking_not_found": "Бронирование не найдено в EasyWeek",
    "easyweek_campaign_booking_service_count_unproven": "Состав услуг бронирования не доказан",
    "easyweek_campaign_source_customer_uuid_unproven": "Бронирование не называет клиента",
    "easyweek_campaign_source_booking_malformed": "Ответ по бронированию не соответствует контракту",
    "easyweek_campaign_customer_not_found": "Карточка клиента не найдена",
    "easyweek_campaign_customer_uuid_mismatch": "Карточка принадлежит другому клиенту",
    "easyweek_campaign_customer_response_malformed": "Ответ по карточке не соответствует контракту",
    "easyweek_campaign_customer_history_unreadable": "Историю клиента не удалось прочитать",
    "easyweek_campaign_history_pagination_incomplete": "История прочитана не полностью",
    "easyweek_campaign_history_pagination_inconsistent": "Пагинация истории противоречива",
    "easyweek_campaign_history_pagination_unbounded": "История превышает допустимое число страниц",
    "easyweek_campaign_history_row_malformed": "Строка истории не соответствует контракту",
    "easyweek_campaign_history_identity_mismatch": "В истории встретился другой клиент",
    "easyweek_campaign_history_duplicate_booking_uuid": "В истории повторяется одно бронирование",
    "easyweek_campaign_api_retryable_uncertainty": "EasyWeek временно не ответил",
    "easyweek_campaign_api_configuration_unavailable": "Доступ к EasyWeek не настроен",
    "easyweek_campaign_registry_unavailable": "Филиал отсутствует в серверном реестре",
    SOURCE_BOOKING_OWNER_CHANGED: "Бронирование принадлежит другому клиенту",
    CANDIDATE_IDENTITY_AMBIGUOUS: "Идентичность клиента неоднозначна",
    API_QUOTA_EXHAUSTED: "Исчерпан лимит запросов к EasyWeek",
    HISTORY_CHECK_DEADLINE: "Проверка не успела в отведённое время",
    HISTORY_CHECK_NOT_ATTEMPTED: "Проверка не выполнялась",
}


def _plural_visits(count: int) -> str:
    tail = count % 100
    if 11 <= tail <= 14:
        return "визитов"
    last = count % 10
    if last == 1:
        return "визит"
    if 2 <= last <= 4:
        return "визита"
    return "визитов"


def history_check_view(meta: object) -> dict[str, object] | None:
    """One row's live history check, ready for a screen and for JSON.

    ``None`` means this row was never part of the live phase — an Altegio row,
    a manual addition, the zero-counter diagnostic, or a preview created before
    §47. That is deliberately distinct from "checked and not verified": a row
    with no check must not be drawn in the colour of one that failed.

    Counts are repeated only when the stored facts actually hold them. A history
    that was never completed carries ``None``, and this renders "неизвестно" —
    never ``0``.
    """
    if not isinstance(meta, dict):
        return None
    disposition = meta.get("disposition")
    if not isinstance(disposition, str):
        return None
    reason = meta.get("reason") if isinstance(meta.get("reason"), str) else None
    complete = meta.get("history_complete") is True
    future = meta.get("future_booking")
    future_state = (
        future if isinstance(future, str) and future in _FUTURE_BOOKING_TEXT else (FutureBookingState.UNCHECKED.value)
    )

    def count(key: str) -> int | None:
        value = meta.get(key)
        return value if type(value) is int else None

    total = count("completed_visits_total")
    before = count("completed_visits_before_period")
    inside = count("completed_visits_in_period")
    after = count("completed_visits_after_period")
    verified = disposition == LiveProofDisposition.READY.value
    proven_exclusion = disposition == LiveProofDisposition.BUSINESS_EXCLUSION.value
    future_sentence = f"Активная будущая запись: {_FUTURE_BOOKING_TEXT[future_state]}."

    parts: list[str] = []
    if verified:
        parts.append("Подтверждён ровно один завершённый визит, и это исходный визит периода кампании.")
        parts.append(future_sentence)
    elif not complete:
        # The honest answer, and the one the old code could not give: nothing is
        # known about the visits, so no number is printed at all.
        parts.append(f"Историю не удалось проверить: {_REASON_TEXT.get(reason or '', reason or 'причина не указана')}.")
        parts.append("Число завершённых визитов неизвестно.")
        parts.append(future_sentence)
    else:
        if inside is not None and inside >= 2:
            parts.append(f"В периоде кампании — {inside} завершённых {_plural_visits(inside)}.")
        elif inside == 1 and after:
            parts.append(
                f"В периоде кампании — 1 визит, после окончания периода клиент вернулся ещё раз "
                f"({after} {_plural_visits(after)})."
            )
        elif inside == 1:
            # One visit in the month and no return. Said out loud even though it
            # is the good half of the answer: this row is refused for some OTHER
            # reason — an active future booking, say — and an operator reading
            # only that reason would not know whether the month itself was fine.
            parts.append("В периоде кампании — 1 завершённый визит.")
        elif inside == 0 and total:
            parts.append(f"В периоде кампании завершённых визитов нет, всего в истории — {total}.")
        elif total == 0:
            parts.append("Завершённых визитов в истории нет.")
        if before:
            parts.append(f"До начала периода — {before} завершённых {_plural_visits(before)}.")
        if reason == "easyweek_campaign_source_visit_outside_period":
            parts.append("Исходный визит не входит в календарный период выбранного филиала.")
        if future_state == FutureBookingState.PRESENT.value:
            parts.append("Есть активная будущая запись.")
        else:
            parts.append(future_sentence)
        if not parts:  # pragma: no cover - defensive; a complete history always says something
            parts.append(_REASON_TEXT.get(reason or "", reason or "Состав не подтверждён") + ".")

    return {
        "checked": True,
        "verified": verified,
        "proven_exclusion": proven_exclusion,
        "history_complete": complete,
        "reason": reason,
        "reason_text": _REASON_TEXT.get(reason or "") if reason else None,
        "completed_visits_total": total,
        "completed_visits_before_period": before,
        "completed_visits_in_period": inside,
        "completed_visits_after_period": after,
        "source_visit_in_period": meta.get("source_visit_in_period")
        if isinstance(meta.get("source_visit_in_period"), bool)
        else None,
        "future_booking": future_state,
        "future_booking_text": _FUTURE_BOOKING_TEXT[future_state],
        "pages_read": count("pages_read"),
        "checked_at": meta.get("checked_at") if isinstance(meta.get("checked_at"), str) else None,
        "summary": " ".join(parts),
    }
