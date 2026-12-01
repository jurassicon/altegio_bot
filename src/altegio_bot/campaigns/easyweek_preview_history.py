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
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import AsyncIterator, Awaitable, Callable, Final, Sequence

from altegio_bot.campaigns.easyweek_candidate_owner import (
    OwnerVerdict,
    WorkspaceLookup,
    contact_route_local_refusal,
    contact_route_lookup_refusal,
    destination_refusal,
    lookup_workspace_contact,
    owner_binding_verdict,
)
from altegio_bot.campaigns.easyweek_customer_history import (
    API_CONFIGURATION_UNAVAILABLE,
    API_QUOTA_EXHAUSTED,
    API_RETRYABLE_UNCERTAINTY,
    API_THROTTLED,
    BOOKING_CANCELED,
    BOOKING_LOCATION_MISMATCH,
    BOOKING_NOT_FOUND,
    BOOKING_SERVICE_COUNT_UNPROVEN,
    BOOKING_UUID_MISMATCH,
    CANDIDATE_CONTACT_NOT_CONFIRMED,
    CANDIDATE_IDENTITY_AMBIGUOUS,
    CANDIDATE_IDENTITY_LISTING_INCOMPLETE,
    CUSTOMER_NOT_FOUND,
    CUSTOMER_UUID_MISMATCH,
    FACT_SOURCE_EASYWEEK,
    FACT_SOURCE_LOCAL,
    FACT_SOURCE_UNCHECKED,
    HISTORY_DUPLICATE_BOOKING_UUID,
    HISTORY_IDENTITY_MISMATCH,
    HISTORY_PAGINATION_INCOMPLETE,
    HISTORY_PAGINATION_INCONSISTENT,
    HISTORY_PAGINATION_UNBOUNDED,
    HISTORY_ROW_MALFORMED,
    HISTORY_SOURCE_BOOKING_STATE_MISMATCH,
    SOURCE_BOOKING_NOT_COMPLETED,
    SOURCE_BOOKING_OWNER_CHANGED,
    SOURCE_CUSTOMER_UUID_UNPROVEN,
    ContactVerdict,
    CustomerHistoryReader,
    FirstVisitHistoryFacts,
    FutureBookingState,
    LiveProofDisposition,
    classify_read_failure,
    prove_first_visit_composition,
    read_error_fact_source,
    read_error_http_status,
)
from altegio_bot.campaigns.easyweek_eligibility import REGISTRY_UNAVAILABLE
from altegio_bot.campaigns.easyweek_read_quota import (
    QuotaExhausted,
    QuotaLimitedReader,
    ReadProgress,
    ReadQuota,
    WorkspacePaused,
    workspace_read_quota,
)
from altegio_bot.db import LocalDatabaseUnavailable, SessionLocal, local_database_read
from altegio_bot.easyweek_client import (
    EasyWeekClient,
    EasyWeekConfigError,
    EasyWeekError,
)
from altegio_bot.easyweek_locations import EasyWeekLocation
from altegio_bot.easyweek_log_redaction import redact_easyweek_url_logging
from altegio_bot.easyweek_migration.customer_api import CustomerLookup
from altegio_bot.utils import utcnow
from altegio_bot.webhooks.common import normalize_phone_candidate

# The durable, PII-free record of this phase's answer for one row. Stored on the
# recipient so an excluded row can be investigated later without re-reading
# anybody's history, and so a historical snapshot keeps the facts it was
# published from.
PREVIEW_HISTORY_META_KEY: Final = "easyweek_preview_history"

# This phase's own two reasons. Everything else it reports comes from the shared
# history vocabulary, so the codes an operator sees here and on the voucher
# screens are the same codes.
# No request was ever made for this row: the phase ran out of budget before
# reaching it, or stopped for a reason that is not about this person at all.
HISTORY_CHECK_NOT_ATTEMPTED: Final = "easyweek_campaign_history_check_not_attempted"
# The phase's overall deadline passed while this row was still unread. Like the
# one above, nothing was asked about this person.
HISTORY_CHECK_DEADLINE: Final = "easyweek_campaign_history_check_deadline"
# Reads for this row HAD started and did not finish in time. A different fact to
# the two above and kept apart from them: this row cost the workspace requests,
# the answer is genuinely unknown rather than unasked, and an operator retrying
# it is retrying something that was under way.
HISTORY_CHECK_TIMED_OUT: Final = "easyweek_campaign_history_check_timed_out"

LOCAL_DATABASE_UNAVAILABLE: Final = "easyweek_campaign_local_database_unavailable"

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

    Contact-only proof uses the independently captured number and the verified
    workspace card. The final address is checked separately.
    """

    client_id: int
    booking_uuid: uuid.UUID
    stored_customer_uuid: uuid.UUID | None = None
    numeric_customer_id: int | None = None
    # The number this workspace captured AT THE SOURCE BOOKING — the webhook's
    # own normalisation of the delivery this candidate was proven from. §44.2's
    # second identity route, and the only evidence an older card with no stored
    # UUID and no workspace binding can still offer about itself.
    #
    # Deliberately not the card's current number and not the booking's current
    # owner's: both of those are what the route exists to check AGAINST. Held in
    # memory for the length of this phase and nowhere else — it is never written
    # to a row, never put in the facts dict, never logged and never returned to a
    # browser.
    captured_contact: str | None = None
    # The number the PUBLISHED ROW will carry — the local card's own, which is
    # what a message would actually go to. Held against what the provider
    # confirms for the proven identity, because proving who somebody is does not
    # prove that this is where to reach them: the identity can be established
    # from a contact captured months ago while the row goes out to whatever the
    # card says now.
    row_contact: str | None = None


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
# NOW: is that provably the candidate's own client, provably not, or not yet
# decided? Asked after the booking has been read and before the card is, so a
# booking already known to have moved costs no further request.
OwnerResolver = Callable[[PreviewCandidate, uuid.UUID], Awaitable[OwnerVerdict]]

# The remaining half, asked once the card has been read and before any history
# page: §44.2's contact route, which needs the number the live card reports AND
# the workspace's own answer about who holds that number. ``None`` means the link
# is proven; a reason code means it is not.
#
# The lookup is passed in rather than built by the resolver, because its pages are
# requests: they go out through the same quota-limited reader as everything else,
# so §44.2's confirmation costs the key what it actually costs.
ContactResolver = Callable[[PreviewCandidate, uuid.UUID, str | None, WorkspaceLookup], Awaitable[ContactVerdict | None]]


async def default_owner_resolver(candidate: PreviewCandidate, observed: uuid.UUID) -> OwnerVerdict:
    """The production resolver: §44.2's stored bindings, read in its own session.

    A SHORT read-only session per question, opened after the booking has been
    read and closed before the next request goes out. This phase must never hold
    a transaction across HTTP, and it does not: there is no transaction here,
    only two indexed lookups.
    """
    async with SessionLocal() as session:
        return await owner_binding_verdict(
            session,
            stored_customer_uuid=candidate.stored_customer_uuid,
            numeric_customer_id=candidate.numeric_customer_id,
            observed_customer_uuid=observed,
        )


async def default_contact_resolver(
    candidate: PreviewCandidate,
    observed: uuid.UUID,
    observed_contact: str | None,
    workspace_lookup: WorkspaceLookup,
) -> ContactVerdict | None:
    """The production resolver for §44.2's contact route.

    Reached only for a candidate whose bindings settled nothing — an older card
    the UUID bridge has not touched.

    The database part runs in a short session that is CLOSED before anything
    external happens. That ordering is the point: the external half queues for a
    read permit and may sit out a rate-limit pause the workspace ordered, and a
    local transaction left open across that is a connection and a snapshot held
    for a minute for no reason. Nothing here writes, binds or locks either way.
    """
    with local_database_read():
        async with SessionLocal() as session:
            local = await contact_route_local_refusal(
                session,
                numeric_customer_id=candidate.numeric_customer_id,
                observed_customer_uuid=observed,
                captured_contact=candidate.captured_contact,
            )
    if local is not None:
        return local
    contact = normalize_phone_candidate(candidate.captured_contact)
    assert contact is not None  # the local half refuses an unusable number
    # Outside the session, and only now.
    return contact_route_lookup_refusal(
        await workspace_lookup(contact),
        observed_customer_uuid=observed,
        observed_contact=observed_contact,
        row_contact=candidate.row_contact,
    )


def _unavailable(exc: BaseException) -> FirstVisitHistoryFacts:
    """A reader that could not even be opened, as one candidate's facts."""
    if isinstance(exc, EasyWeekConfigError):
        reason, disposition = API_CONFIGURATION_UNAVAILABLE, LiveProofDisposition.PERMANENT_REFUSAL
    elif isinstance(exc, EasyWeekError):
        reason, disposition = classify_read_failure(exc, stage="source")
    else:
        reason, disposition = API_CONFIGURATION_UNAVAILABLE, LiveProofDisposition.PERMANENT_REFUSAL
    return FirstVisitHistoryFacts(
        disposition=disposition,
        reason=reason,
        checked_at=utcnow(),
        requests_started=0,
        fact_source=FACT_SOURCE_UNCHECKED,
        response_received=False,
    )


def _not_attempted(reason: str, *, checked_at: datetime, requests_started: int = 0) -> FirstVisitHistoryFacts:
    """A candidate this phase could not finish. Uncertainty, never an exclusion."""
    return FirstVisitHistoryFacts(
        disposition=LiveProofDisposition.RETRYABLE_UNCERTAINTY,
        reason=reason,
        future_booking=FutureBookingState.UNCHECKED,
        checked_at=checked_at,
        requests_started=requests_started,
        fact_source=None if reason == HISTORY_CHECK_TIMED_OUT and requests_started else FACT_SOURCE_UNCHECKED,
        response_received=False,
    )


class _ReadBudget:
    """One candidate's allowance for time spent WAITING ON EASYWEEK.

    An `asyncio.timeout` that can be stood down. While it is suspended the timer
    is disarmed outright — `reschedule(None)` — and what is left of the budget is
    remembered, so resuming gives back exactly the unspent part and not a guess.

    That is what "exclude the quota wait from the read budget, from the moment
    the wait starts" needs. The earlier version handed time back once each wait
    was over, which cannot work: by then the timer the hand-back was protecting
    has already fired. Lending a fixed amount up front cannot work either —
    queueing behind a gate another task holds lasts as long as THAT task's wait,
    and there is no bound on it worth guessing.
    """

    __slots__ = ("_clock", "_remaining", "_timeout")

    def __init__(self, clock: Callable[[], float]) -> None:
        self._clock = clock
        self._timeout: asyncio.Timeout | None = None
        self._remaining: float | None = None

    def bind(self, timeout: asyncio.Timeout) -> None:
        self._timeout = timeout

    def suspend(self) -> None:
        if self._timeout is None or self._remaining is not None:
            return
        deadline = self._timeout.when()
        if deadline is None:  # pragma: no cover - defensive; the budget is armed
            return
        self._remaining = max(0.0, deadline - self._clock())
        try:
            self._timeout.reschedule(None)
        except RuntimeError:  # pragma: no cover - already fired; nothing to disarm
            self._remaining = None

    def resume(self) -> None:
        if self._timeout is None or self._remaining is None:
            return
        remaining, self._remaining = self._remaining, None
        try:
            self._timeout.reschedule(self._clock() + remaining)
        except RuntimeError:  # pragma: no cover - the read is being cancelled
            return


def _count(outcome: PreviewHistoryOutcome, facts: FirstVisitHistoryFacts) -> None:
    outcome.coverage["history_candidates"] += 1
    # Decided by whether a request actually started for THIS row, not by which
    # reason it ended with. A reason code answers "what happened"; it does not
    # answer "did we ask", and the two used to be conflated in both directions:
    # a row whose branch had left the registry, or whose client could not even be
    # constructed, was counted as checked, and a row that began reading and ran
    # out of time was counted as never attempted.
    attempted = (facts.requests_started or 0) > 0
    if attempted:
        # Coverage counts rows whose reads started, including unanswered reads.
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
    contact_resolver: ContactResolver | None = None,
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
    contacts = contact_resolver or default_contact_resolver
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
    # Retain transport and queue state even when the phase cancels the task.
    progress_by_client = {candidate.client_id: ReadProgress() for candidate in ordered}

    async def one(opened: CustomerHistoryReader, candidate: PreviewCandidate) -> None:
        progress = progress_by_client[candidate.client_id]

        async def pause_before_read(seconds: float) -> None:
            async with permits.waiting_to_read(quota_deadline, progress):
                await sleeper(seconds)

        # §44.2 in two stages. The first needs only the local database and runs
        # before the card is read; the second needs the card's own number and
        # runs before any history page. A candidate the first stage PROVED skips
        # the second entirely — it has better evidence than a phone match.
        proven = False

        async def owner_check(observed: uuid.UUID) -> str | None:
            nonlocal proven
            with local_database_read():
                verdict = await resolver(candidate, observed)
            if verdict.refusal is not None:
                return verdict.refusal
            proven = verdict.proven
            return None

        async def contact_check(observed: uuid.UUID, observed_contact: str | None) -> ContactVerdict | None:
            if proven:
                return destination_refusal(candidate.row_contact, observed_contact)

            async def workspace_lookup(phone: str) -> CustomerLookup:
                # Through the quota-limited reader, so every page of §44.2's
                # confirmation takes a permit and is counted as an attempt.
                return await lookup_workspace_contact(reader, phone)

            return await contacts(candidate, observed, observed_contact, workspace_lookup)

        # The preview's OWN gate first, the workspace gate inside it. The order
        # was the other way round, and it held the scarce resource to wait for
        # the plentiful one: a task that had taken one of four workspace slots
        # and was then queued for one of this preview's two did nothing with the
        # workspace slot while another branch's preview could not get one at all.
        # Held this way the only thing a queued task occupies is its own
        # preview's capacity, which is the capacity it is competing for anyway.
        async with AsyncExitStack() as slots:
            try:
                async with permits.waiting_to_read(quota_deadline, progress):
                    await slots.enter_async_context(local)
                    await slots.enter_async_context(shared)
            except WorkspacePaused:
                facts[candidate.client_id] = _not_attempted(API_THROTTLED, checked_at=utcnow())
                return
            # The budget is built before the reader so the reader can stand it
            # down, and armed below once the timeout exists.
            budget = _ReadBudget(asyncio.get_running_loop().time)
            reader = QuotaLimitedReader(
                opened,
                quota=permits,
                deadline=quota_deadline,
                budget=budget,
                progress=progress,
            )
            try:
                async with asyncio.timeout(PER_CANDIDATE_TIMEOUT_SECONDS) as reading:
                    # This bound measures time spent waiting on EASYWEEK. The
                    # phase's own budget below is NOT extended by anything: that
                    # is the bound §47.1 asks for, and it stays where it was.
                    budget.bind(reading)
                    result = await prove_first_visit_composition(
                        reader,
                        expected_booking_uuid=candidate.booking_uuid,
                        location=location,
                        period_start=period_start,
                        period_end=period_end,
                        cutoff=cutoff,
                        checked_at=utcnow(),
                        owner_check=owner_check,
                        contact_check=contact_check,
                        pause=pause_before_read,
                        pause_sec=READ_PAUSE_SECONDS,
                    )
                result = replace(result, requests_started=progress.count)
            except LocalDatabaseUnavailable:
                result = FirstVisitHistoryFacts(
                    disposition=LiveProofDisposition.RETRYABLE_UNCERTAINTY,
                    reason=LOCAL_DATABASE_UNAVAILABLE,
                    source_booking_current=True,
                    checked_at=utcnow(),
                    requests_started=progress.count,
                    fact_source=FACT_SOURCE_LOCAL,
                    response_received=False,
                )
            except TimeoutError:
                # Two different facts, and they are reported as two. Reads that
                # had started and did not finish are an unknown answer; a row
                # the reads never reached was never asked about.
                result = _not_attempted(
                    HISTORY_CHECK_TIMED_OUT if progress.count else HISTORY_CHECK_NOT_ATTEMPTED,
                    checked_at=utcnow(),
                    requests_started=progress.count,
                )
            except (QuotaExhausted, EasyWeekError) as exc:
                # A shared pause can interrupt the pacing between reads. Only
                # an actual response to this row carries an HTTP status.
                reason, disposition = classify_read_failure(exc, stage="source")
                source = read_error_fact_source(exc)
                result = FirstVisitHistoryFacts(
                    disposition=disposition,
                    reason=reason,
                    checked_at=utcnow(),
                    requests_started=progress.count,
                    fact_source=source,
                    response_received=source == FACT_SOURCE_EASYWEEK,
                    http_status=read_error_http_status(exc),
                )
        # Written after the gates are released, and only ever by this task for
        # this candidate: a cancelled sibling leaves no partial entry behind.
        facts[candidate.client_id] = result

    async with AsyncExitStack() as clients:
        try:
            opened = await clients.enter_async_context(factory())
        except (EasyWeekError, OSError) as exc:
            # Only a failure to open the shared client proves zero for every row.
            shared_failure = _unavailable(exc)
            facts.update((candidate.client_id, shared_failure) for candidate in ordered)
        else:
            # Every GET of this phase takes a permit, the client's own retries
            # included; `one` wraps the shared reader per candidate so each row
            # can be told how long it waited and how many requests it made.
            tasks = [asyncio.create_task(one(opened, candidate)) for candidate in ordered]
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

    checked_at = utcnow()
    for candidate in ordered:
        result = facts.get(candidate.client_id)
        progress = progress_by_client[candidate.client_id]
        blocked_by_cooldown = progress.cooldown_while_queued or (
            result is None and not progress.count and permits.pause_outlasts(quota_deadline)
        )
        if result is None:
            # No verdict of its own: either the phase never reached this row, or
            # its task was cancelled part-way when the budget ran out. The
            # request count tells the two apart, and that is the difference
            # between "nobody asked" and "we asked and never found out".
            started = progress.count
            if started:
                reason = HISTORY_CHECK_TIMED_OUT
            else:
                reason = HISTORY_CHECK_DEADLINE if timed_out else HISTORY_CHECK_NOT_ATTEMPTED
            result = _not_attempted(reason, checked_at=checked_at, requests_started=started)
        if blocked_by_cooldown:
            # The quota refused the next GET even if the row or phase timer
            # delivered the cancellation. Only this row can supply its status.
            status = progress.retry_status
            result = replace(
                result,
                reason=API_THROTTLED,
                fact_source=FACT_SOURCE_EASYWEEK if progress.own_retry_after_blocks else FACT_SOURCE_LOCAL,
                response_received=status is not None,
                http_status=status,
            )
        elif progress.retry_status is not None and result.reason in (API_QUOTA_EXHAUSTED, HISTORY_CHECK_TIMED_OUT):
            # A local limit stopped the repeat after this row's response.
            result = replace(
                result, response_received=True, http_status=progress.retry_status, fact_source=FACT_SOURCE_LOCAL
            )
        outcome.facts[candidate.client_id] = result
        _count(outcome, result)
    outcome.finished_at = utcnow()
    return outcome


__all__ = [
    "HISTORY_CHECK_DEADLINE",
    "HISTORY_CHECK_NOT_ATTEMPTED",
    "HISTORY_CHECK_TIMED_OUT",
    "MAX_CONCURRENT_CANDIDATE_READS",
    "PREVIEW_HISTORY_META_KEY",
    "WORKSPACE_CONCURRENT_READS",
    "ContactResolver",
    "OwnerResolver",
    "PreviewCandidate",
    "PreviewHistoryOutcome",
    "CHECK_STAGE_NOT_ATTEMPTED",
    "CHECK_STAGE_PROVEN_EXCLUSION",
    "CHECK_STAGE_TIMED_OUT",
    "CHECK_STAGE_UNVERIFIED",
    "CHECK_STAGE_VERIFIED",
    "HISTORY_CHECK_ABSENT_TEXT",
    "check_budget_seconds",
    "default_contact_resolver",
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

# Where a row's deciding fact came from, in the operator's words.
_FACT_SOURCE_TEXT: Final = {
    FACT_SOURCE_EASYWEEK: "ответ EasyWeek",
    FACT_SOURCE_LOCAL: "локальные данные",
    FACT_SOURCE_UNCHECKED: "решающая проверка не получила ответа EasyWeek",
}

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
    BOOKING_CANCELED: "Исходное бронирование отменено",
    "easyweek_campaign_source_booking_not_completed": "Исходное бронирование не завершено",
    "easyweek_campaign_source_booking_absent_from_history": "Исходной записи нет в истории клиента",
    "easyweek_campaign_source_booking_state_mismatch": "Состояние исходной записи не совпадает с историей",
    "easyweek_campaign_source_booking_changed_during_check": "Исходное бронирование изменилось между двумя проверками",
    "manual_recipient_local_client_ambiguous": "Локальные карточки не позволяют однозначно определить клиента",
    "easyweek_campaign_booking_uuid_mismatch": "Ответ относится к другому бронированию",
    "customer_phone_unusable": "Номер телефона не подходит для поиска в EasyWeek",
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
    API_RETRYABLE_UNCERTAINTY: "Не удалось завершить чтение EasyWeek",
    "easyweek_campaign_api_configuration_unavailable": "Доступ к EasyWeek не настроен",
    REGISTRY_UNAVAILABLE: "Филиал отсутствует в серверном реестре",
    LOCAL_DATABASE_UNAVAILABLE: "Не удалось проверить владельца в локальной базе данных",
    SOURCE_BOOKING_OWNER_CHANGED: "Бронирование принадлежит другому клиенту",
    CANDIDATE_IDENTITY_AMBIGUOUS: "Идентичность клиента неоднозначна",
    CANDIDATE_IDENTITY_LISTING_INCOMPLETE: "Поиск клиента в EasyWeek прочитан не полностью",
    CANDIDATE_CONTACT_NOT_CONFIRMED: "Телефон строки не подтверждён карточкой EasyWeek",
    API_QUOTA_EXHAUSTED: "Исчерпан лимит запросов к EasyWeek",
    API_THROTTLED: "EasyWeek просит подождать дольше, чем допускает проверка",
    HISTORY_CHECK_DEADLINE: "Проверка не успела в отведённое время",
    HISTORY_CHECK_NOT_ATTEMPTED: "Проверка не выполнялась",
    HISTORY_CHECK_TIMED_OUT: "Чтение началось и не завершилось в отведённое время",
    "easyweek_campaign_future_booking_known_locally": "В локальных данных есть будущая запись",
}

# Said instead of nothing at all when a row carries no live-check facts: an old
# snapshot published before §47, an Altegio row, a manual addition or the
# zero-counter diagnostic. Silence read as "fine" is the substitution §47 is
# about, so the absence is stated.
HISTORY_CHECK_ABSENT_TEXT: Final = "Исторических данных о проверке нет: живая сверка истории эту строку не покрывала."

# Which of the four outcomes §47 requires an operator to be able to tell apart.
# Carried as a value rather than left to be re-derived from flags on each screen.
CHECK_STAGE_VERIFIED: Final = "verified"
CHECK_STAGE_PROVEN_EXCLUSION: Final = "proven_exclusion"
CHECK_STAGE_TIMED_OUT: Final = "timed_out"
CHECK_STAGE_NOT_ATTEMPTED: Final = "not_attempted"
CHECK_STAGE_UNVERIFIED: Final = "unverified"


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


# In 5b8e86c these reasons required a booking, card or history response.
# A previous history page alone cannot establish that the next page answered.
_LEGACY_RESPONSE_REASONS = frozenset(
    {
        BOOKING_CANCELED,
        BOOKING_LOCATION_MISMATCH,
        BOOKING_NOT_FOUND,
        BOOKING_SERVICE_COUNT_UNPROVEN,
        BOOKING_UUID_MISMATCH,
        CUSTOMER_NOT_FOUND,
        CUSTOMER_UUID_MISMATCH,
        HISTORY_DUPLICATE_BOOKING_UUID,
        HISTORY_IDENTITY_MISMATCH,
        HISTORY_PAGINATION_INCOMPLETE,
        HISTORY_PAGINATION_INCONSISTENT,
        HISTORY_PAGINATION_UNBOUNDED,
        HISTORY_ROW_MALFORMED,
        SOURCE_BOOKING_NOT_COMPLETED,
        SOURCE_CUSTOMER_UUID_UNPROVEN,
    }
)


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
    started = count("requests_started")
    source = meta.get("fact_source")
    fact_source = source if source in _FACT_SOURCE_TEXT else None
    response_received = meta.get("response_received")
    if type(response_received) is not bool:
        # 5b8e86c serialized "easyweek" even if the client never opened.
        # Preserve independently proven outcomes without inventing a response
        # for a later stage merely because a previous GET succeeded.
        if started == 0 or reason == REGISTRY_UNAVAILABLE or fact_source in (FACT_SOURCE_LOCAL, FACT_SOURCE_UNCHECKED):
            response_received = False
            if fact_source != FACT_SOURCE_LOCAL:
                fact_source = FACT_SOURCE_UNCHECKED
        elif complete or reason in _LEGACY_RESPONSE_REASONS:
            response_received = True
            fact_source = FACT_SOURCE_EASYWEEK
        else:
            response_received = None
            fact_source = None

    attempted = None
    if started is not None:
        attempted = started > 0
    elif reason == REGISTRY_UNAVAILABLE:
        attempted = False
    elif response_received is True or count("pages_read") or meta.get("source_booking_current") is True:
        attempted = True
    if verified:
        stage = CHECK_STAGE_VERIFIED
    elif proven_exclusion:
        stage = CHECK_STAGE_PROVEN_EXCLUSION
    elif reason == HISTORY_CHECK_TIMED_OUT:
        stage = CHECK_STAGE_TIMED_OUT
    elif attempted is False:
        stage = CHECK_STAGE_NOT_ATTEMPTED
    else:
        stage = CHECK_STAGE_UNVERIFIED
    reason_text = _REASON_TEXT.get(reason or "")
    if reason == API_RETRYABLE_UNCERTAINTY and response_received is True:
        reason_text = "EasyWeek вернул временную ошибку"
    said = reason_text or reason or "причина не указана"

    parts: list[str] = []
    if verified:
        parts.append("Подтверждён ровно один завершённый визит, и это исходный визит периода кампании.")
        parts.append(future_sentence)
    elif fact_source == FACT_SOURCE_LOCAL and not complete:
        if attempted is False:
            parts.append(f"Решено по локальным данным, без запросов к EasyWeek: {said}.")
        else:
            parts.append(f"Решено по локальным данным: {said}.")
        parts.append("Число завершённых визитов неизвестно.")
        parts.append(future_sentence)
    elif stage == CHECK_STAGE_NOT_ATTEMPTED:
        # Nothing left this process about this person. Said in those words, so it
        # is never read as a finding — and never drawn in the colour of one.
        parts.append(f"Запросы к EasyWeek по этой строке не выполнялись: {said}.")
        parts.append("Число завершённых визитов неизвестно.")
        parts.append(future_sentence)
    elif stage == CHECK_STAGE_TIMED_OUT:
        parts.append(f"{said}.")
        parts.append("Число завершённых визитов неизвестно.")
        parts.append(future_sentence)
    elif not complete:
        # The honest answer, and the one the old code could not give: nothing is
        # known about the visits, so no number is printed at all.
        parts.append(f"Историю не удалось проверить: {said}.")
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
        elif reason == HISTORY_SOURCE_BOOKING_STATE_MISMATCH:
            parts.append("Исходное бронирование и запись в истории расходятся по времени или состоянию.")
        elif reason is not None and reason != "easyweek_campaign_completed_visits_not_one":
            # Every other refusal of a row whose history WAS read completely.
            # Appended unconditionally, because the counters alone do not say
            # why: a source booking missing from the history, a duplicate uuid, a
            # row the provider describes two ways — each of those left the
            # numbers looking ordinary and the sentence silent about the cause.
            parts.append(f"{said}.")
        if future_state == FutureBookingState.PRESENT.value:
            parts.append("Есть активная будущая запись.")
        else:
            parts.append(future_sentence)

    http_status = count("http_status") if response_received is True else None
    if started is not None and started > 0:
        parts.append(f"Запросов к EasyWeek по этой строке — {started}.")
    if attempted is None:
        parts.append("Неизвестно, выполнялся ли запрос к EasyWeek.")
    if complete and fact_source == FACT_SOURCE_LOCAL:
        parts.append("Решающая причина установлена по локальным данным.")
    if attempted and (not complete or http_status is not None or response_received is False):
        if response_received is True:
            detail = f" (HTTP {http_status})" if http_status is not None else ""
            parts.append(f"Решающая проверка получила ответ EasyWeek{detail}.")
        elif response_received is False and (fact_source != FACT_SOURCE_LOCAL or reason == API_THROTTLED):
            parts.append("Для решающей проверки ответа EasyWeek нет.")

    return {
        "checked": True,
        # Which of the four §47 outcomes this is, decided once on the server.
        "stage": stage,
        # Did any request actually leave this process for this row? The answer to
        # "was it checked", kept apart from "what did the check conclude".
        "attempted": attempted,
        "requests_started": started,
        "response_received": response_received,
        "http_status": http_status,
        # Which system the deciding fact came from, and the operator's word for
        # it. ``None`` for a snapshot published before this was recorded.
        "fact_source": fact_source,
        "fact_source_text": _FACT_SOURCE_TEXT.get(fact_source or ""),
        "verified": verified,
        "proven_exclusion": proven_exclusion,
        "history_complete": complete,
        "reason": reason,
        "reason_text": reason_text,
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
