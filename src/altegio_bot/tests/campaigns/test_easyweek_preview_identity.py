"""§47 review: whose history was read, which rule was applied, and what the
publication does when it cannot commit.

Three things are proven here, and they are separate defects.

**The row and the history must be the same person.** A booking is mutable. The
local pre-selection proves a candidate from a stored delivery that named a
numeric customer; EasyWeek can move that booking to a different card afterwards.
The live check reads the booking, takes the customer the provider reports NOW,
and reads that customer's card and whole booking list — so without a comparison
it answers client A's row with client B's history. If B happens to have exactly
one completed visit in the month, A's row is published as a proven first visit on
somebody else's evidence. The worst case is the quiet one: everything looks
right.

**Creation and re-check must apply one rule.** The §44.4 guard used to count
completed visits over the whole history and never ask whether the single visit
was the SOURCE visit inside the campaign's period. A preview could refuse a row
that the guard would then pass, and an operator had no way to tell which answer
was real.

**A publication that does not commit must still end.** One transaction writes
every row, every counter and the terminal status, so there is never a snapshot
without its totals. What was missing is the other half: a refused flush, a lost
connection or a cancelled task left the run `running` for ever, and a failure
that arrived after the commit had landed would have been reported as a failure
although the snapshot was published.

Everything is synthetic; nothing reaches a network.
"""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator

import pytest
from sqlalchemy import func, select

import altegio_bot.campaigns.easyweek_preview_history as preview_history
import altegio_bot.campaigns.easyweek_segment as segment
import altegio_bot.campaigns.runner as runner
from altegio_bot.campaigns.easyweek_candidate_owner import owner_refusal
from altegio_bot.campaigns.easyweek_customer_history import (
    CANDIDATE_IDENTITY_AMBIGUOUS,
    HISTORY_ACTIVE_FUTURE_BOOKING,
    HISTORY_COMPLETED_VISITS_NOT_ONE,
    HISTORY_SOURCE_VISIT_OUTSIDE_PERIOD,
    SOURCE_BOOKING_OWNER_CHANGED,
    FutureBookingState,
    LiveProofDisposition,
    prove_customer_booking_history,
    prove_first_visit_composition,
)
from altegio_bot.campaigns.easyweek_preview_history import (
    HISTORY_CHECK_DEADLINE,
    PREVIEW_HISTORY_META_KEY,
    PreviewCandidate,
    verify_preview_candidates,
)
from altegio_bot.campaigns.runner import PUBLICATION_ROLLED_BACK, RunParams
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    CampaignRecipient,
    CampaignRun,
    Client,
)
from altegio_bot.tests.easyweek_preview_history_fixtures import (
    SyntheticEasyWeek,
    customer_uuid_for,
    patch_preview_reader,
    patch_preview_sessions,
)
from altegio_bot.tests.easyweek_zero_visit_fixtures import (
    COMPANY_ID,
    LOCATION_UUID,
    PERIOD_END,
    PERIOD_START,
    STAMP,
    START,
    Person,
    registry,
    seed_person,
)

# Two company ids outside the synthetic registry, for cards that only exist to
# make a numeric↔UUID correspondence contradictory. They are never previewed.
FOREIGN_COMPANY_A = 777_001
FOREIGN_COMPANY_B = 777_002
FUTURE_START = datetime(2027, 3, 1, 10, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _configuration(easyweek_zero_visit_configuration: None) -> None:
    """Every test here runs against the synthetic two-branch registry."""


async def _earned(session_maker, index: int = 1, **changes: Any) -> Person:
    options: dict[str, Any] = {"visits_total": 1, "local_counter": 1, "local_stamp": STAMP}
    options.update(changes)
    return await seed_person(session_maker, index, **options)


async def _preview(
    session_maker,
    monkeypatch: pytest.MonkeyPatch,
    api: SyntheticEasyWeek,
    *,
    period_start: datetime = PERIOD_START,
    period_end: datetime = PERIOD_END,
) -> CampaignRun:
    monkeypatch.setattr(segment, "SessionLocal", session_maker)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)
    patch_preview_reader(monkeypatch, api)
    return await runner.run_preview(
        RunParams(
            provider=PROVIDER_EASYWEEK,
            company_id=COMPANY_ID,
            location_id=COMPANY_ID,
            period_start=period_start,
            period_end=period_end,
            mode="preview",
            campaign_code="new_clients_monthly",
        )
    )


def _factory(reader: Any) -> Any:
    """A reader factory for the calls that drive the phase directly."""

    @asynccontextmanager
    async def opened() -> AsyncIterator[Any]:
        yield reader

    return opened


async def _only_row(session_maker, run_id: int) -> CampaignRecipient:
    async with session_maker() as session:
        rows = list(
            (
                await session.execute(
                    select(CampaignRecipient)
                    .where(CampaignRecipient.campaign_run_id == run_id)
                    .order_by(CampaignRecipient.id.asc())
                )
            )
            .scalars()
            .all()
        )
    assert len(rows) == 1, [(row.client_id, row.excluded_reason) for row in rows]
    return rows[0]


async def _add_card(session_maker, *, company_id: int, numeric: int, customer_uuid: uuid.UUID) -> None:
    """One more EasyWeek card, for the identity contradictions below."""
    async with session_maker() as session:
        async with session.begin():
            session.add(
                Client(
                    provider=PROVIDER_EASYWEEK,
                    company_id=company_id,
                    altegio_client_id=numeric,
                    easyweek_customer_uuid=customer_uuid,
                    phone_e164=f"+49151999{company_id % 100000:05d}",
                    display_name="Synthetic other card",
                    raw={},
                    wa_opted_out=False,
                )
            )


def _reassigned_world(person: Person, *, owner: uuid.UUID, start: datetime = START) -> SyntheticEasyWeek:
    """The source booking, now owned by *owner*, who has exactly one visit.

    Deliberately the shape that would PASS every other check: one completed,
    non-cancelled, single-service visit inside the campaign's period, nothing
    booked ahead. The only thing wrong with it is whose visit it is.
    """
    api = SyntheticEasyWeek()
    api.visit(
        booking_uuid=person.booking_uuid,
        customer_uuid=owner,
        location_uuid=LOCATION_UUID,
        start_time=start,
    )
    return api


# ===========================================================================
# 1. The row and the history are the same person, or the row is not published
# ===========================================================================


async def test_a_booking_moved_to_another_customer_does_not_publish_the_row(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A → Б: the card states its identity, and the provider names somebody else."""
    person = await _earned(session_maker, 1, customer_uuid=customer_uuid_for(1))
    api = _reassigned_world(person, owner=customer_uuid_for(2))

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == SOURCE_BOOKING_OWNER_CHANGED
    assert row.status == "skipped"
    facts = (row.meta or {})[PREVIEW_HISTORY_META_KEY]
    assert facts["reason"] == SOURCE_BOOKING_OWNER_CHANGED
    # Not a decision about the customer: nothing was established about anybody's
    # visits, so no count is reported and no exclusion is claimed as proven.
    assert facts["disposition"] == LiveProofDisposition.PERMANENT_REFUSAL.value
    assert facts["history_complete"] is False
    assert facts["completed_visits_total"] is None
    assert facts["future_booking"] == FutureBookingState.UNCHECKED.value


async def test_the_other_customers_card_and_history_are_never_read(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The refusal happens BEFORE the stranger's card is opened.

    Reading one person's booking list to decide another person's row would be the
    wrong answer and a request nobody is entitled to make, so the order matters
    as much as the verdict.
    """
    person = await _earned(session_maker, 1, customer_uuid=customer_uuid_for(1))
    api = _reassigned_world(person, owner=customer_uuid_for(2))

    await _preview(session_maker, monkeypatch, api)

    assert api.booking_calls == [str(person.booking_uuid)]
    assert api.customer_calls == []
    assert api.history_calls == []


async def test_the_same_world_publishes_the_row_when_the_owner_still_matches(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sensitivity control: one fact changed, and the row goes through.

    Same card, same booking, same single October visit — owned by this client.
    Without this the test above would only prove that nothing gets published.
    """
    person = await _earned(session_maker, 1, customer_uuid=customer_uuid_for(1))
    api = _reassigned_world(person, owner=customer_uuid_for(1))

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert row.status == "candidate"
    assert (row.meta or {})[PREVIEW_HISTORY_META_KEY]["disposition"] == LiveProofDisposition.READY.value
    assert api.history_calls == [(str(customer_uuid_for(1)), 1)]


async def test_an_old_card_is_refused_when_that_uuid_belongs_to_another_customer(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No stored UUID on this card, and the observed one is bound elsewhere.

    The existing §44.2 rule, asked of the workspace: a UUID that our own records
    already give to a different numeric customer identifies that customer, not
    this one. Nothing is rebound and nothing is guessed.
    """
    person = await _earned(session_maker, 1)
    other = await _earned(session_maker, 2, customer_uuid=customer_uuid_for(2))
    assert other.client_id is not None
    api = _reassigned_world(person, owner=customer_uuid_for(2))

    run = await _preview(session_maker, monkeypatch, api)

    async with session_maker() as session:
        rows = list(
            (
                await session.execute(
                    select(CampaignRecipient)
                    .where(CampaignRecipient.campaign_run_id == run.id)
                    .order_by(CampaignRecipient.id.asc())
                )
            )
            .scalars()
            .all()
        )
    moved = [row for row in rows if row.source_booking_uuid == person.booking_uuid]
    assert len(moved) == 1
    assert moved[0].excluded_reason == SOURCE_BOOKING_OWNER_CHANGED


async def test_an_old_card_with_no_conflicting_binding_is_still_accepted(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ordinary state of a card the UUID bridge has not reached yet.

    Nothing contradicts the provider's answer, so the check proceeds. This is the
    control that keeps the identity rule from quietly emptying every audience
    whose cards predate the bridge.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1))

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert (row.meta or {})[PREVIEW_HISTORY_META_KEY]["disposition"] == LiveProofDisposition.READY.value


async def test_two_uuids_against_one_numeric_customer_is_ambiguous_not_a_guess(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contradictory bindings cannot be resolved by reading harder."""
    person = await _earned(session_maker, 1)
    await _add_card(
        session_maker,
        company_id=FOREIGN_COMPANY_A,
        numeric=person.customer_id,
        customer_uuid=customer_uuid_for(31),
    )
    await _add_card(
        session_maker,
        company_id=FOREIGN_COMPANY_B,
        numeric=person.customer_id,
        customer_uuid=customer_uuid_for(32),
    )
    api = _reassigned_world(person, owner=customer_uuid_for(1))

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == CANDIDATE_IDENTITY_AMBIGUOUS
    facts = (row.meta or {})[PREVIEW_HISTORY_META_KEY]
    assert facts["reason"] == CANDIDATE_IDENTITY_AMBIGUOUS
    assert facts["completed_visits_total"] is None


async def test_a_card_binding_nothing_identifies_nobody(session_maker) -> None:
    """A card with neither a UUID nor a numeric id, asked of the rule directly."""
    async with session_maker() as session:
        assert (
            await owner_refusal(
                session,
                stored_customer_uuid=None,
                numeric_customer_id=None,
                observed_customer_uuid=customer_uuid_for(1),
            )
            == CANDIDATE_IDENTITY_AMBIGUOUS
        )


# ===========================================================================
# 2. One rule, applied at creation and at the re-check
# ===========================================================================


class _Reader:
    """The three reads, from a world the test states outright."""

    def __init__(self, *, booking: dict[str, Any], rows: list[dict[str, Any]]) -> None:
        self.booking = booking
        self.rows = rows

    async def get_booking(self, booking_uuid: str) -> dict[str, Any]:
        return self.booking

    async def get_customer(self, customer_uuid: str) -> dict[str, Any]:
        return {"uuid": customer_uuid}

    async def list_customer_bookings(self, customer_uuid: str, page: int, per_page: int = 100) -> dict[str, Any]:
        return {
            "data": self.rows,
            "meta": {"current_page": 1, "last_page": 1, "per_page": per_page, "total": len(self.rows)},
        }


BOOKING_UUID = uuid.UUID("3a000000-0000-4000-8000-000000000001")
CUSTOMER_UUID = uuid.UUID("3b000000-0000-4000-8000-000000000002")


def _api_row(*, start: datetime, completed: bool = True, canceled: bool = False) -> dict[str, Any]:
    return {
        "uuid": str(BOOKING_UUID),
        "location_uuid": registry().locations[COMPANY_ID].location_uuid,
        "customer": {"uuid": str(CUSTOMER_UUID)},
        "is_canceled": canceled,
        "is_completed": completed,
        "start_time": start.isoformat(),
        "ordered_services": [{}],
    }


def _extra_row(*, booking: uuid.UUID, start: datetime, completed: bool = True) -> dict[str, Any]:
    row = _api_row(start=start, completed=completed)
    row["uuid"] = str(booking)
    return row


async def test_the_recheck_refuses_a_single_visit_outside_the_campaign_period() -> None:
    """The moved visit, as the re-check now sees it.

    One completed visit, and it is the source booking — but the provider now
    places it on 2 November while the local record still says October. Before
    this the guard counted one visit and passed; it asks the creation phase's
    question now, with the creation phase's reason code.
    """
    moved = datetime(2026, 11, 2, 10, tzinfo=timezone.utc)
    reader = _Reader(booking=_api_row(start=moved), rows=[_api_row(start=moved)])

    proof = await prove_customer_booking_history(
        reader,
        expected_booking_uuid=BOOKING_UUID,
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        now=datetime(2026, 11, 28, tzinfo=timezone.utc),
    )

    assert proof.reason == HISTORY_SOURCE_VISIT_OUTSIDE_PERIOD
    assert proof.live_guard_ready is False
    assert proof.first_visit_current is False
    assert proof.completed_visit_count == 1
    # A decided NO about this person, not a failure to decide.
    assert proof.disposition is LiveProofDisposition.BUSINESS_EXCLUSION
    assert proof.history_facts is not None
    assert proof.history_facts["completed_visits_in_period"] == 0
    assert proof.history_facts["completed_visits_after_period"] == 1
    assert proof.history_facts["source_visit_in_period"] is False
    # And the future-booking fact is a finding, not a default: 2 November is in
    # the past at the cutoff, so there is nothing booked ahead.
    assert proof.future_booking is FutureBookingState.ABSENT


async def test_the_recheck_passes_the_same_world_with_the_visit_in_the_period() -> None:
    """The sensitivity control for the rule above."""
    reader = _Reader(booking=_api_row(start=START), rows=[_api_row(start=START)])

    proof = await prove_customer_booking_history(
        reader,
        expected_booking_uuid=BOOKING_UUID,
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        now=datetime(2026, 11, 28, tzinfo=timezone.utc),
    )

    assert proof.reason is None
    assert proof.live_guard_ready is True
    assert proof.first_visit_current is True


async def test_the_recheck_refuses_a_second_visit_with_the_creation_reason() -> None:
    """Two completed visits: the same code the preview publishes."""
    second = uuid.UUID("3a000000-0000-4000-8000-000000000099")
    reader = _Reader(
        booking=_api_row(start=START),
        rows=[_api_row(start=START), _extra_row(booking=second, start=START + timedelta(days=1))],
    )

    proof = await prove_customer_booking_history(
        reader,
        expected_booking_uuid=BOOKING_UUID,
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        now=datetime(2026, 11, 28, tzinfo=timezone.utc),
    )

    assert proof.reason == HISTORY_COMPLETED_VISITS_NOT_ONE
    assert proof.completed_visit_count == 2
    assert proof.history_facts is not None
    assert proof.history_facts["completed_visits_in_period"] == 2


@pytest.mark.parametrize("offset", [timedelta(0), timedelta(microseconds=-1)])
async def test_a_visit_at_or_before_the_cutoff_counts(offset: timedelta) -> None:
    """The exact boundary of "completed as of the cutoff"."""
    cutoff = datetime(2026, 10, 20, 12, tzinfo=timezone.utc)
    reader = _Reader(booking=_api_row(start=cutoff + offset), rows=[_api_row(start=cutoff + offset)])

    facts = await prove_first_visit_composition(
        reader,
        expected_booking_uuid=BOOKING_UUID,
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=cutoff,
        checked_at=cutoff,
    )

    assert facts.ready is True
    assert facts.completed_visits_total == 1
    assert facts.completed_visits_in_period == 1
    assert facts.future_booking is FutureBookingState.ABSENT


async def test_a_visit_after_the_cutoff_is_a_future_booking_not_a_completed_one() -> None:
    """The case where the provider answers later than the cutoff was taken.

    A row that starts after the cutoff cannot be a visit that had happened by it,
    whatever flag it carries — otherwise the snapshot would depend on how long
    the read queued, and two rows of one preview could be judged against two
    different "nows". It is not lost: it is still a slot held ahead, and that is
    what it is reported as.
    """
    cutoff = datetime(2026, 10, 20, 12, tzinfo=timezone.utc)
    later = cutoff + timedelta(microseconds=1)
    reader = _Reader(
        booking=_api_row(start=START),
        rows=[
            _api_row(start=START),
            _extra_row(booking=uuid.UUID("3a000000-0000-4000-8000-0000000000aa"), start=later),
        ],
    )

    facts = await prove_first_visit_composition(
        reader,
        expected_booking_uuid=BOOKING_UUID,
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=cutoff,
        checked_at=cutoff,
    )

    assert facts.completed_visits_total == 1
    assert facts.completed_visits_in_period == 1
    assert facts.completed_visits_after_period == 0
    assert facts.future_booking is FutureBookingState.PRESENT
    assert facts.reason == HISTORY_ACTIVE_FUTURE_BOOKING
    assert facts.disposition is LiveProofDisposition.BUSINESS_EXCLUSION


# ===========================================================================
# 3. A publication that cannot commit still ends
# ===========================================================================


async def test_a_cancelled_publication_does_not_leave_the_run_running(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation is handled, not merely propagated."""
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1))

    def cancelled(run_id: int, provider: str, candidate: Any) -> Any:
        raise asyncio.CancelledError

    monkeypatch.setattr(runner, "_build_recipient", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await _preview(session_maker, monkeypatch, api)

    async with session_maker() as session:
        run = list((await session.execute(select(CampaignRun))).scalars().all())[0]
        assert run.status == "failed"
        assert (run.meta or {}).get("last_error") == PUBLICATION_ROLLED_BACK
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 0


async def test_a_failure_after_a_landed_commit_reports_the_published_snapshot(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The unknown-outcome case: the state is read, not assumed.

    The transaction committed and then something failed on the way out. Reporting
    a failure would contradict what the database holds, so the actual state
    decides — and it says the snapshot is published.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1))
    real = runner._publish_preview

    async def commit_then_fail(*args: Any, **kwargs: Any) -> Any:
        await real(*args, **kwargs)
        raise RuntimeError("synthetic failure after the commit")

    monkeypatch.setattr(runner, "_publish_preview", commit_then_fail)
    run = await _preview(session_maker, monkeypatch, api)

    assert run.status == "completed"
    row = await _only_row(session_maker, run.id)
    assert row.excluded_reason is None


async def test_a_run_another_process_changed_is_not_overwritten(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """Settling a status is closing one nobody else will, not having the last word."""
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1))

    async def discard_then_fail(run_id: int, **kwargs: Any) -> Any:
        async with session_maker() as session:
            async with session.begin():
                run = await session.get(CampaignRun, run_id)
                assert run is not None
                run.status = "discarded"
        raise RuntimeError("synthetic failure after an external change")

    monkeypatch.setattr(runner, "_publish_preview", discard_then_fail)
    with pytest.raises(RuntimeError, match="external change"):
        await _preview(session_maker, monkeypatch, api)

    async with session_maker() as session:
        run = list((await session.execute(select(CampaignRun))).scalars().all())[0]
        assert run.status == "discarded"
        assert (run.meta or {}).get("last_error") is None
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 0


# ===========================================================================
# 4. The totals say what they mean
# ===========================================================================


class _BlockingReader:
    """A world where one named booking never answers.

    The block is an event nobody sets, not a sleep: the phase's deadline is what
    ends the wait, and the test does not depend on how fast the machine is.
    """

    def __init__(self, inner: SyntheticEasyWeek, *, blocked: uuid.UUID) -> None:
        self._inner = inner
        self._blocked = str(blocked)
        self._never = asyncio.Event()

    async def get_booking(self, booking_uuid: str) -> dict[str, Any]:
        if booking_uuid == self._blocked:
            await self._never.wait()
        return await self._inner.get_booking(booking_uuid)

    async def get_customer(self, customer_uuid: str) -> dict[str, Any]:
        return await self._inner.get_customer(customer_uuid)

    async def list_customer_bookings(self, customer_uuid: str, page: int, per_page: int = 100) -> dict[str, Any]:
        return await self._inner.list_customer_bookings(customer_uuid, page, per_page)


async def test_a_row_nobody_reached_is_not_counted_as_checked(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """ "Checked" means a request went out and an answer came back for that row.

    One candidate answers, one never does and the phase runs out of time. The
    totals have to show one of each — a total that counted the second as checked
    would claim verification that never happened.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1))
    stuck = uuid.UUID("3c000000-0000-4000-8000-000000000003")
    patch_preview_sessions(monkeypatch, session_maker)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)

    outcome = await verify_preview_candidates(
        [
            PreviewCandidate(
                client_id=person.client_id or 0,
                booking_uuid=person.booking_uuid,
                numeric_customer_id=person.customer_id,
            ),
            PreviewCandidate(
                client_id=(person.client_id or 0) + 10_000,
                booking_uuid=stuck,
                numeric_customer_id=person.customer_id,
            ),
        ],
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=datetime.now(timezone.utc),
        reader_factory=_factory(_BlockingReader(api, blocked=stuck)),
        budget_seconds=0.3,
    )

    assert outcome.coverage["history_candidates"] == 2
    assert outcome.coverage["history_checked_candidates"] == 1
    assert outcome.coverage["history_not_attempted"] == 1
    assert outcome.coverage["history_verified_first_visit"] == 1
    # Not attempted is not "unverified after a read" either: nothing was read.
    assert "history_unverified_candidates" not in outcome.coverage
    assert outcome.reason_counts == {HISTORY_CHECK_DEADLINE: 1}


async def test_an_empty_new_audience_is_not_a_snapshot_without_the_phase(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Zero candidates and "created before §47" are different facts.

    A screen that collapsed them would describe a historical snapshot as a
    verified empty audience.
    """
    run = await _preview(session_maker, monkeypatch, SyntheticEasyWeek())

    recorded = (run.meta or {}).get("live_history_check")
    assert isinstance(recorded, dict)
    assert recorded["coverage"] == {"history_candidates": 0}
    assert recorded["cutoff"] and recorded["started_at"] and recorded["finished_at"]
