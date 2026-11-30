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
from typing import Any, AsyncIterator, Iterable

import pytest
from sqlalchemy import func, select

import altegio_bot.campaigns.easyweek_preview_history as preview_history
import altegio_bot.campaigns.easyweek_read_quota as read_quota
import altegio_bot.campaigns.easyweek_segment as segment
import altegio_bot.campaigns.runner as runner
from altegio_bot.campaigns.easyweek_candidate_owner import owner_binding_verdict
from altegio_bot.campaigns.easyweek_customer_history import (
    API_CONFIGURATION_UNAVAILABLE,
    API_RETRYABLE_UNCERTAINTY,
    API_THROTTLED,
    CANDIDATE_CONTACT_NOT_CONFIRMED,
    CANDIDATE_IDENTITY_AMBIGUOUS,
    CANDIDATE_IDENTITY_LISTING_INCOMPLETE,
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
    HISTORY_CHECK_TIMED_OUT,
    PREVIEW_HISTORY_META_KEY,
    PreviewCandidate,
    verify_preview_candidates,
)
from altegio_bot.campaigns.easyweek_read_quota import ReadQuota
from altegio_bot.campaigns.easyweek_voucher_delivery.eligibility import prove_recipient
from altegio_bot.campaigns.runner import PUBLICATION_ROLLED_BACK, RunParams
from altegio_bot.easyweek_client import EasyWeekAuthError, EasyWeekRetryableError, EasyWeekThrottledError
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
    # ``capture_phone`` by default: §44.2's contact route is the only evidence an
    # older card (no stored customer UUID, no workspace binding) can offer about
    # itself, and that evidence is the number THIS booking's delivery captured.
    # A seeded delivery that captured nothing is a separate, deliberate case.
    options: dict[str, Any] = {
        "visits_total": 1,
        "local_counter": 1,
        "local_stamp": STAMP,
        "capture_phone": True,
    }
    options.update(changes)
    return await seed_person(session_maker, index, **options)


async def _drain_settlements() -> None:
    """Wait for the shielded settlements a cancellation left behind.

    Production does not wait: the whole point of shielding is that the caller's
    cancellation propagates at once while the settlement finishes on its own. A
    test that asserts the settled status has to join it, and the set the runner
    keeps them in is exactly for that.
    """
    for _ in range(50):
        pending = [task for task in runner._settlements if not task.done()]
        if not pending:
            break
        await asyncio.gather(*pending, return_exceptions=True)


def _params() -> RunParams:
    """The run the cancellation tests start, so they can own the task."""
    return RunParams(
        provider=PROVIDER_EASYWEEK,
        company_id=COMPANY_ID,
        location_id=COMPANY_ID,
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        mode="preview",
        campaign_code="new_clients_monthly",
    )


async def _preview(
    session_maker,
    monkeypatch: pytest.MonkeyPatch,
    api: SyntheticEasyWeek,
    *,
    period_start: datetime = PERIOD_START,
    period_end: datetime = PERIOD_END,
    identity_sessions=None,
) -> CampaignRun:
    monkeypatch.setattr(segment, "SessionLocal", session_maker)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker if identity_sessions is None else identity_sessions)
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


def _reassigned_world(
    person: Person,
    *,
    owner: uuid.UUID,
    start: datetime = START,
    card_phone: str | None = None,
) -> SyntheticEasyWeek:
    """The source booking, now owned by *owner*, who has exactly one visit.

    Deliberately the shape that would PASS every other check: one completed,
    non-cancelled, single-service visit inside the campaign's period, nothing
    booked ahead. The only thing wrong with it is whose visit it is.

    ``card_phone`` is the number the OWNER's card reports. Left out, the card
    reports none, which is what §44.2 answers "identity not confirmed" to. A test
    about a legitimate old card passes the person's own number; a test about a
    transfer deliberately does not.
    """
    api = SyntheticEasyWeek()
    api.visit(
        booking_uuid=person.booking_uuid,
        customer_uuid=owner,
        location_uuid=LOCATION_UUID,
        start_time=start,
    )
    if card_phone is not None:
        api.customer_phones[owner] = card_phone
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
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)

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


async def test_an_old_cards_legitimate_owner_is_proven_by_the_captured_contact(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ordinary state of a card the UUID bridge has not reached yet.

    §44.2's second route, and the control that keeps this rule from quietly
    emptying every audience whose cards predate the bridge: the number this
    workspace captured at the source booking is the number the card the provider
    names reports now, and no local card on that number claims another owner. So
    the link is PROVEN, not merely uncontradicted.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert (row.meta or {})[PREVIEW_HISTORY_META_KEY]["disposition"] == LiveProofDisposition.READY.value


async def test_an_unlinked_transfer_between_two_old_cards_is_refused(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A → Б where NEITHER card binds anything. The hole this rule closes.

    Both cards predate the UUID bridge, so there is no stored UUID on either and
    no numeric↔UUID correspondence anywhere to contradict. The first version of
    this check read that as a clearance and published client A's row on client
    Б's history. Nothing proves they are the same person, and the absence of a
    known conflict is not evidence.

    The card the provider names carries Б's own number, which is a perfectly
    valid card — just not this person's.
    """
    person = await _earned(session_maker, 1)
    other = await _earned(session_maker, 2)
    api = _reassigned_world(person, owner=customer_uuid_for(2), card_phone=other.phone)

    run = await _preview(session_maker, monkeypatch, api)

    async with session_maker() as session:
        rows = list(
            (await session.execute(select(CampaignRecipient).where(CampaignRecipient.campaign_run_id == run.id)))
            .scalars()
            .all()
        )
    moved = [row for row in rows if row.source_booking_uuid == person.booking_uuid]
    assert len(moved) == 1
    assert moved[0].excluded_reason == CANDIDATE_IDENTITY_AMBIGUOUS
    assert moved[0].status == "skipped"
    # And nobody's booking list was walked for this row.
    assert (str(customer_uuid_for(2)), 1) not in api.history_calls


async def test_an_old_card_whose_contact_was_never_captured_is_not_confirmed(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No stored UUID, no binding, and the delivery captured no number either.

    There is simply nothing to prove the link with. "Identity not confirmed" is
    the whole answer, and it is returned before the history is read.
    """
    person = await _earned(session_maker, 1, capture_phone=False)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == CANDIDATE_IDENTITY_AMBIGUOUS
    assert api.history_calls == []


async def test_a_card_whose_live_number_disagrees_is_not_confirmed(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The captured contact and the live card do not name the same number."""
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone="+4915100099999")

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == CANDIDATE_IDENTITY_AMBIGUOUS
    assert api.history_calls == []


async def test_a_number_another_card_claims_cannot_prove_this_person(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """§44.2's local arm: a number two numeric customers share identifies neither.

    The contact matches on both sides, and a card at another branch of the same
    workspace holds the same number against a different numeric customer. The
    route is refused rather than resolved — picking one would pick a person.
    """
    person = await _earned(session_maker, 1)
    async with session_maker() as session:
        async with session.begin():
            session.add(
                Client(
                    provider=PROVIDER_EASYWEEK,
                    company_id=FOREIGN_COMPANY_B,
                    altegio_client_id=person.customer_id + 1,
                    easyweek_customer_uuid=None,
                    phone_e164=person.phone,
                    display_name="Synthetic other branch",
                    raw={},
                    wa_opted_out=False,
                )
            )
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == CANDIDATE_IDENTITY_AMBIGUOUS
    assert api.history_calls == []


async def test_the_bindings_are_checked_in_both_directions_with_a_filled_uuid(
    session_maker,
) -> None:
    """A card whose own UUID agrees is still not enough on its own.

    §44.2's contradictions are symmetric, and a workspace that gives one UUID to
    two numeric customers describes two people as one. Asked of the rule directly,
    because this is the case a caller would never think to construct: the card and
    the provider agree, and the workspace does not.
    """
    person = await _earned(session_maker, 1, customer_uuid=customer_uuid_for(1))
    await _add_card(
        session_maker,
        company_id=FOREIGN_COMPANY_A,
        numeric=person.customer_id + 5,
        customer_uuid=customer_uuid_for(1),
    )
    async with session_maker() as session:
        verdict = await owner_binding_verdict(
            session,
            stored_customer_uuid=customer_uuid_for(1),
            numeric_customer_id=person.customer_id,
            observed_customer_uuid=customer_uuid_for(1),
        )
        assert verdict.refusal == SOURCE_BOOKING_OWNER_CHANGED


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
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == CANDIDATE_IDENTITY_AMBIGUOUS
    facts = (row.meta or {})[PREVIEW_HISTORY_META_KEY]
    assert facts["reason"] == CANDIDATE_IDENTITY_AMBIGUOUS
    assert facts["completed_visits_total"] is None


async def test_a_card_binding_nothing_identifies_nobody(session_maker) -> None:
    """A card with neither a UUID nor a numeric id, asked of the rule directly."""
    async with session_maker() as session:
        verdict = await owner_binding_verdict(
            session,
            stored_customer_uuid=None,
            numeric_customer_id=None,
            observed_customer_uuid=customer_uuid_for(1),
        )
        assert verdict.refusal == CANDIDATE_IDENTITY_AMBIGUOUS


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
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)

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


async def test_a_real_cancellation_during_a_live_get_ends_the_run(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The task is really cancelled while a provider request is in flight.

    Not a synthetic ``CancelledError`` raised inside the publishing transaction —
    an actual ``task.cancel()`` at the one point the old code had no answer for.
    Cancellation is a ``BaseException``, so every ``except Exception`` in the
    phases walked straight past it and the run stayed `running` for ever: no
    snapshot, no failure, and nothing for an operator to retry.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    reading = asyncio.Event()

    class _Hanging:
        """Answers nothing and says when it was asked."""

        async def get_booking(self, booking_uuid: str) -> dict[str, Any]:
            reading.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")  # pragma: no cover

        async def get_customer(self, customer_uuid: str) -> dict[str, Any]:  # pragma: no cover
            return await api.get_customer(customer_uuid)

        async def list_customer_bookings(  # pragma: no cover
            self, customer_uuid: str, page: int, per_page: int = 100
        ) -> dict[str, Any]:
            return await api.list_customer_bookings(customer_uuid, page, per_page)

    monkeypatch.setattr(segment, "SessionLocal", session_maker)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)
    patch_preview_reader(monkeypatch, _Hanging())

    task = asyncio.create_task(runner.run_preview(_params()))
    await asyncio.wait_for(reading.wait(), timeout=5.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    async with session_maker() as session:
        run = list((await session.execute(select(CampaignRun))).scalars().all())[0]
        assert run.status == "failed"
        assert (run.meta or {}).get("last_error") == runner.PREVIEW_CANCELLED
        assert run.completed_at is not None
        # Nothing was written, so there is no partial audience to find.
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 0


async def test_a_cancellation_during_segmentation_ends_the_run(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """Before any provider request, and after the `running` row exists."""
    await _earned(session_maker, 1)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    monkeypatch.setattr(segment, "SessionLocal", session_maker)

    async def cancelled(**kwargs: Any) -> Any:
        raise asyncio.CancelledError

    monkeypatch.setattr(segment, "build_easyweek_segment", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await runner.run_preview(_params())

    async with session_maker() as session:
        run = list((await session.execute(select(CampaignRun))).scalars().all())[0]
        assert run.status == "failed"
        assert (run.meta or {}).get("last_error") == runner.PREVIEW_CANCELLED
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 0


async def test_a_cancellation_while_queueing_for_the_allowance_ends_the_run(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Waiting for a read permit is as cancellable as a request, and as covered.

    The quota is emptied before the phase starts and its window is a minute long,
    so the first read queues; the task is cancelled there, with no request ever
    made.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    queueing = asyncio.Event()

    async def never_elapses(seconds: float) -> None:
        # The window's wait, made observable and made endless: the phase is
        # provably parked on the allowance when this is entered, and stays there
        # until the test cancels it.
        queueing.set()
        await asyncio.Event().wait()

    # A short window, so the next permit is comfortably inside the phase's own
    # budget: the point is that the phase WAITS and is cancelled there, not that
    # it gives up on the allowance, which has its own test.
    quota = ReadQuota(limit=1, window=5.0, sleep=never_elapses)
    await quota.acquire()
    monkeypatch.setattr(read_quota, "_process_quota", quota)
    monkeypatch.setattr(segment, "SessionLocal", session_maker)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)
    patch_preview_reader(monkeypatch, api)

    task = asyncio.create_task(runner.run_preview(_params()))
    await asyncio.wait_for(queueing.wait(), timeout=5.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert api.booking_calls == []
    async with session_maker() as session:
        run = list((await session.execute(select(CampaignRun))).scalars().all())[0]
        assert run.status == "failed"
        assert (run.meta or {}).get("last_error") == runner.PREVIEW_CANCELLED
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
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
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
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)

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

    def __init__(self, inner: SyntheticEasyWeek, *, blocked: Iterable[uuid.UUID]) -> None:
        self._inner = inner
        self._blocked = {str(value) for value in blocked}
        self._never = asyncio.Event()

    async def get_booking(self, booking_uuid: str) -> dict[str, Any]:
        if booking_uuid in self._blocked:
            await self._never.wait()
        return await self._inner.get_booking(booking_uuid)

    async def get_customer(self, customer_uuid: str) -> dict[str, Any]:
        return await self._inner.get_customer(customer_uuid)

    async def list_customer_bookings(self, customer_uuid: str, page: int, per_page: int = 100) -> dict[str, Any]:
        return await self._inner.list_customer_bookings(customer_uuid, page, per_page)

    async def list_customers(self, *, params: Any) -> dict[str, Any]:
        # §44.2's workspace lookup passes through unblocked: what this reader
        # blocks is one booking, and the identity question is not it.
        return await self._inner.list_customers(params=params)


async def test_a_read_that_started_and_timed_out_is_checked_but_unverified(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A request went out for this row and no answer came back. Both are true.

    The first version of these totals decided "checked" from the reason code, and
    a timeout was in the not-attempted set — so a row the workspace had actually
    been asked about was reported as one nobody touched, and its own reason said
    the phase never ran. The count of requests is what settles it.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    stuck = uuid.UUID("3c000000-0000-4000-8000-000000000003")
    patch_preview_sessions(monkeypatch, session_maker)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)

    outcome = await verify_preview_candidates(
        [
            PreviewCandidate(
                client_id=person.client_id or 0,
                booking_uuid=person.booking_uuid,
                numeric_customer_id=person.customer_id,
                captured_contact=person.phone,
                row_contact=person.phone,
            ),
            PreviewCandidate(
                client_id=(person.client_id or 0) + 10_000,
                booking_uuid=stuck,
                numeric_customer_id=person.customer_id,
                captured_contact=person.phone,
                row_contact=person.phone,
            ),
        ],
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=datetime.now(timezone.utc),
        reader_factory=_factory(_BlockingReader(api, blocked=[stuck])),
        budget_seconds=0.3,
    )

    assert outcome.coverage["history_candidates"] == 2
    # Both rows cost the workspace a request, so both were checked...
    assert outcome.coverage["history_checked_candidates"] == 2
    assert "history_not_attempted" not in outcome.coverage
    # ...and only one of them produced an answer.
    assert outcome.coverage["history_verified_first_visit"] == 1
    assert outcome.coverage["history_unverified_candidates"] == 1
    assert outcome.reason_counts == {HISTORY_CHECK_TIMED_OUT: 1}
    stalled = outcome.facts[(person.client_id or 0) + 10_000]
    assert stalled.requests_started == 1
    assert stalled.disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY


async def test_a_row_nobody_reached_is_not_counted_as_checked(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """ "Checked" means a request actually went out for THAT row.

    Two candidates occupy both of this preview's slots and never answer, so the
    third is still queued when the budget expires: nothing was asked about that
    person at all. A total that counted it would claim verification that never
    happened, and its reason has to say the phase never reached it rather than
    that a read was interrupted.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    first_stuck = uuid.UUID("3c000000-0000-4000-8000-000000000003")
    second_stuck = uuid.UUID("3c000000-0000-4000-8000-000000000004")
    base = person.client_id or 0
    patch_preview_sessions(monkeypatch, session_maker)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    assert preview_history.MAX_CONCURRENT_CANDIDATE_READS == 2

    outcome = await verify_preview_candidates(
        [
            # Sorted by client id, so the two blocked rows take both slots first
            # and the real candidate is the one left waiting.
            PreviewCandidate(
                client_id=base + 1,
                booking_uuid=first_stuck,
                numeric_customer_id=person.customer_id,
                captured_contact=person.phone,
                row_contact=person.phone,
            ),
            PreviewCandidate(
                client_id=base + 2,
                booking_uuid=second_stuck,
                numeric_customer_id=person.customer_id,
                captured_contact=person.phone,
                row_contact=person.phone,
            ),
            PreviewCandidate(
                client_id=base + 3,
                booking_uuid=person.booking_uuid,
                numeric_customer_id=person.customer_id,
                captured_contact=person.phone,
                row_contact=person.phone,
            ),
        ],
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=datetime.now(timezone.utc),
        reader_factory=_factory(_BlockingReader(api, blocked=[first_stuck, second_stuck])),
        budget_seconds=0.3,
    )

    assert outcome.coverage["history_candidates"] == 3
    assert outcome.coverage["history_checked_candidates"] == 2
    assert outcome.coverage["history_not_attempted"] == 1
    assert outcome.coverage["history_verified_first_visit"] == 0
    unreached = outcome.facts[base + 3]
    assert unreached.requests_started == 0
    assert unreached.reason == HISTORY_CHECK_DEADLINE
    # Never an exclusion, and never a zero: nothing at all is claimed here.
    assert unreached.disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY
    assert unreached.completed_visits_total is None
    assert unreached.future_booking is FutureBookingState.UNCHECKED
    assert outcome.reason_counts[HISTORY_CHECK_DEADLINE] == 1
    assert outcome.reason_counts[HISTORY_CHECK_TIMED_OUT] == 2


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


# ===========================================================================
# Review round 3: §44.2 in full, and the window around the run's own creation
# ===========================================================================


async def test_two_people_on_one_number_refuse_a_moved_booking(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """A and B share a phone, only A is known here, and the booking moved to B.

    The case §44.2's contact route exists to refuse, and the one the route
    without its workspace lookup accepted. Everything local agrees: the number
    this workspace captured at A's source booking IS the number B's card reports,
    because it is the same number, and no local card contradicts it — B has none
    here. Only asking the workspace who holds that number reveals two customers.

    What must not happen is the quiet version: B's booking list read to decide
    A's row, with every check passing.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(2), card_phone=person.phone)
    # A's own card is in the workspace too, on the same number. Two customers,
    # one phone — which is a family, a couple or a duplicated import, and is
    # never something to pick a winner from.
    api.customer_phones[customer_uuid_for(1)] = person.phone

    run = await _preview(session_maker, monkeypatch, api)

    async with session_maker() as session:
        rows = list(
            (await session.execute(select(CampaignRecipient).where(CampaignRecipient.campaign_run_id == run.id)))
            .scalars()
            .all()
        )
    moved = [row for row in rows if row.source_booking_uuid == person.booking_uuid]
    assert len(moved) == 1
    assert moved[0].excluded_reason == CANDIDATE_IDENTITY_AMBIGUOUS
    assert moved[0].status == "skipped"
    # Nobody's booking list was walked for this row — least of all B's.
    assert api.history_calls == []
    # And the workspace really was asked, which is what makes this a refusal
    # rather than an accident.
    assert [phone for phone, _page in api.customer_list_calls] == [person.phone]


async def test_one_customer_on_the_number_proves_the_old_card(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """The control: an unambiguous number, and the row goes in.

    Without this the test above would only prove that nothing gets through
    §44.2's contact route.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert (row.meta or {})[PREVIEW_HISTORY_META_KEY]["disposition"] == LiveProofDisposition.READY.value
    assert api.customer_list_calls, "the workspace lookup is part of the proof, not an optional extra"
    assert api.history_calls == [(str(customer_uuid_for(1)), 1)]


async def test_a_number_the_workspace_cannot_read_is_not_a_confirmation(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unfinished lookup is not an absence and not a match.

    The workspace counts more rows than it hands over, so the page walk is
    incomplete — and the row we never saw may be the other customer.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    api.customer_list_total_override[person.phone] = 2

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == CANDIDATE_IDENTITY_LISTING_INCOMPLETE
    assert row.meta[PREVIEW_HISTORY_META_KEY]["disposition"] == LiveProofDisposition.RETRYABLE_UNCERTAINTY.value
    assert api.history_calls == []


async def test_drifting_customer_pages_refuse_but_a_nameless_complete_card_passes(session_maker, monkeypatch):
    person = await _earned(session_maker, 1)
    owner = customer_uuid_for(1)
    api = _reassigned_world(person, owner=owner, card_phone=person.phone)
    card = {"uuid": str(owner), "phone": person.phone}
    pages = []

    async def listing(*, params):
        pages.append(params["page"])
        # The first page promised another row. The second silently lowers the total.
        return {
            "meta": {
                "current_page": params["page"],
                "last_page": 2,
                "per_page": 1,
                "total": 2 if params["page"] == 1 else 1,
            },
            "data": [card] if params["page"] == 1 else [],
        }

    monkeypatch.setattr(api, "list_customers", listing)
    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)
    assert pages == [1, 2]
    assert row.excluded_reason == CANDIDATE_IDENTITY_LISTING_INCOMPLETE
    assert not api.history_calls

    identity_reads = []

    def tracked_session():
        db = session_maker()
        identity_reads.append(db)
        return db

    async def complete(*, params):
        assert identity_reads
        assert all(not db.in_transaction() for db in identity_reads)
        return {"meta": {"current_page": 1, "last_page": 1, "total": 1}, "data": [card]}

    monkeypatch.setattr(api, "list_customers", complete)
    run = await _preview(session_maker, monkeypatch, api, identity_sessions=tracked_session)
    row = await _only_row(session_maker, run.id)
    assert row.status == "candidate"
    assert row.phone_e164 == person.phone
    assert api.history_calls == [(str(owner), 1)]


@pytest.mark.parametrize(
    ("bound", "provider_has_new_phone", "expected"),
    [
        (False, False, CANDIDATE_CONTACT_NOT_CONFIRMED),
        (False, True, CANDIDATE_CONTACT_NOT_CONFIRMED),
        (True, False, CANDIDATE_CONTACT_NOT_CONFIRMED),
        (True, True, None),
    ],
)
async def test_published_address_requires_current_proof(
    session_maker, monkeypatch, bound, provider_has_new_phone, expected
):
    owner = customer_uuid_for(1)
    person = await _earned(session_maker, customer_uuid=owner if bound else None)
    new_phone = "+4915100099999"
    old_api = _reassigned_world(person, owner=owner, card_phone=person.phone)
    old_run = await _preview(session_maker, monkeypatch, old_api)
    old_row = await _only_row(session_maker, old_run.id)
    assert old_row.status == "candidate"
    async with session_maker.begin() as session:
        # An existing snapshot made by the old application can carry Y where
        # the source event recorded X. Recheck must handle already-created rows.
        saved_row = await session.get(CampaignRecipient, old_row.id)
        saved_row.phone_e164 = new_phone
        card = await session.get(Client, person.client_id)
        card.phone_e164 = new_phone
    api = _reassigned_world(person, owner=owner, card_phone=new_phone if provider_has_new_phone else person.phone)

    async def list_old_number(*, params):
        # An old listing confirms only X, even when the direct read has moved to Y.
        assert params["phone"] == person.phone
        return {
            "meta": {"current_page": 1, "last_page": 1, "total": 1},
            "data": [{"uuid": str(owner), "phone": person.phone}],
        }

    monkeypatch.setattr(api, "list_customers", list_old_number)
    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)
    assert row.phone_e164 == new_phone
    assert row.excluded_reason == expected
    assert row.status == ("candidate" if expected is None else "skipped")
    assert bool(api.history_calls) == (expected is None)
    async with session_maker() as session:
        recheck = await prove_recipient(
            session,
            preview_run_id=old_run.id,
            campaign_recipient_id=old_row.id,
            expected_company_id=COMPANY_ID,
            client_reader=api,
            now=datetime.now(timezone.utc),
        )
    assert recheck.proven == (expected is None)
    assert recheck.origin_reason == expected
    assert recheck.destination_phone == (new_phone if expected is None else None)


@pytest.mark.parametrize(
    ("error", "reason", "disposition"),
    [
        (
            EasyWeekThrottledError("limited", status_code=429, retry_after=600),
            API_THROTTLED,
            LiveProofDisposition.RETRYABLE_UNCERTAINTY,
        ),
        (
            EasyWeekRetryableError("outage", status_code=503),
            API_RETRYABLE_UNCERTAINTY,
            LiveProofDisposition.RETRYABLE_UNCERTAINTY,
        ),
        (
            EasyWeekAuthError("forbidden", status_code=403),
            API_CONFIGURATION_UNAVAILABLE,
            LiveProofDisposition.PERMANENT_REFUSAL,
        ),
    ],
)
async def test_lookup_errors_reach_preview_and_voucher_recheck(session_maker, monkeypatch, error, reason, disposition):
    person = await _earned(session_maker)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    ready_run = await _preview(session_maker, monkeypatch, api)
    candidate = await _only_row(session_maker, ready_run.id)
    assert candidate.status == "candidate"

    async def failed(*, params):
        raise error

    monkeypatch.setattr(api, "list_customers", failed)
    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)
    assert row.status == "skipped"
    assert row.excluded_reason == reason
    assert row.meta[PREVIEW_HISTORY_META_KEY]["disposition"] == disposition.value
    async with session_maker() as session:
        proof = await prove_recipient(
            session,
            preview_run_id=ready_run.id,
            campaign_recipient_id=candidate.id,
            expected_company_id=COMPANY_ID,
            client_reader=api,
            now=datetime.now(timezone.utc),
        )
    assert not proof.proven
    assert proof.origin_reason == reason


async def test_final_voucher_booking_read_cannot_redirect_a_proven_customer(session_maker, monkeypatch):
    person = await _earned(session_maker)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)
    assert row.status == "candidate"
    actual_get = api.get_booking
    count = 0

    async def moved_during_check(booking_uuid):
        nonlocal count
        booking = await actual_get(booking_uuid)
        count += 1
        if count == 2:
            booking["customer"]["uuid"] = str(customer_uuid_for(2))
        return booking

    monkeypatch.setattr(api, "get_booking", moved_during_check)
    async with session_maker() as session:
        proof = await prove_recipient(
            session,
            preview_run_id=run.id,
            campaign_recipient_id=row.id,
            expected_company_id=COMPANY_ID,
            client_reader=api,
            now=datetime.now(timezone.utc),
        )
    assert count == 2
    assert not proof.proven
    assert proof.origin_reason == SOURCE_BOOKING_OWNER_CHANGED
    assert proof.easyweek_customer_uuid is None
    assert proof.destination_phone is None


async def test_a_cancellation_right_after_the_run_commits_leaves_no_orphan(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The narrowest window: the run row is committed and nothing else has run.

    The guard used to start after the creating block, so a cancellation that
    arrived at that exact point left a committed `running` run that nothing
    would ever settle — no snapshot, no failure, and no id in anybody's hands.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    monkeypatch.setattr(segment, "SessionLocal", session_maker)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)
    patch_preview_reader(monkeypatch, api)

    async def cancelled(*args: Any, **kwargs: Any) -> Any:
        raise asyncio.CancelledError

    monkeypatch.setattr(runner, "_run_preview_phases", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await runner.run_preview(_params())
    await _drain_settlements()

    async with session_maker() as session:
        runs = list((await session.execute(select(CampaignRun))).scalars().all())
        assert len(runs) == 1
        assert runs[0].status == "failed"
        assert (runs[0].meta or {}).get("last_error") == runner.PREVIEW_CANCELLED
        assert runs[0].completed_at is not None
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 0


async def test_a_cancellation_while_the_creating_session_closes_leaves_no_orphan(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancelled INSIDE the creating block, on a real PostgreSQL.

    The task is cancelled while the run row has an id and the transaction has not
    finished, so the `CancelledError` is delivered in the commit or in the
    session's own close. Whether the row survives is up to the database, and the
    point is that neither answer leaves an orphan: if the commit landed, the run
    is settled to a terminal status; if it rolled back, there is nothing to
    settle. What must never exist afterwards is a `running` run with no
    recipients.
    """
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    monkeypatch.setattr(segment, "SessionLocal", session_maker)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)
    patch_preview_reader(monkeypatch, api)
    real_create = runner._create_run

    async def create_then_cancel(session: Any, params: Any, *, status: str) -> Any:
        run = await real_create(session, params, status=status)
        # The row has an id and the transaction is still open. Cancelling here
        # delivers the error at the next await, which is the commit and then the
        # session close — the window this test exists for.
        current = asyncio.current_task()
        assert current is not None
        current.cancel()
        return run

    monkeypatch.setattr(runner, "_create_run", create_then_cancel)
    task = asyncio.create_task(runner.run_preview(_params()))
    with pytest.raises(asyncio.CancelledError):
        await task
    await _drain_settlements()

    async with session_maker() as session:
        runs = list((await session.execute(select(CampaignRun))).scalars().all())
        assert [run.status for run in runs if run.status == "running"] == []
        for run in runs:
            assert run.status == "failed"
            assert (run.meta or {}).get("last_error") == runner.PREVIEW_CANCELLED
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 0


async def test_a_cancellation_does_not_overwrite_a_finished_run(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """Settling a status is closing one nobody else will, not having the last word."""
    person = await _earned(session_maker, 1)
    api = _reassigned_world(person, owner=customer_uuid_for(1), card_phone=person.phone)
    monkeypatch.setattr(segment, "SessionLocal", session_maker)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)
    patch_preview_reader(monkeypatch, api)
    real_phases = runner._run_preview_phases

    async def publish_then_cancel(run_id: int, **kwargs: Any) -> Any:
        await real_phases(run_id, **kwargs)
        raise asyncio.CancelledError

    monkeypatch.setattr(runner, "_run_preview_phases", publish_then_cancel)
    with pytest.raises(asyncio.CancelledError):
        await runner.run_preview(_params())
    await _drain_settlements()

    async with session_maker() as session:
        run = list((await session.execute(select(CampaignRun))).scalars().all())[0]
        # Published, and left alone: the snapshot exists and the cancellation
        # that arrived afterwards did not rewrite it into a failure.
        assert run.status == "completed"
        assert (run.meta or {}).get("last_error") is None
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 1
