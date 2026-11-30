"""§47.1 — the live visit-history check a new preview's audience must pass.

The production case, in one paragraph
------------------------------------
One customer had two different completed, non-cancelled October bookings, on
the 16th and the 17th. EasyWeek delivered a processed ``booking-succeeded`` for
the first with ``visits_total=0`` and for the second with ``visits_total=1``.
Both were stored. The local pre-selection, which can only read what arrived,
took the second delivery for a first visit and published the row. The customer's
full EasyWeek history showed two completed visits and nothing booked ahead — so
the voucher, whose whole purpose is to bring a one-time visitor back, was about
to go to somebody who had already come back.

How this file is written
------------------------
* Everything is synthetic. No real booking number, phone, name, customer UUID
  or captured payload appears anywhere, and nothing reaches a network.
* Expectations come from §47.1's contract, not from what the code happens to
  answer. Every precondition is stated by a fixture — the local rows and the
  synthetic EasyWeek world — rather than inherited from a personal ``.env`` or
  from the order the tests run in.
* The entry point is the ordinary one: ``run_preview`` for the segmentation path
  and the authenticated Ops endpoints for what an operator sees.
* Every negative case has a sensitivity check next to it: the same world with
  one fact changed must admit the row. A file that only proves exclusions has
  proven that nothing gets through.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from sqlalchemy import func, select

import altegio_bot.campaigns.easyweek_preview_history as preview_history
import altegio_bot.campaigns.easyweek_segment as segment
import altegio_bot.campaigns.runner as runner
from altegio_bot.campaigns.easyweek_customer_history import (
    API_CONFIGURATION_UNAVAILABLE,
    API_RETRYABLE_UNCERTAINTY,
    CANDIDATE_CONTACT_NOT_CONFIRMED,
    CUSTOMER_RESPONSE_MALFORMED,
    CUSTOMER_UUID_MISMATCH,
    HISTORY_ACTIVE_FUTURE_BOOKING,
    HISTORY_COMPLETED_VISITS_NOT_ONE,
    HISTORY_DUPLICATE_BOOKING_UUID,
    HISTORY_IDENTITY_MISMATCH,
    HISTORY_PAGINATION_INCOMPLETE,
    HISTORY_PAGINATION_INCONSISTENT,
    HISTORY_PAGINATION_UNBOUNDED,
    HISTORY_ROW_MALFORMED,
    HISTORY_SOURCE_VISIT_OUTSIDE_PERIOD,
    HISTORY_UNREADABLE,
    CustomerHistoryReader,
    FutureBookingState,
    LiveProofDisposition,
)
from altegio_bot.campaigns.easyweek_eligibility import OPTED_OUT, REGISTRY_UNAVAILABLE
from altegio_bot.campaigns.easyweek_preview_history import (
    HISTORY_CHECK_NOT_ATTEMPTED,
    HISTORY_CHECK_TIMED_OUT,
    PREVIEW_HISTORY_META_KEY,
    PreviewCandidate,
    PreviewHistoryOutcome,
    check_budget_seconds,
    history_check_view,
    verify_preview_candidates,
)
from altegio_bot.campaigns.easyweek_zero_visit import ZERO_VISITS_REPORTED
from altegio_bot.campaigns.runner import PUBLICATION_ROLLED_BACK, RunParams
from altegio_bot.easyweek_client import (
    EasyWeekClient,
    EasyWeekConfigError,
    EasyWeekNotFoundError,
    EasyWeekRetryableError,
)
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    CampaignRecipient,
    CampaignRun,
    MessageJob,
    OutboxMessage,
)
from altegio_bot.tests.easyweek_preview_history_fixtures import (
    SyntheticEasyWeek,
    customer_uuid_for,
    patch_preview_reader,
    patch_preview_sessions,
    refuse_preview_reader,
    synthetic_card_phone,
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
    Person,
    registry,
    seed_person,
    seed_second_booking,
)

# The second October booking, a day after the first: the control case's shape.
SECOND_START = START + timedelta(days=1)
# A return visit after the campaign month closed but before the preview is made.
AFTER_PERIOD_START = datetime(2026, 11, 4, 10, tzinfo=timezone.utc)
# A slot held ahead of any plausible cutoff.
FUTURE_START = datetime(2027, 3, 1, 10, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _configuration(easyweek_zero_visit_configuration: None) -> None:
    """Every test here runs against the synthetic two-branch registry."""


# ---------------------------------------------------------------------------
# Building one synthetic world
# ---------------------------------------------------------------------------


def _world(*entries: tuple[Person, datetime, str]) -> SyntheticEasyWeek:
    """A synthetic EasyWeek holding the person's own source booking only."""
    api = SyntheticEasyWeek()
    for person, start, location_uuid in entries:
        api.visit(
            booking_uuid=person.booking_uuid,
            customer_uuid=customer_uuid_for(person.index),
            location_uuid=location_uuid,
            start_time=start,
        )
    return api


async def _earned(session_maker, index: int = 1, **changes: Any) -> Person:
    """One locally proven candidate: counter 1, paired timestamp, in period."""
    options: dict[str, Any] = {"visits_total": 1, "local_counter": 1, "local_stamp": STAMP}
    options.update(changes)
    return await seed_person(session_maker, index, **options)


async def _preview(
    session_maker,
    monkeypatch: pytest.MonkeyPatch,
    api: CustomerHistoryReader | None = None,
    *,
    period_start: datetime = PERIOD_START,
    period_end: datetime = PERIOD_END,
    refuse: BaseException | None = None,
) -> CampaignRun:
    """Create a preview through the ordinary runner entry point."""
    monkeypatch.setattr(segment, "SessionLocal", session_maker)
    monkeypatch.setattr(runner, "SessionLocal", session_maker)
    patch_preview_sessions(monkeypatch, session_maker)
    if refuse is not None:
        refuse_preview_reader(monkeypatch, refuse)
    else:
        patch_preview_reader(monkeypatch, api if api is not None else SyntheticEasyWeek())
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


async def _rows(session_maker, run_id: int) -> list[CampaignRecipient]:
    async with session_maker() as session:
        return list(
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


async def _only_row(session_maker, run_id: int) -> CampaignRecipient:
    rows = await _rows(session_maker, run_id)
    assert len(rows) == 1, [(row.client_id, row.excluded_reason) for row in rows]
    return rows[0]


def _facts(row: CampaignRecipient) -> dict[str, Any]:
    stored = (row.meta or {}).get(PREVIEW_HISTORY_META_KEY)
    assert isinstance(stored, dict), f"row {row.id} carries no §47.1 facts"
    return stored


@pytest.mark.parametrize(
    ("card_overrides", "reason"),
    [
        pytest.param({}, None, id="plain-card"),
        pytest.param({"data": None}, None, id="null-extension"),
        pytest.param({"data": {"custom_field": "example"}}, None, id="object-extension"),
        pytest.param(None, CUSTOMER_RESPONSE_MALFORMED, id="empty-http-envelope"),
        pytest.param(
            {
                "uuid": str(customer_uuid_for(2)),
                "data": {"uuid": str(customer_uuid_for(1)), "phone": synthetic_card_phone(1)},
            },
            CUSTOMER_UUID_MISMATCH,
            id="wrong-card-uuid",
        ),
        pytest.param(
            {
                "phone": synthetic_card_phone(2),
                "data": {"uuid": str(customer_uuid_for(1)), "phone": synthetic_card_phone(1)},
            },
            CANDIDATE_CONTACT_NOT_CONFIRMED,
            id="wrong-card-phone",
        ),
    ],
)
async def test_preview_verifies_the_card_returned_by_the_http_client(
    session_maker, monkeypatch: pytest.MonkeyPatch, card_overrides, reason
) -> None:
    from altegio_bot.ops.campaigns_api import _recipient_dict
    from altegio_bot.ops.router import _history_check_cell

    customer_uuid = customer_uuid_for(1)
    person = await _earned(session_maker, 1, customer_uuid=customer_uuid)
    world = _world((person, START, LOCATION_UUID))
    card = None if card_overrides is None else {"uuid": str(customer_uuid), "phone": person.phone, **card_overrides}
    calls = []

    async def handle(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        resource = request.url.path.rsplit("/", 1)[-1]
        calls.append(resource)
        if resource == str(person.booking_uuid):
            body = {"data": await world.get_booking(resource)}
        elif resource == str(customer_uuid):
            body = {"data": card}
        else:
            assert resource == "bookings" and request.url.params["customer_uuid"] == str(customer_uuid)
            body = await world.list_customer_bookings(str(customer_uuid), int(request.url.params["page"]))
        return httpx.Response(200, json=body)

    async with EasyWeekClient(
        api_key="synthetic-key", workspace_slug="synthetic-workspace", transport=httpx.MockTransport(handle)
    ) as client:
        run = await _preview(session_maker, monkeypatch, client)
    row = await _only_row(session_maker, run.id)
    eligible = reason is None
    assert row.excluded_reason == reason
    assert row.status == ("candidate" if eligible else "skipped")
    assert calls == [str(person.booking_uuid), str(customer_uuid)] + (["bookings"] if eligible else [])
    view = _recipient_dict(row)["history_check"]
    assert view["reason"] == reason
    assert view["verified"] is eligible
    assert view["requests_started"] == len(calls)
    assert view["completed_visits_total"] == (1 if eligible else None)
    assert view["future_booking"] == ("absent" if eligible else "unchecked")
    assert view["summary"] in _history_check_cell(row)


# ===========================================================================
# 1. The control case: two different bookings, counters 0 and 1
# ===========================================================================


async def test_two_october_bookings_with_counters_zero_and_one_are_refused(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The reported defect, reproduced through the ordinary preview path.

    The first delivery carries the integer zero and the second carries 1, so the
    LOCAL evidence is a textbook first-visit proof. The live history says two
    completed visits, and that is what decides.
    """
    # The card's own counter is 1: the second delivery is what set it. So the
    # local evidence for the second booking is a textbook first-visit proof —
    # source counter 1, current counter 1, paired timestamp — which is exactly
    # why no local rule can catch this.
    person = await seed_person(session_maker, 1, visits_total=0, local_counter=1, local_stamp=STAMP)
    second = await seed_second_booking(session_maker, person, visits_total=1, starts_at=SECOND_START)
    # Both October bookings exist at the provider, both completed.
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=second.booking_uuid,
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=SECOND_START,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.status == "skipped"
    assert row.excluded_reason == HISTORY_COMPLETED_VISITS_NOT_ONE
    facts = _facts(row)
    # The numbers an operator is owed, and they are numbers rather than silence.
    assert facts["completed_visits_total"] == 2
    assert facts["completed_visits_in_period"] == 2
    assert facts["completed_visits_after_period"] == 0
    assert facts["completed_visits_before_period"] == 0
    # And no invented future booking: §47's second defect.
    assert facts["future_booking"] == FutureBookingState.ABSENT.value
    assert facts["history_complete"] is True


async def test_the_same_two_bookings_pass_when_only_one_of_them_happened(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sensitivity control for the case above, and the positive control.

    Identical local rows — the zero-counter delivery, the second booking and its
    counter of 1 — with ONE fact changed: the provider says the second booking
    was cancelled. The row is then published, which is what proves the refusal
    above came from the history and not from the shape of the fixture.
    """
    person = await seed_person(session_maker, 1, visits_total=0, local_counter=1, local_stamp=STAMP)
    second = await seed_second_booking(session_maker, person, visits_total=1, starts_at=SECOND_START)
    # The source of the local proof is the SECOND booking — the delivery that
    # carried the counter 1 — so the one fact that changes is the FIRST booking:
    # the provider says it was cancelled, which makes it not a visit.
    api = SyntheticEasyWeek()
    api.visit(
        booking_uuid=person.booking_uuid,
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=START,
        is_completed=False,
        is_canceled=True,
    )
    api.visit(
        booking_uuid=second.booking_uuid,
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=SECOND_START,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert row.status == "candidate"
    facts = _facts(row)
    assert facts["disposition"] == LiveProofDisposition.READY.value
    assert facts["completed_visits_total"] == 1
    assert facts["completed_visits_in_period"] == 1
    assert facts["source_visit_in_period"] is True
    assert facts["future_booking"] == FutureBookingState.ABSENT.value


async def test_the_delivery_order_does_not_change_the_outcome(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """Counter 1 delivered FIRST and counter 0 second: the same refusal.

    Out-of-order deliveries were the original defect's near neighbour, so the
    outcome must not depend on which one the archive holds first.
    """
    person = await seed_person(session_maker, 1, visits_total=1, local_counter=1, local_stamp=STAMP)
    second = await seed_second_booking(session_maker, person, visits_total=0, starts_at=SECOND_START)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=second.booking_uuid,
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=SECOND_START,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == HISTORY_COMPLETED_VISITS_NOT_ONE
    assert _facts(row)["completed_visits_in_period"] == 2


async def test_one_booking_delivered_twice_is_one_visit(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """A replayed webhook is one more delivery and not one more person's visit.

    The distinction §47's acceptance asks for explicitly: two deliveries of ONE
    booking must not look like two bookings. The provider's history holds one
    row, so the audience holds the person.
    """
    person = await _earned(session_maker, 1, deliveries=3)
    run = await _preview(session_maker, monkeypatch, _world((person, START, LOCATION_UUID)))
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert _facts(row)["completed_visits_total"] == 1


# ===========================================================================
# 2. A second visit the local data cannot see
# ===========================================================================


@pytest.mark.parametrize(
    ("start", "expected_in_period", "expected_after"),
    [
        pytest.param(SECOND_START, 2, 0, id="same-month"),
        pytest.param(AFTER_PERIOD_START, 1, 1, id="after-month-before-cutoff"),
    ],
)
async def test_a_return_visit_known_only_to_the_provider_excludes_the_row(
    session_maker,
    monkeypatch: pytest.MonkeyPatch,
    start: datetime,
    expected_in_period: int,
    expected_after: int,
) -> None:
    """No local Record, no delivery — the visit exists only at EasyWeek.

    This is the case a local-only rule can never reach, in both of the shapes
    §47.1 names: a return inside the campaign month, and a return between the
    end of the month and the moment the preview is created.
    """
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=customer_uuid_for(900 + person.index),
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=start,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == HISTORY_COMPLETED_VISITS_NOT_ONE
    facts = _facts(row)
    assert facts["completed_visits_in_period"] == expected_in_period
    assert facts["completed_visits_after_period"] == expected_after
    assert facts["future_booking"] == FutureBookingState.ABSENT.value


async def test_a_return_visit_at_another_branch_of_the_same_workspace_excludes_the_row(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The customer booking list is workspace-wide, and §47.1 relies on that.

    The second visit is at the other configured branch and on another service.
    The send audience is one branch; the question "has this person been back?"
    is not.
    """
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=customer_uuid_for(800 + person.index),
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=OTHER_LOCATION_UUID,
        start_time=SECOND_START,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == HISTORY_COMPLETED_VISITS_NOT_ONE
    assert _facts(row)["completed_visits_in_period"] == 2


async def test_a_local_second_booking_at_another_branch_is_also_refused(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same case with the second booking stored locally too."""
    person = await _earned(session_maker, 1)
    second = await seed_second_booking(
        session_maker,
        person,
        visits_total=1,
        starts_at=SECOND_START,
        company_id=OTHER_COMPANY_ID,
        location_uuid=OTHER_LOCATION_UUID,
    )
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=second.booking_uuid,
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=OTHER_LOCATION_UUID,
        start_time=SECOND_START,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == HISTORY_COMPLETED_VISITS_NOT_ONE


# ===========================================================================
# 3. The rest of the rule: period, cancellation, future bookings, boundaries
# ===========================================================================


async def test_a_single_source_visit_with_nothing_else_is_published(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The positive control the whole file leans on."""
    person = await _earned(session_maker, 1)
    run = await _preview(session_maker, monkeypatch, _world((person, START, LOCATION_UUID)))
    row = await _only_row(session_maker, run.id)

    assert (row.status, row.excluded_reason) == ("candidate", None)
    # The published row keeps its durable local proof as well as the live facts.
    assert row.source_easyweek_event_id is not None
    assert row.source_booking_uuid == person.booking_uuid
    view = history_check_view(_facts(row))
    assert view is not None and view["verified"] is True


async def test_a_completed_visit_before_the_period_excludes_the_row(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A visit before the month is a second visit, counted on its own."""
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=customer_uuid_for(700 + person.index),
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=PERIOD_START - timedelta(days=20),
    )

    run = await _preview(session_maker, monkeypatch, api)
    facts = _facts(await _only_row(session_maker, run.id))

    assert facts["completed_visits_before_period"] == 1
    assert facts["completed_visits_in_period"] == 1
    assert facts["completed_visits_total"] == 2


async def test_a_cancelled_booking_is_not_a_visit(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cancellation does not prove attendance, and §47.1 says so in as many words."""
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=customer_uuid_for(600 + person.index),
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=SECOND_START,
        is_completed=False,
        is_canceled=True,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert _facts(row)["completed_visits_total"] == 1


async def test_a_booking_whose_time_merely_passed_is_not_a_visit(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Not completed and not cancelled: the slot came and went, unproven.

    It counts as neither a visit nor a future booking, and the row still passes
    — §47.1 forbids inferring attendance from a timestamp.
    """
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=customer_uuid_for(500 + person.index),
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=SECOND_START,
        is_completed=False,
        is_canceled=False,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert _facts(row)["completed_visits_total"] == 1


async def test_an_active_future_booking_excludes_the_row_and_says_so(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=customer_uuid_for(400 + person.index),
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=FUTURE_START,
        is_completed=False,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == HISTORY_ACTIVE_FUTURE_BOOKING
    facts = _facts(row)
    assert facts["future_booking"] == FutureBookingState.PRESENT.value
    # One completed visit, and it is reported as one. The future booking is a
    # separate fact rather than a correction to the count.
    assert facts["completed_visits_total"] == 1


async def test_a_cancelled_future_booking_is_not_an_active_one(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """The sensitivity control for the case above."""
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=customer_uuid_for(400 + person.index),
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=FUTURE_START,
        is_completed=False,
        is_canceled=True,
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason is None
    assert _facts(row)["future_booking"] == FutureBookingState.ABSENT.value


@pytest.mark.parametrize(
    ("live_start", "published"),
    [
        pytest.param(PERIOD_START, True, id="first-instant-of-the-month-included"),
        pytest.param(PERIOD_END - timedelta(microseconds=1), True, id="last-instant-included"),
        pytest.param(PERIOD_START - timedelta(microseconds=1), False, id="instant-before-excluded"),
        pytest.param(PERIOD_END, False, id="first-instant-of-next-month-excluded"),
    ],
)
async def test_the_period_is_half_open_at_the_live_boundary_too(
    session_maker,
    monkeypatch: pytest.MonkeyPatch,
    live_start: datetime,
    published: bool,
) -> None:
    """``[period_start, period_end)``, applied to what the provider reports.

    The local pre-selection already matches ``Record.starts_at`` against these
    two instants. The live check must use the SAME two, or the two phases would
    disagree about which month a visit belongs to.
    """
    person = await _earned(session_maker, 1, starts_at=live_start)
    run = await _preview(session_maker, monkeypatch, _world((person, live_start, LOCATION_UUID)))
    rows = await _rows(session_maker, run.id)

    if published:
        assert len(rows) == 1
        assert rows[0].excluded_reason is None
        assert _facts(rows[0])["source_visit_in_period"] is True
    else:
        # The local phase already refuses a source record outside the period, so
        # there is no candidate to verify and no provider read at all.
        assert [row.excluded_reason for row in rows] != [None]


async def test_a_source_visit_the_provider_has_moved_out_of_the_period_is_refused(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Local row in October, live booking in November: its own named reason.

    The two sources disagree about when the visit happened, and the live one is
    the current state. Refused with ``source_visit_outside_period`` rather than
    silently counted as the month's first visit.
    """
    person = await _earned(session_maker, 1)
    run = await _preview(session_maker, monkeypatch, _world((person, AFTER_PERIOD_START, LOCATION_UUID)))
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == HISTORY_SOURCE_VISIT_OUTSIDE_PERIOD
    facts = _facts(row)
    assert facts["source_visit_in_period"] is False
    assert facts["completed_visits_in_period"] == 0
    assert facts["completed_visits_after_period"] == 1


# The European daylight-saving change for 2026 falls on 25 October, so a
# campaign month that contains it is the honest place to test it: a booking at
# the same wall-clock hour sits at two different UTC instants either side of the
# switch, and the period boundaries are instants.
_DST_PERIOD_START = datetime(2026, 10, 1, tzinfo=timezone.utc)
_DST_PERIOD_END = datetime(2026, 11, 1, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ("live_start", "published"),
    [
        # 31 October 23:30 Berlin time is 22:30 UTC after the switch — still
        # October, and still inside the period.
        pytest.param(datetime(2026, 10, 31, 22, 30, tzinfo=timezone.utc), True, id="after-switch-inside"),
        # 1 November 00:30 Berlin is 23:30 UTC on 31 October — the operator's
        # November, and outside this campaign's instants. The boundary does not
        # move with the offset, which is exactly the property being asserted.
        pytest.param(datetime(2026, 10, 31, 23, 30, tzinfo=timezone.utc), True, id="late-october-instant"),
        pytest.param(datetime(2026, 11, 1, 0, 30, tzinfo=timezone.utc), False, id="november-instant-outside"),
    ],
)
async def test_the_boundary_does_not_move_with_a_daylight_saving_change(
    session_maker,
    monkeypatch: pytest.MonkeyPatch,
    live_start: datetime,
    published: bool,
) -> None:
    person = await _earned(session_maker, 1, starts_at=live_start)
    run = await _preview(
        session_maker,
        monkeypatch,
        _world((person, live_start, LOCATION_UUID)),
        period_start=_DST_PERIOD_START,
        period_end=_DST_PERIOD_END,
    )
    rows = await _rows(session_maker, run.id)

    if published:
        assert [row.excluded_reason for row in rows] == [None]
    else:
        assert [row.excluded_reason for row in rows] != [None]


# ===========================================================================
# 4. Uncertainty is never a verdict, and never a zero
# ===========================================================================


@pytest.mark.parametrize(
    ("failure", "reason"),
    [
        pytest.param(
            EasyWeekRetryableError("synthetic", operation="get_booking", status_code=429),
            API_RETRYABLE_UNCERTAINTY,
            id="429",
        ),
        pytest.param(
            EasyWeekRetryableError("synthetic", operation="get_booking", status_code=503),
            API_RETRYABLE_UNCERTAINTY,
            id="5xx",
        ),
        pytest.param(
            EasyWeekRetryableError("synthetic", operation="get_booking"),
            API_RETRYABLE_UNCERTAINTY,
            id="timeout",
        ),
        pytest.param(
            EasyWeekConfigError("synthetic", operation="get_booking"),
            API_CONFIGURATION_UNAVAILABLE,
            id="not-configured",
        ),
    ],
)
async def test_a_failed_read_withholds_the_row_without_claiming_anything(
    session_maker,
    monkeypatch: pytest.MonkeyPatch,
    failure: BaseException,
    reason: str,
) -> None:
    """Named uncertainty: no publication, no visit count, no future booking."""
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.booking_errors[person.booking_uuid] = failure

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.status == "skipped"
    assert row.excluded_reason == reason
    facts = _facts(row)
    assert facts["history_complete"] is False
    # The two claims that must never be fabricated.
    assert facts["completed_visits_total"] is None
    assert facts["future_booking"] == FutureBookingState.UNCHECKED.value
    view = history_check_view(facts)
    assert view is not None
    assert view["verified"] is False and view["proven_exclusion"] is False
    assert "Число завершённых визитов неизвестно" in view["summary"]
    assert "не проверено" in view["summary"]


async def test_an_unopenable_workspace_withholds_every_row(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """The reader could not be opened at all: one honest reason for everybody."""
    await _earned(session_maker, 1)
    await _earned(session_maker, 2)

    run = await _preview(
        session_maker,
        monkeypatch,
        refuse=EasyWeekConfigError("synthetic", operation="get_booking"),
    )
    rows = await _rows(session_maker, run.id)

    assert len(rows) == 2
    assert {row.excluded_reason for row in rows} == {API_CONFIGURATION_UNAVAILABLE}
    assert all(_facts(row)["completed_visits_total"] is None for row in rows)
    for row in rows:
        view = history_check_view(_facts(row))
        assert view["attempted"] is False
        assert view["requests_started"] == 0
        assert view["fact_source"] == "unchecked"
        assert view["stage"] == "not_attempted"
    async with session_maker() as session:
        reloaded = await session.get(CampaignRun, run.id)
        assert reloaded is not None
        assert reloaded.status == "completed"
        assert reloaded.candidates_count == 0
        assert reloaded.total_clients_seen == 2


async def test_a_branch_removed_after_segmentation_records_zero_requests(session_maker, monkeypatch) -> None:
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    current_registry = registry()
    current_registry.locations.pop(COMPANY_ID)
    monkeypatch.setattr(runner, "configured_easyweek_locations", lambda: current_registry)

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)
    assert row.excluded_reason == REGISTRY_UNAVAILABLE
    assert not (api.booking_calls or api.customer_calls or api.customer_list_calls or api.history_calls)
    view = history_check_view(_facts(row))
    assert view["requests_started"] == 0
    assert view["attempted"] is False
    assert view["fact_source"] == "unchecked"
    assert view["stage"] == "not_attempted"
    assert run.meta["live_history_check"]["coverage"]["history_not_attempted"] == 1


@pytest.mark.parametrize("boundary,expected_reads", [("owner_binding_verdict", 1), ("contact_route_local_refusal", 2)])
async def test_local_database_outage_after_booking_read_keeps_each_rows_evidence(
    session_maker, monkeypatch, boundary, expected_reads
) -> None:
    from altegio_bot.ops.campaigns_api import _recipient_dict
    from altegio_bot.ops.router import _history_check_cell

    people = [await _earned(session_maker, index) for index in (1, 2, 3)]
    api = _world(*[(person, START, LOCATION_UUID) for person in people])
    original = getattr(preview_history, boundary)

    async def read(session, **identity):
        if identity["numeric_customer_id"] != people[0].customer_id:
            raise ConnectionRefusedError("synthetic local database failure")
        return await original(session, **identity)

    # One completed candidate, one local connection refusal, then a waiting row
    # which must get its own eligibility decision. No scheduling assumptions.
    monkeypatch.setattr(preview_history, "MAX_CONCURRENT_CANDIDATE_READS", 1)
    monkeypatch.setattr(preview_history, boundary, read)
    run = await _preview(session_maker, monkeypatch, api)
    ready, *unproven = await _rows(session_maker, run.id)
    assert ready.client_id == people[0].client_id and ready.status == "candidate"
    assert run.candidates_count == 1 and len(unproven) == 2
    reason = "easyweek_campaign_local_database_unavailable"
    for row in unproven:
        assert row.status == "skipped" and row.excluded_reason == reason
        view = _recipient_dict(row)["history_check"]
        assert view["reason"] == reason
        assert view["attempted"] is True and view["requests_started"] == expected_reads
        assert view["fact_source"] == "local" and view["response_received"] is False
        assert not view["proven_exclusion"] and not view["verified"]
        assert view["completed_visits_total"] is None
        assert "локальн" in view["reason_text"]
        assert view["reason_text"] in _history_check_cell(row)
    assert api.booking_calls == [str(p.booking_uuid) for p in people]
    assert len(api.history_calls) == 1
    live = run.meta["live_history_check"]
    assert live["reason_counts"] == {reason: 2}
    assert live["coverage"]["history_checked_candidates"] == 3
    assert live["coverage"]["history_verified_first_visit"] == 1
    assert live["coverage"]["history_unverified_candidates"] == 2


async def test_an_incomplete_pagination_is_not_an_empty_history(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """A page that does not match its own declared total makes the set unusable."""
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    # The envelope claims three bookings and the page carries one.
    api.history_total_override[customer_uuid_for(person.index)] = 3

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == HISTORY_PAGINATION_INCOMPLETE
    facts = _facts(row)
    assert facts["history_complete"] is False
    assert facts["completed_visits_total"] is None


async def test_a_card_that_resolves_to_another_customer_is_never_followed(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An ambiguous identity gives no right to include the row (§44.2)."""
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    api.customer_uuid_override[customer_uuid_for(person.index)] = customer_uuid_for(999)

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == CUSTOMER_UUID_MISMATCH
    assert _facts(row)["completed_visits_total"] is None
    assert api.history_calls == [], "a mismatched card must not have its history read"


async def test_a_booking_the_provider_does_not_know_is_a_terminal_refusal(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    person = await _earned(session_maker, 1)
    api = SyntheticEasyWeek()  # the source booking is simply absent
    api.booking_errors[person.booking_uuid] = EasyWeekNotFoundError(
        "synthetic", operation="get_booking", status_code=404
    )

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == "easyweek_campaign_booking_not_found"
    assert _facts(row)["history_complete"] is False


async def test_the_phase_deadline_withholds_what_it_could_not_read(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A budget that runs out keeps what finished and names what did not.

    Controlled synchronisation rather than a sleep that happens to be long
    enough: the second candidate's read waits on an event this test never sets,
    so the deadline is reached deterministically. The first candidate's own read
    completes, and its verified row survives the timeout — a phase that lost
    finished work would be re-reading histories it had already paid for.

    The blocked row's reason says a READ was interrupted, not that the phase
    never reached it: the request went out and the workspace was asked. The other
    case — a row no request was ever made for — is its own reason and is covered
    in ``campaigns/test_easyweek_preview_identity.py``.
    """
    first = await _earned(session_maker, 1)
    second = await _earned(session_maker, 2)
    api = _world((first, START, LOCATION_UUID), (second, START, LOCATION_UUID))
    blocked = asyncio.Event()
    original = api.get_booking

    async def gated(booking_uuid: str) -> Any:
        if booking_uuid == str(second.booking_uuid):
            await blocked.wait()
        return await original(booking_uuid)

    api.get_booking = gated  # type: ignore[method-assign]
    monkeypatch.setattr(preview_history, "MAX_CONCURRENT_CANDIDATE_READS", 2)
    # No pacing delay, so the budget below measures the blocked read and nothing
    # else: the deadline must be reached by the gate this test holds, not by the
    # politeness pause between two reads.
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    monkeypatch.setattr(preview_history, "FIXED_BUDGET_SECONDS", 0.3)
    monkeypatch.setattr(preview_history, "PER_CANDIDATE_BUDGET_SECONDS", 0.0)

    run = await _preview(session_maker, monkeypatch, api)
    rows = {row.client_id: row for row in await _rows(session_maker, run.id)}

    assert rows[first.client_id].excluded_reason is None
    assert rows[second.client_id].excluded_reason == HISTORY_CHECK_TIMED_OUT
    facts = _facts(rows[second.client_id])
    assert facts["completed_visits_total"] is None
    assert facts["requests_started"] == 1
    view = preview_history.history_check_view(facts)
    assert view["fact_source"] is None
    assert view["response_received"] is False and view["http_status"] is None
    assert "ответа EasyWeek нет" in view["summary"]
    blocked.set()


async def test_a_failed_save_publishes_no_rows_and_no_counters(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """The write is one transaction: rows and counters never diverge.

    The live phase has already finished and the provider has already been read
    when the persistence transaction fails, so this is the exact window §47's
    reliability section is about.
    """
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))

    real_build = runner._build_recipient

    def exploding(run_id: int, provider: str, candidate: Any) -> Any:
        raise RuntimeError("synthetic save failure")

    monkeypatch.setattr(runner, "_build_recipient", exploding)
    with pytest.raises(RuntimeError, match="synthetic save failure"):
        await _preview(session_maker, monkeypatch, api)
    monkeypatch.setattr(runner, "_build_recipient", real_build)

    async with session_maker() as session:
        runs = list((await session.execute(select(CampaignRun))).scalars().all())
        assert len(runs) == 1
        # Nothing was published, and the run does not stay `running` for ever:
        # the rollback is confirmed, so the status is settled to `failed` with
        # the reason that says what happened.
        assert runs[0].status == "failed"
        assert (runs[0].meta or {}).get("last_error") == PUBLICATION_ROLLED_BACK
        assert runs[0].completed_at is not None
        assert runs[0].candidates_count == 0
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 0
        assert await session.scalar(select(func.count()).select_from(MessageJob)) == 0
        assert await session.scalar(select(func.count()).select_from(OutboxMessage)) == 0


# ===========================================================================
# 5. One cutoff, one snapshot, and what happens afterwards
# ===========================================================================


async def test_the_whole_preview_shares_one_cutoff_and_records_both_moments(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    person = await _earned(session_maker, 1)
    other = await _earned(session_maker, 2)
    run = await _preview(
        session_maker,
        monkeypatch,
        _world((person, START, LOCATION_UUID), (other, START, LOCATION_UUID)),
    )

    check = (run.meta or {}).get("live_history_check")
    assert isinstance(check, dict)
    cutoff = datetime.fromisoformat(check["cutoff"])
    started = datetime.fromisoformat(check["started_at"])
    # Two distinct moments, in the order §47.1 requires: the rule's cutoff is
    # taken before anything is read.
    assert cutoff <= started
    assert check["coverage"]["history_checked_candidates"] == 2
    assert check["coverage"]["history_verified_first_visit"] == 2
    rows = await _rows(session_maker, run.id)
    # Every row's own read moment is recorded, and none of them is the cutoff.
    for row in rows:
        read_at = datetime.fromisoformat(_facts(row)["checked_at"])
        assert read_at >= cutoff


async def test_a_return_after_the_preview_leaves_the_snapshot_alone(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The snapshot is reproducible; a later visit does not rewrite it.

    And a FRESH check of the same world does see the change, which is what
    separates "the snapshot is frozen" from "the check is blind".
    """
    person = await _earned(session_maker, 1)
    api = _world((person, START, LOCATION_UUID))
    run = await _preview(session_maker, monkeypatch, api)
    published = await _only_row(session_maker, run.id)
    assert published.excluded_reason is None
    before = dict(_facts(published))

    # The customer comes back after the preview was created.
    api.visit(
        booking_uuid=customer_uuid_for(300 + person.index),
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=datetime.now(timezone.utc) + timedelta(days=5),
        is_completed=False,
    )

    async with session_maker() as session:
        again = await session.get(CampaignRecipient, published.id)
        assert again is not None
        assert again.excluded_reason is None
        assert _facts(again) == before

    # A fresh check of the same candidate, as a later stage would run it.
    fresh = await verify_preview_candidates(
        [
            PreviewCandidate(
                client_id=person.client_id or 0,
                booking_uuid=person.booking_uuid,
                numeric_customer_id=person.customer_id,
                # §44.2's contact route, as the runner supplies it: the number
                # this booking's own delivery captured.
                captured_contact=person.phone,
                row_contact=person.phone,
            )
        ],
        location=registry().locations[COMPANY_ID],
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=datetime.now(timezone.utc),
        reader_factory=_factory(api),
    )
    facts = fresh.facts[person.client_id or 0]
    assert facts.ready is False
    assert facts.reason == HISTORY_ACTIVE_FUTURE_BOOKING
    assert facts.future_booking is FutureBookingState.PRESENT


async def test_an_old_snapshot_without_the_facts_is_read_without_backfill(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A preview created before §47 has no facts, and that is not a failure.

    ``history_check_view`` answers ``None``, which every surface renders as "not
    checked" — distinct from "checked and refused" — and nothing is written to
    the old row.
    """
    person = await _earned(session_maker, 1)
    run = await _preview(session_maker, monkeypatch, _world((person, START, LOCATION_UUID)))
    row = await _only_row(session_maker, run.id)
    async with session_maker() as session:
        async with session.begin():
            stored = await session.get(CampaignRecipient, row.id)
            assert stored is not None
            stored.meta = {}

    async with session_maker() as session:
        legacy = await session.get(CampaignRecipient, row.id)
        assert legacy is not None
        assert history_check_view((legacy.meta or {}).get(PREVIEW_HISTORY_META_KEY)) is None
        assert legacy.excluded_reason is None
        assert legacy.meta == {}


# ===========================================================================
# 6. What the live phase does NOT touch
# ===========================================================================


async def test_the_zero_counter_diagnostic_keeps_its_own_row_and_reason(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """§47 does not undo the zero-counter diagnostic or promote it.

    The diagnostic row claims no first visit, so it is not a candidate for the
    live phase: no request is made about it, its reason is untouched, and it
    does not enter the audience.
    """
    zero = await seed_person(session_maker, 2, visits_total=0)
    api = SyntheticEasyWeek()

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.client_id == zero.client_id
    assert row.excluded_reason == ZERO_VISITS_REPORTED
    assert (row.meta or {}).get(PREVIEW_HISTORY_META_KEY) is None
    assert api.booking_calls == []
    async with session_maker() as session:
        reloaded = await session.get(CampaignRun, run.id)
        assert reloaded is not None
        # The phase ran and had nobody to verify, which is recorded as exactly
        # that. An ABSENT key means "created before §47"; this one says zero
        # candidates, and the two must not look alike on a screen.
        recorded = (reloaded.meta or {}).get("live_history_check")
        assert isinstance(recorded, dict)
        assert recorded["coverage"] == {"history_candidates": 0}


async def test_a_locally_excluded_row_keeps_its_local_reason(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """The live phase narrows the audience and never widens or re-labels it."""
    opted = await _earned(session_maker, 3, opted_out=True)
    api = _world((opted, START, LOCATION_UUID))

    run = await _preview(session_maker, monkeypatch, api)
    row = await _only_row(session_maker, run.id)

    assert row.excluded_reason == OPTED_OUT
    assert (row.meta or {}).get(PREVIEW_HISTORY_META_KEY) is None
    assert api.booking_calls == []


async def test_no_jobs_outbox_or_voucher_writes_happen(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    person = await _earned(session_maker, 1)
    await _preview(session_maker, monkeypatch, _world((person, START, LOCATION_UUID)))

    async with session_maker() as session:
        assert await session.scalar(select(func.count()).select_from(MessageJob)) == 0
        assert await session.scalar(select(func.count()).select_from(OutboxMessage)) == 0


# ===========================================================================
# 7. The bounds themselves
# ===========================================================================


def _factory(api: SyntheticEasyWeek):
    @asynccontextmanager
    async def factory():
        yield api

    return factory


def test_the_budget_is_scaled_and_capped() -> None:
    small = check_budget_seconds(1)
    large = check_budget_seconds(10_000)
    assert check_budget_seconds(0) < small < large
    assert large == preview_history.BUDGET_CEILING_SECONDS


async def test_the_workspace_gate_bounds_simultaneous_previews(session_maker, monkeypatch: pytest.MonkeyPatch) -> None:
    """Two previews of two branches share one EasyWeek quota.

    Observed rather than asserted from the constant: the reads are counted while
    they overlap, and the peak must not exceed the process-wide gate. A
    per-preview limit alone would let two operators double the load.
    """
    monkeypatch.setattr(preview_history, "WORKSPACE_CONCURRENT_READS", 2)
    monkeypatch.setattr(preview_history, "_workspace_slots", None)
    monkeypatch.setattr(preview_history, "MAX_CONCURRENT_CANDIDATE_READS", 4)

    api = SyntheticEasyWeek()
    people: list[tuple[int, Any]] = []
    for index in range(1, 7):
        booking = customer_uuid_for(100 + index)
        api.visit(
            booking_uuid=booking,
            customer_uuid=customer_uuid_for(200 + index),
            location_uuid=LOCATION_UUID,
            start_time=START,
        )
        people.append((index, booking))

    live = 0
    peak = 0
    original = api.get_booking

    async def counted(booking_uuid: str) -> Any:
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        try:
            await asyncio.sleep(0)
            return await original(booking_uuid)
        finally:
            live -= 1

    api.get_booking = counted  # type: ignore[method-assign]

    async def one_preview(slice_of: list[tuple[int, Any]]):
        return await verify_preview_candidates(
            [PreviewCandidate(client_id=client_id, booking_uuid=booking) for client_id, booking in slice_of],
            location=registry().locations[COMPANY_ID],
            period_start=PERIOD_START,
            period_end=PERIOD_END,
            cutoff=datetime.now(timezone.utc),
            reader_factory=_factory(api),
        )

    first, second = await asyncio.gather(one_preview(people[:3]), one_preview(people[3:]))

    assert peak <= 2, f"the workspace gate let {peak} reads run at once"
    assert len(first.facts) == 3 and len(second.facts) == 3


# ===========================================================================
# 8. Sensitivity: the control case depends on the live check and nothing else
# ===========================================================================


async def test_without_the_live_check_the_defective_row_is_published_again(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The mutation that proves what this PR is load-bearing for.

    The live phase is replaced by the behaviour that shipped before §47 — no
    verification at all — and the very same world publishes the customer who had
    already come back. The mutation is then rolled back in full and the same
    world, in the same test, refuses the row.

    Without this, every assertion above could be passing for some other reason:
    a fixture that never produced a candidate would look identical to a fixture
    whose candidate was correctly excluded.
    """
    person = await seed_person(session_maker, 1, visits_total=0, local_counter=1, local_stamp=STAMP)
    second = await seed_second_booking(session_maker, person, visits_total=1, starts_at=SECOND_START)
    api = _world((person, START, LOCATION_UUID))
    api.visit(
        booking_uuid=second.booking_uuid,
        customer_uuid=customer_uuid_for(person.index),
        location_uuid=LOCATION_UUID,
        start_time=SECOND_START,
    )
    real = runner._verify_easyweek_candidates

    async def unchecked(candidates, **kwargs):
        # The phase as it was BEFORE §47.1: the audience is published on the
        # local evidence alone. It answers with an EMPTY outcome rather than
        # nothing, because the caller's contract is that the phase always
        # answers; what this mutation removes is the verification, not the
        # record that a phase ran.
        moment = kwargs["cutoff"]
        return PreviewHistoryOutcome(cutoff=moment, started_at=moment, finished_at=moment)

    monkeypatch.setattr(runner, "_verify_easyweek_candidates", unchecked)
    defective = await _preview(session_maker, monkeypatch, api)
    published = await _only_row(session_maker, defective.id)
    assert published.excluded_reason is None, "the pre-§47 path should still publish the defective row"
    assert published.status == "candidate"
    assert (published.meta or {}).get(PREVIEW_HISTORY_META_KEY) is None

    # Mutation rolled back in full, same world, same fixtures.
    monkeypatch.setattr(runner, "_verify_easyweek_candidates", real)
    fixed = await _preview(session_maker, monkeypatch, api)
    refused = await _only_row(session_maker, fixed.id)
    assert refused.excluded_reason == HISTORY_COMPLETED_VISITS_NOT_ONE
    assert _facts(refused)["completed_visits_in_period"] == 2


async def test_a_fault_in_the_live_phase_fails_the_run_and_publishes_nothing(
    session_maker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A broken verifier is not a verdict either.

    Every provider failure already comes back as a reason on the row, so an
    exception escaping this phase means the checker itself faulted. The run is
    marked failed rather than left ``running``, and no audience is published —
    an unverified audience must not become a snapshot because the verifier broke.
    """
    person = await _earned(session_maker, 1)

    async def broken(*_args: Any, **_kwargs: Any):
        raise RuntimeError("synthetic verifier fault")

    # Patched where the runner looks it up: it imports the name, so patching
    # the defining module would leave the bound reference untouched.
    monkeypatch.setattr(runner, "verify_preview_candidates", broken)
    with pytest.raises(RuntimeError, match="synthetic verifier fault"):
        await _preview(session_maker, monkeypatch, _world((person, START, LOCATION_UUID)))

    async with session_maker() as session:
        runs = list((await session.execute(select(CampaignRun))).scalars().all())
        assert len(runs) == 1
        assert runs[0].status == "failed"
        assert (runs[0].meta or {}).get("last_error") == "easyweek_campaign_history_check_failed"
        assert await session.scalar(select(func.count()).select_from(CampaignRecipient)) == 0


# ===========================================================================
# Review round 3, item 7: what a snapshot does NOT record stays unknown
# ===========================================================================


def test_a_snapshot_without_the_attempt_count_is_not_read_as_never_asked() -> None:
    """``None`` is "nobody counted", and that is not zero.

    Every snapshot published before the counter existed has the field absent, and
    so does every §44.4 re-check, which reads a history in full without watching
    the transport. Defaulting it to zero told an operator that no request had been
    made for a row whose history had just been read — and rewrote the history of
    every older snapshot on the screen.
    """
    stored = {
        "disposition": "business_exclusion",
        "reason": HISTORY_COMPLETED_VISITS_NOT_ONE,
        "history_complete": True,
        "completed_visits_total": 2,
        "completed_visits_in_period": 2,
        "completed_visits_before_period": 0,
        "completed_visits_after_period": 0,
        "source_visit_in_period": True,
        "future_booking": "absent",
        "pages_read": 1,
    }

    view = history_check_view(stored)

    assert view is not None
    assert view["requests_started"] is None
    assert view["attempted"] is True
    assert view["stage"] == "proven_exclusion"
    assert "не выполнялись" not in str(view["summary"])


def test_a_row_the_phase_counted_at_zero_is_read_as_never_asked() -> None:
    """The other side of it: a counted zero IS "nothing went out"."""
    view = history_check_view(
        {
            "disposition": "retryable_uncertainty",
            "reason": HISTORY_CHECK_NOT_ATTEMPTED,
            "history_complete": False,
            "future_booking": "unchecked",
            "requests_started": 0,
            "fact_source": "unchecked",
        }
    )

    assert view is not None
    assert view["attempted"] is False
    assert view["stage"] == "not_attempted"
    assert "не выполнялись" in str(view["summary"])


def test_historical_incomplete_check_without_attempt_evidence_is_unknown() -> None:
    view = history_check_view({"disposition": "retryable_uncertainty", "history_complete": False})
    assert view["requests_started"] is None
    assert view["attempted"] is None
    assert view["stage"] == "unverified"


_HISTORICAL_PAGE_READ = {"source_booking_current": True, "customer_identity_current": True, "pages_read": 1}


@pytest.mark.parametrize(
    "reason,changes,expected",
    [
        (API_CONFIGURATION_UNAVAILABLE, {}, (None, None, None)),
        (REGISTRY_UNAVAILABLE, {}, (False, "unchecked", False)),
        ("easyweek_campaign_booking_not_found", {}, (True, "easyweek", True)),
        (API_RETRYABLE_UNCERTAINTY, {"source_booking_current": True}, (True, None, None)),
        (API_RETRYABLE_UNCERTAINTY, {"pages_read": 1}, (True, None, None)),
        (HISTORY_UNREADABLE, _HISTORICAL_PAGE_READ, (True, None, None)),
        (
            API_CONFIGURATION_UNAVAILABLE,
            {"requests_started": 0, "fact_source": "unchecked"},
            (False, "unchecked", False),
        ),
    ]
    + [
        (reason, _HISTORICAL_PAGE_READ, (True, "easyweek", True))
        for reason in (
            HISTORY_DUPLICATE_BOOKING_UUID,
            HISTORY_IDENTITY_MISMATCH,
            HISTORY_PAGINATION_INCOMPLETE,
            HISTORY_PAGINATION_INCONSISTENT,
            HISTORY_PAGINATION_UNBOUNDED,
            HISTORY_ROW_MALFORMED,
        )
    ],
)
def test_read_historical_5b8e86c_serializer_without_rewriting_row(reason, changes, expected):
    from altegio_bot.ops.campaigns_api import _recipient_dict
    from altegio_bot.ops.router import _history_check_cell

    # Exact keys/defaults emitted by 5b8e86c's as_safe_dict, including the
    # misleading default 'easyweek' even when the client never opened.
    stored = {
        "disposition": "permanent_refusal" if reason != API_RETRYABLE_UNCERTAINTY else "retryable_uncertainty",
        "reason": reason,
        "source_booking_current": False,
        "customer_identity_current": False,
        "history_complete": False,
        "completed_visits_total": None,
        "completed_visits_before_period": None,
        "completed_visits_in_period": None,
        "completed_visits_after_period": None,
        "source_visit_in_period": None,
        "future_booking": "unchecked",
        "pages_read": 0,
        "requests_started": None,
        "fact_source": "easyweek",
        "checked_at": "2026-11-28T12:00:00+00:00",
        **changes,
    }
    original = dict(stored)
    row = CampaignRecipient(status="skipped", excluded_reason=reason, meta={PREVIEW_HISTORY_META_KEY: stored})
    view = _recipient_dict(row)["history_check"]
    assert (view["attempted"], view["fact_source"]) == expected[:2]
    assert view["response_received"] is expected[2]
    assert view["http_status"] is None  # The old serializer did not retain a status.
    assert view["requests_started"] == stored["requests_started"]
    cell = _history_check_cell(row).lower()
    assert ("решающая проверка получила ответ easyweek" in cell) is (expected[2] is True)
    if expected[0] is None:
        assert "неизвестно, выполнялся ли запрос" in cell
    assert stored == original
