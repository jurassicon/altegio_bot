"""§47 review: what "October" is for a German salon, and what it is as a key.

The defect
----------
The Ops form sent ``2026-10-01T00:00:00Z`` … ``2026-10-31T23:59:59Z``. For a
branch in Europe/Berlin that is two in the morning on 1 October to one in the
morning on 1 November, local time. A visit at half past midnight on 1 November
counted as an October first visit; a visit at one in the morning on 1 October
did not. Both ends were wrong, in opposite directions, and the amount they were
wrong by changed in the middle of the month when the clocks went back.

The second half of the defect
-----------------------------
The voucher entitlement keys are the stored period columns. Fixing the interval
therefore changes the key — and two rows that both mean "this person's October"
would stop colliding, which is how the same person gets a second €15. So the
interval and the identity are now two different things with two different
functions, and these tests hold both of them to their own contract.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from altegio_bot.campaigns.easyweek_campaign_period import (
    branch_timezone,
    campaign_month,
    campaign_period_days,
    canonical_campaign_period,
    period_bounds_from_dates,
)

BERLIN = ZoneInfo("Europe/Berlin")

# What the old form produced for October 2026, and what the ledgers therefore
# already hold for every wave created through it.
LEGACY_OCTOBER = (
    datetime(2026, 10, 1, 0, 0, 0, tzinfo=timezone.utc),
    datetime(2026, 10, 31, 23, 59, 59, tzinfo=timezone.utc),
)


def test_the_branch_zone_is_the_salons_configured_one() -> None:
    assert branch_timezone() == BERLIN


# ===========================================================================
# The interval
# ===========================================================================


def test_october_runs_from_local_midnight_to_local_midnight() -> None:
    """Inclusive first day, exclusive day after the last — in the branch's zone.

    October 2026 begins at CEST (+02:00) and ends at CET (+01:00), so the two
    bounds carry different offsets. That is not a special case to handle; it is
    what resolving each boundary on its own date gives.
    """
    start, end = period_bounds_from_dates(date(2026, 10, 1), date(2026, 10, 31))

    assert start == datetime(2026, 9, 30, 22, 0, tzinfo=timezone.utc)
    assert end == datetime(2026, 10, 31, 23, 0, tzinfo=timezone.utc)
    assert start.astimezone(BERLIN) == datetime(2026, 10, 1, 0, 0, tzinfo=BERLIN)
    assert end.astimezone(BERLIN) == datetime(2026, 11, 1, 0, 0, tzinfo=BERLIN)


def test_the_boundaries_the_old_form_got_wrong_are_now_right() -> None:
    """The two visits the old period misfiled, stated as instants.

    Half past midnight on 1 November is outside October; one in the morning on
    1 October is inside it. Under ``T00:00:00Z``…``T23:59:59Z`` both answers were
    the other way round.
    """
    start, end = period_bounds_from_dates(date(2026, 10, 1), date(2026, 10, 31))
    first_november = datetime(2026, 11, 1, 0, 30, tzinfo=BERLIN).astimezone(timezone.utc)
    first_october = datetime(2026, 10, 1, 1, 0, tzinfo=BERLIN).astimezone(timezone.utc)

    assert not (start <= first_november < end)
    assert start <= first_october < end
    # And the old bounds really did get both of them wrong, which is why this
    # test exists rather than merely asserting the new ones.
    legacy_start, legacy_end = LEGACY_OCTOBER
    assert legacy_start <= first_november < legacy_end
    assert not (legacy_start <= first_october < legacy_end)


def test_march_crosses_the_other_daylight_saving_change() -> None:
    """The clocks go forward inside March 2026, and the month is still a month."""
    start, end = period_bounds_from_dates(date(2026, 3, 1), date(2026, 3, 31))

    assert start == datetime(2026, 2, 28, 23, 0, tzinfo=timezone.utc)
    assert end == datetime(2026, 3, 31, 22, 0, tzinfo=timezone.utc)
    assert start.astimezone(BERLIN).hour == 0
    assert end.astimezone(BERLIN).hour == 0


@pytest.mark.parametrize(
    ("first", "last", "days"),
    [
        (date(2026, 2, 1), date(2026, 2, 28), 28),
        (date(2024, 2, 1), date(2024, 2, 29), 29),
        (date(2026, 1, 1), date(2026, 1, 31), 31),
        (date(2026, 7, 14), date(2026, 7, 14), 1),
    ],
)
def test_a_period_is_as_many_local_days_as_it_names(first: date, last: date, days: int) -> None:
    start, end = period_bounds_from_dates(first, last)
    local_days = (end.astimezone(BERLIN).date() - start.astimezone(BERLIN).date()).days
    assert local_days == days


# ===========================================================================
# The identity
# ===========================================================================


def test_both_representations_of_october_are_one_entitlement() -> None:
    """The point of the whole exercise.

    An entitlement key built on the raw bounds would let a preview created
    before this change and one created after it both hand the same person a
    voucher for the same month.
    """
    fixed = period_bounds_from_dates(date(2026, 10, 1), date(2026, 10, 31))

    assert canonical_campaign_period(*fixed) == canonical_campaign_period(*LEGACY_OCTOBER)


def test_the_canonical_pair_is_the_shape_the_ledgers_already_hold() -> None:
    """It has to be, or it protects nothing.

    Old rows are not rewritten, so the label must equal what is already stored
    against them — which is exactly the legacy pair.
    """
    assert canonical_campaign_period(*LEGACY_OCTOBER) == LEGACY_OCTOBER
    assert canonical_campaign_period(*period_bounds_from_dates(date(2026, 10, 1), date(2026, 10, 31))) == LEGACY_OCTOBER


def test_two_different_months_are_two_entitlements() -> None:
    """A new wave IS a new entitlement: that is what a monthly campaign means."""
    october = canonical_campaign_period(*period_bounds_from_dates(date(2026, 10, 1), date(2026, 10, 31)))
    november = canonical_campaign_period(*period_bounds_from_dates(date(2026, 11, 1), date(2026, 11, 30)))

    assert october != november


def test_a_custom_range_keeps_its_own_bounds() -> None:
    """Not every period is a wave, and a range must not be read as its month.

    Collapsing five days in October into "October" would refuse a voucher nobody
    has been given.
    """
    bounds = period_bounds_from_dates(date(2026, 10, 5), date(2026, 10, 9))

    assert campaign_month(*bounds) is None
    assert canonical_campaign_period(*bounds) == bounds


@pytest.mark.parametrize(
    ("first", "last"),
    [
        (date(2026, 2, 1), date(2026, 2, 28)),
        (date(2026, 3, 1), date(2026, 3, 31)),
        (date(2026, 10, 1), date(2026, 10, 31)),
        (date(2026, 12, 1), date(2026, 12, 31)),
    ],
)
def test_every_month_shape_is_recognised_as_its_month(first: date, last: date) -> None:
    """February's 28 days and a 31-day month plus an hour of DST, both included."""
    assert campaign_month(*period_bounds_from_dates(first, last)) == (first.year, first.month)


def test_a_two_month_range_is_not_a_month() -> None:
    bounds = period_bounds_from_dates(date(2026, 10, 1), date(2026, 11, 30))
    assert campaign_month(*bounds) is None


# ===========================================================================
# Reading a stored period back for the form
# ===========================================================================


def test_the_form_reads_back_the_days_it_sent() -> None:
    bounds = period_bounds_from_dates(date(2026, 10, 1), date(2026, 10, 31))
    assert campaign_period_days(*bounds) == (date(2026, 10, 1), date(2026, 10, 31))


def test_an_old_runs_days_read_back_as_the_month_it_meant() -> None:
    """A preview created through the old form still shows October, not 30 September.

    The screen used to cut the first ten characters off the stored instant, which
    for a correctly bounded October is the previous month.
    """
    assert campaign_period_days(*LEGACY_OCTOBER) == (date(2026, 10, 1), date(2026, 10, 31))


def test_a_custom_range_reads_back_from_its_instants() -> None:
    bounds = period_bounds_from_dates(date(2026, 10, 5), date(2026, 10, 9))
    assert campaign_period_days(*bounds) == (date(2026, 10, 5), date(2026, 10, 9))


def test_a_naive_stored_period_is_read_as_utc_not_as_local() -> None:
    """Defensive: the column is timezone-aware, and a naive value is still UTC."""
    naive = (datetime(2026, 10, 1, 0, 0, 0), datetime(2026, 10, 31, 23, 59, 59))
    assert canonical_campaign_period(*naive) == LEGACY_OCTOBER


def test_a_backwards_period_is_not_a_month() -> None:
    start, end = period_bounds_from_dates(date(2026, 10, 1), date(2026, 10, 31))
    assert campaign_month(end, start) is None
    assert canonical_campaign_period(end, start) == (end, start)


def test_the_month_span_window_excludes_a_fortnight() -> None:
    bounds = period_bounds_from_dates(date(2026, 10, 1), date(2026, 10, 14))
    assert (bounds[1] - bounds[0]) == timedelta(days=14)
    assert campaign_month(*bounds) is None
