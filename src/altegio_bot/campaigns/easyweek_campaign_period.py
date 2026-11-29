"""What "October" means for an EasyWeek branch, as instants and as an identity.

Two different questions, deliberately in one place
--------------------------------------------------
**Which instants is the campaign about?** A salon's October begins when October
begins *there*, not when it begins in UTC. The Ops form used to send
``2026-10-01T00:00:00Z``…``2026-10-31T23:59:59Z``, and for a German branch that
is 02:00 on 1 October to 00:59:59 on 1 November local time: a visit at half past
midnight on 1 November counted as an October first visit, and a visit at one in
the morning on 1 October did not. :func:`period_bounds_from_dates` answers this
one — local midnight of the first day, inclusive, to local midnight of the day
after the last, exclusive.

Daylight saving needs no special case and gets none. Each boundary is resolved
in the branch's zone on its own date, so an October that changes offset halfway
through gets ``+02:00`` at its start and ``+01:00`` at its end, and the interval
is still exactly the month. Everything downstream compares instants, and an
instant is on one side of an instant.

**Which campaign WAVE is it?** That is what the voucher entitlement keys are
about: one voucher per person per campaign period, enforced by PostgreSQL over
the stored period columns. Those columns are an identity, not a measurement —
and the moment the Ops form starts describing October differently, two rows that
mean "this person's October" stop colliding and the same person can be given a
second voucher. :func:`canonical_campaign_period` answers this one: it maps every
representation of one calendar month onto a single pair of values.

Why the canonical pair looks the way it does
--------------------------------------------
It is the shape already stored in the ledgers: first day at ``00:00:00Z``, last
day at ``23:59:59Z``. Not because that shape is a good interval — it is the one
this change is fixing — but because old rows hold it and they must not be
rewritten. A canonical label has to equal what is already there, or it protects
nothing. So the label stays legacy-shaped, the real interval is free to be
correct, and the two are now separate things with separate names.

Only a whole month is canonicalised. A period that starts on the first and runs
roughly a month is one wave of a monthly campaign however it is written down; an
arbitrary range is not, and collapsing it into a month would refuse a voucher
nobody has been given. Such a period keeps its exact stored values, which is
what the constraints compared before this module existed.
"""

from __future__ import annotations

import calendar
from datetime import date, datetime, timedelta, timezone
from typing import Final
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from altegio_bot.settings import settings

# The zone a branch's own calendar day is measured in, when the setting cannot
# be read at all. Every branch in the EasyWeek registry is a German salon.
#
# Deliberately not the Ops display zone: that one answers "which clock do we
# print times on", which a deployment may legitimately set to the operator's
# own, and a campaign month is a property of the salon rather than of whoever is
# looking at the screen. The two happen to coincide today, and a month decided
# by the second one would be wrong the first time they do not.
FALLBACK_BRANCH_TZ: Final = "Europe/Berlin"

# A monthly campaign's period, however it is written: February's 28 days at the
# short end, a 31-day month plus an hour of daylight saving at the long end.
_MIN_MONTH_SPAN: Final = timedelta(days=27)
_MAX_MONTH_SPAN: Final = timedelta(days=32)


def branch_timezone() -> ZoneInfo:
    """The zone an EasyWeek branch's calendar day is measured in."""
    try:
        return ZoneInfo(settings.easyweek_branch_tz)
    except (ZoneInfoNotFoundError, ValueError):
        # A mistyped setting must not silently become UTC: that is the very
        # off-by-two-hours this module exists to remove.
        return ZoneInfo(FALLBACK_BRANCH_TZ)


def period_bounds_from_dates(
    first_day: date,
    last_day: date,
    *,
    zone: ZoneInfo | None = None,
) -> tuple[datetime, datetime]:
    """The half-open interval two chosen calendar days describe, in UTC.

    ``first_day`` and ``last_day`` are both INCLUSIVE, as an operator reads them
    off the form. The returned end is exclusive — local midnight of the day
    after ``last_day`` — which is what every comparison downstream expects.
    """
    tz = zone or branch_timezone()
    start_local = datetime.combine(first_day, datetime.min.time(), tzinfo=tz)
    end_local = datetime.combine(last_day + timedelta(days=1), datetime.min.time(), tzinfo=tz)
    return start_local.astimezone(timezone.utc), end_local.astimezone(timezone.utc)


def _as_utc(value: datetime) -> datetime:
    return value.astimezone(timezone.utc) if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def campaign_month(
    period_start: datetime,
    period_end: datetime,
    *,
    zone: ZoneInfo | None = None,
) -> tuple[int, int] | None:
    """``(year, month)`` when this period is one whole month, else ``None``.

    Decided from the branch-local calendar date the period starts on, so the old
    UTC-midnight representation and the new local-midnight one give the same
    answer for the same month.
    """
    tz = zone or branch_timezone()
    start = _as_utc(period_start)
    end = _as_utc(period_end)
    if end <= start:
        return None
    span = end - start
    if not (_MIN_MONTH_SPAN <= span <= _MAX_MONTH_SPAN):
        return None
    local_start = start.astimezone(tz)
    if local_start.day != 1:
        return None
    return local_start.year, local_start.month


def campaign_period_days(
    period_start: datetime,
    period_end: datetime,
    *,
    zone: ZoneInfo | None = None,
) -> tuple[date, date]:
    """The two INCLUSIVE calendar days a stored period describes, for a form.

    A whole month answers from its month, which is exact for every
    representation this campaign has ever stored — the monthly wave is always a
    month, whether its bounds were written in UTC midnights or in the branch's.

    Anything else is read off the instants: the first day is the day the period
    starts on, the last is the day the final moment before its exclusive end
    falls on. That is exact for a period built by
    :func:`period_bounds_from_dates`. A custom range stored in the old
    UTC-midnight shape can come back a day late at its end, because that shape
    does not actually describe the day it was meant to — which is the defect
    being fixed, and not something a reader can undo.
    """
    tz = zone or branch_timezone()
    month = campaign_month(period_start, period_end, zone=tz)
    if month is not None:
        year, index = month
        return date(year, index, 1), date(year, index, calendar.monthrange(year, index)[1])
    start_local = _as_utc(period_start).astimezone(tz)
    last_local = (_as_utc(period_end) - timedelta(seconds=1)).astimezone(tz)
    return start_local.date(), last_local.date()


def canonical_campaign_period(
    period_start: datetime,
    period_end: datetime,
    *,
    zone: ZoneInfo | None = None,
) -> tuple[datetime, datetime]:
    """The entitlement identity of this period — one pair per campaign month.

    Falls back to the period's own values, normalised to UTC, when it is not a
    whole month: then the identity is the interval itself, exactly as the
    constraints compared it before.
    """
    month = campaign_month(period_start, period_end, zone=zone)
    if month is None:
        return _as_utc(period_start), _as_utc(period_end)
    year, index = month
    last_day = calendar.monthrange(year, index)[1]
    return (
        datetime(year, index, 1, 0, 0, 0, tzinfo=timezone.utc),
        datetime(year, index, last_day, 23, 59, 59, tzinfo=timezone.utc),
    )


__all__ = [
    "FALLBACK_BRANCH_TZ",
    "branch_timezone",
    "campaign_month",
    "campaign_period_days",
    "canonical_campaign_period",
    "period_bounds_from_dates",
]
