"""What two chosen calendar days mean for an EasyWeek branch.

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
second voucher. :func:`canonical_campaign_period` answers this one: it maps both
representations of ONE pair of chosen days onto a single pair of values.

The identity is the chosen days, and nothing is guessed
------------------------------------------------------
An earlier version of this module recognised "a whole month" by how long the
period lasted — between 27 and 32 days, starting on the first — and canonicalised
only those. Two things were wrong with that, and both of them handed out
vouchers:

* 1–28 October lasts 28 days and starts on the first, so it was taken for the
  whole of October and collapsed onto it. Two different waves, one identity: an
  operator who ran a short October campaign could not then run the full one, and
  a person in both would be refused the voucher they had not been given.
* 5–9 October is not a month, so it kept its raw instants — and the old form's
  ``05T00:00:00Z``…``09T23:59:59Z`` and the new form's local midnights are
  different instants. One identity per representation: the same person could be
  given the voucher twice for the same five days.

So no duration is measured and no month is inferred. A stored period is matched
against the two shapes this campaign has ever written, each recognised exactly:

* **the branch's own days** — both ends are local midnight in the branch zone,
  and resolving the day pair back through :func:`period_bounds_from_dates`
  reproduces the stored instants exactly;
* **the legacy shape** — ``00:00:00`` and ``23:59:59`` in UTC, which is literally
  what the old form sent and therefore what every stored row holds.

Both yield the same ``(first_day, last_day)``, so the identity built from them is
the same. Anything else is left alone: its exact stored values stay its identity,
which is what the constraints compared before this module existed, and no two
unrelated periods are ever merged by accident.

Why the canonical pair looks the way it does
--------------------------------------------
It is the shape already stored in the ledgers: first day at ``00:00:00Z``, last
day at ``23:59:59Z``. Not because that shape is a good interval — it is the one
this change is fixing — but because old rows hold it and they must not be
rewritten. A canonical label has to equal what is already there, or it protects
nothing. So the label stays legacy-shaped, the real interval is free to be
correct, and the two are now separate things with separate names.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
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

# Midnight, and one second before the next one: the two wall-clock times that
# separate the shapes below. Compared exactly — never within a tolerance, which
# is how the duration heuristic this replaced came to merge unrelated periods.
_MIDNIGHT: Final = (0, 0, 0, 0)
_LEGACY_END: Final = (23, 59, 59, 0)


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


def _wall_clock(value: datetime) -> tuple[int, int, int, int]:
    return value.hour, value.minute, value.second, value.microsecond


def _branch_day_bounds(start: datetime, end: datetime, tz: ZoneInfo) -> tuple[date, date] | None:
    """The day pair a branch-local half-open interval names, or ``None``.

    Recognised by reconstruction rather than by inspection: the candidate days
    are read off the local wall clock and then resolved forward again, and the
    shape is accepted only when that reproduces the stored instants to the
    microsecond. A daylight-saving gap where local midnight does not exist, or a
    zone whose offset changed between then and now, therefore fails to match
    instead of answering about a day it is not about.
    """
    start_local = start.astimezone(tz)
    end_local = end.astimezone(tz)
    if _wall_clock(start_local) != _MIDNIGHT or _wall_clock(end_local) != _MIDNIGHT:
        return None
    first_day = start_local.date()
    last_day = end_local.date() - timedelta(days=1)
    if last_day < first_day:
        return None
    if period_bounds_from_dates(first_day, last_day, zone=tz) != (start, end):
        return None
    return first_day, last_day


def _legacy_day_bounds(start: datetime, end: datetime) -> tuple[date, date] | None:
    """The day pair the old Ops form's two instants name, or ``None``.

    ``D1T00:00:00Z``…``D2T23:59:59Z``, exactly as that form built it from the two
    date inputs. Every period this campaign stored before the branch calendar
    existed has this shape, which is why it is recognised at all.
    """
    if _wall_clock(start) != _MIDNIGHT or _wall_clock(end) != _LEGACY_END:
        return None
    if end.date() < start.date():
        return None
    return start.date(), end.date()


def recognised_period_days(
    period_start: datetime,
    period_end: datetime,
    *,
    zone: ZoneInfo | None = None,
) -> tuple[date, date] | None:
    """The two INCLUSIVE days this stored period provably names, or ``None``.

    ``None`` is "this is not a shape either Ops form produced", and every caller
    treats it as "no day identity": the period keeps its own instants. It is
    never a guess at which days were probably meant.
    """
    tz = zone or branch_timezone()
    start = _as_utc(period_start)
    end = _as_utc(period_end)
    if end <= start:
        return None
    return _branch_day_bounds(start, end, tz) or _legacy_day_bounds(start, end)


def campaign_period_days(
    period_start: datetime,
    period_end: datetime,
    *,
    zone: ZoneInfo | None = None,
) -> tuple[date, date]:
    """The two INCLUSIVE calendar days to SHOW for a stored period.

    A recognised shape answers exactly. Anything else is read off the instants in
    the branch's zone — the first day is the day the period starts on, the last
    is the day the final moment before its exclusive end falls on — because a
    screen has to print something, and the period's own days are the closest true
    statement available. Only the recognised answer is ever used for identity;
    see :func:`canonical_campaign_period`.
    """
    tz = zone or branch_timezone()
    days = recognised_period_days(period_start, period_end, zone=tz)
    if days is not None:
        return days
    start_local = _as_utc(period_start).astimezone(tz)
    last_local = (_as_utc(period_end) - timedelta(seconds=1)).astimezone(tz)
    return start_local.date(), max(last_local.date(), start_local.date())


def canonical_campaign_period(
    period_start: datetime,
    period_end: datetime,
    *,
    zone: ZoneInfo | None = None,
) -> tuple[datetime, datetime]:
    """The entitlement identity of this period — one pair per pair of days.

    Falls back to the period's own values, normalised to UTC, for a shape neither
    form produced: then the identity is the interval itself, exactly as the
    constraints compared it before. Deliberately not a guess — merging a period
    nobody recognises into a day pair would refuse a voucher nobody has received.
    """
    days = recognised_period_days(period_start, period_end, zone=zone)
    if days is None:
        return _as_utc(period_start), _as_utc(period_end)
    first_day, last_day = days
    return (
        datetime.combine(first_day, time(0, 0, 0), tzinfo=timezone.utc),
        datetime.combine(last_day, time(23, 59, 59), tzinfo=timezone.utc),
    )


def entitlement_period_variants(
    period_start: datetime,
    period_end: datetime,
    *,
    zone: ZoneInfo | None = None,
) -> tuple[tuple[datetime, datetime], ...]:
    """Every pair of stored bounds that means these same two days.

    Why a set and not one value
    ---------------------------
    :func:`canonical_campaign_period` decides what a NEW row stores, and the
    unique index compares exactly that — which closes the case of two new rows,
    and the case of a new row against the legacy shape the old form wrote,
    because the canonical value IS the legacy shape. It does not close the case
    of a row already in the ledger that was written under the previous code from
    the FIXED form: that code stored the run's own bounds for a range it did not
    recognise as a month, so a 5–9 October batch frozen then holds the
    branch-local half-open pair. Nothing about that row equals the canonical
    value, and the person in it would have been given a second voucher.

    So the pre-check asks about every representation this campaign has ever
    stored for these days, and the write still stores the canonical one.
    Deliberately only those: the previous code also collapsed 1–28 October onto
    the whole month, and including that would conflate a short wave with the full
    one and refuse a voucher nobody has been given.

    The canonical pair comes first, because that is the one a new row will hold.
    Duplicates are dropped and the order is stable, so a query built from this is
    reproducible.
    """
    tz = zone or branch_timezone()
    variants: list[tuple[datetime, datetime]] = [canonical_campaign_period(period_start, period_end, zone=tz)]
    days = recognised_period_days(period_start, period_end, zone=tz)
    if days is not None:
        variants.append(period_bounds_from_dates(days[0], days[1], zone=tz))
    else:
        variants.append((_as_utc(period_start), _as_utc(period_end)))
    return tuple(dict.fromkeys(variants))


def campaign_period_label(
    period_start: datetime,
    period_end: datetime,
    *,
    zone: ZoneInfo | None = None,
) -> str:
    """``2026-10-01..2026-10-31`` — the period as the operator chose it.

    One label, built once, for every EasyWeek screen that names a wave: the
    preparation and freeze pages, the batch listing and the voucher report. They
    used to take the first ten characters of each stored instant, which for a
    correctly bounded Karlsruhe October reads ``2026-09-30..2026-10-31`` — the
    period is right and the label is a day out, which is worse than either.
    """
    first_day, last_day = campaign_period_days(period_start, period_end, zone=zone)
    return f"{first_day.isoformat()}..{last_day.isoformat()}"


def campaign_period_label_from_iso(
    period_start: str | None,
    period_end: str | None,
    *,
    zone: ZoneInfo | None = None,
) -> str | None:
    """:func:`campaign_period_label` for two stored ISO strings, or ``None``.

    ``None`` when either side is missing or unparsable: a snapshot with no period
    has no label, and an unreadable one must not be printed as a date it is not.
    """
    if not period_start or not period_end:
        return None
    try:
        start = datetime.fromisoformat(period_start)
        end = datetime.fromisoformat(period_end)
    except ValueError:
        return None
    return campaign_period_label(start, end, zone=zone)


__all__ = [
    "FALLBACK_BRANCH_TZ",
    "branch_timezone",
    "campaign_period_days",
    "campaign_period_label",
    "campaign_period_label_from_iso",
    "canonical_campaign_period",
    "entitlement_period_variants",
    "period_bounds_from_dates",
    "recognised_period_days",
]
