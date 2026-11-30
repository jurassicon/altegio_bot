"""A synthetic EasyWeek for the §47.1 live preview check.

Everything here is invented. No real booking number, phone, name, customer UUID
or captured payload appears in this file, and nothing in it reaches a network.

What it is
----------
The three read-only endpoints the check uses — ``get_booking``,
``get_customer`` and the paginated ``list_customer_bookings`` — answered from an
explicit in-memory world a test builds itself. The point is to describe
PRECONDITIONS rather than to stub out the code under test: the real
:func:`prove_first_visit_composition` runs, with its real pagination contract,
its real identity rules and its real classification, over answers the test
states.

What it deliberately does not do
--------------------------------
It does not reproduce the shape of a response "as the code currently likes it".
The envelope below is the contract the production client and the history reader
already agree on — ``data`` plus a ``meta`` carrying ``current_page``,
``last_page``, ``per_page`` and ``total`` — so a test can also make it
INCONSISTENT on purpose and check that an incomplete read is refused.
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, AsyncIterator, Iterable, Mapping

import pytest

import altegio_bot.campaigns.easyweek_preview_history as preview_history
from altegio_bot.easyweek_client import CUSTOMER_BOOKINGS_PER_PAGE

# Keep the three identity spaces visibly apart: a local card id, EasyWeek's
# numeric customer id and EasyWeek's customer UUID are three different things,
# and §44.2 refuses to join people on the first two.
_CUSTOMER_UUID_BASE = 0x2200_0000


# Which synthetic person each customer UUID belongs to, recorded as the UUIDs are
# built. It is how a card can report the number that person's delivery captured
# without every world in every test having to say so: §44.2's contact route
# compares the two, and a world where the card reports nothing refuses every
# older card — a true refusal, but not the one most of these tests are about.
_UUID_INDEX: dict[uuid.UUID, int] = {}


def customer_uuid_for(index: int) -> uuid.UUID:
    """The synthetic EasyWeek customer UUID of the person ``seed_person(index)``."""
    value = uuid.UUID(int=_CUSTOMER_UUID_BASE + index, version=4)
    _UUID_INDEX[value] = index
    return value


def synthetic_card_phone(index: int) -> str:
    """The number ``seed_person(index)`` has, by the same formula ``Person`` uses."""
    return f"+4915100{index:05d}"


@dataclass
class SyntheticBooking:
    booking_uuid: uuid.UUID
    customer_uuid: uuid.UUID
    location_uuid: str
    start_time: datetime
    is_completed: bool = True
    is_canceled: bool = False
    # How many entries ``ordered_services`` carries. One is the only shape the
    # single-service contract accepts; a test may say otherwise to prove the
    # refusal.
    services: int = 1

    def as_api(self) -> dict[str, Any]:
        return {
            "uuid": str(self.booking_uuid),
            "location_uuid": self.location_uuid,
            "is_canceled": self.is_canceled,
            "is_completed": self.is_completed,
            "customer": {"uuid": str(self.customer_uuid)},
            "start_time": self.start_time.isoformat(),
            "ordered_services": [{} for _ in range(self.services)],
        }


@dataclass
class SyntheticEasyWeek:
    """One workspace, as the live check is allowed to see it.

    ``bookings`` is the whole workspace: a customer's history is every booking
    that names their UUID, whatever branch it is at and whatever service it was
    for. That is EasyWeek's own contract for the customer booking list, and it
    is what §47.1 requires the check to honour — a return visit at another
    branch of the same workspace excludes the customer just as one at the
    campaign's branch does.
    """

    bookings: dict[uuid.UUID, SyntheticBooking] = field(default_factory=dict)
    # Per-endpoint failure injection. Each is raised on the NEXT matching call
    # and, unless `sticky`, only once — so a test can make the first page fail
    # and the retry succeed.
    booking_errors: dict[uuid.UUID, BaseException] = field(default_factory=dict)
    customer_errors: dict[uuid.UUID, BaseException] = field(default_factory=dict)
    history_errors: dict[uuid.UUID, BaseException] = field(default_factory=dict)
    sticky_errors: bool = True
    # A customer whose card resolves to a DIFFERENT UUID: §44.2's reassignment
    # case, which must never be silently followed.
    customer_uuid_override: dict[uuid.UUID, uuid.UUID] = field(default_factory=dict)
    # The number each customer CARD reports, by resolved customer UUID. §44.2's
    # contact route compares it with the number this workspace captured at the
    # source booking, so a world that wants an older card (no stored UUID, no
    # workspace binding) to prove itself has to state one. A card absent from
    # this mapping reports no phone at all, which is "not confirmed" — never a
    # match.
    customer_phones: dict[uuid.UUID, str] = field(default_factory=dict)
    # Cards that report NO number at all, for the cases where that is the point.
    cards_without_phone: set[uuid.UUID] = field(default_factory=set)
    # Pagination the caller deliberately breaks: the reported `total` for one
    # customer, overriding the real row count.
    history_total_override: dict[uuid.UUID, int] = field(default_factory=dict)
    per_page: int = CUSTOMER_BOOKINGS_PER_PAGE
    # A number whose workspace lookup the test wants to break: the reported
    # ``total`` for that phone, overriding the real row count.
    customer_list_total_override: dict[str, int] = field(default_factory=dict)
    booking_calls: list[str] = field(default_factory=list)
    customer_list_calls: list[tuple[str, int]] = field(default_factory=list)
    customer_calls: list[str] = field(default_factory=list)
    history_calls: list[tuple[str, int]] = field(default_factory=list)

    # -- building the world -------------------------------------------------

    def add(self, booking: SyntheticBooking) -> SyntheticBooking:
        self.bookings[booking.booking_uuid] = booking
        return booking

    def visit(
        self,
        *,
        booking_uuid: uuid.UUID,
        customer_uuid: uuid.UUID,
        location_uuid: str,
        start_time: datetime,
        is_completed: bool = True,
        is_canceled: bool = False,
        services: int = 1,
    ) -> SyntheticBooking:
        return self.add(
            SyntheticBooking(
                booking_uuid=booking_uuid,
                customer_uuid=customer_uuid,
                location_uuid=location_uuid,
                start_time=start_time,
                is_completed=is_completed,
                is_canceled=is_canceled,
                services=services,
            )
        )

    def history_of(self, customer_uuid: uuid.UUID) -> list[SyntheticBooking]:
        return [row for row in self.bookings.values() if row.customer_uuid == customer_uuid]

    # -- the reader protocol ------------------------------------------------

    def _maybe_raise(self, store: dict[uuid.UUID, BaseException], key: uuid.UUID) -> None:
        error = store.get(key)
        if error is None:
            return
        if not self.sticky_errors:
            store.pop(key, None)
        raise error

    async def get_booking(self, booking_uuid: str) -> dict[str, Any]:
        self.booking_calls.append(booking_uuid)
        parsed = uuid.UUID(booking_uuid)
        self._maybe_raise(self.booking_errors, parsed)
        booking = self.bookings.get(parsed)
        if booking is None:
            raise _not_found("get_booking")
        return booking.as_api()

    async def get_customer(self, customer_uuid: str) -> dict[str, Any]:
        self.customer_calls.append(customer_uuid)
        parsed = uuid.UUID(customer_uuid)
        self._maybe_raise(self.customer_errors, parsed)
        resolved = self.customer_uuid_override.get(parsed, parsed)
        card: dict[str, Any] = {"uuid": str(resolved)}
        phone = self._card_phone(resolved)
        if phone is not None:
            card["phone"] = phone
        return card

    def _card_phone(self, customer_uuid: uuid.UUID) -> str | None:
        """What this card says its number is, in order of how explicit it is."""
        if customer_uuid in self.cards_without_phone:
            return None
        if customer_uuid in self.customer_phones:
            return self.customer_phones[customer_uuid]
        index = _UUID_INDEX.get(customer_uuid)
        return synthetic_card_phone(index) if index is not None else None

    async def list_customers(self, *, params: Mapping[str, Any]) -> dict[str, Any]:
        """``GET /customers?phone=...`` over this synthetic workspace.

        §44.2's identity confirmation asks who holds a number, and the answer has
        to be the workspace's rather than one card's: two people on one phone is
        the case the route exists to refuse, so a world that could only ever
        answer "one" would make that case untestable.

        Every card whose number equals the one asked for is returned, in one page
        with a consistent ``meta``. A test makes the answer ambiguous by giving
        two cards the same number, and unreadable by overriding the total.
        """
        phone = params.get("phone")
        page = int(params.get("page", 1))
        self.customer_list_calls.append((str(phone), page))
        rows = [
            {"uuid": str(card_uuid), "phone": number, "first_name": f"Synthetic {index}"}
            for card_uuid, number, index in sorted(
                (
                    (card_uuid, number, _UUID_INDEX.get(card_uuid, 0))
                    for card_uuid, number in self._all_card_phones().items()
                    if number == phone
                ),
                key=lambda row: str(row[0]),
            )
        ]
        total = self.customer_list_total_override.get(str(phone), len(rows))
        return {
            "data": rows,
            "meta": {"current_page": page, "last_page": 1, "per_page": 100, "total": total},
        }

    def _all_card_phones(self) -> dict[uuid.UUID, str]:
        """Every card this world knows a number for, by customer UUID."""
        known: dict[uuid.UUID, str] = {}
        for booking in self.bookings.values():
            resolved = self.customer_uuid_override.get(booking.customer_uuid, booking.customer_uuid)
            phone = self._card_phone(resolved)
            if phone is not None:
                known[resolved] = phone
        for card_uuid in list(self.customer_phones):
            phone = self._card_phone(card_uuid)
            if phone is not None:
                known[card_uuid] = phone
        return known

    async def list_customer_bookings(
        self, customer_uuid: str, page: int, per_page: int = CUSTOMER_BOOKINGS_PER_PAGE
    ) -> dict[str, Any]:
        self.history_calls.append((customer_uuid, page))
        parsed = uuid.UUID(customer_uuid)
        self._maybe_raise(self.history_errors, parsed)
        rows = sorted(self.history_of(parsed), key=lambda row: (row.start_time, str(row.booking_uuid)))
        total = self.history_total_override.get(parsed, len(rows))
        last = max(1, (total + self.per_page - 1) // self.per_page)
        start = (page - 1) * self.per_page
        window = rows[start : start + self.per_page]
        return {
            "data": [row.as_api() for row in window],
            "meta": {
                "current_page": page,
                "last_page": last,
                "per_page": self.per_page,
                "total": total,
            },
        }


def _not_found(operation: str) -> BaseException:
    from altegio_bot.easyweek_client import EasyWeekNotFoundError

    return EasyWeekNotFoundError("synthetic", operation=operation, status_code=404)


def patch_preview_sessions(monkeypatch: pytest.MonkeyPatch, session_maker: Any) -> None:
    """Point the phase's own identity lookups at the test database.

    §47 item 1 made the live check ask the local database who owns the booking
    the provider just named. That lookup opens its own short read-only session
    through the module's ``SessionLocal``, so a test has to say which database
    that is — exactly as it already does for the segmenter and the runner.
    """
    monkeypatch.setattr(preview_history, "SessionLocal", session_maker)


def patch_preview_reader(monkeypatch: pytest.MonkeyPatch, reader: Any) -> None:
    """Make the §47.1 live phase read *reader* instead of a real workspace.

    The factory, not the check: everything inside
    :func:`verify_preview_candidates` — the gates, the deadline, the per-candidate
    timeout, the classification — runs for real.
    """

    @asynccontextmanager
    async def factory() -> AsyncIterator[Any]:
        yield reader

    monkeypatch.setattr(preview_history, "default_reader", factory)


def refuse_preview_reader(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> None:
    """A workspace that cannot be opened at all, for the configuration cases."""

    @asynccontextmanager
    async def factory() -> AsyncIterator[Any]:
        raise error
        yield  # pragma: no cover - unreachable, keeps this an async generator

    monkeypatch.setattr(preview_history, "default_reader", factory)


def single_visit_world(
    persons: Iterable[Any],
    *,
    location_uuid: str,
    start_time: datetime,
) -> SyntheticEasyWeek:
    """The honest world: each person has exactly one completed visit, its own.

    The positive control for every negative case below it. A test that proves an
    exclusion must also be able to show the same path admitting somebody, or it
    has proven only that nothing gets through.
    """
    api = SyntheticEasyWeek()
    for person in persons:
        api.visit(
            booking_uuid=person.booking_uuid,
            customer_uuid=customer_uuid_for(person.index),
            location_uuid=location_uuid,
            start_time=start_time,
        )
    return api


__all__ = [
    "SyntheticBooking",
    "SyntheticEasyWeek",
    "customer_uuid_for",
    "patch_preview_reader",
    "synthetic_card_phone",
    "patch_preview_sessions",
    "refuse_preview_reader",
    "single_visit_world",
]
