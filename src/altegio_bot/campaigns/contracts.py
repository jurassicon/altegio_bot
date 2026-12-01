"""Provider-neutral campaign data contracts."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from altegio_bot.models.models import PROVIDER_ALTEGIO


@dataclass(frozen=True)
class ClientSnapshot:
    """Detached client identity used while a source CRM is queried."""

    id: int | None
    company_id: int
    altegio_client_id: int | None
    display_name: str | None
    phone_e164: str | None
    wa_opted_out: bool
    provider: str = PROVIDER_ALTEGIO
    # The EasyWeek card's own proven identity, where the UUID bridge has reached
    # it. Carried on the snapshot because §47.1's live read has to hold the
    # provider's answer about who owns the source booking NOW against the client
    # the row is being published for — and a booking can be moved to another
    # customer after the delivery that proved this candidate was stored. ``None``
    # for every Altegio row and for an older EasyWeek card, which is identified
    # by ``altegio_client_id`` (the external customer id) instead.
    easyweek_customer_uuid: uuid.UUID | None = None


@dataclass
class ClientCandidate:
    """Provider-neutral candidate plus the current campaign diagnostics."""

    client: ClientSnapshot
    total_records_in_period: int
    confirmed_records_in_period: int
    lash_records_in_period: int
    confirmed_lash_records_in_period: int
    service_titles_in_period: list[str]
    records_before_period: int
    records_after_period: int = field(default=0)
    local_client_found: bool = field(default=True)
    excluded_reason: str | None = field(default=None)
    # PR-14 durable local source proof.  Populated only for eligible EasyWeek
    # preview recipients; Altegio and excluded EasyWeek rows remain NULL.
    source_easyweek_event_id: int | None = field(default=None)
    source_record_id: int | None = field(default=None)
    source_booking_uuid: uuid.UUID | None = field(default=None)
    source_visits_total: int | None = field(default=None)
    source_visits_total_updated_at: datetime | None = field(default=None)
    # The zero-counter diagnostic's durable binding, already serialised, or
    # ``None`` for every other row. Deliberately NOT one of the five proof
    # fields above: it records which delivery a diagnostic row was attributed
    # to, and carries no claim that a first visit was proven.
    easyweek_zero_visit_source: dict[str, Any] | None = field(default=None)
    # §47.1. What the live read of this candidate's own booking and customer
    # history found, already serialised and PII-free, or ``None`` for every row
    # the live phase was not about. Not one of the five proof fields either: it
    # records what the PROVIDER currently says, which is the thing a local
    # counter cannot know, and it is kept on excluded rows too so the exclusion
    # can be investigated without reading anybody's history again.
    easyweek_preview_history: dict[str, Any] | None = field(default=None)
    # §44.2's contact route, for §47.1's identity check only: the number this
    # workspace captured AT THE SOURCE BOOKING, as the webhook normalised it.
    #
    # TRANSIENT. It exists for the few seconds between segmentation and the live
    # read, so an older card with no stored customer UUID and no workspace
    # binding can still prove that the customer EasyWeek now names is the same
    # person. Nothing persists it: no recipient column, no meta key, no digest,
    # no log line and nothing a browser is served. Treat adding it to any of
    # those as introducing a phone number into a durable diagnostic.
    source_captured_contact: str | None = field(default=None)

    @property
    def is_eligible(self) -> bool:
        return self.excluded_reason is None
