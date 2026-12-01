"""Parse statuses with the sender from the same Meta change."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from altegio_bot.webhooks.common import list_or_empty, nonempty_str
from altegio_bot.whatsapp_inbound_commands import parse_event_timestamp

HANDLED_STATUSES = frozenset({"sent", "delivered", "read", "failed"})


def extract_statuses(payload: dict[str, Any], *, observed_at: datetime) -> list[dict[str, Any]]:
    statuses: list[dict[str, Any]] = []

    for entry in list_or_empty(payload.get("entry")):
        if not isinstance(entry, dict):
            continue
        for change in list_or_empty(entry.get("changes")):
            if not isinstance(change, dict):
                continue
            value = change.get("value") or {}
            if not isinstance(value, dict):
                continue
            metadata = value.get("metadata") or {}
            if not isinstance(metadata, dict):
                metadata = {}
            # Normalise to str|None at the boundary: the action dict flows into
            # SQL lookups, logs and stored meta, none of which may see a
            # dict/list/number here.
            phone_number_id = nonempty_str(metadata.get("phone_number_id"))

            for st in list_or_empty(value.get("statuses")):
                if not isinstance(st, dict):
                    continue
                wamid = st.get("id")
                status = str(st.get("status") or "").strip().lower()
                if not isinstance(wamid, str) or not wamid.strip() or status not in HANDLED_STATUSES:
                    continue

                errors = st.get("errors")
                first_error: dict[str, Any] = {}
                if isinstance(errors, list) and errors and isinstance(errors[0], dict):
                    first_error = errors[0]
                error_data = first_error.get("error_data")
                if not isinstance(error_data, dict):
                    error_data = {}

                statuses.append(
                    {
                        "provider_message_id": wamid.strip(),
                        "status": status,
                        "timestamp": st.get("timestamp"),
                        # The PROVEN moment the status describes, kept apart
                        # from the raw value and from when we saw it. ``None``
                        # whenever it cannot be parsed into a plausible one, so
                        # durable evidence records an unknown event time rather
                        # than a number the sender chose.
                        "event_at": parse_event_timestamp(st.get("timestamp"), observed_at=observed_at),
                        "recipient_id": st.get("recipient_id"),
                        "phone_number_id": phone_number_id,
                        "error_code": first_error.get("code"),
                        "error_title": first_error.get("title"),
                        "error_message": first_error.get("message"),
                        "error_details": error_data.get("details"),
                    }
                )

    return statuses
