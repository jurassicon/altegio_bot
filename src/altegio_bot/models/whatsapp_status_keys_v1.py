"""Versioned SQL shared by the WhatsApp queue index, its migration and the reader."""

# Match Python str.strip() used by the ingress and inbox worker. Keep the
# expression function immutable: a future change to its semantics needs a
# new version and a rebuilt index, including events from older ingress code.
WHITESPACE = "".join(
    chr(cp)
    for cp in (
        *range(9, 14),
        *range(28, 33),
        0x85,
        0xA0,
        0x1680,
        *range(0x2000, 0x200B),
        0x2028,
        0x2029,
        0x202F,
        0x205F,
        0x3000,
    )
)
_SQL_WHITESPACE = "".join(f"\\{ord(ch):04x}" for ch in WHITESPACE)

SIGNED_INDEX_NAME = "ix_wa_signed_processed_status_message_keys"
SIGNED_PROCESSED = (
    "status = 'processed' AND inbound_authenticity = 'signature_verified' "
    "AND jsonb_path_exists(payload,'$.entry[*].changes[*].value.statuses[*]')"
)
DROP_SIGNED_INDEX = f"DROP INDEX IF EXISTS {SIGNED_INDEX_NAME}"

INDEX_NAME = "ix_wa_pending_status_message_keys"
PENDING = (
    "status NOT IN ('processed','ignored') AND jsonb_path_exists(payload,'$.entry[*].changes[*].value.statuses[*]')"
)

# Hashing bounds each GIN key even for a malformed, very long message ID.
# A hash hit only selects an event to inspect; only an exact ID, kind and
# attributable route from its own value/status pair count as evidence.
CREATE_FUNCTION = f"""
    CREATE OR REPLACE FUNCTION wa_status_id_keys_v1(jsonb) RETURNS text[]
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog
    AS $keys$
        SELECT ARRAY(
            SELECT md5(btrim(s->>'id', U&'{_SQL_WHITESPACE}'))
            FROM jsonb_path_query($1, '$.entry[*].changes[*].value.statuses[*]') s
            WHERE jsonb_typeof(s->'id') = 'string'
        )
    $keys$
"""
DROP_FUNCTION = "DROP FUNCTION IF EXISTS wa_status_id_keys_v1(jsonb)"

# The original e5 reader and its downgrade both expect this partial btree.
# These are transactional endpoint changes. The ongoing f6 upgrade still
# builds its GIN concurrently and repairs interrupted builds.
CREATE_LEGACY_INDEX = (
    f"CREATE INDEX IF NOT EXISTS ix_wa_pending_delivery_status ON whatsapp_events (id) WHERE {PENDING}"
)
DROP_LEGACY_INDEX = "DROP INDEX IF EXISTS ix_wa_pending_delivery_status"
DROP_INDEX = f"DROP INDEX IF EXISTS {INDEX_NAME}"
