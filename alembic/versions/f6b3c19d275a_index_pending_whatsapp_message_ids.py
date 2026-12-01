"""Index normalized message IDs in pending webhook payloads without stopping ingress."""

import sqlalchemy as sa

from alembic import op
from altegio_bot.models import whatsapp_status_keys_v1 as keys

revision = "f6b3c19d275a"
down_revision = "e5b249c8130f"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(keys.CREATE_FUNCTION)
    with op.get_context().autocommit_block():
        # A cancelled concurrent build can leave a named INVALID index. IF
        # NOT EXISTS alone would silently accept it on every later deploy.
        valid = op.get_bind().scalar(
            sa.text("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(:name)"), {"name": keys.INDEX_NAME}
        )
        if valid is False:
            op.execute(f"DROP INDEX CONCURRENTLY {keys.INDEX_NAME}")
        if not valid:
            op.execute(
                f"CREATE INDEX CONCURRENTLY {keys.INDEX_NAME} ON whatsapp_events "
                f"USING gin (wa_status_id_keys_v1(payload)) WHERE {keys.PENDING}"
            )
        # An installation that already ran the original e5 revision has this
        # index. The new one covers its historical rows as part of the build.
        op.execute("DROP INDEX CONCURRENTLY IF EXISTS ix_wa_pending_delivery_status")


def downgrade() -> None:
    # Keep the whole downgrade transactional: an older evidence/consent guard
    # may refuse a later step and must leave the schema and revision intact.
    # The revised e5 parent has no inbox index. Its reader accepts the original
    # payloads directly and requires no change to queued events.
    op.drop_index(keys.INDEX_NAME, table_name="whatsapp_events")
    op.execute(keys.DROP_FUNCTION)
