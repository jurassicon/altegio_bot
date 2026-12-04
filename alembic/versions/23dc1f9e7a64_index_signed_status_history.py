"""Index retained signed status history by exact message ID without stopping ingress."""

import sqlalchemy as sa

from alembic import op
from altegio_bot.models import whatsapp_status_keys_v1 as keys

revision = "23dc1f9e7a64"
down_revision = "c7de1084af92"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        valid = op.get_bind().scalar(
            sa.text("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(:name)"),
            {"name": keys.SIGNED_INDEX_NAME},
        )
        if valid is False:
            op.execute(f"DROP INDEX CONCURRENTLY {keys.SIGNED_INDEX_NAME}")
        if not valid:
            op.execute(
                f"CREATE INDEX CONCURRENTLY {keys.SIGNED_INDEX_NAME} ON whatsapp_events "
                f"USING gin (wa_status_id_keys_v1(payload)) WHERE {keys.SIGNED_PROCESSED}"
            )


def downgrade() -> None:
    # Defer the inbox DDL until any voucher downgrade guards have run.
    op.get_context().opts["drop_signed_status_index"] = True
