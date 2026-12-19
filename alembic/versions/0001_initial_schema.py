"""initial schema + 500-unit seed

Generated from the models (alembic revision --autogenerate), then reviewed
against docs/schema.md and edited by hand: the units<->holds foreign key is
created after both tables exist, and the 500 units are seeded.

Revision ID: 0001
Revises:
Create Date: 2026-12-19 14:28:27.926054
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = '0001'
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table('units',
    sa.Column('id', sa.Integer(), autoincrement=False, nullable=False),
    sa.Column('status', sa.Text(), server_default='available', nullable=False),
    sa.Column('current_hold_id', sa.Uuid(), nullable=True),
    sa.Column('sold_to_buyer_id', sa.Text(), nullable=True),
    sa.CheckConstraint("(status = 'available' AND current_hold_id IS NULL     AND sold_to_buyer_id IS NULL) OR (status = 'held'      AND current_hold_id IS NOT NULL AND sold_to_buyer_id IS NULL) OR (status = 'sold'      AND sold_to_buyer_id IS NOT NULL)", name='units_state_consistent'),
    sa.CheckConstraint("status IN ('available', 'held', 'sold')", name='units_status_check'),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_table('webhook_events',
    sa.Column('id', sa.BigInteger(), nullable=False),
    sa.Column('gateway_event_id', sa.Text(), nullable=False),
    sa.Column('event_type', sa.Text(), nullable=False),
    sa.Column('payload', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('received_at', sa.DateTime(timezone=True), server_default=sa.text('clock_timestamp()'), nullable=False),
    sa.Column('processed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('processing_result', sa.Text(), nullable=True),
    sa.Column('attempts', sa.Integer(), server_default=sa.text('0'), nullable=False),
    sa.Column('last_error', sa.Text(), nullable=True),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('gateway_event_id')
    )
    op.create_index('webhook_events_pending', 'webhook_events', ['received_at'], unique=False, postgresql_where=sa.text('processed_at IS NULL'))
    op.create_table('holds',
    sa.Column('id', sa.Uuid(), server_default=sa.text('gen_random_uuid()'), nullable=False),
    sa.Column('unit_id', sa.Integer(), nullable=False),
    sa.Column('buyer_id', sa.Text(), nullable=False),
    sa.Column('status', sa.Text(), server_default='active', nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('clock_timestamp()'), nullable=False),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('idempotency_key', sa.Text(), nullable=True),
    sa.CheckConstraint("status IN ('active', 'paid', 'expired', 'cancelled')", name='holds_status_check'),
    sa.ForeignKeyConstraint(['unit_id'], ['units.id'], ),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index('holds_active_expiry', 'holds', ['expires_at'], unique=False, postgresql_where=sa.text("status = 'active'"))
    op.create_index('holds_idempotency', 'holds', ['buyer_id', 'idempotency_key'], unique=True, postgresql_where=sa.text('idempotency_key IS NOT NULL'))
    op.create_index('one_active_hold_per_unit', 'holds', ['unit_id'], unique=True, postgresql_where=sa.text("status = 'active'"))
    op.create_table('payments',
    sa.Column('id', sa.Uuid(), server_default=sa.text('gen_random_uuid()'), nullable=False),
    sa.Column('gateway_payment_id', sa.Text(), nullable=False),
    sa.Column('hold_id', sa.Uuid(), nullable=False),
    sa.Column('amount', sa.Numeric(precision=14, scale=2), nullable=False),
    sa.Column('currency', sa.CHAR(length=3), nullable=False),
    sa.Column('status', sa.Text(), server_default='received', nullable=False),
    sa.Column('outcome_reason', sa.Text(), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('clock_timestamp()'), nullable=False),
    sa.CheckConstraint("status IN ('received', 'applied', 'refund_required', 'refunded')", name='payments_status_check'),
    sa.ForeignKeyConstraint(['hold_id'], ['holds.id'], ),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('gateway_payment_id')
    )
    op.create_index('payments_unresolved', 'payments', ['created_at'], unique=False, postgresql_where=sa.text("status IN ('received', 'refund_required')"))
    op.create_table('unit_events',
    sa.Column('id', sa.BigInteger(), nullable=False),
    sa.Column('unit_id', sa.Integer(), nullable=False),
    sa.Column('type', sa.Text(), nullable=False),
    sa.Column('hold_id', sa.Uuid(), nullable=True),
    sa.Column('payment_id', sa.Uuid(), nullable=True),
    sa.Column('details', postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('clock_timestamp()'), nullable=False),
    sa.ForeignKeyConstraint(['hold_id'], ['holds.id'], ),
    sa.ForeignKeyConstraint(['payment_id'], ['payments.id'], ),
    sa.ForeignKeyConstraint(['unit_id'], ['units.id'], ),
    sa.PrimaryKeyConstraint('id')
    )
    op.create_index('unit_events_by_unit', 'unit_events', ['unit_id', 'id'], unique=False)

    # units <-> holds point at each other, so this FK can only be added once both exist.
    op.create_foreign_key('units_current_hold_fk', 'units', 'holds', ['current_hold_id'], ['id'])

    # Seed: the 500 units for sale. Fixed on purpose (a migration must be deterministic).
    op.execute("INSERT INTO units (id) SELECT g FROM generate_series(1, 500) AS g")


def downgrade() -> None:
    # Reverse order. The units -> holds FK must go before `holds` can be dropped.
    op.drop_constraint('units_current_hold_fk', 'units', type_='foreignkey')
    op.drop_index('unit_events_by_unit', table_name='unit_events')
    op.drop_table('unit_events')
    op.drop_index('payments_unresolved', table_name='payments', postgresql_where=sa.text("status IN ('received', 'refund_required')"))
    op.drop_table('payments')
    op.drop_index('one_active_hold_per_unit', table_name='holds', postgresql_where=sa.text("status = 'active'"))
    op.drop_index('holds_idempotency', table_name='holds', postgresql_where=sa.text('idempotency_key IS NOT NULL'))
    op.drop_index('holds_active_expiry', table_name='holds', postgresql_where=sa.text("status = 'active'"))
    op.drop_table('holds')
    op.drop_index('webhook_events_pending', table_name='webhook_events', postgresql_where=sa.text('processed_at IS NULL'))
    op.drop_table('webhook_events')
    op.drop_table('units')  # the seed rows go with the table
