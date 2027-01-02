"""replace s3 artifact columns with jsonb result

Revision ID: c7a1f3e9b2d4
Revises: 24fbf93521d9
Create Date: 2027-01-02 16:26:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = 'c7a1f3e9b2d4'
down_revision: Union[str, Sequence[str], None] = '24fbf93521d9'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Store small JSON results directly in Postgres and drop S3 columns."""
    op.add_column('jobs', sa.Column('result', postgresql.JSONB(astext_type=sa.Text()), nullable=True))
    op.drop_column('jobs', 'result_size_bytes')
    op.drop_column('jobs', 'result_key')
    op.drop_column('jobs', 'payload_key')


def downgrade() -> None:
    """Restore S3 artifact columns and drop inline JSONB result."""
    op.add_column('jobs', sa.Column('payload_key', sa.Text(), autoincrement=False, nullable=True))
    op.add_column('jobs', sa.Column('result_key', sa.Text(), autoincrement=False, nullable=True))
    op.add_column('jobs', sa.Column('result_size_bytes', sa.BIGINT(), autoincrement=False, nullable=True))
    op.drop_column('jobs', 'result')
