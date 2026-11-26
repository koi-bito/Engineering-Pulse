"""add org_id and foreign keys to alert_configs and workflow_alerts

Revision ID: 0005_alerts_org_isolation
Revises: 0004_anomaly_detection_schema
Create Date: 2026-11-26
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0005_alerts_org_isolation"
down_revision: str | None = "0004_anomaly_detection_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "alert_configs",
        sa.Column(
            "org_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("orgs.id", ondelete="CASCADE"),
            nullable=True,
        ),
    )
    op.create_index(
        "idx_alert_configs_org_team",
        "alert_configs",
        ["org_id", "team_id", "metric_name"],
    )

    op.add_column(
        "workflow_alerts",
        sa.Column(
            "org_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("orgs.id", ondelete="CASCADE"),
            nullable=True,
        ),
    )
    op.create_index(
        "idx_workflow_alerts_org_team",
        "workflow_alerts",
        ["org_id", "team_id", "status", "created_at"],
    )

    op.execute(
        """
        UPDATE alert_configs AS ac
        SET org_id = t.org_id
        FROM teams AS t
        WHERE ac.team_id = t.id AND ac.org_id IS NULL;
        """
    )
    op.execute(
        """
        UPDATE workflow_alerts AS wa
        SET org_id = t.org_id
        FROM teams AS t
        WHERE wa.team_id = t.id AND wa.org_id IS NULL;
        """
    )


def downgrade() -> None:
    op.drop_index("idx_workflow_alerts_org_team", table_name="workflow_alerts")
    op.drop_column("workflow_alerts", "org_id")

    op.drop_index("idx_alert_configs_org_team", table_name="alert_configs")
    op.drop_column("alert_configs", "org_id")
