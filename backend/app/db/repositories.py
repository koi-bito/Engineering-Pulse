import json
import uuid
from datetime import UTC, datetime
from typing import Any

import asyncpg

from app.schemas.events import (
    CommitEvent,
    JiraTicketEvent,
    JiraTransitionEvent,
    PullRequestEvent,
)


def _to_uuid(val: Any) -> uuid.UUID | None:
    if val is None or val == "":
        return None
    if isinstance(val, uuid.UUID):
        return val
    return uuid.UUID(str(val))


def to_utc_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    utc_dt = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return utc_dt.isoformat().replace("+00:00", "Z")


async def upsert_pull_request(conn: asyncpg.Connection, pr: PullRequestEvent) -> None:
    org_uuid = _to_uuid(pr.org_id)
    team_uuid = _to_uuid(pr.team_id)
    await conn.execute(
        """
        INSERT INTO pull_requests (
            id, repo, author, title, state, opened_at, merged_at, cycle_time_hours, org_id, team_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (id) DO UPDATE SET
            repo = EXCLUDED.repo,
            author = EXCLUDED.author,
            title = EXCLUDED.title,
            state = EXCLUDED.state,
            opened_at = EXCLUDED.opened_at,
            merged_at = COALESCE(EXCLUDED.merged_at, pull_requests.merged_at),
            cycle_time_hours = COALESCE(
                EXCLUDED.cycle_time_hours, pull_requests.cycle_time_hours
            ),
            org_id = COALESCE(EXCLUDED.org_id, pull_requests.org_id),
            team_id = COALESCE(EXCLUDED.team_id, pull_requests.team_id),
            updated_at = NOW()
        """,
        str(pr.id),
        pr.repo,
        pr.author,
        pr.title,
        pr.state,
        pr.opened_at,
        pr.merged_at,
        pr.cycle_time_hours,
        org_uuid,
        team_uuid,
    )


async def upsert_commit(conn: asyncpg.Connection, commit: CommitEvent) -> None:
    org_uuid = _to_uuid(commit.org_id)
    team_uuid = _to_uuid(commit.team_id)
    await conn.execute(
        """
        INSERT INTO commits (id, repo, author, message, sha, timestamp, org_id, team_id)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (sha) DO NOTHING
        """,
        commit.id,
        commit.repo,
        commit.author,
        commit.message,
        commit.sha,
        commit.timestamp,
        org_uuid,
        team_uuid,
    )


async def upsert_jira_ticket(conn: asyncpg.Connection, ticket: JiraTicketEvent) -> None:
    org_uuid = _to_uuid(ticket.org_id)
    team_uuid = _to_uuid(ticket.team_id)
    await conn.execute(
        """
        INSERT INTO jira_tickets (
            id, project, assignee, summary, status, created_at, resolved_at, cycle_time_hours, org_id, team_id
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (id) DO UPDATE SET
            project = EXCLUDED.project,
            assignee = EXCLUDED.assignee,
            summary = EXCLUDED.summary,
            status = EXCLUDED.status,
            created_at = EXCLUDED.created_at,
            resolved_at = COALESCE(EXCLUDED.resolved_at, jira_tickets.resolved_at),
            cycle_time_hours = COALESCE(
                EXCLUDED.cycle_time_hours, jira_tickets.cycle_time_hours
            ),
            org_id = COALESCE(EXCLUDED.org_id, jira_tickets.org_id),
            team_id = COALESCE(EXCLUDED.team_id, jira_tickets.team_id),
            updated_at = NOW()
        """,
        ticket.id,
        ticket.project,
        ticket.assignee,
        ticket.summary,
        ticket.status,
        ticket.created_at,
        ticket.resolved_at,
        ticket.cycle_time_hours,
        org_uuid,
        team_uuid,
    )


async def insert_jira_transition(
    conn: asyncpg.Connection, transition: JiraTransitionEvent
) -> None:
    org_uuid = _to_uuid(transition.org_id)
    team_uuid = _to_uuid(transition.team_id)
    await conn.execute(
        """
        INSERT INTO jira_transitions (ticket_id, from_status, to_status, transitioned_at, org_id, team_id)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (ticket_id, from_status, to_status, transitioned_at) DO NOTHING
        """,
        transition.ticket_id,
        transition.from_status,
        transition.to_status,
        transition.transitioned_at,
        org_uuid,
        team_uuid,
    )


async def insert_failed_event(
    conn: asyncpg.Connection,
    *,
    event_id: str | None,
    source: str | None,
    topic: str,
    error: str,
    raw_payload: dict[str, Any] | str,
    failed_at: datetime,
) -> None:
    payload_str = (
        raw_payload if isinstance(raw_payload, str) else json.dumps(raw_payload)
    )
    await conn.execute(
        """
        INSERT INTO failed_events (event_id, source, topic, error, raw_payload, failed_at)
        VALUES ($1, $2, $3, $4, $5::jsonb, $6)
        """,
        event_id,
        source,
        topic,
        error,
        payload_str,
        failed_at,
    )


async def fetch_metrics_summary(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str | None = None,
    org_id: uuid.UUID | str | None = None,
) -> dict[str, Any]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    row = await conn.fetchrow(
        """
        SELECT
            (
                SELECT COUNT(*)::int
                FROM pull_requests
                WHERE merged_at >= date_trunc('day', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
                  AND ($1::uuid IS NULL OR org_id = $1::uuid)
                  AND ($2::uuid IS NULL OR team_id = $2::uuid)
            ) AS prs_merged_today,
            (
                SELECT ROUND(AVG(cycle_time_hours)::numeric, 2)::float
                FROM pull_requests
                WHERE merged_at >= NOW() - INTERVAL '7 days'
                  AND cycle_time_hours IS NOT NULL
                  AND ($1::uuid IS NULL OR org_id = $1::uuid)
                  AND ($2::uuid IS NULL OR team_id = $2::uuid)
            ) AS avg_cycle_time_7d_hours,
            (
                SELECT ROUND(AVG(cycle_time_hours)::numeric, 2)::float
                FROM jira_tickets
                WHERE resolved_at >= NOW() - INTERVAL '7 days'
                  AND cycle_time_hours IS NOT NULL
                  AND ($1::uuid IS NULL OR org_id = $1::uuid)
                  AND ($2::uuid IS NULL OR team_id = $2::uuid)
            ) AS avg_ticket_cycle_time_7d_hours,
            (
                SELECT COUNT(*)::int
                FROM pull_requests
                WHERE state = 'open'
                  AND ($1::uuid IS NULL OR org_id = $1::uuid)
                  AND ($2::uuid IS NULL OR team_id = $2::uuid)
            ) AS open_prs,
            (
                SELECT COUNT(*)::int
                FROM jira_tickets
                WHERE resolved_at IS NULL
                  AND ($1::uuid IS NULL OR org_id = $1::uuid)
                  AND ($2::uuid IS NULL OR team_id = $2::uuid)
            ) AS active_tickets,
            (
                SELECT COUNT(*)::int
                FROM commits
                WHERE timestamp >= date_trunc('day', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
                  AND ($1::uuid IS NULL OR org_id = $1::uuid)
                  AND ($2::uuid IS NULL OR team_id = $2::uuid)
            ) AS commits_today
        """,
        org_uuid,
        team_uuid,
    )
    return {
        "prs_merged_today": int(row["prs_merged_today"]) if row else 0,
        "avg_cycle_time_7d_hours": (
            float(row["avg_cycle_time_7d_hours"])
            if row and row["avg_cycle_time_7d_hours"] is not None
            else None
        ),
        "avg_ticket_cycle_time_7d_hours": (
            float(row["avg_ticket_cycle_time_7d_hours"])
            if row and row["avg_ticket_cycle_time_7d_hours"] is not None
            else None
        ),
        "open_prs": int(row["open_prs"]) if row else 0,
        "active_tickets": int(row["active_tickets"]) if row else 0,
        "commits_today": int(row["commits_today"]) if row else 0,
    }


async def fetch_pr_daily_counts(
    conn: asyncpg.Connection,
    days: int,
    team_id: uuid.UUID | str | None = None,
    org_id: uuid.UUID | str | None = None,
) -> list[dict[str, Any]]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    rows = await conn.fetch(
        """
        WITH days AS (
            SELECT generate_series(
                (NOW() AT TIME ZONE 'UTC')::date - ($1::int - 1),
                (NOW() AT TIME ZONE 'UTC')::date,
                INTERVAL '1 day'
            )::date AS day
        ),
        merged AS (
            SELECT (merged_at AT TIME ZONE 'UTC')::date AS day, COUNT(*)::int AS merged_count
            FROM pull_requests
            WHERE merged_at >= ((NOW() AT TIME ZONE 'UTC')::date - ($1::int - 1))::timestamp AT TIME ZONE 'UTC'
              AND ($2::uuid IS NULL OR org_id = $2::uuid)
              AND ($3::uuid IS NULL OR team_id = $3::uuid)
            GROUP BY 1
        ),
        opened AS (
            SELECT (opened_at AT TIME ZONE 'UTC')::date AS day, COUNT(*)::int AS opened_count
            FROM pull_requests
            WHERE opened_at >= ((NOW() AT TIME ZONE 'UTC')::date - ($1::int - 1))::timestamp AT TIME ZONE 'UTC'
              AND ($2::uuid IS NULL OR org_id = $2::uuid)
              AND ($3::uuid IS NULL OR team_id = $3::uuid)
            GROUP BY 1
        )
        SELECT
            to_char(d.day, 'YYYY-MM-DD') AS date,
            COALESCE(m.merged_count, 0)::int AS merged_count,
            COALESCE(o.opened_count, 0)::int AS opened_count
        FROM days d
        LEFT JOIN merged m ON m.day = d.day
        LEFT JOIN opened o ON o.day = d.day
        ORDER BY d.day ASC
        """,
        days,
        org_uuid,
        team_uuid,
    )
    return [
        {
            "date": row["date"],
            "merged_count": int(row["merged_count"]),
            "opened_count": int(row["opened_count"]),
        }
        for row in rows
    ]


async def fetch_cycle_time_series(
    conn: asyncpg.Connection,
    days: int,
    team_id: uuid.UUID | str | None = None,
    org_id: uuid.UUID | str | None = None,
) -> list[dict[str, Any]]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    rows = await conn.fetch(
        """
        WITH days AS (
            SELECT generate_series(
                (NOW() AT TIME ZONE 'UTC')::date - ($1::int - 1),
                (NOW() AT TIME ZONE 'UTC')::date,
                INTERVAL '1 day'
            )::date AS day
        ),
        ticket_daily AS (
            SELECT
                (resolved_at AT TIME ZONE 'UTC')::date AS day,
                AVG(cycle_time_hours) AS avg_ticket_hours,
                COUNT(*)::int AS resolved_tickets
            FROM jira_tickets
            WHERE resolved_at >= ((NOW() AT TIME ZONE 'UTC')::date - ($1::int - 1))::timestamp AT TIME ZONE 'UTC'
              AND cycle_time_hours IS NOT NULL
              AND ($2::uuid IS NULL OR org_id = $2::uuid)
              AND ($3::uuid IS NULL OR team_id = $3::uuid)
            GROUP BY 1
        ),
        pr_daily AS (
            SELECT
                (merged_at AT TIME ZONE 'UTC')::date AS day,
                AVG(cycle_time_hours) AS avg_pr_hours,
                COUNT(*)::int AS merged_prs
            FROM pull_requests
            WHERE merged_at >= ((NOW() AT TIME ZONE 'UTC')::date - ($1::int - 1))::timestamp AT TIME ZONE 'UTC'
              AND cycle_time_hours IS NOT NULL
              AND ($2::uuid IS NULL OR org_id = $2::uuid)
              AND ($3::uuid IS NULL OR team_id = $3::uuid)
            GROUP BY 1
        )
        SELECT
            to_char(d.day, 'YYYY-MM-DD') AS date,
            ROUND(t.avg_ticket_hours::numeric, 2)::float AS avg_ticket_cycle_time_hours,
            ROUND(
                AVG(t.avg_ticket_hours) OVER (
                    ORDER BY d.day ASC ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
                )::numeric,
                2
            )::float AS rolling_avg_hours,
            ROUND(p.avg_pr_hours::numeric, 2)::float AS avg_pr_cycle_time_hours,
            COALESCE(t.resolved_tickets, 0)::int AS resolved_tickets,
            COALESCE(p.merged_prs, 0)::int AS merged_prs
        FROM days d
        LEFT JOIN ticket_daily t ON t.day = d.day
        LEFT JOIN pr_daily p ON p.day = d.day
        ORDER BY d.day ASC
        """,
        days,
        org_uuid,
        team_uuid,
    )
    return [
        {
            "date": row["date"],
            "avg_ticket_cycle_time_hours": (
                float(row["avg_ticket_cycle_time_hours"])
                if row["avg_ticket_cycle_time_hours"] is not None
                else None
            ),
            "rolling_avg_hours": (
                float(row["rolling_avg_hours"])
                if row["rolling_avg_hours"] is not None
                else None
            ),
            "avg_pr_cycle_time_hours": (
                float(row["avg_pr_cycle_time_hours"])
                if row["avg_pr_cycle_time_hours"] is not None
                else None
            ),
            "resolved_tickets": int(row["resolved_tickets"]),
            "merged_prs": int(row["merged_prs"]),
        }
        for row in rows
    ]


async def fetch_active_sprint(
    conn: asyncpg.Connection,
    project_key: str | None = None,
    team_id: uuid.UUID | str | None = None,
    org_id: uuid.UUID | str | None = None,
) -> dict[str, Any]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    proj_filter = None if (not project_key or project_key == "all") else project_key

    count_rows = await conn.fetch(
        """
        SELECT status, COUNT(*)::int AS count
        FROM jira_tickets
        WHERE ($1::text IS NULL OR project = $1)
          AND ($2::uuid IS NULL OR org_id = $2::uuid)
          AND ($3::uuid IS NULL OR team_id = $3::uuid)
        GROUP BY status
        ORDER BY count DESC, status ASC
        """,
        proj_filter,
        org_uuid,
        team_uuid,
    )
    ticket_rows = await conn.fetch(
        """
        SELECT id, project, assignee, summary, status, created_at, resolved_at, cycle_time_hours
        FROM jira_tickets
        WHERE ($1::text IS NULL OR project = $1)
          AND ($2::uuid IS NULL OR org_id = $2::uuid)
          AND ($3::uuid IS NULL OR team_id = $3::uuid)
        ORDER BY updated_at DESC, created_at DESC
        LIMIT 50
        """,
        proj_filter,
        org_uuid,
        team_uuid,
    )

    return {
        "project": project_key or "all",
        "status_counts": {row["status"]: int(row["count"]) for row in count_rows},
        "tickets": [
            {
                "id": row["id"],
                "project": row["project"],
                "assignee": row["assignee"],
                "summary": row["summary"],
                "status": row["status"],
                "created_at": to_utc_iso(row["created_at"]),
                "resolved_at": to_utc_iso(row["resolved_at"]),
                "cycle_time_hours": (
                    round(float(row["cycle_time_hours"]), 2)
                    if row["cycle_time_hours"] is not None
                    else None
                ),
            }
            for row in ticket_rows
        ],
    }


async def search_events_postgres(
    conn: asyncpg.Connection,
    query: str,
    limit: int = 20,
    team_id: uuid.UUID | str | None = None,
    type_filter: str | None = None,
    author_filter: str | None = None,
    range_days: int | None = None,
    org_id: uuid.UUID | str | None = None,
) -> list[dict[str, Any]]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    escaped = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    pattern = f"%{escaped}%"
    author_pattern = f"%{author_filter.strip()}%" if author_filter else None
    rows = await conn.fetch(
        """
        SELECT id, type, source, author, repo, timestamp, snippet
        FROM (
            SELECT
                'pr:' || id AS id,
                'pull_request' AS type,
                'github' AS source,
                author,
                repo,
                opened_at AS timestamp,
                title AS snippet
            FROM pull_requests
            WHERE (title ILIKE $1 ESCAPE '\\' OR repo ILIKE $1 ESCAPE '\\' OR author ILIKE $1 ESCAPE '\\')
              AND ($3::uuid IS NULL OR org_id = $3::uuid)
              AND ($4::uuid IS NULL OR team_id = $4::uuid)
              AND ($5::text IS NULL OR author ILIKE $5)
              AND ($6::int IS NULL OR opened_at >= NOW() - ($6 || ' days')::interval)
            UNION ALL
            SELECT
                'commit:' || sha AS id,
                'commit' AS type,
                'github' AS source,
                author,
                repo,
                timestamp,
                message AS snippet
            FROM commits
            WHERE (message ILIKE $1 ESCAPE '\\' OR repo ILIKE $1 ESCAPE '\\' OR author ILIKE $1 ESCAPE '\\')
              AND ($3::uuid IS NULL OR org_id = $3::uuid)
              AND ($4::uuid IS NULL OR team_id = $4::uuid)
              AND ($5::text IS NULL OR author ILIKE $5)
              AND ($6::int IS NULL OR timestamp >= NOW() - ($6 || ' days')::interval)
            UNION ALL
            SELECT
                'ticket:' || id AS id,
                'ticket' AS type,
                'jira' AS source,
                COALESCE(assignee, 'unassigned') AS author,
                project AS repo,
                created_at AS timestamp,
                summary AS snippet
            FROM jira_tickets
            WHERE (summary ILIKE $1 ESCAPE '\\' OR project ILIKE $1 ESCAPE '\\' OR id ILIKE $1 ESCAPE '\\')
              AND ($3::uuid IS NULL OR org_id = $3::uuid)
              AND ($4::uuid IS NULL OR team_id = $4::uuid)
              AND ($5::text IS NULL OR assignee ILIKE $5)
              AND ($6::int IS NULL OR created_at >= NOW() - ($6 || ' days')::interval)
        ) AS combined
        WHERE ($7::text IS NULL OR type = $7)
        ORDER BY timestamp DESC
        LIMIT $2
        """,
        pattern,
        limit,
        org_uuid,
        team_uuid,
        author_pattern,
        range_days,
        type_filter,
    )
    return [
        {
            "id": row["id"],
            "type": row["type"],
            "source": row["source"],
            "author": row["author"],
            "repo": row["repo"],
            "timestamp": to_utc_iso(row["timestamp"]),
            "snippet": row["snippet"],
            "highlight": None,
            "score": None,
        }
        for row in rows
    ]


async def create_org(
    conn: asyncpg.Connection,
    name: str,
    org_id: uuid.UUID | None = None,
) -> dict[str, Any]:
    oid = org_id or uuid.uuid4()
    row = await conn.fetchrow(
        """
        INSERT INTO orgs (id, name)
        VALUES ($1, $2)
        ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name
        RETURNING id, name, created_at
        """,
        oid,
        name,
    )
    return dict(row) if row else {"id": oid, "name": name, "created_at": datetime.now(UTC)}


async def create_team(
    conn: asyncpg.Connection,
    org_id: uuid.UUID,
    name: str,
    team_id: uuid.UUID | None = None,
) -> dict[str, Any]:
    tid = team_id or uuid.uuid4()
    row = await conn.fetchrow(
        """
        INSERT INTO teams (id, org_id, name)
        VALUES ($1, $2, $3)
        ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name
        RETURNING id, org_id, name, created_at
        """,
        tid,
        org_id,
        name,
    )
    return dict(row) if row else {"id": tid, "org_id": org_id, "name": name, "created_at": datetime.now(UTC)}


async def add_team_member(
    conn: asyncpg.Connection,
    team_id: uuid.UUID,
    user_id: uuid.UUID,
    role: str = "member",
) -> dict[str, Any]:
    mid = uuid.uuid4()
    row = await conn.fetchrow(
        """
        INSERT INTO team_members (id, team_id, user_id, role)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (team_id, user_id) DO UPDATE SET role = EXCLUDED.role
        RETURNING id, team_id, user_id, role, joined_at
        """,
        mid,
        team_id,
        user_id,
        role,
    )
    return dict(row) if row else {"id": mid, "team_id": team_id, "user_id": user_id, "role": role, "joined_at": datetime.now(UTC)}


async def verify_team_org_access(
    conn: asyncpg.Connection,
    *,
    org_id: uuid.UUID | str,
    team_id: uuid.UUID | str,
    user_id: uuid.UUID | str,
    role: str | None = None,
) -> bool:
    """Confirm team belongs to org_id and user is an admin in the org or member of the team."""
    org_uuid = _to_uuid(org_id)
    team_uuid = _to_uuid(team_id)
    user_uuid = _to_uuid(user_id)
    if not org_uuid or not team_uuid or not user_uuid:
        return False

    team_row = await conn.fetchrow(
        "SELECT id, org_id FROM teams WHERE id = $1 AND org_id = $2",
        team_uuid,
        org_uuid,
    )
    if not team_row or str(team_row["org_id"]) != str(org_uuid):
        return False

    if role == "admin":
        return True

    member_row = await conn.fetchrow(
        "SELECT 1 AS member FROM team_members WHERE team_id = $1 AND user_id = $2",
        team_uuid,
        user_uuid,
    )
    return member_row is not None


async def fetch_teams_for_org(
    conn: asyncpg.Connection,
    org_id: uuid.UUID,
) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        """
        SELECT id, org_id, name, created_at
        FROM teams
        WHERE org_id = $1
        ORDER BY created_at ASC
        """,
        org_id,
    )
    return [dict(r) for r in rows]


async def verify_team_in_org(
    conn: asyncpg.Connection,
    org_id: uuid.UUID | str,
    team_id: uuid.UUID | str,
) -> bool:
    org_uuid = _to_uuid(org_id)
    team_uuid = _to_uuid(team_id)
    if not org_uuid or not team_uuid:
        return False
    row = await conn.fetchrow(
        "SELECT 1 AS exists FROM teams WHERE id = $1 AND org_id = $2",
        team_uuid,
        org_uuid,
    )
    return row is not None


async def fetch_team_members(
    conn: asyncpg.Connection,
    team_id: uuid.UUID,
) -> list[dict[str, Any]]:
    """Fetch all members belonging to a team along with their user email."""
    rows = await conn.fetch(
        """
        SELECT tm.user_id, u.email, tm.role, tm.joined_at
        FROM team_members tm
        JOIN users u ON u.id = tm.user_id
        WHERE tm.team_id = $1
        ORDER BY tm.joined_at ASC
        """,
        team_id,
    )
    return [dict(r) for r in rows]


async def fetch_user_by_email(
    conn: asyncpg.Connection,
    email: str,
) -> dict[str, Any] | None:
    """Look up a user record by email (case-insensitive)."""
    row = await conn.fetchrow(
        """
        SELECT id, email, org_id, team_id, role
        FROM users
        WHERE LOWER(email) = LOWER($1)
        """,
        email,
    )
    return dict(row) if row else None


async def invite_team_member(
    conn: asyncpg.Connection,
    team_id: uuid.UUID,
    user_id: uuid.UUID,
    email: str,
    role: str = "member",
) -> dict[str, Any] | None:
    """Insert a user into team_members; return None if already a member."""
    mid = uuid.uuid4()
    row = await conn.fetchrow(
        """
        INSERT INTO team_members (id, team_id, user_id, role)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (team_id, user_id) DO NOTHING
        RETURNING user_id, role, joined_at
        """,
        mid,
        team_id,
        user_id,
        role,
    )
    if row is not None:
        return {
            "user_id": row["user_id"],
            "email": email,
            "role": row["role"],
            "joined_at": row["joined_at"],
        }
    existing = await conn.fetchrow(
        """
        SELECT id
        FROM team_members
        WHERE team_id = $1 AND user_id = $2
        """,
        team_id,
        user_id,
    )
    if existing:
        return None
    return {
        "user_id": user_id,
        "email": email,
        "role": role,
        "joined_at": datetime.now(UTC),
    }


async def register_webhook(
    conn: asyncpg.Connection,
    org_id: uuid.UUID,
    team_id: uuid.UUID,
    source: str,
    secret: str,
) -> dict[str, Any] | None:
    reg_id = uuid.uuid4()
    row = await conn.fetchrow(
        """
        INSERT INTO webhook_registrations (id, org_id, team_id, source, secret)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (secret) DO NOTHING
        RETURNING id, org_id, team_id, source, created_at
        """,
        reg_id,
        org_id,
        team_id,
        source,
        secret,
    )
    if row is not None:
        return dict(row)
    existing = await conn.fetchrow(
        """
        SELECT id, org_id, team_id, source, created_at
        FROM webhook_registrations
        WHERE secret = $1
        """,
        secret,
    )
    if existing:
        return None
    return {
        "id": reg_id,
        "org_id": org_id,
        "team_id": team_id,
        "source": source,
        "created_at": datetime.now(UTC),
    }


async def lookup_webhook_registration(
    conn: asyncpg.Connection,
    source: str,
    secret: str,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        """
        SELECT id, org_id, team_id, source, secret, created_at
        FROM webhook_registrations
        WHERE source = $1 AND secret = $2
        """,
        source,
        secret,
    )
    return dict(row) if row else None


async def lookup_webhook_registration_by_team(
    conn: asyncpg.Connection,
    source: str,
    team_id: uuid.UUID | str,
) -> dict[str, Any] | None:
    team_uuid = _to_uuid(team_id)
    if not team_uuid:
        return None
    row = await conn.fetchrow(
        """
        SELECT id, org_id, team_id, source, secret, created_at
        FROM webhook_registrations
        WHERE source = $1 AND team_id = $2
        ORDER BY created_at DESC
        LIMIT 1
        """,
        source,
        team_uuid,
    )
    return dict(row) if row else None


async def fetch_all_webhook_registrations(
    conn: asyncpg.Connection,
    source: str | None = None,
) -> list[dict[str, Any]]:
    if source:
        rows = await conn.fetch(
            """
            SELECT id, org_id, team_id, source, secret, created_at
            FROM webhook_registrations
            WHERE source = $1
            """,
            source,
        )
    else:
        rows = await conn.fetch(
            """
            SELECT id, org_id, team_id, source, secret, created_at
            FROM webhook_registrations
            """
        )
    return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# Phase 4: Metrics Snapshots & Anomaly Alerting Repositories
# ---------------------------------------------------------------------------


async def record_metrics_snapshot(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str,
    metric_name: str,
    value: float,
    recorded_at: datetime | None = None,
) -> dict[str, Any] | None:
    team_uuid = _to_uuid(team_id)
    rec_time = recorded_at or datetime.now(UTC)
    snap_id = uuid.uuid4()
    row = await conn.fetchrow(
        """
        INSERT INTO metrics_snapshots (id, team_id, metric_name, value, recorded_at)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (team_id, metric_name, (date_trunc('hour', recorded_at AT TIME ZONE 'UTC'))) DO NOTHING
        RETURNING id, team_id, metric_name, value, recorded_at
        """,
        snap_id,
        team_uuid,
        metric_name,
        float(value),
        rec_time,
    )
    return dict(row) if row else None


async def fetch_metrics_snapshots(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str,
    metric_name: str,
    days: int = 30,
) -> list[dict[str, Any]]:
    team_uuid = _to_uuid(team_id)
    rows = await conn.fetch(
        """
        SELECT id, team_id, metric_name, value, recorded_at
        FROM metrics_snapshots
        WHERE team_id = $1
          AND metric_name = $2
          AND recorded_at >= (NOW() AT TIME ZONE 'UTC') - ($3::int * INTERVAL '1 day')
        ORDER BY recorded_at ASC
        """,
        team_uuid,
        metric_name,
        days,
    )
    return [
        {
            "id": row["id"],
            "team_id": row["team_id"],
            "metric_name": row["metric_name"],
            "value": float(row["value"]),
            "recorded_at": to_utc_iso(row["recorded_at"]),
        }
        for row in rows
    ]


async def fetch_latest_snapshot_timestamp(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str | None = None,
) -> datetime | None:
    team_uuid = _to_uuid(team_id)
    row = await conn.fetchrow(
        """
        SELECT MAX(recorded_at) AS latest
        FROM metrics_snapshots
        WHERE ($1::uuid IS NULL OR team_id = $1::uuid)
        """,
        team_uuid,
    )
    return row["latest"] if row and row["latest"] else None


async def get_or_create_alert_config(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str | None,
    metric_name: str,
    org_id: uuid.UUID | str | None = None,
) -> dict[str, Any]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    row = await conn.fetchrow(
        """
        SELECT id, org_id, team_id, metric_name, std_multiplier, min_data_points, suppression_window_minutes, created_at, updated_at
        FROM alert_configs
        WHERE (
            ($1::uuid IS NOT NULL AND $2::uuid IS NOT NULL AND team_id = $1::uuid AND org_id = $2::uuid)
            OR (team_id IS NULL AND org_id IS NULL)
        )
          AND metric_name = $3
        ORDER BY team_id NULLS LAST
        LIMIT 1
        """,
        team_uuid,
        org_uuid,
        metric_name,
    )
    if row:
        return {
            "id": row["id"],
            "org_id": row.get("org_id", org_uuid) if isinstance(row, dict) else row["org_id"],
            "team_id": row["team_id"],
            "metric_name": row["metric_name"],
            "std_multiplier": float(row["std_multiplier"]),
            "min_data_points": int(row["min_data_points"]),
            "suppression_window_minutes": int(row["suppression_window_minutes"]),
        }
    return {
        "id": None,
        "org_id": org_uuid,
        "team_id": team_uuid,
        "metric_name": metric_name,
        "std_multiplier": 2.0,
        "min_data_points": 7,
        "suppression_window_minutes": 60,
    }


async def upsert_alert_config(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str | None,
    metric_name: str,
    std_multiplier: float = 2.0,
    min_data_points: int = 7,
    suppression_window_minutes: int = 60,
    org_id: uuid.UUID | str | None = None,
) -> dict[str, Any]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    cfg_id = uuid.uuid4()
    row = await conn.fetchrow(
        """
        INSERT INTO alert_configs (
            id, org_id, team_id, metric_name, std_multiplier, min_data_points, suppression_window_minutes, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, NOW() AT TIME ZONE 'UTC')
        ON CONFLICT (COALESCE(team_id, '00000000-0000-0000-0000-000000000000'::uuid), metric_name)
        DO UPDATE SET
            org_id = COALESCE(EXCLUDED.org_id, alert_configs.org_id),
            std_multiplier = EXCLUDED.std_multiplier,
            min_data_points = EXCLUDED.min_data_points,
            suppression_window_minutes = EXCLUDED.suppression_window_minutes,
            updated_at = NOW() AT TIME ZONE 'UTC'
        RETURNING id, org_id, team_id, metric_name, std_multiplier, min_data_points, suppression_window_minutes
        """,
        cfg_id,
        org_uuid,
        team_uuid,
        metric_name,
        float(std_multiplier),
        int(min_data_points),
        int(suppression_window_minutes),
    )
    return dict(row) if row else {
        "id": cfg_id,
        "org_id": org_uuid,
        "team_id": team_uuid,
        "metric_name": metric_name,
        "std_multiplier": std_multiplier,
        "min_data_points": min_data_points,
        "suppression_window_minutes": suppression_window_minutes,
    }


async def create_workflow_alert(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str,
    metric_name: str,
    actual_value: float,
    expected_value: float,
    severity: str = "warning",
    status: str = "active",
    group_id: uuid.UUID | str | None = None,
    details: dict[str, Any] | None = None,
    org_id: uuid.UUID | str | None = None,
) -> dict[str, Any]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    group_uuid = _to_uuid(group_id)
    alert_id = uuid.uuid4()
    details_json = json.dumps(details or {})
    row = await conn.fetchrow(
        """
        INSERT INTO workflow_alerts (
            id, org_id, team_id, metric_name, actual_value, expected_value, severity, status, group_id, details, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, NOW() AT TIME ZONE 'UTC')
        RETURNING id, org_id, team_id, metric_name, actual_value, expected_value, severity, status, group_id, details, created_at
        """,
        alert_id,
        org_uuid,
        team_uuid,
        metric_name,
        float(actual_value),
        float(expected_value),
        severity,
        status,
        group_uuid,
        details_json,
    )
    return dict(row) if row else {
        "id": alert_id,
        "org_id": org_uuid,
        "team_id": team_uuid,
        "metric_name": metric_name,
        "actual_value": actual_value,
        "expected_value": expected_value,
        "severity": severity,
        "status": status,
        "group_id": group_uuid,
        "details": details or {},
        "created_at": datetime.now(UTC),
    }


async def fetch_recent_alerts_in_window(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str,
    metric_name: str,
    window_minutes: int = 60,
    org_id: uuid.UUID | str | None = None,
) -> list[dict[str, Any]]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    rows = await conn.fetch(
        """
        SELECT id, org_id, team_id, metric_name, actual_value, expected_value, severity, status, group_id, created_at
        FROM workflow_alerts
        WHERE team_id = $1
          AND ($4::uuid IS NULL OR org_id = $4::uuid)
          AND metric_name = $2
          AND created_at >= (NOW() AT TIME ZONE 'UTC') - ($3::int * INTERVAL '1 minute')
          AND status IN ('active', 'suppressed', 'grouped')
        ORDER BY created_at DESC
        """,
        team_uuid,
        metric_name,
        window_minutes,
        org_uuid,
    )
    return [dict(r) for r in rows]


async def fetch_active_workflow_alerts(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str | None = None,
    org_id: uuid.UUID | str | None = None,
) -> list[dict[str, Any]]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    if org_uuid is None or team_uuid is None:
        return []
    rows = await conn.fetch(
        """
        SELECT id, org_id, team_id, metric_name, actual_value, expected_value, severity, status, group_id, details, created_at, resolved_at
        FROM workflow_alerts
        WHERE team_id = $1
          AND org_id = $2
          AND status IN ('active', 'grouped')
        ORDER BY created_at DESC
        """,
        team_uuid,
        org_uuid,
    )
    return [
        {
            "id": row["id"],
            "org_id": row.get("org_id", org_uuid) if isinstance(row, dict) else row["org_id"],
            "team_id": row["team_id"],
            "metric_name": row["metric_name"],
            "actual_value": float(row["actual_value"]),
            "expected_value": float(row["expected_value"]),
            "severity": row["severity"],
            "status": row["status"],
            "group_id": row["group_id"],
            "details": json.loads(row["details"]) if isinstance(row["details"], str) else (row["details"] or {}),
            "created_at": to_utc_iso(row["created_at"]),
            "resolved_at": to_utc_iso(row["resolved_at"]),
        }
        for row in rows
    ]


async def auto_resolve_alerts_for_metric(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str,
    metric_name: str,
    org_id: uuid.UUID | str | None = None,
) -> list[dict[str, Any]]:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    rows = await conn.fetch(
        """
        UPDATE workflow_alerts
        SET status = 'resolved',
            resolved_at = NOW() AT TIME ZONE 'UTC'
        WHERE team_id = $1
          AND ($3::uuid IS NULL OR org_id = $3::uuid)
          AND metric_name = $2
          AND status IN ('active', 'grouped')
        RETURNING id, org_id, team_id, metric_name, actual_value, expected_value,
                  severity, status, group_id, details, created_at, resolved_at
        """,
        team_uuid,
        metric_name,
        org_uuid,
    )
    resolved: list[dict[str, Any]] = []
    for row in rows:
        resolved.append(
            {
                "id": row["id"],
                "org_id": row.get("org_id", org_uuid) if isinstance(row, dict) else row["org_id"],
                "team_id": row["team_id"],
                "metric_name": row["metric_name"],
                "actual_value": float(row["actual_value"]),
                "expected_value": float(row["expected_value"]),
                "severity": row["severity"],
                "status": row["status"],
                "group_id": row["group_id"],
                "details": json.loads(row["details"]) if isinstance(row["details"], str) else (row["details"] or {}),
                "created_at": to_utc_iso(row["created_at"]),
                "resolved_at": to_utc_iso(row["resolved_at"]),
            }
        )
    return resolved


async def group_recent_alerts(
    conn: asyncpg.Connection,
    team_id: uuid.UUID | str,
    window_minutes: int = 5,
    min_alerts: int = 3,
    org_id: uuid.UUID | str | None = None,
) -> str | None:
    team_uuid = _to_uuid(team_id)
    org_uuid = _to_uuid(org_id)
    rows = await conn.fetch(
        """
        SELECT id, metric_name
        FROM workflow_alerts
        WHERE team_id = $1
          AND ($3::uuid IS NULL OR org_id = $3::uuid)
          AND status = 'active'
          AND group_id IS NULL
          AND created_at >= (NOW() AT TIME ZONE 'UTC') - ($2::int * INTERVAL '1 minute')
        """,
        team_uuid,
        window_minutes,
        org_uuid,
    )
    if len(rows) >= min_alerts:
        group_id = uuid.uuid4()
        alert_ids = [r["id"] for r in rows]
        await conn.execute(
            """
            UPDATE workflow_alerts
            SET group_id = $1,
                severity = 'critical',
                status = 'grouped'
            WHERE id = ANY($2::uuid[])
            """,
            group_id,
            alert_ids,
        )
        return str(group_id)
    return None

