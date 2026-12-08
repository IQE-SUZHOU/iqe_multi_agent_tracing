import hashlib
import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

import asyncpg

from ..models import TraceEvent


@dataclass(slots=True)
class InsertResult:
    inserted: int = 0
    duplicates: int = 0


async def insert_events(pool: asyncpg.Pool, events: Iterable[TraceEvent]) -> InsertResult:
    result = InsertResult()
    async with pool.acquire() as connection:
        async with connection.transaction():
            for event in events:
                inserted = await _insert_one(connection, event)
                if inserted:
                    result.inserted += 1
                else:
                    result.duplicates += 1
    return result


async def _insert_one(connection: asyncpg.Connection, event: TraceEvent) -> bool:
    claimed = await connection.fetchval(
        "INSERT INTO trace_dedupe (dedupe_key) VALUES ($1) "
        "ON CONFLICT DO NOTHING RETURNING dedupe_key",
        event.dedupe_key,
    )
    if claimed is None:
        return False
    step_attempt_id = None
    observed_seq = event.observed_dispatch_seq
    if event.step_id and event.attempt is not None:
        if event.kind == "step.dispatched" and observed_seq is None:
            observed_seq = await connection.fetchval("SELECT nextval('c6_dispatch_seq')")
        row = await connection.fetchrow(
            """
            INSERT INTO trace_steps (
                task_id, sub_task_id, step_id, attempt, dispatch_seq, stage, action,
                status, dispatched_at, started_at, finished_at, duration_ms
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
            ON CONFLICT (task_id, sub_task_id, step_id, attempt) DO UPDATE SET
                dispatch_seq = COALESCE(trace_steps.dispatch_seq, EXCLUDED.dispatch_seq),
                stage = COALESCE(trace_steps.stage, EXCLUDED.stage),
                action = COALESCE(trace_steps.action, EXCLUDED.action),
                status = CASE WHEN EXCLUDED.status = 'event'
                    THEN trace_steps.status ELSE EXCLUDED.status END,
                dispatched_at = COALESCE(trace_steps.dispatched_at, EXCLUDED.dispatched_at),
                started_at = COALESCE(trace_steps.started_at, EXCLUDED.started_at),
                finished_at = COALESCE(EXCLUDED.finished_at, trace_steps.finished_at),
                duration_ms = COALESCE(EXCLUDED.duration_ms, trace_steps.duration_ms),
                updated_at = now()
            RETURNING id
            """,
            event.task_id,
            event.sub_task_id,
            event.step_id,
            event.attempt,
            observed_seq or event.dispatch_seq,
            event.stage,
            event.action,
            event.status or _step_status(event.kind),
            _event_time(event, "step.dispatched"),
            _event_time(event, "step_started"),
            _event_time(event, "step_finished", "step.completed", "step.failed"),
            event.duration_ms,
        )
        step_attempt_id = row["id"]

    row_id = await connection.fetchval(
        """
        INSERT INTO trace_events (
            task_id, sub_task_id, step_attempt_id, source, channel, stage, action,
            step_id, attempt, kind, dispatch_seq, observed_dispatch_seq, agent_seq,
            msg_id, status, duration_ms, ts_agent, content_ref, content_len, summary, attrs
        ) VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21::jsonb
        ) RETURNING id
        """,
        event.task_id,
        event.sub_task_id,
        step_attempt_id,
        event.source,
        event.channel,
        event.stage,
        event.action,
        event.step_id,
        event.attempt,
        event.kind,
        event.dispatch_seq,
        observed_seq,
        event.agent_seq,
        event.msg_id,
        event.status,
        event.duration_ms,
        event.ts_agent,
        event.content_ref,
        event.content_len,
        event.summary,
        json.dumps(event.attrs, default=str),
    )
    await connection.execute(
        """
        UPDATE trace_dedupe SET event_id = $2 WHERE dedupe_key = $1
        """,
        event.dedupe_key,
        row_id,
    )
    if step_attempt_id is not None:
        await connection.execute(
            """
            UPDATE trace_steps SET
                first_event_id = COALESCE(first_event_id, $2),
                last_event_id = $2,
                updated_at = now()
            WHERE id = $1
            """,
            step_attempt_id,
            row_id,
        )
    return True


def _event_time(event: TraceEvent, *kinds: str) -> datetime | None:
    if event.kind not in kinds:
        return None
    return event.ts_agent or datetime.now(UTC)


def _step_status(kind: str) -> str:
    return {
        "step.dispatched": "dispatched",
        "step_started": "running",
        "step_finished": "completed",
        "step.completed": "completed",
        "step.failed": "failed",
        "step.timeout": "timeout",
        "step.expired": "expired",
    }.get(kind, "event")


async def quarantine(
    pool: asyncpg.Pool,
    channel: str,
    routing_key: str,
    error: str,
    payload: dict,
) -> None:
    async with pool.acquire() as connection:
        await connection.execute(
            "INSERT INTO trace_quarantine (channel, routing_key, error, payload) "
            "VALUES ($1,$2,$3,$4::jsonb)",
            channel,
            routing_key,
            error[:4000],
            json.dumps(payload, default=str),
        )


async def put_content(
    pool: asyncpg.Pool,
    *,
    content_id: str,
    task_id: str,
    sub_task_id: str | None,
    step_id: str | None,
    attempt: int | None,
    kind: str,
    media_type: str,
    body: bytes,
) -> tuple[str, str]:
    digest = hashlib.sha256(body).hexdigest()
    async with pool.acquire() as connection:
        async with connection.transaction():
            inserted = await connection.fetchval(
                """
                INSERT INTO trace_contents (
                    content_id, task_id, sub_task_id, step_id, attempt, kind, media_type,
                    sha256, size_bytes, body
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
                ON CONFLICT (content_id) DO NOTHING RETURNING content_id
                """,
                content_id,
                task_id,
                sub_task_id,
                step_id,
                attempt,
                kind,
                media_type,
                digest,
                len(body),
                body,
            )
            if inserted:
                return "stored", digest
            existing = await connection.fetchrow(
                "SELECT sha256 FROM trace_contents WHERE content_id = $1", content_id
            )
            if existing["sha256"] != digest:
                raise ValueError("content_id already exists with a different sha256")
            return "duplicate", digest
