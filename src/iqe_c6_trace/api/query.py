import json
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from ..auth import require_token

router = APIRouter(prefix="/api/v1", tags=["query"])


def _iso(value: Any) -> str | None:
    return value.isoformat() if isinstance(value, datetime) else None


def _json_object(value: Any) -> dict[str, Any]:
    # asyncpg returns jsonb as text; the Web UI expects an object
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _event(row: Any) -> dict[str, Any]:
    return {
        "id": row["id"],
        "task_id": row["task_id"],
        "sub_task_id": row["sub_task_id"],
        "step_id": row["step_id"],
        "attempt": row["attempt"],
        "stage": row["stage"],
        "action": row["action"],
        "kind": row["kind"],
        "dispatch_seq": row["dispatch_seq"],
        "observed_dispatch_seq": row["observed_dispatch_seq"],
        "agent_seq": row["agent_seq"],
        "source": row["source"],
        "status": row["status"],
        "duration_ms": row["duration_ms"],
        "ts_agent": _iso(row["ts_agent"]),
        "ts_ingest": _iso(row["ts_ingest"]),
        "content_ref": row["content_ref"],
        "content_len": row["content_len"],
        "summary": row["summary"],
        "attrs": _json_object(row["attrs"]),
    }


def _step(row: Any) -> dict[str, Any]:
    return {
        "id": row["id"],
        "task_id": row["task_id"],
        "sub_task_id": row["sub_task_id"],
        "step_id": row["step_id"],
        "attempt": row["attempt"],
        "dispatch_seq": row["dispatch_seq"],
        "stage": row["stage"],
        "action": row["action"],
        "status": row["status"],
        "dispatched_at": _iso(row["dispatched_at"]),
        "started_at": _iso(row["started_at"]),
        "finished_at": _iso(row["finished_at"]),
        "duration_ms": row["duration_ms"],
        "first_event_id": row["first_event_id"],
        "last_event_id": row["last_event_id"],
    }


@router.get("/tasks")
async def recent_tasks(
    request: Request,
    q: str | None = Query(default=None, min_length=1, max_length=200),
    limit: int = Query(default=20, ge=1, le=100),
    _actor: str = Depends(require_token),
) -> dict[str, Any]:
    """Return recent trace roots for the query page and lightweight task pickers."""
    pattern = q.strip() if q else None
    rows = await request.app.state.pool.fetch(
        """
        SELECT task_id,
               count(*) AS steps,
               count(DISTINCT sub_task_id) AS subtasks,
               min(dispatched_at) AS first_ts,
               max(finished_at) AS last_ts,
               (array_agg(status ORDER BY updated_at DESC))[1] AS status,
               max(updated_at) AS updated_at
        FROM trace_steps
        WHERE ($1::text IS NULL OR task_id ILIKE '%' || $1 || '%')
        GROUP BY task_id
        ORDER BY max(updated_at) DESC, task_id
        LIMIT $2
        """,
        pattern,
        limit,
    )
    return {
        "items": [
            {
                "task_id": row["task_id"],
                "steps": row["steps"],
                "subtasks": row["subtasks"],
                "first_ts": _iso(row["first_ts"]),
                "last_ts": _iso(row["last_ts"]),
                "status": row["status"],
                "updated_at": _iso(row["updated_at"]),
            }
            for row in rows
        ],
        "count": len(rows),
    }


@router.get("/tasks/{task_id}/timeline")
async def task_timeline(
    task_id: str,
    request: Request,
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=200, ge=1, le=1000),
    _actor: str = Depends(require_token),
) -> dict:
    async with request.app.state.pool.acquire() as connection:
        header = await connection.fetchrow(
            "SELECT count(*) AS steps, count(DISTINCT sub_task_id) AS subtasks, "
            "min(dispatched_at) AS first_ts, max(finished_at) AS last_ts "
            "FROM trace_steps WHERE task_id=$1 OR starts_with(task_id, $1 || '_')",
            task_id,
        )
        if header["steps"] == 0:
            raise HTTPException(404, "task not found")
        rows = await connection.fetch(
            "SELECT * FROM trace_steps WHERE (task_id=$1 OR starts_with(task_id, $1 || '_')) "
            "AND id>$2 ORDER BY dispatch_seq NULLS LAST, id LIMIT $3",
            task_id,
            after_id,
            limit,
        )
        subtasks = await connection.fetch(
            "SELECT task_id, sub_task_id, count(*) AS steps, "
            "min(dispatch_seq) AS first_dispatch_seq, "
            "(array_agg(status ORDER BY updated_at DESC))[1] AS latest_status "
            "FROM trace_steps WHERE (task_id=$1 OR starts_with(task_id, $1 || '_')) "
            "AND (sub_task_id IS NOT NULL OR task_id<>$1) "
            "GROUP BY task_id, sub_task_id "
            "ORDER BY min(dispatch_seq) NULLS LAST, task_id, sub_task_id",
            task_id,
        )
        task_ids = await connection.fetch(
            "SELECT DISTINCT task_id FROM trace_steps "
            "WHERE task_id=$1 OR starts_with(task_id, $1 || '_') ORDER BY task_id",
            task_id,
        )
    return {
        "task_id": task_id,
        "steps": header["steps"],
        "task_ids": [row["task_id"] for row in task_ids],
        "subtasks": [dict(row) for row in subtasks],
        "first_ts": _iso(header["first_ts"]),
        "last_ts": _iso(header["last_ts"]),
        "timeline": [_step(row) for row in rows],
        "next_after_id": rows[-1]["id"] if rows else after_id,
    }


@router.get("/subtasks/{sub_task_id}/timeline")
async def subtask_timeline(
    sub_task_id: str,
    request: Request,
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=200, ge=1, le=1000),
    _actor: str = Depends(require_token),
) -> dict:
    async with request.app.state.pool.acquire() as connection:
        rows = await connection.fetch(
            "SELECT * FROM trace_steps WHERE sub_task_id=$1 AND id>$2 "
            "ORDER BY dispatch_seq NULLS LAST, id LIMIT $3",
            sub_task_id,
            after_id,
            limit,
        )
    if not rows:
        raise HTTPException(404, "subtask not found")
    return {
        "task_id": rows[0]["task_id"],
        "sub_task_id": sub_task_id,
        "timeline": [_step(row) for row in rows],
        "next_after_id": rows[-1]["id"] if rows else after_id,
    }


@router.get("/tasks/{task_id}/events")
async def task_events(
    task_id: str,
    request: Request,
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=1000),
    _actor: str = Depends(require_token),
) -> dict:
    return await _list_events(request, "task_id", task_id, after_id, limit)


@router.get("/subtasks/{sub_task_id}/events")
async def subtask_events(
    sub_task_id: str,
    request: Request,
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=1000),
    _actor: str = Depends(require_token),
) -> dict:
    return await _list_events(request, "sub_task_id", sub_task_id, after_id, limit)


async def _list_events(
    request: Request, key: str, value: str, after_id: int, limit: int
) -> dict:
    if key == "task_id":
        rows = await request.app.state.pool.fetch(
            "SELECT * FROM trace_events WHERE task_id=$1 AND id>$2 ORDER BY id LIMIT $3",
            value,
            after_id,
            limit,
        )
    else:
        rows = await request.app.state.pool.fetch(
            "SELECT * FROM trace_events WHERE sub_task_id=$1 AND id>$2 ORDER BY id LIMIT $3",
            value,
            after_id,
            limit,
        )
    next_cursor = rows[-1]["id"] if rows else after_id
    return {"events": [_event(row) for row in rows], "next_after_id": next_cursor}


@router.get("/tasks/{task_id}/steps/{step_id}/{attempt}/agent")
async def task_step_agent_events(
    task_id: str,
    request: Request,
    step_id: str,
    attempt: int,
    after_agent_seq: int | None = Query(default=None, ge=0),
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=500, ge=1, le=2000),
    _actor: str = Depends(require_token),
) -> dict:
    return await _step_agent_events(
        request, "task_id", task_id, step_id, attempt, after_agent_seq, after_id, limit
    )


@router.get("/subtasks/{sub_task_id}/steps/{step_id}/{attempt}/agent")
async def subtask_step_agent_events(
    sub_task_id: str,
    request: Request,
    step_id: str,
    attempt: int,
    after_agent_seq: int | None = Query(default=None, ge=0),
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=500, ge=1, le=2000),
    _actor: str = Depends(require_token),
) -> dict:
    return await _step_agent_events(
        request,
        "sub_task_id",
        sub_task_id,
        step_id,
        attempt,
        after_agent_seq,
        after_id,
        limit,
    )


async def _step_agent_events(
    request: Request,
    key: str,
    value: str,
    step_id: str,
    attempt: int,
    after_agent_seq: int | None,
    after_id: int,
    limit: int,
) -> dict:
    base = (
        f"SELECT * FROM trace_events WHERE {key}=$1 AND step_id=$2 AND attempt=$3 "
        "AND source='agent' "
    )
    if after_agent_seq is not None:
        rows = await request.app.state.pool.fetch(
            base
            + "AND (agent_seq>$4 OR (agent_seq=$4 AND id>$5) OR agent_seq IS NULL) "
            "ORDER BY agent_seq NULLS LAST, id LIMIT $6",
            value,
            step_id,
            attempt,
            after_agent_seq,
            after_id,
            limit,
        )
    elif after_id:
        rows = await request.app.state.pool.fetch(
            base
            + "AND id>$4 ORDER BY agent_seq NULLS LAST, id LIMIT $5",
            value,
            step_id,
            attempt,
            after_id,
            limit,
        )
    else:
        rows = await request.app.state.pool.fetch(
            base + "ORDER BY agent_seq NULLS LAST, id LIMIT $4",
            value,
            step_id,
            attempt,
            limit,
        )
    if not rows:
        raise HTTPException(404, "step trace not found")
    return {
        "events": [_event(row) for row in rows],
        "next_after_agent_seq": rows[-1]["agent_seq"],
        "next_after_id": rows[-1]["id"],
    }
