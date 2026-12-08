import re

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from fastapi.responses import Response

from ..auth import require_token
from ..ingest.store import put_content
from .body import read_limited_body

router = APIRouter(prefix="/api/v1/content", tags=["content"])
_CONTENT_ID = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}(?:\.[0-9]+)?$")


@router.put("/{content_id}")
async def upload_content(
    content_id: str,
    request: Request,
    _actor: str = Depends(require_token),
    x_c6_task_id: str | None = Header(default=None),
    x_c6_sub_task_id: str | None = Header(default=None),
    x_c6_step_id: str | None = Header(default=None),
    x_c6_attempt: int | None = Header(default=None),
    x_c6_kind: str = Header(default="content"),
) -> dict:
    if not _CONTENT_ID.fullmatch(content_id):
        raise HTTPException(400, "content_id must be a ULID, optionally followed by .<part>")
    params = request.query_params
    task_id = params.get("task_id") or x_c6_task_id
    if not task_id:
        raise HTTPException(400, "task_id is required")
    body = await read_limited_body(request, request.app.state.settings.content_max_bytes)
    try:
        body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise HTTPException(415, "content must be UTF-8") from exc
    try:
        status, digest = await put_content(
            request.app.state.pool,
            content_id=content_id,
            task_id=task_id,
            sub_task_id=params.get("sub_task_id") or x_c6_sub_task_id,
            step_id=params.get("step_id") or x_c6_step_id,
            attempt=int(params["attempt"]) if params.get("attempt") else x_c6_attempt,
            kind=params.get("kind") or x_c6_kind,
            media_type=request.headers.get("content-type", "text/plain").split(";", 1)[0],
            body=body,
        )
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"content_id": content_id, "status": status, "sha256": digest, "size_bytes": len(body)}


@router.get("/{content_id}")
async def download_content(
    content_id: str,
    request: Request,
    _actor: str = Depends(require_token),
    range_header: str | None = Header(default=None, alias="Range"),
) -> Response:
    async with request.app.state.pool.acquire() as connection:
        row = await connection.fetchrow(
            "SELECT media_type, sha256, size_bytes, body FROM trace_contents WHERE content_id=$1",
            content_id,
        )
    if row is None:
        raise HTTPException(404, "content not found")
    body = bytes(row["body"])
    headers = {"X-Content-Sha256": row["sha256"], "Accept-Ranges": "bytes"}
    if range_header:
        start, end = _parse_range(range_header, len(body))
        headers["Content-Range"] = f"bytes {start}-{end}/{len(body)}"
        return Response(
            body[start : end + 1],
            status_code=206,
            media_type=row["media_type"],
            headers=headers,
        )
    return Response(body, media_type=row["media_type"], headers=headers)


def _parse_range(header: str, size: int) -> tuple[int, int]:
    if not header.startswith("bytes="):
        raise HTTPException(416, "unsupported Range unit")
    start_raw, _, end_raw = header[6:].split(",", 1)[0].strip().partition("-")
    try:
        if start_raw:
            start = int(start_raw)
            end = int(end_raw) if end_raw else size - 1
        else:
            length = int(end_raw)
            start, end = max(size - length, 0), size - 1
    except ValueError as exc:
        raise HTTPException(416, "invalid byte range") from exc
    if start < 0 or start >= size or end < start:
        raise HTTPException(416, "range not satisfiable")
    return start, min(end, size - 1)
