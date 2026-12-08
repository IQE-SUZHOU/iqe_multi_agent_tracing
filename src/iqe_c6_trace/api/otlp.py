import json
import logging
import zlib

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse

from ..auth import require_token
from ..ingest.normalize import normalize_otlp_batch
from ..ingest.store import insert_events
from .body import read_limited_body

router = APIRouter(tags=["otlp"])
logger = logging.getLogger(__name__)


@router.post("/v1/traces")
async def receive_traces(request: Request, _actor: str = Depends(require_token)) -> JSONResponse:
    max_bytes = request.app.state.settings.otlp_max_bytes
    declared_length = request.headers.get("content-length")
    if declared_length and int(declared_length) > max_bytes:
        raise HTTPException(413, "OTLP request exceeds configured maximum size")
    body = await read_limited_body(request, max_bytes)
    try:
        body = decode_request_body(
            body, request.headers.get("content-encoding", "identity"), max_bytes
        )
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except OverflowError as exc:
        raise HTTPException(413, str(exc)) from exc
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(400, "invalid OTLP JSON payload") from exc
    if not isinstance(payload, dict):
        raise HTTPException(400, "OTLP payload must be an object")
    events, rejected = normalize_otlp_batch(payload)
    if not events:
        if rejected:
            return JSONResponse(
                {
                    "partialSuccess": {
                        "rejectedSpans": str(rejected),
                        "errorMessage": "spans missing c6.task_id",
                    }
                }
            )
        shape = _payload_shape(payload)
        logger.warning("OTLP request contained no recognized spans; payload shape=%s", shape)
        raise HTTPException(
            400,
            {"message": "no valid spans with task identifiers were found", "shape": shape},
        )
    await insert_events(request.app.state.pool, events)
    partial_success: dict[str, str] = {}
    if rejected:
        partial_success = {
            "rejectedSpans": str(rejected),
            "errorMessage": "spans missing c6.task_id",
        }
    return JSONResponse({"partialSuccess": partial_success})


def decode_request_body(body: bytes, content_encoding: str, max_bytes: int) -> bytes:
    if len(body) > max_bytes:
        raise OverflowError("OTLP request exceeds configured maximum size")
    encoding = content_encoding.lower()
    if encoding in ("", "identity"):
        return body
    if encoding != "gzip":
        raise ValueError(f"unsupported content encoding: {encoding}")
    try:
        decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
        decoded = decoder.decompress(body, max_bytes + 1)
    except zlib.error as exc:
        raise ValueError("invalid gzip-compressed OTLP payload") from exc
    if len(decoded) > max_bytes or decoder.unconsumed_tail or not decoder.eof:
        raise OverflowError("decompressed OTLP request exceeds configured maximum size")
    return decoded


def _payload_shape(payload: dict) -> dict:
    groups = payload.get("resourceSpans") or payload.get("resource_spans") or []
    if not isinstance(groups, list):
        return {"top_level": list(payload), "resource_spans_type": type(groups).__name__}
    summary = []
    for group in groups[:2]:
        scopes = group.get("scopeSpans") or group.get("scope_spans") or []
        span_shapes = []
        for scope in scopes[:2] if isinstance(scopes, list) else []:
            spans = scope.get("spans", [])
            span_shapes.extend(
                {
                    "keys": list(span),
                    "attribute_keys": [
                        item.get("key") for item in span.get("attributes", [])[:20]
                    ]
                    if isinstance(span.get("attributes"), list)
                    else None,
                }
                for span in spans[:2]
            )
        resource = group.get("resource", {})
        summary.append(
            {
                "group_keys": list(group),
                "resource_attribute_keys": [
                    item.get("key") for item in resource.get("attributes", [])[:20]
                ]
                if isinstance(resource.get("attributes"), list)
                else None,
                "spans": span_shapes,
            }
        )
    return {"top_level": list(payload), "resource_groups": summary}
