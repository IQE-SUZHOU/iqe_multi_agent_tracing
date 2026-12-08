"""Reusable C6 step-trace reporting for Agent worker integrations.

A worker builds a :class:`StepTraceSession` from the command envelope, records
events while the runtime executes, persists the session to a local outbox
before the business receipt is published, and sends it after the RabbitMQ
publish confirm. Sending uploads content first and then one OTLP batch, so a
retry only re-sends idempotent parts: ``PUT /api/v1/content`` dedupes by
``content_id`` + SHA-256 and C6 dedupes spans by ``agent_seq``.
"""

import base64
import json
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_SUMMARY_LIMIT = 2048


class TraceSendError(RuntimeError):
    """Raised when C6 or the Collector rejects a content upload or OTLP batch."""


def new_ulid(timestamp_ms: int | None = None) -> str:
    """Return a 26-character uppercase Crockford ULID."""
    stamp = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
    value = (stamp << 80) | secrets.randbits(80)
    return "".join(_CROCKFORD[(value >> shift) & 31] for shift in range(125, -1, -5))


@dataclass(frozen=True)
class StepContext:
    task_id: str
    step_id: str
    attempt: int
    stage: str | None = None
    action: str | None = None
    sub_task_id: str | None = None


@dataclass
class TraceContent:
    content_id: str
    kind: str
    body: bytes
    media_type: str = "application/json"


@dataclass
class SpanEvent:
    kind: str
    time_ns: int
    span_id: str
    agent_seq: int
    status: str | None = None
    duration_ms: int | None = None
    summary: str | None = None
    content: TraceContent | None = None
    attributes: dict[str, Any] = field(default_factory=dict)


@dataclass
class StepTraceSession:
    """Accumulates one step-attempt batch and serializes it to OTLP JSON."""

    context: StepContext
    data_source: str = "adapter"
    trace_id: str = field(default_factory=lambda: secrets.token_hex(16))
    events: list[SpanEvent] = field(default_factory=list)
    _agent_seq: int = 0
    _started_ns: int | None = None

    def start(self, time_ns: int | None = None) -> SpanEvent:
        self._started_ns = time_ns if time_ns is not None else time.time_ns()
        return self._emit("step_started", self._started_ns)

    def record_context(
        self,
        payload: Any,
        *,
        summary: str | None = None,
        time_ns: int | None = None,
    ) -> SpanEvent:
        if isinstance(payload, str):
            content = TraceContent(new_ulid(), "context", payload.encode("utf-8"), "text/plain")
        else:
            body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            content = TraceContent(new_ulid(), "context", body)
        return self._emit(
            "context", time_ns or time.time_ns(), summary=summary, content=content
        )

    def tool_call(
        self,
        name: str,
        call_id: str,
        *,
        arguments: Any = None,
        time_ns: int | None = None,
    ) -> SpanEvent:
        content = None
        if arguments is not None:
            body = json.dumps(
                {"tool": name, "call_id": call_id, "arguments": arguments},
                ensure_ascii=False,
                default=str,
            ).encode("utf-8")
            content = TraceContent(new_ulid(), "tool_call", body)
        return self._emit(
            "tool_call",
            time_ns or time.time_ns(),
            content=content,
            attributes={"gen_ai.tool.name": name, "gen_ai.tool.call.id": call_id},
        )

    def tool_result(
        self,
        name: str,
        call_id: str,
        *,
        status: str | None = None,
        duration_ms: int | None = None,
        result: Any = None,
        is_error: bool = False,
        time_ns: int | None = None,
    ) -> SpanEvent:
        content = None
        if result is not None:
            body = json.dumps(
                {
                    "tool": name,
                    "call_id": call_id,
                    "status": status,
                    "duration_ms": duration_ms,
                    "is_error": is_error,
                    "result": result,
                },
                ensure_ascii=False,
                default=str,
            ).encode("utf-8")
            content = TraceContent(new_ulid(), "tool_result", body)
        return self._emit(
            "tool_result",
            time_ns or time.time_ns(),
            status=status,
            duration_ms=duration_ms,
            content=content,
            attributes={"gen_ai.tool.name": name, "gen_ai.tool.call.id": call_id},
        )

    def decision(self, summary: str, *, time_ns: int | None = None) -> SpanEvent:
        return self._emit("decision", time_ns or time.time_ns(), summary=summary)

    def finish(
        self,
        status: str,
        *,
        duration_ms: int | None = None,
        time_ns: int | None = None,
    ) -> SpanEvent:
        now = time_ns if time_ns is not None else time.time_ns()
        if duration_ms is None and self._started_ns is not None:
            duration_ms = max(0, (now - self._started_ns) // 1_000_000)
        return self._emit("step_finished", now, status=status, duration_ms=duration_ms)

    def _emit(
        self,
        kind: str,
        time_ns: int,
        *,
        status: str | None = None,
        duration_ms: int | None = None,
        summary: str | None = None,
        content: TraceContent | None = None,
        attributes: dict[str, Any] | None = None,
    ) -> SpanEvent:
        self._agent_seq += 1
        event = SpanEvent(
            kind=kind,
            time_ns=time_ns,
            span_id=secrets.token_hex(8),
            agent_seq=self._agent_seq,
            status=status,
            duration_ms=duration_ms,
            summary=summary[:_SUMMARY_LIMIT] if summary else None,
            content=content,
            attributes=dict(attributes or {}),
        )
        self.events.append(event)
        return event

    def otlp_payload(self) -> dict[str, Any]:
        spans = []
        for event in self.events:
            attrs: dict[str, Any] = {
                "c6.task_id": self.context.task_id,
                "c6.attempt": self.context.attempt,
                "c6.step_id": self.context.step_id,
                "c6.kind": event.kind,
                "c6.agent_seq": event.agent_seq,
                "c6.source": "agent",
                "c6.data_source": self.data_source,
            }
            if self.context.sub_task_id:
                attrs["c6.sub_task_id"] = self.context.sub_task_id
            if self.context.stage:
                attrs["c6.stage"] = self.context.stage
            if self.context.action:
                attrs["c6.action"] = self.context.action
            if event.status is not None:
                attrs["c6.status"] = event.status
            if event.duration_ms is not None:
                attrs["c6.duration_ms"] = event.duration_ms
            if event.summary:
                attrs["c6.summary"] = event.summary
            if event.content:
                attrs["c6.content_ref"] = event.content.content_id
                attrs["c6.content_len"] = len(event.content.body)
            attrs.update(event.attributes)
            spans.append(
                {
                    "traceId": self.trace_id,
                    "spanId": event.span_id,
                    "name": event.kind,
                    "startTimeUnixNano": str(event.time_ns),
                    "endTimeUnixNano": str(event.time_ns),
                    "attributes": [_attribute(key, value) for key, value in attrs.items()],
                }
            )
        return {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [_attribute("service.name", "c6-agent-adapter")]
                    },
                    "scopeSpans": [{"scope": {"name": "c6.trace"}, "spans": spans}],
                }
            ]
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": 1,
            "context": {
                "task_id": self.context.task_id,
                "step_id": self.context.step_id,
                "attempt": self.context.attempt,
                "stage": self.context.stage,
                "action": self.context.action,
                "sub_task_id": self.context.sub_task_id,
            },
            "data_source": self.data_source,
            "trace_id": self.trace_id,
            "started_ns": self._started_ns,
            "events": [
                {
                    "kind": event.kind,
                    "time_ns": event.time_ns,
                    "span_id": event.span_id,
                    "agent_seq": event.agent_seq,
                    "status": event.status,
                    "duration_ms": event.duration_ms,
                    "summary": event.summary,
                    "attributes": event.attributes,
                    "content": (
                        {
                            "content_id": event.content.content_id,
                            "kind": event.content.kind,
                            "media_type": event.content.media_type,
                            "body_b64": base64.b64encode(event.content.body).decode("ascii"),
                        }
                        if event.content
                        else None
                    ),
                }
                for event in self.events
            ],
            "agent_seq": self._agent_seq,
        }

    def save(self, path: str | Path) -> Path:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(target.suffix + ".tmp")
        tmp.write_text(json.dumps(self.to_dict(), ensure_ascii=False), encoding="utf-8")
        tmp.replace(target)
        return target

    @classmethod
    def load(cls, path: str | Path) -> "StepTraceSession":
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        payload = data["context"]
        session = cls(
            context=StepContext(
                task_id=payload["task_id"],
                step_id=payload["step_id"],
                attempt=int(payload["attempt"]),
                stage=payload.get("stage"),
                action=payload.get("action"),
                sub_task_id=payload.get("sub_task_id"),
            ),
            data_source=data.get("data_source", "adapter"),
            trace_id=data["trace_id"],
        )
        session._started_ns = data.get("started_ns")
        session._agent_seq = int(data.get("agent_seq", 0))
        for item in data.get("events", []):
            content = item.get("content")
            session.events.append(
                SpanEvent(
                    kind=item["kind"],
                    time_ns=int(item["time_ns"]),
                    span_id=item["span_id"],
                    agent_seq=int(item["agent_seq"]),
                    status=item.get("status"),
                    duration_ms=item.get("duration_ms"),
                    summary=item.get("summary"),
                    attributes=item.get("attributes") or {},
                    content=(
                        TraceContent(
                            content_id=content["content_id"],
                            kind=content["kind"],
                            media_type=content.get("media_type", "application/json"),
                            body=base64.b64decode(content["body_b64"]),
                        )
                        if content
                        else None
                    ),
                )
            )
        return session

    def send(self, client: "C6Client") -> None:
        """Upload contents, then post one OTLP batch (call after publish confirm)."""
        for event in self.events:
            if event.content:
                client.put_content(self.context, event.content)
        client.send_otlp(self.otlp_payload())


class C6Client:
    """Minimal stdlib client for the C6 content, OTLP and query endpoints."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        collector_url: str | None = None,
        timeout: float = 10.0,
    ) -> None:
        if not token:
            raise ValueError("C6 bearer token is required")
        self.base_url = base_url.rstrip("/")
        self.collector_url = (collector_url or f"{self.base_url}/v1/traces").rstrip("/")
        self.token = token
        self.timeout = timeout

    def put_content(self, context: StepContext, content: TraceContent) -> dict[str, Any]:
        headers = {
            "Content-Type": content.media_type,
            "X-C6-Task-Id": context.task_id,
            "X-C6-Step-Id": context.step_id,
            "X-C6-Attempt": str(context.attempt),
            "X-C6-Kind": content.kind,
        }
        if context.sub_task_id:
            headers["X-C6-Sub-Task-Id"] = context.sub_task_id
        _, body = self._request(
            "PUT",
            f"{self.base_url}/api/v1/content/{content.content_id}",
            data=content.body,
            headers=headers,
        )
        return json.loads(body or b"{}")

    def send_otlp(self, payload: dict[str, Any]) -> dict[str, Any]:
        _, body = self._request(
            "POST",
            self.collector_url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        result = json.loads(body or b"{}")
        rejected = int(result.get("partialSuccess", {}).get("rejectedSpans", 0) or 0)
        if rejected:
            message = result.get("partialSuccess", {}).get("errorMessage", "")
            raise TraceSendError(f"collector rejected {rejected} spans: {message}")
        return result

    def get_json(self, path: str) -> dict[str, Any]:
        _, body = self._request("GET", f"{self.base_url}{path}")
        return json.loads(body or b"{}")

    def timeline(self, task_id: str, limit: int = 1000) -> dict[str, Any]:
        return self.get_json(f"/api/v1/tasks/{quote(task_id)}/timeline?limit={limit}")

    def step_events(self, task_id: str, step_id: str, attempt: int, limit: int = 2000) -> dict:
        return self.get_json(
            f"/api/v1/tasks/{quote(task_id)}/steps/{quote(step_id)}/{attempt}/agent"
            f"?limit={limit}"
        )

    def content(self, content_id: str) -> bytes:
        _, body = self._request(
            "GET", f"{self.base_url}/api/v1/content/{quote(content_id)}"
        )
        return body

    def _request(
        self,
        method: str,
        url: str,
        *,
        data: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, bytes]:
        request = Request(
            url,
            method=method,
            data=data,
            headers={"Authorization": f"Bearer {self.token}", **(headers or {})},
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                return response.status, response.read()
        except HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:500]
            raise TraceSendError(f"{method} {url} -> HTTP {exc.code}: {detail}") from exc
        except URLError as exc:
            raise TraceSendError(f"{method} {url} failed: {exc.reason}") from exc


def _attribute(key: str, value: Any) -> dict[str, Any]:
    if isinstance(value, bool):
        return {"key": key, "value": {"boolValue": value}}
    if isinstance(value, int):
        return {"key": key, "value": {"intValue": str(value)}}
    return {"key": key, "value": {"stringValue": str(value)}}
