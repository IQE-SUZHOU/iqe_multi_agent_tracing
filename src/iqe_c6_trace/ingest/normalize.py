import json
from datetime import UTC, datetime
from typing import Any

from ..models import TraceEvent, task_fields


def parse_time(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, tz=UTC)
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    return None


def normalize_bus_message(routing_key: str, payload: dict[str, Any]) -> TraceEvent:
    envelope = payload.get("orchestrator", payload)
    if not isinstance(envelope, dict):
        raise ValueError("message envelope must be an object")
    task_id, sub_task_id = task_fields(envelope)
    body = payload.get("agent", payload.get("payload", {}))
    if not isinstance(body, dict):
        body = {}
    parts = routing_key.split(".")
    transport = parts[1] if len(parts) > 1 else "event"
    stage = envelope.get("stage") or body.get("stage") or (parts[2] if len(parts) > 2 else None)
    action = envelope.get("action") or body.get("action")
    status = body.get("status") or envelope.get("status")
    if transport == "result" and len(parts) > 3:
        status = status or parts[-1]
    if transport == "cmd":
        kind = "step.dispatched"
    elif transport == "result":
        kind = (
            "step.completed"
            if not status or str(status) in ("ok", "success", "completed")
            else "step.failed"
        )
    else:
        # 事件消息的 kind 就是事件本身；task 生命周期状态（如 closed）不代表步骤失败
        kind = str(body.get("event") or envelope.get("event") or "orchestrator.event")
    step_id = envelope.get("step_id") or body.get("step_id")
    attempt = envelope.get("attempt") or body.get("attempt")
    msg_id = envelope.get("msg_id") or payload.get("msg_id")
    data_source = envelope.get("data_source") or envelope.get("produced_by")
    attrs: dict[str, Any] = {"routing_key": routing_key}
    output = body.get("output")
    if isinstance(output, dict):
        attrs["output_keys"] = sorted(output)
    error = body.get("error")
    if isinstance(error, dict):
        attrs["error_code"] = error.get("code")
    dedupe_key = f"bus:{msg_id}" if msg_id else (
        f"bus:{task_id}:{sub_task_id or ''}:{step_id or ''}:{attempt or 0}:{kind}"
    )
    return TraceEvent(
        task_id=task_id,
        sub_task_id=sub_task_id,
        stage=str(stage) if stage else None,
        action=str(action) if action else None,
        step_id=str(step_id) if step_id else None,
        attempt=int(attempt) if attempt is not None else None,
        kind=kind,
        source="orchestrator" if transport in ("cmd", "event") else "agent",
        channel="amqp",
        data_source=str(data_source) if data_source else None,
        dispatch_seq=_optional_int(envelope.get("dispatch_seq")),
        status=str(status) if status else ("dispatched" if transport == "cmd" else None),
        duration_ms=_optional_int(body.get("duration_ms")),
        ts_agent=parse_time(envelope.get("produced_at") or payload.get("produced_at")),
        msg_id=str(msg_id) if msg_id else None,
        attrs=attrs,
        dedupe_key=dedupe_key,
    )


def normalize_otlp(payload: dict[str, Any]) -> list[TraceEvent]:
    events, _ = normalize_otlp_batch(payload)
    return events


def normalize_otlp_batch(payload: dict[str, Any]) -> tuple[list[TraceEvent], int]:
    events: list[TraceEvent] = []
    rejected = 0
    for resource_group in payload.get("resourceSpans", []):
        resource_attrs = _attributes(resource_group.get("resource", {}).get("attributes", []))
        for scope_group in resource_group.get("scopeSpans", []):
            for span in scope_group.get("spans", []):
                attrs = {**resource_attrs, **_attributes(span.get("attributes", []))}
                task_id = attrs.get("c6.task_id") or attrs.get("task_id")
                if not task_id:
                    rejected += 1
                    continue
                kind = str(attrs.get("c6.kind") or span.get("name") or "span")
                sub_task_id = attrs.get("c6.sub_task_id")
                step_id = attrs.get("c6.step_id")
                attempt = _optional_int(attrs.get("c6.attempt"))
                agent_seq = _optional_int(attrs.get("c6.agent_seq"))
                span_id = span.get("spanId", "")
                trace_id = span.get("traceId", "")
                dedupe_tail = agent_seq if agent_seq is not None else span_id or trace_id + kind
                dedupe_key = (
                    f"otlp:{task_id}:{sub_task_id or ''}:{step_id or ''}:"
                    f"{attempt or 0}:{dedupe_tail}"
                )
                clean_attrs = _sanitize_attributes(attrs)
                start = span.get("startTimeUnixNano")
                timestamp = (
                    datetime.fromtimestamp(int(start) / 1_000_000_000, tz=UTC)
                    if start
                    else None
                )
                events.append(
                    TraceEvent(
                        task_id=str(task_id),
                        sub_task_id=str(sub_task_id) if sub_task_id else None,
                        stage=_string(attrs.get("c6.stage")),
                        action=_string(attrs.get("c6.action")),
                        step_id=_string(step_id),
                        attempt=attempt,
                        kind=kind,
                        source=str(attrs.get("c6.source") or "agent"),
                        channel="otlp",
                        data_source=_string(attrs.get("c6.data_source")),
                        dispatch_seq=_optional_int(attrs.get("c6.dispatch_seq")),
                        agent_seq=agent_seq,
                        status=_string(attrs.get("c6.status")),
                        duration_ms=_optional_int(attrs.get("c6.duration_ms")),
                        ts_agent=timestamp,
                        content_ref=_string(attrs.get("c6.content_ref")),
                        content_len=_optional_int(attrs.get("c6.content_len")),
                        summary=_bounded_string(attrs.get("c6.summary"), 2048),
                        msg_id=span_id or None,
                        attrs=clean_attrs,
                        dedupe_key=dedupe_key,
                    )
                )
    return events, rejected


def _sanitize_attributes(attrs: dict[str, Any]) -> dict[str, Any]:
    content_fields = ("prompt", "completion", "response", "tool.arguments", "tool.result")
    clean: dict[str, Any] = {}
    for key, value in attrs.items():
        lower_key = key.lower()
        if key == "c6.summary" or any(field in lower_key for field in content_fields):
            continue
        if isinstance(value, str):
            clean[key] = value[:2048]
        elif isinstance(value, list):
            clean[key] = [
                item[:512] if isinstance(item, str) else item for item in value[:100]
            ]
        else:
            clean[key] = value
    if len(json.dumps(clean, default=str)) <= 32 * 1024:
        return clean
    return {
        key: value
        for key, value in clean.items()
        if key.startswith("c6.") or key in ("gen_ai.tool.name", "gen_ai.tool.call.id")
    }


def _attributes(items: list[dict[str, Any]]) -> dict[str, Any]:
    attrs: dict[str, Any] = {}
    for item in items:
        value = item.get("value", {})
        if "stringValue" in value:
            attrs[item["key"]] = value["stringValue"]
        elif "intValue" in value:
            attrs[item["key"]] = int(value["intValue"])
        elif "doubleValue" in value:
            attrs[item["key"]] = value["doubleValue"]
        elif "boolValue" in value:
            attrs[item["key"]] = value["boolValue"]
        elif "arrayValue" in value:
            attrs[item["key"]] = [_any_value(v) for v in value["arrayValue"].get("values", [])]
        elif "kvlistValue" in value:
            attrs[item["key"]] = _attributes(value["kvlistValue"].get("values", []))
    return attrs


def _any_value(value: dict[str, Any]) -> Any:
    return next(iter(value.values()), None)


def _optional_int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _string(value: Any) -> str | None:
    return str(value) if value is not None else None


def _bounded_string(value: Any, limit: int) -> str | None:
    text = _string(value)
    return text[:limit] if text is not None else None
