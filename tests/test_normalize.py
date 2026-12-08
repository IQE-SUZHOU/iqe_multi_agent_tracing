from iqe_c6_trace.api.otlp import decode_request_body
from iqe_c6_trace.ingest.normalize import (
    normalize_bus_message,
    normalize_otlp,
    normalize_otlp_batch,
)


def test_normalize_current_flat_orchestrator_command() -> None:
    event = normalize_bus_message(
        "ci.cmd.triage.classify",
        {
            "msg_id": "cmd-1",
            "msg_type": "command",
            "run_id": "run-1",
            "case_id": "case-1",
            "stage": "triage",
            "step_id": "t1",
            "attempt": 2,
            "payload": {"mode": "classify"},
        },
    )
    assert event.task_id == "run-1"
    assert event.sub_task_id == "case-1"
    assert event.step_id == "t1"
    assert event.attempt == 2
    assert event.kind == "step.dispatched"
    assert event.source == "orchestrator"
    assert event.dedupe_key == "bus:cmd-1"


def test_normalize_flat_result_uses_body_status() -> None:
    event = normalize_bus_message(
        "ci.result.triage.classify",
        {
            "msg_id": "result-1",
            "run_id": "run-1",
            "case_id": "case-1",
            "stage": "triage",
            "step_id": "t1",
            "attempt": 1,
            "payload": {"status": "ok", "duration_ms": 240},
        },
    )
    assert event.kind == "step.completed"
    assert event.status == "ok"
    assert event.duration_ms == 240


def test_normalize_result_failure_status_maps_to_step_failed() -> None:
    event = normalize_bus_message(
        "ci.result.triage.classify",
        {
            "msg_id": "result-2",
            "run_id": "run-1",
            "step_id": "t1",
            "attempt": 2,
            "payload": {"status": "retryable", "error": {"code": "timeout"}},
        },
    )
    assert event.kind == "step.failed"
    assert event.status == "retryable"


def test_lifecycle_closed_event_keeps_event_kind() -> None:
    event = normalize_bus_message(
        "ci.event.task.closed",
        {
            "msg_id": "closed-1",
            "msg_type": "event",
            "correlation_id": "task-1",
            "payload": {"event": "ci.event.task.closed", "status": "closed"},
        },
    )
    assert event.task_id == "task-1"
    assert event.kind == "ci.event.task.closed"
    assert event.status == "closed"


def test_normalize_nested_task_envelope() -> None:
    event = normalize_bus_message(
        "ci.result.monitor.ok",
        {
            "orchestrator": {
                "msg_id": "monitor-result",
                "task_id": "T100",
                "sub_task_id": None,
                "step_id": "monitor",
                "attempt": 1,
            },
            "agent": {"status": "ok"},
        },
    )
    assert event.task_id == "T100"
    assert event.sub_task_id is None
    assert event.source == "agent"


def test_normalize_otlp_json_attributes_and_order() -> None:
    events = normalize_otlp(
        {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [
                            {"key": "c6.task_id", "value": {"stringValue": "T100"}},
                            {"key": "c6.sub_task_id", "value": {"stringValue": "T100_001"}},
                            {"key": "c6.step_id", "value": {"stringValue": "t1"}},
                            {"key": "c6.attempt", "value": {"intValue": "1"}},
                        ]
                    },
                    "scopeSpans": [
                        {
                            "spans": [
                                {
                                    "name": "tool_result",
                                    "spanId": "0012",
                                    "startTimeUnixNano": "1764830401000000000",
                                    "attributes": [
                                        {"key": "c6.kind", "value": {"stringValue": "tool_result"}},
                                        {"key": "c6.agent_seq", "value": {"intValue": "4"}},
                                        {
                                            "key": "c6.content_ref",
                                            "value": {"stringValue": "content-1"},
                                        },
                                    ],
                                }
                            ]
                        }
                    ],
                }
            ]
        }
    )
    assert len(events) == 1
    assert events[0].task_id == "T100"
    assert events[0].agent_seq == 4
    assert events[0].content_ref == "content-1"
    assert events[0].kind == "tool_result"


def test_otlp_batch_reports_spans_without_task_id() -> None:
    events, rejected = normalize_otlp_batch(
        {
            "resourceSpans": [
                {
                    "scopeSpans": [
                        {
                            "spans": [
                                {"name": "unscoped", "spanId": "01"},
                            ]
                        }
                    ]
                }
            ]
        }
    )
    assert events == []
    assert rejected == 1


def test_agent_content_is_not_copied_into_event_attributes() -> None:
    event = normalize_bus_message(
        "ci.result.triage.classify",
        {
            "msg_id": "result-with-output",
            "run_id": "run-1",
            "stage": "triage",
            "step_id": "t1",
            "attempt": 1,
            "payload": {
                "status": "ok",
                "output": {"decision": "retry", "evidence": ["build-log"]},
            },
        },
    )
    assert event.attrs["output_keys"] == ["decision", "evidence"]
    assert "body" not in event.attrs


def test_otlp_http_content_encoding_gzip() -> None:
    import gzip

    body = b'{"resourceSpans":[]}'
    assert decode_request_body(gzip.compress(body), "gzip", 1024) == body


def test_otlp_http_rejects_gzip_bomb_over_limit() -> None:
    import gzip

    body = gzip.compress(b"x" * 2048)
    try:
        decode_request_body(body, "gzip", 1024)
    except OverflowError:
        pass
    else:
        raise AssertionError("expected oversized decompressed request to fail")
