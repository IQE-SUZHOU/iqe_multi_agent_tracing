import json

import pytest

from iqe_c6_trace.adapters.dsh import (
    DshEventMapper,
    DshTimeoutError,
    run_dsh_headless,
    trace_dsh_step,
)
from iqe_c6_trace.adapters.trace import (
    C6Client,
    StepContext,
    StepTraceSession,
    TraceSendError,
    new_ulid,
)
from iqe_c6_trace.ingest.normalize import normalize_otlp_batch

_CONTEXT = StepContext(
    task_id="task-1_0",
    step_id="build",
    attempt=2,
    stage="triage",
    action="classify",
)


def _session() -> StepTraceSession:
    session = StepTraceSession(_CONTEXT, data_source="dsh")
    session.start(time_ns=1_000_000_000)
    session.tool_call(
        "bash", "call-1", arguments={"command": "echo hi"}, time_ns=1_100_000_000
    )
    session.tool_result(
        "bash",
        "call-1",
        status="completed",
        duration_ms=40,
        result="hi\n",
        time_ns=1_140_000_000,
    )
    session.decision("构建通过", time_ns=1_150_000_000)
    session.finish("ok", time_ns=1_200_000_000)
    return session


def test_new_ulid_has_crockford_shape() -> None:
    value = new_ulid()
    assert len(value) == 26
    assert set(value) <= set("0123456789ABCDEFGHJKMNPQRSTVWXYZ")
    assert new_ulid(1) < new_ulid(2)


def test_session_events_keep_agent_seq_order() -> None:
    session = _session()
    assert [event.kind for event in session.events] == [
        "step_started",
        "tool_call",
        "tool_result",
        "decision",
        "step_finished",
    ]
    assert [event.agent_seq for event in session.events] == [1, 2, 3, 4, 5]
    assert session.events[-1].status == "ok"
    assert session.events[-1].duration_ms == 200
    assert session.events[2].contents
    assert session.events[2].contents[0].body.startswith(b'{"tool": "bash"')


def test_otlp_payload_roundtrips_through_normalizer() -> None:
    session = _session()
    payload = session.otlp_payload()
    spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
    assert len(spans) == 5
    assert all(len(span["spanId"]) == 16 for span in spans)
    assert all(len(span["traceId"]) == 32 for span in spans)

    events, rejected = normalize_otlp_batch(payload)
    assert rejected == 0
    by_kind = {event.kind: event for event in events}
    assert by_kind["step_finished"].status == "ok"
    assert by_kind["step_finished"].duration_ms == 200
    assert by_kind["step_started"].agent_seq == 1
    assert by_kind["decision"].summary == "构建通过"
    result = by_kind["tool_result"]
    assert result.source == "agent"
    assert result.data_source == "dsh"
    assert result.task_id == "task-1_0"
    assert result.step_id == "build"
    assert result.attempt == 2
    assert result.status == "completed"
    assert result.duration_ms == 40
    assert result.content_ref == session.events[2].contents[0].content_id
    assert result.content_len == sum(len(part.body) for part in session.events[2].contents)
    assert result.attrs["gen_ai.tool.name"] == "bash"
    assert result.attrs["gen_ai.tool.call.id"] == "call-1"


def test_outbox_roundtrip_preserves_batch(tmp_path) -> None:
    session = _session()
    path = session.save(tmp_path / "outbox" / "batch.json")
    restored = StepTraceSession.load(path)

    assert restored.context == session.context
    assert restored.trace_id == session.trace_id
    assert restored.data_source == "dsh"
    assert restored.otlp_payload() == session.otlp_payload()
    assert restored.events[2].contents[0].body == session.events[2].contents[0].body


def test_send_uploads_contents_before_the_batch() -> None:
    calls: list[tuple[str, object]] = []

    class FakeClient:
        def put_content(self, context, content):
            calls.append(("content", content.content_id))

        def send_otlp(self, payload):
            calls.append(("otlp", payload))

    session = _session()
    session.send(FakeClient())
    content_ids = [item[1] for item in calls if item[0] == "content"]
    assert content_ids == [
        session.events[1].contents[0].content_id,
        session.events[2].contents[0].content_id,
    ]
    assert calls[-1][0] == "otlp"
    assert len(calls[-1][1]["resourceSpans"][0]["scopeSpans"][0]["spans"]) == 5


def test_oversized_content_is_chunked_on_utf8_boundaries() -> None:
    session = StepTraceSession(_CONTEXT)
    session.content_chunk_bytes = 16
    text = "故障复现" * 30
    event = session.tool_result("bash", "call-x", result=text)

    assert len(event.contents) > 1
    assert all(len(part.body) <= 16 for part in event.contents)
    joined = b"".join(part.body for part in event.contents)
    assert json.loads(joined.decode("utf-8"))["result"] == text
    assert len({part.content_id for part in event.contents}) == len(event.contents)

    span = session.otlp_payload()["resourceSpans"][0]["scopeSpans"][0]["spans"][-1]
    attrs = {item["key"]: item["value"] for item in span["attributes"]}
    assert attrs["c6.content_ref"]["stringValue"] == event.contents[0].content_id
    assert attrs["c6.content_parts"]["intValue"] == str(len(event.contents))
    assert attrs["c6.content_refs"]["stringValue"] == ",".join(
        part.content_id for part in event.contents
    )
    assert attrs["c6.content_len"]["intValue"] == str(len(joined))


def test_send_uploads_every_chunk_and_batches_otlp() -> None:
    calls: list[tuple[str, object]] = []

    class FakeClient:
        def put_content(self, context, content):
            calls.append(("content", content.content_id))

        def send_otlp(self, payload):
            calls.append(("otlp", payload))

    session = StepTraceSession(_CONTEXT)
    session.content_chunk_bytes = 16
    session.start(time_ns=1)
    session.tool_result("bash", "call-1", result="故障" * 40, time_ns=2)
    session.finish("ok", time_ns=3)
    session.otlp_batch_bytes = 100  # 单个 span 就超限，一批只装一个
    session.send(FakeClient())

    content_ids = [item[1] for item in calls if item[0] == "content"]
    expected = [part.content_id for event in session.events for part in event.contents]
    assert len(expected) > 2
    assert content_ids == expected
    batches = [item[1] for item in calls if item[0] == "otlp"]
    assert len(batches) == len(session.events)
    spans = [
        span
        for batch in batches
        for span in batch["resourceSpans"][0]["scopeSpans"][0]["spans"]
    ]
    assert [span["spanId"] for span in spans] == [
        event.span_id for event in session.events
    ]


def test_load_accepts_v1_outbox(tmp_path) -> None:
    session = _session()
    data = session.to_dict()
    data["version"] = 1
    for item in data["events"]:
        contents = item.pop("contents")
        item["content"] = contents[0] if contents else None
    path = tmp_path / "v1.json"
    path.write_text(json.dumps(data), encoding="utf-8")

    restored = StepTraceSession.load(path)
    assert restored.events[2].contents[0].body == session.events[2].contents[0].body
    assert restored.otlp_payload() == session.otlp_payload()


def test_send_otlp_raises_on_rejected_spans(monkeypatch) -> None:
    client = C6Client("http://c6.example:18090", "token")
    monkeypatch.setattr(
        client,
        "_request",
        lambda *args, **kwargs: (
            200,
            json.dumps({"partialSuccess": {"rejectedSpans": "1"}}).encode(),
        ),
    )
    with pytest.raises(TraceSendError, match="rejected 1 spans"):
        client.send_otlp({"resourceSpans": []})


def test_client_requires_token() -> None:
    with pytest.raises(ValueError):
        C6Client("http://c6.example:18090", "")


def test_dsh_mapper_pairs_calls_and_records_thinking() -> None:
    session = StepTraceSession(_CONTEXT, data_source="dsh")
    session.start()
    mapper = DshEventMapper(session)

    assert mapper.apply({"type": "thinking", "text": "先列目录再决定"}, 500_000_000) is True
    assert mapper.apply({"type": "thinking", "text": ""}, 600_000_000) is False
    assert (
        mapper.apply(
            {"type": "tool_call", "callId": "c1", "tool": "bash", "input": {"command": "ls"}},
            1_000_000_000,
        )
        is True
    )
    assert (
        mapper.apply(
            {"type": "tool_result", "callId": "c1", "status": "completed", "result": "ok"},
            1_250_000_000,
        )
        is True
    )
    assert mapper.apply({"type": "tool_result", "callId": "unknown"}, 2) is True

    assert [event.kind for event in session.events] == [
        "step_started",
        "reasoning",
        "tool_call",
        "tool_result",
        "tool_result",
    ]
    reasoning = session.events[1]
    assert reasoning.summary == "先列目录再决定"
    assert reasoning.contents[0].media_type == "text/plain"
    assert reasoning.contents[0].body.decode("utf-8") == "先列目录再决定"
    assert session.events[3].duration_ms == 250
    assert session.events[3].status == "completed"
    assert session.events[2].attributes["gen_ai.tool.name"] == "bash"
    assert session.events[4].attributes["gen_ai.tool.name"] == "unknown"
    assert session.events[4].duration_ms is None


def test_dsh_mapper_can_disable_thinking() -> None:
    session = StepTraceSession(_CONTEXT, data_source="dsh")
    session.start()
    mapper = DshEventMapper(session, record_thinking=False)

    assert mapper.apply({"type": "thinking", "text": "不记录"}, 1_000_000_000) is False
    assert [event.kind for event in session.events] == ["step_started"]


def _fake_dsh(tmp_path, body: str, exit_code: int = 0):
    script = tmp_path / "fake-dsh"
    script.write_text(f"#!/usr/bin/env bash\ncat <<'EOF'\n{body}EOF\nexit {exit_code}\n")
    script.chmod(0o755)
    return script


def test_run_dsh_headless_streams_frames(tmp_path) -> None:
    script = _fake_dsh(
        tmp_path,
        '{"type":"session","sessionId":"session-test"}\n'
        '{"type":"tool_call","callId":"c1","tool":"bash","input":{"command":"echo hi"}}\n'
        '{"type":"tool_result","callId":"c1","status":"completed","result":"hi\\n"}\n'
        '{"type":"status","phase":"turn_end","turn":1,"reason":{"kind":"completed"}}\n'
        '{"type":"final","text":"done"}\n',
    )
    seen: list[dict] = []
    result = run_dsh_headless(
        "hello",
        dsh_bin=str(script),
        patch=tmp_path / "patch.yml",
        on_event=lambda frame, _ts: seen.append(frame),
    )
    assert result.exit_code == 0
    assert result.session_id == "session-test"
    assert result.final_text == "done"
    assert result.finish_reason == "completed"
    assert len(seen) == 5
    assert len(result.events) == 5


def test_trace_dsh_step_records_ok_status(tmp_path) -> None:
    script = _fake_dsh(
        tmp_path,
        '{"type":"session","sessionId":"session-test"}\n'
        '{"type":"tool_call","callId":"c1","tool":"bash","input":{"command":"echo hi"}}\n'
        '{"type":"tool_result","callId":"c1","status":"completed","result":"hi\\n"}\n'
        '{"type":"status","phase":"turn_end","turn":1,"reason":{"kind":"completed"}}\n'
        '{"type":"final","text":"done"}\n',
    )
    session = StepTraceSession(_CONTEXT, data_source="dsh")
    result = trace_dsh_step(
        session,
        "hello",
        dsh_bin=str(script),
        context_payload={"build": 42},
        record_decision=True,
    )
    assert result.exit_code == 0
    assert [event.kind for event in session.events] == [
        "step_started",
        "context",
        "tool_call",
        "tool_result",
        "decision",
        "step_finished",
    ]
    assert session.events[-1].status == "ok"
    assert session.events[4].summary == "done"


def test_trace_dsh_step_records_thinking_by_default(tmp_path) -> None:
    script = _fake_dsh(
        tmp_path,
        '{"type":"session","sessionId":"session-test"}\n'
        '{"type":"thinking","text":"先确认输出再回答"}\n'
        '{"type":"tool_call","callId":"c1","tool":"bash","input":{"command":"echo hi"}}\n'
        '{"type":"tool_result","callId":"c1","status":"completed","result":"hi\\n"}\n'
        '{"type":"status","phase":"turn_end","turn":1,"reason":{"kind":"completed"}}\n'
        '{"type":"final","text":"done"}\n',
    )
    session = StepTraceSession(_CONTEXT, data_source="dsh")
    trace_dsh_step(session, "hello", dsh_bin=str(script))
    assert [event.kind for event in session.events] == [
        "step_started",
        "reasoning",
        "tool_call",
        "tool_result",
        "step_finished",
    ]
    assert session.events[1].contents[0].body.decode("utf-8") == "先确认输出再回答"

    quiet = StepTraceSession(_CONTEXT, data_source="dsh")
    trace_dsh_step(quiet, "hello", dsh_bin=str(script), record_thinking=False)
    assert "reasoning" not in [event.kind for event in quiet.events]


def test_trace_dsh_step_marks_failure_and_timeout(tmp_path) -> None:
    failing = _fake_dsh(
        tmp_path,
        '{"type":"session","sessionId":"session-test"}\n'
        '{"type":"status","phase":"turn_end","turn":1,"reason":{"kind":"error"}}\n',
        exit_code=3,
    )
    session = StepTraceSession(_CONTEXT)
    result = trace_dsh_step(session, "hello", dsh_bin=str(failing))
    assert result.exit_code == 3
    assert session.events[-1].status == "failed"

    slow = tmp_path / "slow-dsh"
    slow.write_text("#!/usr/bin/env bash\nsleep 5\n")
    slow.chmod(0o755)
    session = StepTraceSession(_CONTEXT)
    with pytest.raises(DshTimeoutError):
        trace_dsh_step(session, "hello", dsh_bin=str(slow), timeout=0.5)
    assert session.events[-1].kind == "step_finished"
    assert session.events[-1].status == "timeout"
