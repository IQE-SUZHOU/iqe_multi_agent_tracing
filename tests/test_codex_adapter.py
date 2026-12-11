import json

import pytest

from iqe_c6_trace.adapters.codex import (
    CodexEventMapper,
    CodexTimeoutError,
    run_codex_exec,
    trace_codex_step,
)
from iqe_c6_trace.adapters.trace import StepContext, StepTraceSession

_CONTEXT = StepContext(
    task_id="task-2",
    step_id="fix",
    attempt=1,
    stage="build",
    action="patch",
)


def _command_item(exit_code: int = 0, status: str = "completed") -> dict:
    return {
        "id": "item_0",
        "type": "command_execution",
        "command": "/bin/bash -lc 'echo hi'",
        "aggregated_output": "hi\n",
        "exit_code": exit_code,
        "status": status,
    }


def test_mapper_pairs_command_execution_items() -> None:
    session = StepTraceSession(_CONTEXT)
    session.start()
    mapper = CodexEventMapper(session, "run-1")

    assert mapper.apply({"type": "thread.started", "thread_id": "t-1"}, 1) is False
    assert mapper.apply({"type": "turn.started"}, 2) is False
    started = {
        "type": "item.started",
        "item": {**_command_item(exit_code=None, status="in_progress"), "aggregated_output": ""},
    }
    assert mapper.apply(started, 1_000_000_000) is True
    assert mapper.apply({"type": "item.updated", "item": _command_item()}, 1_200_000_000) is False
    completed = {"type": "item.completed", "item": _command_item()}
    assert mapper.apply(completed, 1_400_000_000) is True
    ignored = {"type": "item.completed", "item": {"id": "item_1", "type": "agent_message"}}
    assert mapper.apply(ignored, 1_500_000_000) is False

    assert [event.kind for event in session.events] == [
        "step_started",
        "tool_call",
        "tool_result",
    ]
    call, result = session.events[1], session.events[2]
    assert call.attributes == {
        "gen_ai.tool.name": "shell",
        "gen_ai.tool.call.id": "run-1:item_0",
    }
    assert result.duration_ms == 400
    assert result.status == "completed"
    body = json.loads(result.contents[0].body)
    assert body["result"] == {
        "exit_code": 0,
        "output": "hi\n",
        "status": "completed",
    }
    assert body["is_error"] is False


def test_mapper_keeps_completion_only_items() -> None:
    session = StepTraceSession(_CONTEXT)
    session.start()
    mapper = CodexEventMapper(session, "run-2")
    frame = {
        "type": "item.completed",
        "item": {
            "id": "item_5",
            "type": "mcp_tool_call",
            "server": "filesystem",
            "tool": "read_file",
            "arguments": {"path": "README.md"},
            "result": {"content": [{"type": "text", "text": "# hi"}]},
            "status": "completed",
        },
    }
    assert mapper.apply(frame, 2_000_000_000) is True

    result = session.events[-1]
    assert result.kind == "tool_result"
    assert result.attributes["gen_ai.tool.name"] == "filesystem.read_file"
    assert result.attributes["gen_ai.tool.call.id"] == "run-2:item_5"
    assert result.duration_ms is None
    body = json.loads(result.contents[0].body)
    assert body["result"]["content"] == [{"type": "text", "text": "# hi"}]


def test_mapper_flags_nonzero_exit_code() -> None:
    session = StepTraceSession(_CONTEXT)
    session.start()
    mapper = CodexEventMapper(session, "run-3")
    frame = {
        "type": "item.completed",
        "item": _command_item(exit_code=2, status="failed"),
    }
    mapper.apply(frame, 3_000_000_000)
    assert session.events[-1].status == "failed"
    assert json.loads(session.events[-1].contents[0].body)["is_error"] is True


def test_mapper_records_completed_reasoning_items() -> None:
    session = StepTraceSession(_CONTEXT)
    session.start()
    mapper = CodexEventMapper(session, "run-r")

    started = {
        "type": "item.started",
        "item": {"id": "item_9", "type": "reasoning"},
    }
    assert mapper.apply(started, 1_000_000_000) is False
    completed = {
        "type": "item.completed",
        "item": {"id": "item_9", "type": "reasoning", "text": "先跑测试再改代码"},
    }
    assert mapper.apply(completed, 1_500_000_000) is True

    event = session.events[-1]
    assert event.kind == "reasoning"
    assert event.summary == "先跑测试再改代码"
    assert event.contents[0].media_type == "text/plain"
    assert event.contents[0].body.decode("utf-8") == "先跑测试再改代码"


def test_mapper_supports_reasoning_summary_parts_and_switch() -> None:
    session = StepTraceSession(_CONTEXT)
    session.start()
    mapper = CodexEventMapper(session, "run-s")
    completed = {
        "type": "item.completed",
        "item": {
            "id": "item_10",
            "type": "reasoning",
            "summary": [{"type": "summary_text", "text": "第一步"}, {"text": "第二步"}],
        },
    }
    assert mapper.apply(completed, 2_000_000_000) is True
    assert session.events[-1].contents[0].body.decode("utf-8") == "第一步\n第二步"

    quiet = StepTraceSession(_CONTEXT)
    quiet.start()
    off = CodexEventMapper(quiet, "run-s", record_thinking=False)
    assert off.apply(completed, 3_000_000_000) is False
    assert [event.kind for event in quiet.events] == ["step_started"]


def test_mapper_supports_reasoning_content_parts() -> None:
    # MiniMax 经 codex exec 的 reasoning 项：summary 为空，正文在 content[].text
    session = StepTraceSession(_CONTEXT)
    session.start()
    mapper = CodexEventMapper(session, "run-c")
    completed = {
        "type": "item.completed",
        "item": {
            "id": "item_11",
            "type": "reasoning",
            "summary": [],
            "content": [
                {"type": "reasoning_text", "text": "先判路径"},
                {"type": "reasoning_text", "text": "再看证据"},
            ],
        },
    }
    assert mapper.apply(completed, 4_000_000_000) is True
    event = session.events[-1]
    assert event.kind == "reasoning"
    assert event.summary == "先判路径\n再看证据"
    assert event.contents[0].body.decode("utf-8") == "先判路径\n再看证据"


def test_replay_session_reasoning_from_rollout(tmp_path, monkeypatch) -> None:
    from iqe_c6_trace.adapters.codex import _replay_session_reasoning

    thread = "01a25f2a-d188-7a83-98d2-8dd81cc495da"
    day = tmp_path / "sessions" / "2026" / "12" / "10"
    day.mkdir(parents=True)
    rollout = day / f"rollout-2026-12-10T08-56-11-{thread}.jsonl"
    lines = [
        {
            "timestamp": "2026-12-10T08:56:12.000Z",
            "type": "response_item",
            "payload": {
                "type": "reasoning",
                "summary": [],
                "content": [{"type": "reasoning_text", "text": "第一步推理"}],
            },
        },
        {
            "timestamp": "2026-12-10T08:56:13.000Z",
            "type": "response_item",
            "payload": {
                "type": "reasoning",
                "summary": [],
                "content": [{"type": "reasoning_text", "text": "第二步推理"}],
            },
        },
        {
            "timestamp": "2026-12-10T08:56:14.000Z",
            "type": "response_item",
            "payload": {"type": "message", "role": "assistant", "content": []},
        },
    ]
    rollout.write_text("\n".join(json.dumps(row) for row in lines) + "\n")

    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    session = StepTraceSession(_CONTEXT)
    session.start()
    mapper = CodexEventMapper(session, thread)
    _replay_session_reasoning(mapper)
    texts = [
        event.contents[0].body.decode("utf-8")
        for event in session.events
        if event.kind == "reasoning"
    ]
    assert texts == ["第一步推理", "第二步推理"]

    # stdout 已产出 reasoning 时不重复补录
    session2 = StepTraceSession(_CONTEXT)
    session2.start()
    mapper2 = CodexEventMapper(session2, thread)
    mapper2.reasoning_count = 1
    _replay_session_reasoning(mapper2)
    assert [event.kind for event in session2.events] == ["step_started"]


def _fake_codex(tmp_path, body: str, exit_code: int = 0, final_text: str = "fake final reply"):
    script = tmp_path / "fake-codex"
    script.write_text(
        "#!/usr/bin/env bash\n"
        'out=""\n'
        'while [ $# -gt 0 ]; do case "$1" in\n'
        '  --output-last-message) out="$2"; shift 2;;\n'
        "  *) shift;;\n"
        "esac; done\n"
        "inp=$(cat)\n"
        'printf \'%s\' "$inp" > "${out}.stdin"\n'
        f"printf '%s' {json.dumps(final_text)} > \"$out\"\n"
        f"cat <<'EOF'\n{body}EOF\n"
        f"exit {exit_code}\n"
    )
    script.chmod(0o755)
    return script


_OK_BODY = (
    '{"type":"thread.started","thread_id":"thread-fake"}\n'
    '{"type":"turn.started"}\n'
    '{"type":"item.started","item":{"id":"item_0","type":"command_execution",'
    '"command":"echo hi","aggregated_output":"","exit_code":null,"status":"in_progress"}}\n'
    '{"type":"item.completed","item":{"id":"item_0","type":"command_execution",'
    '"command":"echo hi","aggregated_output":"hi\\n","exit_code":0,"status":"completed"}}\n'
    '{"type":"item.completed","item":{"id":"item_1","type":"agent_message","text":"done"}}\n'
    '{"type":"turn.completed","usage":{}}\n'
)


def test_run_codex_exec_reads_final_message_and_stdin(tmp_path) -> None:
    script = _fake_codex(tmp_path, _OK_BODY)
    seen: list[dict] = []
    result = run_codex_exec(
        "please run echo hi",
        codex_bin=str(script),
        cwd=tmp_path,
        output_last_message=tmp_path / "answer.txt",
        on_event=lambda frame, _ts: seen.append(frame),
    )
    assert result.exit_code == 0
    assert result.thread_id == "thread-fake"
    assert result.finish_reason == "completed"
    assert result.final_text == "fake final reply"
    assert len(seen) == 6
    stdin_file = next(tmp_path.glob("*.stdin"))
    assert stdin_file.read_text() == "please run echo hi"


def test_trace_codex_step_records_ok_status(tmp_path) -> None:
    script = _fake_codex(tmp_path, _OK_BODY)
    session = StepTraceSession(_CONTEXT)
    result = trace_codex_step(
        session,
        "please run echo hi",
        codex_bin=str(script),
        cwd=tmp_path,
        context_payload={"build": 7},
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
    assert session.events[2].attributes["gen_ai.tool.call.id"].endswith(":item_0")
    assert session.events[2].attributes["gen_ai.tool.call.id"].startswith("thread-fake:")
    assert session.events[4].summary == "fake final reply"
    assert session.events[-1].status == "ok"


def test_trace_codex_step_marks_failure_and_timeout(tmp_path) -> None:
    failing = _fake_codex(
        tmp_path,
        '{"type":"thread.started","thread_id":"thread-fake"}\n'
        '{"type":"turn.failed","error":{"message":"model error"}}\n',
        exit_code=2,
    )
    session = StepTraceSession(_CONTEXT)
    result = trace_codex_step(session, "boom", codex_bin=str(failing))
    assert result.exit_code == 2
    assert result.finish_reason == "failed"
    assert result.error_message == "model error"
    assert session.events[-1].status == "failed"

    slow = tmp_path / "slow-codex"
    slow.write_text("#!/usr/bin/env bash\nsleep 5\n")
    slow.chmod(0o755)
    session = StepTraceSession(_CONTEXT)
    with pytest.raises(CodexTimeoutError):
        trace_codex_step(session, "slow", codex_bin=str(slow), timeout=0.5)
    assert session.events[-1].kind == "step_finished"
    assert session.events[-1].status == "timeout"
