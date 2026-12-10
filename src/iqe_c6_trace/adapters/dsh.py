"""DeepSeek Harness (DSH) headless adapter for C6 tracing.

The Python DSH SDK is not published, so workers integrate through the
``dsh --profile headless --json`` command and parse its newline-delimited run
events. ``tool_call`` / ``tool_result`` frames become Agent detail, ``thinking``
frames become full-text ``reasoning`` events (unless ``record_thinking`` is
off), and the session id, final message and turn finish reason drive business
validation and the ``step_finished`` status.
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ._process import JsonlProcessError, JsonlTimeoutError, run_jsonl_process
from .trace import StepTraceSession


class DshRunError(JsonlProcessError):
    """Raised when the DSH process cannot be started or does not complete."""


class DshTimeoutError(DshRunError):
    """Raised when the DSH process exceeds the configured run timeout."""


@dataclass
class DshRunResult:
    exit_code: int
    session_id: str | None = None
    final_text: str | None = None
    finish_reason: str | None = None
    events: list[dict[str, Any]] = field(default_factory=list)
    bad_lines: int = 0
    callback_errors: int = 0
    stderr_tail: str = ""


def run_dsh_headless(
    prompt: str,
    *,
    dsh_bin: str = "dsh",
    profile: str = "headless",
    patch: str | Path | None = None,
    cwd: str | Path | None = None,
    dsh_home: str | Path | None = None,
    timeout: float = 300.0,
    env: dict[str, str] | None = None,
    on_event: Callable[[dict[str, Any], int], Any] | None = None,
) -> DshRunResult:
    """Run one headless DSH task and stream its JSONL frames to ``on_event``."""
    command = [dsh_bin, "--profile", profile]
    if patch:
        command += ["--patch", str(patch)]
    command += ["--json", prompt]

    extra_env = dict(env or {})
    if dsh_home:
        extra_env["DSH_HOME"] = str(dsh_home)
    try:
        run = run_jsonl_process(
            command, timeout=timeout, cwd=cwd, env=extra_env, on_event=on_event
        )
    except JsonlTimeoutError as exc:
        raise DshTimeoutError(str(exc)) from exc
    except JsonlProcessError as exc:
        raise DshRunError(str(exc)) from exc

    result = DshRunResult(
        exit_code=run.exit_code,
        events=run.events,
        bad_lines=run.bad_lines,
        callback_errors=run.callback_errors,
        stderr_tail=run.stderr_tail,
    )
    for frame in run.events:
        frame_type = frame.get("type")
        if frame_type == "session" and frame.get("sessionId"):
            result.session_id = str(frame["sessionId"])
        elif frame_type == "final":
            result.final_text = str(frame.get("text") or "")
        elif frame_type == "status" and frame.get("phase") == "turn_end":
            reason = frame.get("reason")
            if isinstance(reason, dict):
                result.finish_reason = str(reason.get("kind") or "") or None
            elif reason:
                result.finish_reason = str(reason)
    return result


class DshEventMapper:
    """Maps DSH JSONL frames onto C6 step events, pairing tool calls by callId."""

    def __init__(self, session: StepTraceSession, *, record_thinking: bool = True) -> None:
        self.session = session
        self.record_thinking = record_thinking
        self._names: dict[str, str] = {}
        self._started_ns: dict[str, int] = {}

    def apply(self, frame: dict[str, Any], arrived_ns: int) -> bool:
        frame_type = frame.get("type")
        if frame_type == "thinking":
            text = str(frame.get("text") or "")
            if not self.record_thinking or not text:
                return False
            self.session.reasoning(text, time_ns=arrived_ns)
            return True
        call_id = str(frame.get("callId") or "")
        if not call_id:
            return False
        if frame_type == "tool_call":
            name = str(frame.get("tool") or "unknown")
            self._names[call_id] = name
            self._started_ns[call_id] = arrived_ns
            self.session.tool_call(
                name, call_id, arguments=frame.get("input"), time_ns=arrived_ns
            )
            return True
        if frame_type == "tool_result":
            name = self._names.get(call_id, "unknown")
            started_ns = self._started_ns.pop(call_id, None)
            duration_ms = (
                max(0, (arrived_ns - started_ns) // 1_000_000)
                if started_ns is not None
                else None
            )
            status = str(frame["status"]) if frame.get("status") is not None else None
            is_error = status is not None and status.lower() not in ("completed", "ok", "success")
            self.session.tool_result(
                name,
                call_id,
                status=status,
                duration_ms=duration_ms,
                result=frame.get("result"),
                is_error=is_error,
                time_ns=arrived_ns,
            )
            return True
        return False


def trace_dsh_step(
    session: StepTraceSession,
    prompt: str,
    *,
    context_payload: Any = None,
    context_summary: str | None = None,
    record_thinking: bool = True,
    record_decision: bool = False,
    **run_options: Any,
) -> DshRunResult:
    """Run DSH for one step attempt and record start/reasoning/tool/finish events.

    ``record_thinking`` stores every thinking block verbatim as a ``reasoning``
    event. ``record_decision`` copies the final message into a ``decision``
    summary; leave it off when the final message may contain data not cleared
    for C6.
    """
    session.start()
    if context_payload is not None:
        session.record_context(context_payload, summary=context_summary)
    mapper = DshEventMapper(session, record_thinking=record_thinking)
    try:
        result = run_dsh_headless(prompt, on_event=mapper.apply, **run_options)
    except BaseException as exc:
        session.finish("timeout" if isinstance(exc, DshTimeoutError) else "failed")
        raise
    completed = result.exit_code == 0 and result.finish_reason in (None, "completed")
    if record_decision and result.final_text:
        session.decision(result.final_text)
    session.finish("ok" if completed else "failed")
    return result
