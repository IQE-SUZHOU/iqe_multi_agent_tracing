"""Codex CLI (``codex exec --json``) adapter for C6 tracing.

Workers read the JSONL stdout of a non-interactive Codex run.
``command_execution`` and ``mcp_tool_call`` items become Agent detail, paired by
``run_ref:item.id``; completed ``reasoning`` items become full-text
``reasoning`` events (unless ``record_thinking`` is off); ``turn.completed`` /
``turn.failed`` and the process exit code decide the ``step_finished`` status.
The final reply is read from ``--output-last-message`` for business validation.
"""

import json
import os
import secrets
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from ._process import JsonlProcessError, JsonlTimeoutError, run_jsonl_process
from .trace import StepTraceSession

_TOOL_ITEM_TYPES = ("command_execution", "mcp_tool_call")


class CodexRunError(JsonlProcessError):
    """Raised when the Codex process cannot be started or does not complete."""


class CodexTimeoutError(CodexRunError):
    """Raised when the Codex process exceeds the configured run timeout."""


@dataclass
class CodexRunResult:
    exit_code: int
    thread_id: str | None = None
    final_text: str | None = None
    finish_reason: str | None = None
    error_message: str | None = None
    events: list[dict[str, Any]] = field(default_factory=list)
    bad_lines: int = 0
    callback_errors: int = 0
    stderr_tail: str = ""


def run_codex_exec(
    prompt: str,
    *,
    codex_bin: str = "codex",
    cwd: str | Path | None = None,
    output_last_message: str | Path | None = None,
    timeout: float = 300.0,
    env: dict[str, str] | None = None,
    extra_args: list[str] | None = None,
    on_event: Callable[[dict[str, Any], int], Any] | None = None,
) -> CodexRunResult:
    """Run one ``codex exec --json`` task with the prompt on stdin.

    ``output_last_message`` is where Codex writes the final reply; when omitted
    a temporary file is used and removed after the run. ``extra_args`` forwards
    worker configuration such as ``-c key=value``, ``-m`` or ``-s``.
    """
    temp_path: Path | None = None
    if output_last_message is not None:
        output_path = Path(output_last_message)
        output_path.parent.mkdir(parents=True, exist_ok=True)
    else:
        handle = tempfile.NamedTemporaryFile(prefix="c6-codex-", suffix=".txt", delete=False)
        handle.close()
        output_path = Path(handle.name)
        temp_path = output_path

    command = [codex_bin, "exec", "--json"]
    if cwd:
        command += ["--cd", str(cwd)]
    command += ["--output-last-message", str(output_path)]
    command += list(extra_args or [])
    command.append("-")

    try:
        try:
            run = run_jsonl_process(
                command,
                timeout=timeout,
                cwd=cwd,
                env=env,
                stdin_data=prompt.encode("utf-8"),
                on_event=on_event,
            )
        except JsonlTimeoutError as exc:
            raise CodexTimeoutError(str(exc)) from exc
        except JsonlProcessError as exc:
            raise CodexRunError(str(exc)) from exc
        final_text = None
        if output_path.exists():
            final_text = output_path.read_text(encoding="utf-8").strip() or None
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)

    result = CodexRunResult(
        exit_code=run.exit_code,
        events=run.events,
        bad_lines=run.bad_lines,
        callback_errors=run.callback_errors,
        stderr_tail=run.stderr_tail,
    )
    last_message: str | None = None
    for frame in run.events:
        frame_type = frame.get("type")
        if frame_type == "thread.started" and frame.get("thread_id"):
            result.thread_id = str(frame["thread_id"])
        elif frame_type == "turn.completed":
            result.finish_reason = "completed"
        elif frame_type == "turn.failed":
            result.finish_reason = "failed"
            result.error_message = _error_text(frame.get("error")) or result.error_message
        elif frame_type == "error":
            result.error_message = _error_text(frame) or result.error_message
        elif frame_type == "item.completed":
            item = frame.get("item") or {}
            if item.get("type") == "agent_message" and item.get("text"):
                last_message = str(item["text"]).strip() or None
    result.final_text = final_text or last_message
    return result


def _error_text(value: Any) -> str | None:
    if isinstance(value, dict):
        message = value.get("message")
        return str(message) if message else None
    return str(value) if value else None


def _tool_name(item: dict[str, Any], item_type: str) -> str:
    if item_type == "command_execution":
        return "shell"
    return f"{item.get('server') or 'mcp'}.{item.get('tool') or 'unknown'}"


def _start_fields(item: dict[str, Any], item_type: str) -> dict[str, Any]:
    if item_type == "command_execution":
        return {"command": item.get("command")}
    return {"arguments": item.get("arguments")}


def _result_fields(item: dict[str, Any], item_type: str) -> dict[str, Any]:
    if item_type == "command_execution":
        return {
            "exit_code": item.get("exit_code"),
            "output": item.get("aggregated_output"),
            "status": item.get("status"),
        }
    result = item.get("result") or {}
    return {
        "status": item.get("status"),
        "content": result.get("content"),
        "structured_content": result.get("structured_content"),
    }


def _is_error(item: dict[str, Any], item_type: str, status: str | None) -> bool:
    if status is not None and status.lower() in ("failed", "error"):
        return True
    if item_type == "command_execution":
        exit_code = item.get("exit_code")
        return isinstance(exit_code, int) and exit_code != 0
    return False


def _reasoning_text(item: dict[str, Any]) -> str:
    """Reasoning items vary: raw text, summary parts, or content parts.

    codex exec 的完成项可能只带 ``content: [{"type": "reasoning_text", ...}]``，
    ``summary`` 为空列表（MiniMax 即如此），需一并拼接。
    """
    text = str(item.get("text") or "").strip()
    if text:
        return text
    for key in ("summary", "content"):
        parts = item.get(key)
        if not isinstance(parts, list):
            continue
        text = "\n".join(
            str(part.get("text") or "")
            for part in parts
            if isinstance(part, dict) and part.get("text")
        ).strip()
        if text:
            return text
    return ""


def _replay_session_reasoning(mapper: "CodexEventMapper", codex_home: str | None = None) -> None:
    """从 Codex 会话文件补录 reasoning 全文。

    本版本 codex exec --json 的 stdout 不推送 reasoning 项（只写会话文件），
    运行结束后按 thread_id 找到 rollout-*.jsonl 补发 reasoning 事件。
    仅当 stdout 未产出任何 reasoning 事件时执行，避免未来版本重复采集。
    best-effort：任何解析/读取失败都静默跳过，不影响步骤状态。
    """
    if mapper.reasoning_count or not mapper.record_thinking:
        return
    thread = mapper.run_ref
    if not thread:
        return
    home = Path(codex_home or os.environ.get("CODEX_HOME") or "~/.codex").expanduser()
    try:
        matches = sorted(home.glob(f"sessions/**/rollout-*-{thread}.jsonl"))
        if not matches:
            return
        for line in matches[-1].read_text(encoding="utf-8").splitlines():
            try:
                frame = json.loads(line)
            except json.JSONDecodeError:
                continue
            if frame.get("type") != "response_item":
                continue
            payload = frame.get("payload")
            if not isinstance(payload, dict) or payload.get("type") != "reasoning":
                continue
            text = _reasoning_text(payload)
            if not text:
                continue
            time_ns = None
            stamp = frame.get("timestamp")
            if stamp:
                try:
                    time_ns = int(
                        datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).timestamp()
                        * 1_000_000_000
                    )
                except ValueError:
                    time_ns = None
            mapper.session.reasoning(text, time_ns=time_ns)
            mapper.reasoning_count += 1
    except OSError:
        return


class CodexEventMapper:
    """Maps Codex JSONL frames onto C6 step events."""

    def __init__(
        self,
        session: StepTraceSession,
        run_ref: str | None = None,
        *,
        record_thinking: bool = True,
    ) -> None:
        self.session = session
        self.run_ref = run_ref or secrets.token_hex(8)
        self.record_thinking = record_thinking
        self.reasoning_count = 0
        self._started_ns: dict[str, int] = {}

    def set_run_ref(self, run_ref: str) -> None:
        self.run_ref = run_ref

    def apply(self, frame: dict[str, Any], arrived_ns: int) -> bool:
        frame_type = frame.get("type")
        if frame_type not in ("item.started", "item.completed"):
            return False
        item = frame.get("item")
        if not isinstance(item, dict):
            return False
        if item.get("type") == "reasoning":
            if frame_type != "item.completed" or not self.record_thinking:
                return False
            text = _reasoning_text(item)
            if not text:
                return False
            self.session.reasoning(text, time_ns=arrived_ns)
            self.reasoning_count += 1
            return True
        if item.get("type") not in _TOOL_ITEM_TYPES:
            return False
        item_id = str(item.get("id") or "")
        if not item_id:
            return False
        item_type = str(item["type"])
        call_id = f"{self.run_ref}:{item_id}"
        name = _tool_name(item, item_type)
        if frame_type == "item.started":
            self._started_ns[item_id] = arrived_ns
            self.session.tool_call(
                name, call_id, arguments=_start_fields(item, item_type), time_ns=arrived_ns
            )
            return True

        started_ns = self._started_ns.pop(item_id, None)
        duration_ms = (
            max(0, (arrived_ns - started_ns) // 1_000_000) if started_ns is not None else None
        )
        status = str(item["status"]) if item.get("status") is not None else None
        self.session.tool_result(
            name,
            call_id,
            status=status,
            duration_ms=duration_ms,
            result=_result_fields(item, item_type),
            is_error=_is_error(item, item_type, status),
            time_ns=arrived_ns,
        )
        return True


def trace_codex_step(
    session: StepTraceSession,
    prompt: str,
    *,
    context_payload: Any = None,
    context_summary: str | None = None,
    record_thinking: bool = True,
    record_decision: bool = False,
    run_ref: str | None = None,
    **run_options: Any,
) -> CodexRunResult:
    """Run Codex for one step attempt and record start/reasoning/tool/finish events.

    ``record_thinking`` stores completed reasoning items verbatim as
    ``reasoning`` events. ``record_decision`` copies the final reply into a
    ``decision`` summary; leave it off when the reply may contain data not
    cleared for C6.
    """
    session.start()
    if context_payload is not None:
        session.record_context(context_payload, summary=context_summary)
    mapper = CodexEventMapper(session, run_ref, record_thinking=record_thinking)

    def _on_frame(frame: dict[str, Any], arrived_ns: int) -> None:
        if frame.get("type") == "thread.started" and frame.get("thread_id"):
            mapper.set_run_ref(str(frame["thread_id"]))
        mapper.apply(frame, arrived_ns)

    try:
        result = run_codex_exec(prompt, on_event=_on_frame, **run_options)
    except BaseException as exc:
        session.finish("timeout" if isinstance(exc, CodexTimeoutError) else "failed")
        raise
    completed = result.exit_code == 0 and result.finish_reason in (None, "completed")
    env_map = run_options.get("env") if isinstance(run_options.get("env"), dict) else None
    _replay_session_reasoning(mapper, env_map.get("CODEX_HOME") if env_map else None)
    if record_decision and result.final_text:
        session.decision(result.final_text)
    session.finish("ok" if completed else "failed")
    return result
