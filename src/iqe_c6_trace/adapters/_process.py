"""Streaming JSONL subprocess runner shared by Agent runtime adapters."""

import json
import os
import queue
import subprocess
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


class JsonlProcessError(RuntimeError):
    """Raised when a runtime process cannot start or does not complete."""


class JsonlTimeoutError(JsonlProcessError):
    """Raised when a runtime process exceeds the configured timeout."""


@dataclass
class JsonlRunResult:
    exit_code: int
    events: list[dict[str, Any]] = field(default_factory=list)
    bad_lines: int = 0
    callback_errors: int = 0
    stderr_tail: str = ""


def run_jsonl_process(
    command: list[str],
    *,
    timeout: float,
    cwd: str | Path | None = None,
    env: dict[str, str] | None = None,
    stdin_data: bytes | None = None,
    on_event: Callable[[dict[str, Any], int], Any] | None = None,
) -> JsonlRunResult:
    """Run a command that emits newline-delimited JSON on stdout.

    ``on_event`` receives ``(frame, arrived_ns)`` for every parsed object;
    ``arrived_ns`` is the local receipt time because runtime frames often carry
    no event timestamp.
    """
    try:
        process = subprocess.Popen(
            command,
            cwd=str(cwd) if cwd else None,
            env={**os.environ, **(env or {})},
            stdin=subprocess.PIPE if stdin_data is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except OSError as exc:
        raise JsonlProcessError(f"failed to start {command[0]}: {exc}") from exc

    lines: queue.Queue[tuple[str, Any]] = queue.Queue()
    stderr_tail: deque[str] = deque(maxlen=50)

    def _write_stdin() -> None:
        assert process.stdin is not None and stdin_data is not None
        try:
            process.stdin.write(stdin_data)
            process.stdin.close()
        except OSError:
            pass

    def _read_stdout() -> None:
        assert process.stdout is not None
        for raw in process.stdout:
            lines.put(("line", raw))
        lines.put(("eof", None))

    def _read_stderr() -> None:
        assert process.stderr is not None
        for raw in process.stderr:
            text = raw.decode("utf-8", "replace").rstrip()
            if text:
                stderr_tail.append(text)

    threads = [
        threading.Thread(target=_read_stdout, daemon=True),
        threading.Thread(target=_read_stderr, daemon=True),
    ]
    if stdin_data is not None:
        threads.append(threading.Thread(target=_write_stdin, daemon=True))
    for thread in threads:
        thread.start()

    result = JsonlRunResult(exit_code=-1)
    deadline = time.monotonic() + timeout
    eof = False
    while not eof:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _terminate(process)
            raise JsonlTimeoutError(
                f"{command[0]} did not finish within {timeout:.0f}s; "
                f"stderr: {_tail(stderr_tail)}"
            )
        try:
            kind, raw = lines.get(timeout=min(remaining, 0.5))
        except queue.Empty:
            continue
        if kind == "eof":
            eof = True
            continue
        arrived_ns = time.time_ns()
        text = raw.decode("utf-8", "replace").strip() if isinstance(raw, bytes) else str(raw)
        if not text:
            continue
        try:
            frame = json.loads(text)
        except json.JSONDecodeError:
            result.bad_lines += 1
            continue
        if not isinstance(frame, dict):
            result.bad_lines += 1
            continue
        result.events.append(frame)
        if on_event is not None:
            try:
                on_event(frame, arrived_ns)
            except Exception:
                result.callback_errors += 1

    try:
        result.exit_code = process.wait(timeout=max(deadline - time.monotonic(), 0.1))
    except subprocess.TimeoutExpired:
        _terminate(process)
        raise JsonlTimeoutError(
            f"{command[0]} stdout closed but the process outlived {timeout:.0f}s; "
            f"stderr: {_tail(stderr_tail)}"
        ) from None
    for thread in threads:
        thread.join(timeout=0.2)
    result.stderr_tail = _tail(stderr_tail)
    return result


def _terminate(process: subprocess.Popen) -> None:
    process.kill()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass


def _tail(tail: deque[str]) -> str:
    return "\n".join(list(tail)[-10:])
