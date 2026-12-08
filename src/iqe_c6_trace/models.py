from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(slots=True)
class TraceEvent:
    task_id: str
    kind: str
    source: str
    channel: str
    sub_task_id: str | None = None
    data_source: str | None = None
    stage: str | None = None
    action: str | None = None
    step_id: str | None = None
    attempt: int | None = None
    dispatch_seq: int | None = None
    agent_seq: int | None = None
    observed_dispatch_seq: int | None = None
    status: str | None = None
    duration_ms: int | None = None
    ts_agent: datetime | None = None
    msg_id: str | None = None
    content_ref: str | None = None
    content_len: int | None = None
    summary: str | None = None
    attrs: dict[str, Any] = field(default_factory=dict)
    dedupe_key: str = ""


def task_fields(envelope: dict[str, Any]) -> tuple[str, str | None]:
    task_id = envelope.get("task_id") or envelope.get("run_id")
    sub_task_id = envelope.get("sub_task_id") or envelope.get("case_id")
    if task_id is None:
        task_id = envelope.get("correlation_id")
    if not isinstance(task_id, str) or not task_id:
        raise ValueError("message is missing task_id/run_id")
    return task_id, str(sub_task_id) if sub_task_id else None
