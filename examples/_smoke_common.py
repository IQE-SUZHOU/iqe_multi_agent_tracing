"""Shared helpers for the example end-to-end trace smokes."""

import time
from argparse import Namespace
from pathlib import Path

from iqe_c6_trace.adapters.trace import (
    C6Client,
    StepContext,
    StepTraceSession,
    TraceSendError,
)


def wait_for(read, attempts: int = 20, delay: float = 0.5):
    last_error: Exception | None = None
    for _ in range(attempts):
        try:
            return read()
        except TraceSendError as exc:
            last_error = exc
            if "HTTP 404" not in str(exc):
                raise
            time.sleep(delay)
    raise SystemExit(f"C6 在等待时间内没有返回数据: {last_error}")


def verify_trace(
    client: C6Client, session: StepTraceSession, context: StepContext, expected_status: str
) -> None:
    timeline = wait_for(lambda: client.timeline(context.task_id))
    step = next(
        (
            item
            for item in timeline["timeline"]
            if item["step_id"] == context.step_id and item["attempt"] == context.attempt
        ),
        None,
    )
    if step is None:
        raise SystemExit("时间线里没有找到本次步骤")
    if step["status"] != expected_status:
        raise SystemExit(f"步骤状态为 {step['status']}，期望 {expected_status}")

    response = wait_for(
        lambda: client.step_events(context.task_id, context.step_id, context.attempt)
    )
    events = response["events"]
    expected_kinds = [event.kind for event in session.events]
    actual_kinds = [event["kind"] for event in events]
    if actual_kinds != expected_kinds:
        raise SystemExit(f"事件序列不一致: {actual_kinds} != {expected_kinds}")
    if [event["agent_seq"] for event in events] != list(range(1, len(events) + 1)):
        raise SystemExit("agent_seq 不是从 1 连续递增")

    content_refs = [event["content_ref"] for event in events if event["content_ref"]]
    known_refs = set(content_refs)
    rows_by_seq = {row["agent_seq"]: row for row in events}
    for event in session.events:
        row = rows_by_seq.get(event.agent_seq) or {}
        refs_attr = (row.get("attrs") or {}).get("c6.content_refs") or ""
        event_refs = known_refs | set(filter(None, refs_attr.split(",")))
        for content in event.contents:
            if content.content_id not in event_refs:
                raise SystemExit(f"事件缺少正文字段: {event.kind} {content.content_id}")
            stored = client.content(content.content_id)
            if stored != content.body:
                raise SystemExit(f"正文内容不一致: {content.content_id}")

    tools = [
        (event["attrs"].get("gen_ai.tool.call.id"), event["attrs"].get("gen_ai.tool.name"))
        for event in events
        if event["kind"] == "tool_result"
    ]
    print(
        f"时间线校验通过: status={step['status']} 事件 {len(events)} 条 "
        f"正文 {len(content_refs)} 份 工具结果 {len(tools)} 条"
    )


def outbox_path(args: Namespace, context: StepContext) -> Path:
    name = f"{context.task_id}.{context.step_id}.{context.attempt}.json"
    return Path(args.outbox_dir) / name


def print_events(session: StepTraceSession) -> None:
    for event in session.events:
        detail = event.status or ""
        if event.duration_ms is not None:
            detail += f" {event.duration_ms} ms"
        tool = event.attributes.get("gen_ai.tool.name", "")
        print(f"  #{event.agent_seq} {event.kind:<14} {tool:<16} {detail}".rstrip())
