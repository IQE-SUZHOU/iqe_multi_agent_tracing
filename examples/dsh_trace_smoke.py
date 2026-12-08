#!/usr/bin/env python3
"""Run one real DSH headless task and verify its trace end to end in C6.

Sequence simulated by the script: record while DSH runs -> persist the batch to
a local outbox -> "RabbitMQ publish confirm" -> upload content + OTLP batch ->
poll timeline and step detail -> compare stored content with what was sent.

Exit codes: 0 verified, 1 DSH run failed, 2 reporting/verification failed.
"""

import argparse
import os
import subprocess
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from _smoke_common import outbox_path, print_events, verify_trace  # noqa: E402

from iqe_c6_trace.adapters.dsh import DshRunError, trace_dsh_step  # noqa: E402
from iqe_c6_trace.adapters.trace import (  # noqa: E402
    C6Client,
    StepContext,
    StepTraceSession,
    TraceSendError,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-id", default=f"dsh-smoke-{uuid.uuid4().hex[:12]}")
    parser.add_argument("--sub-task-id", default=None)
    parser.add_argument("--step-id", default="agent-run")
    parser.add_argument("--attempt", type=int, default=1)
    parser.add_argument("--stage", default="triage")
    parser.add_argument("--action", default="classify")
    parser.add_argument(
        "--prompt",
        default="用 bash 工具执行 `echo c6-trace-test`，然后用一句话回答命令输出。",
    )
    parser.add_argument("--base-url", default=os.environ.get("C6_BASE_URL", "http://127.0.0.1:18090"))
    parser.add_argument("--collector", default=os.environ.get("C6_COLLECTOR_URL"))
    parser.add_argument("--token", default=os.environ.get("C6_TOKEN"))
    parser.add_argument("--dsh-bin", default=os.environ.get("DSH_BIN", "dsh"))
    parser.add_argument("--dsh-home", default=os.environ.get("DSH_HOME"))
    parser.add_argument("--profile", default="headless")
    parser.add_argument("--patch", default=None)
    parser.add_argument("--cwd", default=".")
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument("--record-decision", action="store_true")
    parser.add_argument("--outbox-dir", default=".c6-outbox")
    parser.add_argument("--skip-send", action="store_true", help="只采集并落盘 outbox")
    parser.add_argument("--pause-for-confirm", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.token and not args.skip_send:
        print("缺少令牌：设置 C6_TOKEN 环境变量或传 --token", file=sys.stderr)
        return 2
    if not args.collector:
        args.collector = f"{args.base_url.rstrip('/')}/v1/traces"
    dsh_version = _dsh_version(args.dsh_bin)

    context = StepContext(
        task_id=args.task_id,
        step_id=args.step_id,
        attempt=args.attempt,
        stage=args.stage,
        action=args.action,
        sub_task_id=args.sub_task_id,
    )
    session = StepTraceSession(context, data_source="dsh")
    runtime_context = {
        "dsh_version": dsh_version,
        "profile": args.profile,
        "patch": args.patch,
        "cwd": str(Path(args.cwd).resolve()),
    }
    print(f"task_id={context.task_id} step={context.step_id} attempt={context.attempt}")
    print(f"dsh={args.dsh_bin} version={dsh_version} 运行中…")

    try:
        result = trace_dsh_step(
            session,
            args.prompt,
            context_payload=runtime_context,
            context_summary="DSH 运行环境",
            record_decision=args.record_decision,
            dsh_bin=args.dsh_bin,
            dsh_home=args.dsh_home,
            profile=args.profile,
            patch=args.patch,
            cwd=args.cwd,
            timeout=args.timeout,
        )
    except DshRunError as exc:
        session.save(outbox_path(args, context))
        print(f"DSH 执行失败，批次已留在 outbox: {exc}", file=sys.stderr)
        return 1

    print(f"DSH 结束: exit={result.exit_code} session={result.session_id}")
    print_events(session)

    outbox = session.save(outbox_path(args, context))
    print(f"批次已落盘（待发布确认）: {outbox}")
    if args.skip_send:
        return 0
    if args.pause_for_confirm:
        input("收到 RabbitMQ 发布确认后按回车上传追踪…")
    else:
        print("模拟发布确认完成，开始上传正文与 OTLP 批次")

    client = C6Client(args.base_url, args.token, collector_url=args.collector)
    try:
        session.send(client)
        print(f"已发送到 collector={args.collector}")
        verify_trace(client, session, context, session.events[-1].status)
    except (TraceSendError, SystemExit) as exc:
        print(f"上报或校验失败，批次保留在 {outbox}: {exc}", file=sys.stderr)
        return 2

    outbox.unlink(missing_ok=True)
    print("校验通过，outbox 已清理")
    print(f"查询入口: {args.base_url}/ui/ （task_id={context.task_id}）")
    return 0


def _dsh_version(dsh_bin: str) -> str:
    try:
        done = subprocess.run(
            [dsh_bin, "--version"], capture_output=True, text=True, timeout=30
        )
    except OSError:
        return "unknown"
    return done.stdout.strip() or done.stderr.strip() or "unknown"


if __name__ == "__main__":
    sys.exit(main())
