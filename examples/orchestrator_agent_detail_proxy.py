#!/usr/bin/env python3
"""代理原型：按 step_id/attempt 把编排层任务详情和 C6 的 agent 处理过程拼起来。

这是未来编排层 StageDetail「处理过程」列要调的代理接口的最小实现：

  1. ``GET {orchestrator}/api/tasks/{task_id}/detail`` → stage_runs
     （每行带 stage / mode / step_id / attempt / status / latency_ms）；
  2. 逐行调 C6 ``GET /api/v1/tasks/{task_id}/steps/{step_id}/{attempt}/agent``；
  3. 合并成一份「编排层台账 + agent 事件 + 正文」的视图输出。

join 键是 ``task_id + step_id + attempt``——两侧都已存在，无需新增字段。
C6 没有该步骤的 agent 事件时（mock agent 不上报）该行标记 ``agent_trace: null``，
不影响其它行。

用法：
  C6_TOKEN=... .venv/bin/python examples/orchestrator_agent_detail_proxy.py \\
      --task-id mock-01M9CBMAWVM1 --with-content

  # 只看合并结果、打印 JSON：
  ... --task-id <task_id> --json /tmp/merged.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from typing import Any


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orchestrator", default=os.environ.get("ORCH_BASE_URL", "http://127.0.0.1:18081"))
    parser.add_argument("--c6", default=os.environ.get("C6_BASE_URL", "http://127.0.0.1:18091"))
    parser.add_argument("--token", default=os.environ.get("C6_TOKEN", ""))
    parser.add_argument("--task-id", required=True)
    parser.add_argument(
        "--with-content",
        action="store_true",
        help="把事件引用的正文一起取回（默认只列 content_id）",
    )
    parser.add_argument("--max-body-chars", type=int, default=6000)
    parser.add_argument("--json", default=None, help="把合并结果写到该文件")
    return parser.parse_args()


def get_json(url: str, token: str | None = None, *, allow_404: bool = False) -> Any:
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            raw = response.read()
    except urllib.error.HTTPError as exc:
        if allow_404 and exc.code == 404:
            return None
        raise
    return json.loads(raw) if raw else {}


def get_text(url: str, token: str | None, timeout: float = 15.0) -> str:
    request = urllib.request.Request(url)
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode("utf-8", errors="replace")


def join_task(args: argparse.Namespace) -> dict:
    detail = get_json(f"{args.orchestrator.rstrip('/')}/api/tasks/{args.task_id}/detail")
    runs = detail.get("trace") or []
    merged: list[dict] = []
    joined = 0
    for run in runs:
        step_id = run.get("step_id")
        attempt = run.get("attempt")
        entry: dict[str, Any] = {
            "stage": run.get("stage"),
            "mode": run.get("mode"),
            "step_id": step_id,
            "attempt": attempt,
            "status": run.get("status"),
            "latency_ms": run.get("latency_ms"),
            "error": run.get("error"),
            "agent_trace": None,
        }
        if step_id and attempt:
            trace = get_json(
                f"{args.c6.rstrip('/')}/api/v1/tasks/{args.task_id}"
                f"/steps/{step_id}/{attempt}/agent",
                args.token,
                allow_404=True,
            )
            if trace is not None:
                events = trace.get("events") or []
                entry["agent_trace"] = {"event_count": len(events), "events": events}
                if events:
                    joined += 1
                if args.with_content and args.token:
                    contents: dict[str, Any] = {}
                    for event in events:
                        ref = event.get("content_ref")
                        if not ref or ref in contents:
                            continue
                        body = get_text(
                            f"{args.c6.rstrip('/')}/api/v1/content/{ref}", args.token
                        )
                        try:
                            parsed = json.loads(body)
                        except json.JSONDecodeError:
                            parsed = body
                        if isinstance(parsed, str) and len(parsed) > args.max_body_chars:
                            parsed = parsed[: args.max_body_chars] + "…（截断）"
                        contents[ref] = parsed
                    entry["agent_trace"]["contents"] = contents
        merged.append(entry)
    return {
        "task_id": args.task_id,
        "run_count": len(runs),
        "joined_count": joined,
        "stage_runs": merged,
    }


def print_summary(result: dict) -> None:
    print(
        f"task_id={result['task_id']}  stage_runs={result['run_count']}  "
        f"有 C6 处理过程={result['joined_count']}"
    )
    for run in result["stage_runs"]:
        trace = run["agent_trace"]
        tail = ""
        if trace:
            kinds = " → ".join(str(e.get("kind")) for e in trace["events"] if e.get("kind"))
            tail = f"  C6[{trace['event_count']}]: {kinds[:100]}"
        print(
            f"  {run['stage']:<10} {str(run['mode']):<10} step={run['step_id']} "
            f"attempt={run['attempt']} status={run['status']} "
            f"latency={run['latency_ms']}ms{tail}"
        )


def main() -> int:
    args = parse_args()
    result = join_task(args)
    print_summary(result)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump(result, handle, ensure_ascii=False, indent=1)
        print(f"合并结果已写入 {args.json}")
    return 0 if result["joined_count"] else 1


if __name__ == "__main__":
    sys.exit(main())
