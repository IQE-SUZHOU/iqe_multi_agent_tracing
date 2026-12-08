#!/usr/bin/env python3
"""编排层联调冒烟：触发一轮真实扫描，验证 C6 从 RabbitMQ 重建时间线。

前置：
  * 编排层 all-in-one 容器已启动，API 可访问；
  * C6 实例已指向同一个 broker（q.c6.* 队列由本脚本创建，C6 消费者随后连上）；
  * 本机可 docker exec 编排层容器（rabbitmqctl / 管理台 API / 起 mock Agent）。

2026-12-08 起的 all-in-one 镜像（2d51704）**不再内置 agent 进程**：q.agent.* 没有消费者时
扫描会停在 blocked。脚本会把 --agents-src 指向的 iqe_agents 源码拷进容器
（默认路径：仓库同级的 iqe-agent-orchestrator-develop/agents/src），按 bus-queues.json
逐 mode 起 12 个 agent 进程；若队列已有消费者则跳过。

用法示例：
  C6_TOKEN=... .venv/bin/python examples/orchestrator_trace_it.py \
      --orchestrator http://127.0.0.1:18081 \
      --c6 http://127.0.0.1:18091 \
      --container ci-it-allinone
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

C6_BINDINGS = (
    ("ci.cmd", "q.c6.cmd", "ci.cmd.#"),
    ("ci.result", "q.c6.results", "ci.result.#"),
    ("ci.event", "q.c6.events", "ci.event.#"),
)

AGENT_REMOTE_SRC = "/opt/iqe-agents-src"
AGENT_LOG_DIR = "/var/log/ci-triage"
AGENT_MODES_SCRIPT = (
    "from iqe_orchestrator.common import bus_config\n"
    "for k in bus_config.mode_keys():\n"
    "    m = bus_config.mode(k)\n"
    "    print('|'.join((k, m['stage'], m['mode'], m['account'],"
    " str(m['http_port']), m['cmd_queue'])))\n"
)
DEFAULT_AGENTS_SRC = (
    Path(__file__).resolve().parents[2] / "iqe-agent-orchestrator-develop" / "agents" / "src"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="C6 × 编排层联调冒烟")
    parser.add_argument("--orchestrator", default="http://127.0.0.1:18081")
    parser.add_argument("--c6", default="http://127.0.0.1:18091")
    parser.add_argument("--token", default=os.environ.get("C6_TOKEN", ""))
    parser.add_argument("--container", default="ci-it-allinone")
    parser.add_argument("--demo-pass", default="ci-demo-pass")
    parser.add_argument("--vhost", default="ci")
    parser.add_argument("--broker-user", default="c6_it")
    parser.add_argument("--broker-pass", default="c6-it-pass")
    parser.add_argument("--scenario", default="new_failure")
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument("--consumer-wait", type=float, default=90.0)
    parser.add_argument("--agents-src", default=str(DEFAULT_AGENTS_SRC))
    parser.add_argument("--skip-agents", action="store_true")
    parser.add_argument("--skip-provision", action="store_true")
    return parser.parse_args()


def request_json(
    method: str,
    url: str,
    *,
    token: str | None = None,
    body: Any = None,
    timeout: float = 10.0,
) -> Any:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = urllib.request.Request(url, data=data, method=method)
    request.add_header("Accept", "application/json")
    if body is not None:
        request.add_header("Content-Type", "application/json")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        raw = response.read()
    return json.loads(raw) if raw else {}


def docker_exec(
    container: str,
    *args: str,
    check: bool = True,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess:
    command = ["docker", "exec"]
    for name, value in (env or {}).items():
        command += ["-e", f"{name}={value}"]
    command += [container, *args]
    result = subprocess.run(command, capture_output=True, text=True, timeout=120)
    if check and result.returncode != 0:
        raise RuntimeError(
            f"docker exec {container} {' '.join(args)} 失败: {result.stderr.strip()}"
        )
    return result


def mgmt_call(
    args: argparse.Namespace, method: str, path: str, payload: dict | None = None
) -> tuple[int, str]:
    command = [
        "curl",
        "-sS",
        "-u",
        f"ci_integration:{args.demo_pass}",
        "-X",
        method,
        "-w",
        "\n%{http_code}",
        f"http://127.0.0.1:15672/api{path}",
    ]
    if payload is not None:
        command += ["-H", "content-type: application/json", "-d", json.dumps(payload)]
    result = docker_exec(args.container, *command)
    body, _, status = result.stdout.rpartition("\n")
    return int(status.strip() or 0), body.strip()


def provision_broker(args: argparse.Namespace) -> None:
    print(f"[1/6] 落只读账号 {args.broker_user} 与 q.c6.* 队列/绑定")
    add = docker_exec(
        args.container,
        "rabbitmqctl",
        "add_user",
        args.broker_user,
        args.broker_pass,
        check=False,
    )
    if add.returncode != 0 and "already exists" not in add.stderr:
        raise RuntimeError(f"add_user 失败: {add.stderr.strip()}")
    docker_exec(
        args.container, "rabbitmqctl", "change_password", args.broker_user, args.broker_pass
    )
    permissions = docker_exec(
        args.container,
        "rabbitmqctl",
        "set_permissions",
        "-p",
        args.vhost,
        args.broker_user,
        r"^q\.c6\..*$",
        "",
        r"^q\.c6\..*$",
    )
    if permissions.returncode != 0:
        raise RuntimeError(f"set_permissions 失败: {permissions.stderr.strip()}")
    for _exchange, queue, routing_key in C6_BINDINGS:
        status, body = mgmt_call(
            args, "PUT", f"/queues/{args.vhost}/{queue}", {"durable": True}
        )
        if status not in (201, 204):
            raise RuntimeError(f"声明队列 {queue} 失败: HTTP {status} {body[:200]}")
        status, body = mgmt_call(
            args,
            "POST",
            f"/bindings/{args.vhost}/e/{_exchange}/q/{queue}",
            {"routing_key": routing_key},
        )
        if status not in (201, 204):
            raise RuntimeError(f"绑定 {_exchange}->{queue} 失败: HTTP {status} {body[:200]}")


def queue_consumers(args: argparse.Namespace, queue: str) -> int:
    status, body = mgmt_call(args, "GET", f"/queues/{args.vhost}/{queue}")
    if status == 404:
        return 0
    if status != 200:
        raise RuntimeError(f"查询队列 {queue} 失败: HTTP {status} {body[:200]}")
    return int(json.loads(body).get("consumers") or 0)


def agent_modes(args: argparse.Namespace) -> list[dict[str, str]]:
    output = docker_exec(args.container, "python", "-c", AGENT_MODES_SCRIPT).stdout
    modes = []
    for line in output.splitlines():
        mode_key, stage, mode, account, port, queue = line.split("|")
        modes.append(
            {
                "mode_key": mode_key,
                "stage": stage,
                "mode": mode,
                "account": account,
                "port": port,
                "queue": queue,
            }
        )
    if not modes:
        raise RuntimeError("读不到 mode 清单（编排层 bus-queues.json 为空？）")
    return modes


def start_agents(args: argparse.Namespace) -> None:
    print("[2/6] 核对 q.agent.* 消费端（镜像不含 mock Agent，缺失则从源码拉起）")
    modes = agent_modes(args)
    missing = [m for m in modes if queue_consumers(args, m["queue"]) == 0]
    if not missing:
        print(f"    {len(modes)} 个 agent 队列均有消费者，跳过启动")
        return
    if args.skip_agents:
        raise RuntimeError(
            "以下 agent 队列没有消费者（--skip-agents 已指定）: "
            + ", ".join(m["queue"] for m in missing)
        )

    source = Path(args.agents_src)
    if not (source / "iqe_agents").is_dir():
        raise RuntimeError(f"--agents-src 下没有 iqe_agents 包: {source}")
    probe = docker_exec(
        args.container,
        "python",
        "-c",
        "import iqe_agents",
        check=False,
        env={"PYTHONPATH": AGENT_REMOTE_SRC},
    )
    if probe.returncode != 0:
        docker_exec(args.container, "mkdir", "-p", AGENT_REMOTE_SRC)
        copied = subprocess.run(
            ["docker", "cp", f"{source}/.", f"{args.container}:{AGENT_REMOTE_SRC}/"],
            capture_output=True,
            text=True,
            timeout=120,
        )
        if copied.returncode != 0:
            raise RuntimeError(f"拷入 agent 源码失败: {copied.stderr.strip()}")

    for item in missing:
        log_path = f"{AGENT_LOG_DIR}/agent-{item['mode_key']}.log"
        agent_env = {
            "AMQP_URL": f"amqp://{item['account']}:{args.demo_pass}@127.0.0.1:5672/ci",
            "PG_DSN": f"postgresql://postgres:{args.demo_pass}@127.0.0.1:5432/ci_triage",
            "PYTHONPATH": AGENT_REMOTE_SRC,
            "SVC": f"iqe.{item['mode_key']}",
            "AGENT_MODE": item["mode"],
            "HTTP_PORT": item["port"],
        }
        command = ["docker", "exec", "-d", "-u", "appuser"]
        for name, value in agent_env.items():
            command += ["-e", f"{name}={value}"]
        command += [
            args.container,
            "sh",
            "-c",
            f"exec python -m iqe_agents.{item['stage']}.main >> {log_path} 2>&1",
        ]
        started = subprocess.run(command, capture_output=True, text=True, timeout=60)
        if started.returncode != 0:
            raise RuntimeError(
                f"启动 agent {item['mode_key']} 失败: {started.stderr.strip()}"
            )
        print(f"    启动 {item['mode_key']}（{item['account']}，HTTP {item['port']}）")

    deadline = time.monotonic() + args.consumer_wait
    pending = {m["queue"]: m["mode_key"] for m in missing}
    while time.monotonic() < deadline:
        for queue in list(pending):
            if queue_consumers(args, queue) >= 1:
                pending.pop(queue)
        if not pending:
            print(f"    {len(missing)} 个 agent 已就绪，队列消费者齐全")
            return
        time.sleep(2)
    tails = []
    for mode_key in pending.values():
        tail = docker_exec(
            args.container,
            "tail",
            "-5",
            f"{AGENT_LOG_DIR}/agent-{mode_key}.log",
            check=False,
        )
        tails.append(f"{mode_key}:\n{tail.stdout.strip()}")
    raise RuntimeError(
        "agent 未连上队列: " + ", ".join(pending) + "\n" + "\n".join(tails)
    )


def wait_for_consumers(args: argparse.Namespace) -> None:
    print("[3/6] 等待 C6 消费者连上三个观察队列")
    deadline = time.monotonic() + args.consumer_wait
    pending = {queue for _exchange, queue, _rk in C6_BINDINGS}
    while time.monotonic() < deadline:
        for queue in sorted(pending):
            status, body = mgmt_call(args, "GET", f"/queues/{args.vhost}/{queue}")
            if status == 404:
                continue
            if status != 200:
                raise RuntimeError(f"查询队列 {queue} 失败: HTTP {status} {body[:200]}")
            if int(json.loads(body).get("consumers") or 0) >= 1:
                pending.discard(queue)
        if not pending:
            print("    C6 消费者已就绪: " + ", ".join(q for _e, q, _r in C6_BINDINGS))
            return
        time.sleep(2)
    raise RuntimeError(
        "C6 未连上观察队列: " + ", ".join(sorted(pending))
        + "；确认 C6 实例的 C6_AMQP_URL 指向本 broker（vhost 与账号见 --help）"
    )


def wait_for_timeline(args: argparse.Namespace, task_id: str, timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    url = f"{args.c6}/api/v1/tasks/{task_id}/timeline"
    while time.monotonic() < deadline:
        try:
            return request_json("GET", url, token=args.token)
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                raise RuntimeError(
                    f"查询时间线失败: HTTP {exc.code} {exc.read()[:200]!r}"
                ) from exc
            time.sleep(1)
    raise RuntimeError(f"C6 未收录任务 {task_id} 的时间线（等待 {timeout:.0f}s）")


def task_events(args: argparse.Namespace, task_id: str) -> list[dict]:
    payload = request_json(
        "GET", f"{args.c6}/api/v1/tasks/{task_id}/events?limit=1000", token=args.token
    )
    return payload.get("events", [])


def verify_job_task(args: argparse.Namespace, task_id: str) -> dict:
    timeline = wait_for_timeline(args, task_id)
    steps = timeline["timeline"]
    events = task_events(args, task_id)
    kinds = [event["kind"] for event in events]
    statuses = [step["status"] for step in steps]

    problems = []
    if any(status in (None, "dispatched") for status in statuses):
        problems.append(f"存在未收到结果的步骤: {statuses}")
    if kinds.count("step.dispatched") != len(steps):
        problems.append(f"dispatch 事件 {kinds.count('step.dispatched')} 条 ≠ 步骤数 {len(steps)}")
    results = [kind for kind in kinds if kind in ("step.completed", "step.failed")]
    if len(results) != len(steps):
        problems.append(f"结果事件 {len(results)} 条 ≠ 步骤数 {len(steps)}")
    if "ci.event.task.closed" not in kinds:
        problems.append(f"缺 task.closed 事件（实际事件: {sorted(set(kinds))}）")
    if not any(step["duration_ms"] for step in steps):
        problems.append("所有步骤都缺 duration_ms")

    if problems:
        raise RuntimeError(f"任务 {task_id} 校验失败: " + "; ".join(problems))
    return {
        "task_id": task_id,
        "steps": len(steps),
        "statuses": {status: statuses.count(status) for status in sorted(set(statuses))},
        "stages": sorted({step["stage"] for step in steps if step["stage"]}),
        "events": len(events),
        "has_closed": True,
    }


def verify_scan_event(args: argparse.Namespace, scan_id: str) -> int:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        events = task_events(args, scan_id)
        if events:
            kinds = [event["kind"] for event in events]
            if "ci.event.task.created" not in kinds:
                raise RuntimeError(f"扫描 {scan_id} 缺 task.created 事件: {kinds}")
            return len(events)
        time.sleep(1)
    raise RuntimeError(f"C6 未收录扫描 {scan_id} 的事件")


def main() -> int:
    args = parse_args()
    if not args.token:
        print("缺少令牌：设置 C6_TOKEN 环境变量或传 --token", file=sys.stderr)
        return 2

    config = request_json("GET", f"{args.orchestrator}/api/config")
    build = config.get("build", {})
    print(f"编排层 {args.orchestrator} version={build.get('version')} tag={build.get('tag')}")

    if not args.skip_provision:
        provision_broker(args)
    start_agents(args)
    wait_for_consumers(args)

    print(f"[4/6] 触发一轮扫描 scenario={args.scenario}（等待任务跑完）")
    started = time.monotonic()
    scan = request_json(
        "POST",
        f"{args.orchestrator}/api/scan",
        body={"scenario": args.scenario, "wait": True},
        timeout=args.timeout,
    )
    elapsed = time.monotonic() - started
    print(
        f"    scan_id={scan.get('scan_id')} status={scan.get('status')} "
        f"任务 {len(scan.get('tasks') or [])} 个，耗时 {elapsed:.1f}s"
    )
    if scan.get("status") != "done":
        raise RuntimeError(f"扫描未完成: status={scan.get('status')} error={scan.get('error')}")
    job_tasks = scan.get("tasks") or []
    dispatch_ids = scan.get("dispatch_task_ids") or []
    if not job_tasks or not dispatch_ids:
        raise RuntimeError("扫描结果缺少任务或下发 id，无法核对链路")

    print("[5/6] 核对 C6 时间线")
    for dispatch_id in dispatch_ids:
        timeline = wait_for_timeline(args, dispatch_id)
        steps = timeline["timeline"]
        if not steps or any(step["status"] in (None, "dispatched") for step in steps):
            raise RuntimeError(f"下发任务 {dispatch_id} 的 monitor 步骤未完成: {steps}")
        print(f"    下发 {dispatch_id}: {len(steps)} 步，状态 {steps[0]['status']}")
    summaries = [verify_job_task(args, task_id) for task_id in job_tasks]
    for summary in summaries:
        print(
            f"    任务 {summary['task_id']}: {summary['steps']} 步 {summary['statuses']}，"
            f"事件 {summary['events']} 条（含 task.closed）"
        )
    stages = sorted({stage for summary in summaries for stage in summary["stages"]})
    max_steps = max(summary["steps"] for summary in summaries)
    if max_steps < 3:
        raise RuntimeError(
            f"没有任务走到多步工作流（各任务步数: {[s['steps'] for s in summaries]}）"
        )
    if len(stages) < 3:
        raise RuntimeError(f"工作流覆盖的 stage 太少: {stages}")
    print(f"    工作流覆盖 {len(stages)} 个 stage: {', '.join(stages)}（最长 {max_steps} 步）")

    print("[6/6] 核对扫描事件")
    scan_events = verify_scan_event(args, scan["scan_id"])
    print(f"    scan {scan['scan_id']}: {scan_events} 条事件（含 task.created）")

    print(
        f"\n校验通过：编排层 {build.get('version')} → RabbitMQ → C6 全链路可用，"
        f"任务 {len(summaries)} 个、下发 {len(dispatch_ids)} 个"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except Exception as exc:  # noqa: BLE001 - CLI 顶层统一打印失败原因
        print(f"\n校验失败：{exc}", file=sys.stderr)
        raise SystemExit(1) from exc
