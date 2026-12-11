#!/usr/bin/env python3
"""DSH 桥接 Agent：消费编排层 triage.classify 命令，用真实 DSH 分诊并把过程上报 C6。

最小链路验证脚本（不是生产部署形态），做的事和 mock agent 完全同构：

  收命令 → 拆 v3 信封业务区 → 跑 DSH headless（C6 适配器记录事件与正文）
  → 按 triage 输出契约组装结论 → 发布 result 信封（等 publisher confirm）→ ack
  → 最后把追踪批次发给 C6（失败只告警，不影响调度链路）。

依赖编排层仓库的 iqe_agents 包（--agents-src），本脚本不复制其契约代码。
venv 需额外安装：aio-pika、jsonschema、python-ulid（即 iqe_agents 的 bus/envelope 依赖）。

用法示例：
  AMQP_URL='amqp://<account>:<pass>@127.0.0.1:25672/ci' \\
  C6_TOKEN=... PYTHONPATH= \\
  .venv/bin/python examples/orchestrator_dsh_agent.py --once

  # 只验证 MQ 链路、不上报 C6：
  ... --once --skip-c6
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
import traceback
from pathlib import Path
from typing import Any

STAGE = "triage"
MODE = "classify"
MODE_KEY = f"{STAGE}.{MODE}"

RCA_VALUES = {"driver", "test", "environment", "infrastructure", "unknown"}
PATH_VALUES = {"internal", "external"}
INTERNAL_COMPONENTS = {"ci-infra", "test", "toolchain", "apt-repo", "install"}
LOG_MARKERS = ("error", "fail", "panic", "oops", "timeout", "assert", "fatal", "bug:")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--agents-src",
        default=os.environ.get("IQE_AGENTS_SRC", "/tmp/agents-2d51704/agents/src"),
        help="编排层 iqe_agents 包源码目录（与运行中的编排层版本保持一致）",
    )
    parser.add_argument("--dsh-bin", default=os.environ.get("DSH_BIN", "dsh"))
    parser.add_argument("--dsh-home", default=os.environ.get("DSH_HOME"))
    parser.add_argument("--profile", default="headless")
    parser.add_argument(
        "--patch",
        default=str(
            Path(__file__).resolve().parent / "dsh-local-model.patch.yml"
        ),
        help="DSH 叠加补丁（本机默认指向 strata 本地模型）",
    )
    parser.add_argument("--cwd", default=".")
    parser.add_argument("--dsh-timeout", type=float, default=120.0)
    parser.add_argument(
        "--c6-base-url", default=os.environ.get("C6_BASE_URL", "http://127.0.0.1:18091")
    )
    parser.add_argument("--c6-collector", default=os.environ.get("C6_COLLECTOR_URL"))
    parser.add_argument("--token", default=os.environ.get("C6_TOKEN", ""))
    parser.add_argument("--skip-c6", action="store_true", help="不上报 C6（只验证 MQ 回传）")
    parser.add_argument("--outbox-dir", default=".c6-outbox")
    parser.add_argument("--max-runs", type=int, default=0, help="处理 N 条命令后退出；0=不设上限")
    parser.add_argument("--once", action="store_true", help="等价于 --max-runs 1")
    parser.add_argument("--idle-timeout", type=float, default=180.0)
    return parser.parse_args()


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def _extract_json(text: str) -> dict | None:
    decoder = json.JSONDecoder()
    for index, char in enumerate(text or ""):
        if char != "{":
            continue
        try:
            value, _ = decoder.raw_decode(text[index:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    return None


def _key_frames(log_excerpt: str, limit: int = 5) -> list[str]:
    lines = [line.strip() for line in (log_excerpt or "").splitlines() if line.strip()]
    picked = [line for line in lines if any(m in line.lower() for m in LOG_MARKERS)]
    if len(picked) < limit:
        picked += [line for line in lines if line not in picked]
    return picked[:limit]


def _fallback_verdict(business: dict) -> dict:
    signature = str(business.get("signature") or "")
    family = signature.split(":")[0] if ":" in signature else ""
    context = business.get("context") or {}
    component = str(context.get("component") or context.get("family") or family or "unknown")
    rca = family if family in RCA_VALUES else "unknown"
    path = "internal" if component in INTERNAL_COMPONENTS else "external"
    return {"rca": rca, "path": path, "confidence": 0.3, "reason": "确定性回落（DSH 输出未解析）"}


def build_prompt(env: dict, business: dict) -> str:
    context = json.dumps(business.get("context") or {}, ensure_ascii=False)[:1200]
    log_excerpt = (business.get("log_excerpt") or "")[:3000]
    return (
        "你是 CI 失败分诊助手。先用 bash 工具执行 `echo triage-check ok`，"
        "然后基于下面信息做判断，最后只输出一行 JSON"
        "（不要 Markdown 代码块，不要多余文字）：\n"
        '{"rca": "<driver|test|environment|infrastructure|unknown>", '
        '"path": "<internal|external>", "confidence": <0到1的小数>, '
        '"reason": "<一句话理由>"}\n\n'
        f"任务: {env.get('task_id')}\n"
        f"job: {business.get('job')}  build: {business.get('build')}  "
        f"signal: {business.get('signal')}  signature: {business.get('signature')}\n"
        f"上下文: {context}\n\n"
        f"日志摘要（截断）:\n{log_excerpt}\n"
    )


def build_output(env: dict, business: dict, verdict: dict, dsh_result: Any) -> dict:
    """按 triage.classify 输出契约组装结论（字段与 mock 剧本一致）。"""
    context = business.get("context") or {}
    signature = business.get("signature")
    component = str(
        context.get("component")
        or context.get("family")
        or (str(signature).split(":")[0] if signature else "")
        or "unknown"
    )
    rca = str(verdict.get("rca") or "unknown")
    if rca not in RCA_VALUES:
        rca = "unknown"
    path = str(verdict.get("path") or "external")
    if path not in PATH_VALUES:
        path = "external"
    try:
        confidence = max(0.0, min(1.0, float(verdict.get("confidence", 0.3))))
    except (TypeError, ValueError):
        confidence = 0.3
    reason = str(verdict.get("reason") or "")[:300]
    frames = _key_frames(business.get("log_excerpt") or "")
    notes = [
        f"DSH 分诊（qwen3.8-flash-next, 本地 strata）：rca={rca}，"
        f"path={path}，confidence={confidence:.2f}。{reason}",
        f"DSH session={dsh_result.session_id} exit={dsh_result.exit_code}，"
        f"处理过程已上报 C6。",
    ]
    return {
        "task_id": env.get("task_id") or business.get("task_id"),
        "rca": rca,
        "path": path,
        "component": component,
        "os_stage": context.get("failed_stage"),
        "signature": signature,
        "duplicate_of": None,
        "confidence": round(confidence, 2),
        "key_frames": frames,
        "routed_reason": f"DSH 桥接判定组件 {component} 走 {path} 路径（最终由闸门 1 决策）",
        "kb_refs": [],
        "triage_notes": notes[:10],
        "evidence": [
            {"kind": "dsh_final", "note": reason or "DSH 未给出理由"},
            {
                "kind": "command",
                "note": f"dsh session={dsh_result.session_id} exit={dsh_result.exit_code}",
            },
        ],
        "skill_refs": [],
        "llm_calls": 1,
    }


class DshBridge:
    def __init__(self, args: argparse.Namespace, bus_mod: Any):
        self.args = args
        self.bus_mod = bus_mod
        self.bus: Any = None
        self.runs = 0
        self.max_runs = 1 if args.once else args.max_runs
        self.run_lock = asyncio.Lock()
        self.done = asyncio.Event()
        self.c6_client = None
        if not args.skip_c6:
            if not args.token:
                raise SystemExit("缺少 C6 令牌：设置 C6_TOKEN 或传 --token（或加 --skip-c6）")
            from iqe_c6_trace.adapters.trace import C6Client

            self.c6_client = C6Client(
                args.c6_base_url,
                args.token,
                collector_url=args.c6_collector,
            )

    async def handle(self, message: Any) -> None:
        from iqe_agents.common.envelope import (
            age_ms,
            has_task_ref,
            load,
            make_result,
            unwrap_input,
            wrap_output,
        )

        try:
            env = load(message.body)
        except Exception as exc:
            log(f"信封不合法，进死信: {exc}")
            await self.bus_mod.nack_to_dlq(message)
            return

        if env.get("msg_type") != "command":
            await message.ack()
            return
        if not has_task_ref(env):
            log("命令缺少 task_id，进死信")
            await self.bus_mod.nack_to_dlq(message)
            return

        mode = str((env.get("payload") or {}).get("mode") or "")
        if env.get("stage") != STAGE or mode != MODE:
            log(f"队列归属不符（stage={env.get('stage')} mode={mode}），进死信")
            await self.bus_mod.nack_to_dlq(message)
            return

        task_id = env.get("task_id")
        step_id = str(env.get("step_id") or "triage")
        attempt = int(env.get("attempt") or 1)
        key = env.get("idempotency_key")
        log(f"收到命令 task_id={task_id} step_id={step_id} attempt={attempt} key={key}")

        if age_ms(env) > int(env.get("ttl_ms") or 3600000):
            result = make_result(
                command=env,
                status="expired",
                error={"code": "timeout", "detail": "ttl expired"},
            )
            await self.bus.publish_result(env, result)
            await message.ack()
            return

        business, _orch = unwrap_input((env.get("payload") or {}).get("input"))
        session = None
        status = "ok"
        error = None
        output = None
        dsh_result = None
        async with self.run_lock:
            try:
                from iqe_c6_trace.adapters.dsh import trace_dsh_step
                from iqe_c6_trace.adapters.trace import StepContext, StepTraceSession

                context = StepContext(
                    task_id=str(task_id),
                    step_id=step_id,
                    attempt=attempt,
                    stage=STAGE,
                    action=MODE,
                )
                session = StepTraceSession(context, data_source="dsh")
                run_options: dict[str, Any] = {
                    "dsh_bin": self.args.dsh_bin,
                    "profile": self.args.profile,
                    "patch": self.args.patch or None,
                    "cwd": self.args.cwd,
                    "timeout": self.args.dsh_timeout,
                }
                if self.args.dsh_home:
                    run_options["dsh_home"] = self.args.dsh_home
                log("运行 DSH headless…")
                dsh_result = await asyncio.to_thread(
                    trace_dsh_step,
                    session,
                    build_prompt(env, business),
                    context_payload={
                        "task_id": task_id,
                        "job": business.get("job"),
                        "build": business.get("build"),
                        "signal": business.get("signal"),
                        "signature": business.get("signature"),
                        "context": business.get("context"),
                        "log_excerpt": (business.get("log_excerpt") or "")[:6000],
                    },
                    context_summary="triage 命令输入摘要",
                    record_decision=False,
                    **run_options,
                )
                verdict = _extract_json(dsh_result.final_text or "") or _fallback_verdict(business)
                if verdict.get("rca") not in RCA_VALUES or verdict.get("path") not in PATH_VALUES:
                    coerced = _fallback_verdict(business)
                    coerced.update(
                        {
                            k: verdict[k]
                            for k in ("rca", "path", "confidence", "reason")
                            if k in verdict
                        }
                    )
                    verdict = coerced
                output = build_output(env, business, verdict, dsh_result)
                log(
                    f"DSH 完成 session={dsh_result.session_id} rca={output['rca']} "
                    f"path={output['path']} confidence={output['confidence']}"
                )
            except Exception as exc:
                status = "retryable"
                error = {"code": "dsh_failed", "detail": str(exc)[:300]}
                log(f"DSH 执行失败: {exc}")
                traceback.print_exc()

        result = make_result(
            command=env,
            status=status,
            output=wrap_output(output, command=env) if output is not None else None,
            error=error,
            produced_by=STAGE,
        )
        try:
            await self.bus.publish_result(env, result)
        except Exception as exc:
            log(f"结果发布失败（不 ack，等待 redeliver）: {exc}")
            await self.bus_mod.nack_to_dlq(message)
            return
        await message.ack()
        log(f"结果已发布并 ack（status={status}）")

        if session is not None:
            outbox_dir = Path(self.args.outbox_dir)
            outbox = session.save(outbox_dir / f"{task_id}.{step_id}.{attempt}.json")
            log(f"追踪批次已落盘: {outbox}")
            if self.c6_client is not None:
                try:
                    await asyncio.to_thread(session.send, self.c6_client)
                    log(
                        f"追踪已上报 C6（{self.args.c6_base_url}, "
                        f"{len(session.events)} 个事件）"
                    )
                except Exception as exc:
                    log(f"C6 上报失败（不影响调度结果）: {exc}")

        self.runs += 1
        if self.max_runs and self.runs >= self.max_runs:
            self.done.set()


async def run(args: argparse.Namespace) -> int:
    # 项目自己的 src 与编排层 agents 源码都要可导入
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
    sys.path.insert(0, args.agents_src)

    from iqe_agents.common import bus as bus_mod

    bridge = DshBridge(args, bus_mod)
    bridge.bus = await bus_mod.connect(prefetch=1)
    await bus_mod.consume_mode(bridge.bus, MODE_KEY, bridge.handle)
    log(
        f"桥接 agent 就绪：mode={MODE_KEY} queue={bus_mod.bus_config.mode_queue(MODE_KEY)[0]} "
        f"dsh={args.dsh_bin} patch={args.patch}"
    )
    rc = 0
    try:
        await asyncio.wait_for(bridge.done.wait(), timeout=args.idle_timeout)
    except TimeoutError:
        log(f"{args.idle_timeout:.0f}s 内未处理到命令，退出")
        rc = 1
    finally:
        await bridge.bus.close()
    return rc


def main() -> int:
    args = parse_args()
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
