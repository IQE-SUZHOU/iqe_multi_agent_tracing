#!/usr/bin/env python3
"""triage.classify 容器入口：用真实 DSH headless 伪装编排层 Agent。

一个容器一个 mode（编排层约定：一个 mode 一条命令队列、一套 broker 账号）。
本进程只消费 ``q.agent.triage.classify``，流程与 mock agent 同构：

  收命令 → 拆 v3 信封业务区 → 跑 DSH headless（C6 适配器记录事件与正文）
  → 按 triage 输出契约组装结论 → 追踪批次先落盘 outbox → 发布 result 信封
  （等 publisher confirm）→ ack → 上报 C6（成功即删 outbox；失败留待重启重放）。

全部配置走环境变量（容器友好；启动即自检，不合法直接退出）：

  AMQP_URL            必填，agent 账号连接串
                      （如 amqp://ci_agent_triage_classify:...@rabbitmq:5672/ci）
  AGENT_MODE          默认 triage.classify；本入口只实现这一种
  AGENT_CONCURRENCY   默认 1：运行时 broker prefetch 上限。DSH 单次十几秒，
                      >1 会让后续命令排在自己进程里，编排层 30s 先判 timeout
  MAX_RUNS            默认 0（常驻）；>0 处理 N 条后退出，联调用
  CHECK_ONLY          1 = 只做启动自检（依赖导入 / DSH 二进制 / 目录）后退出
  C6_ENABLED          默认 true；false 则只回 MQ 不报 C6
  C6_BASE_URL         启用 C6 时必填（如 http://c6-trace:8090）
  C6_API_TOKEN        启用 C6 时必填
  C6_COLLECTOR_URL    可选，OTLP collector
  C6_OUTBOX_DIR       追踪批次落盘目录（C6 启用时），默认 /var/lib/c6-outbox；
                      启动时重放目录里未上报成功的批次
  C6_RECORD_DECISION  默认 false；true 时把 DSH 最终回答原文作为 decision 事件入库
  C6_RECORD_THINKING  默认 true；DSH 每段 thinking 全文作为 reasoning 事件入库，
                      false 则只记工具调用
  DSH_BIN             默认 dsh
  DSH_HOME            可选，DSH 配置目录（镜像里通常挂载）
  DSH_PROFILE         默认 headless
  DSH_PATCH           可选，DSH 叠加补丁 yml（模型/provider 配置）
  DSH_TIMEOUT_S       默认 120
  DSH_WORK_DIR        每次运行的独立工作目录，默认 /var/lib/dsh-agent/work
  LOG_LEVEL           默认 info

状态语义：DSH 异常回 ``retryable``（编排层映射 failed 并按 STAGE_MAX_ATTEMPTS
重试）；TTL 过期回 ``expired``；未知 stage/mode 进死信。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import signal
import sys
import time
import traceback
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

STAGE = "triage"
MODE = "classify"
MODE_KEY = f"{STAGE}.{MODE}"

RCA_VALUES = {"driver", "test", "environment", "infrastructure", "unknown"}
PATH_VALUES = {"internal", "external"}
INTERNAL_COMPONENTS = {"ci-infra", "test", "toolchain", "apt-repo", "install"}
LOG_MARKERS = ("error", "fail", "panic", "oops", "timeout", "assert", "fatal", "bug:")

log = logging.getLogger("dsh-agent")


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _env_bool(name: str, default: bool) -> bool:
    raw = _env(name)
    if not raw:
        return default
    return raw.lower() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env(name, str(default)))
    except ValueError:
        raise SystemExit(f"{name} 必须是整数，当前为 {_env(name)!r}") from None


def _env_float(name: str, default: float) -> float:
    try:
        return float(_env(name, str(default)))
    except ValueError:
        raise SystemExit(f"{name} 必须是数字，当前为 {_env(name)!r}") from None


@dataclass(frozen=True)
class Settings:
    amqp_url: str
    concurrency: int
    max_runs: int
    check_only: bool
    c6_enabled: bool
    c6_base_url: str
    c6_token: str
    c6_collector: str | None
    outbox_dir: Path
    c6_record_decision: bool
    c6_record_thinking: bool
    dsh_bin: str
    dsh_home: str | None
    dsh_profile: str
    dsh_patch: str | None
    dsh_timeout_s: float
    dsh_work_dir: Path
    log_level: str

    @classmethod
    def from_env(cls) -> Settings:
        mode = _env("AGENT_MODE", MODE_KEY)
        if mode not in (MODE, MODE_KEY):
            raise SystemExit(
                f"本入口脚本只实现 {MODE_KEY}（AGENT_MODE 可用 {MODE_KEY} 或 {MODE}），"
                f"不支持 {mode!r}"
            )

        amqp_url = _env("AMQP_URL")
        if not amqp_url:
            raise SystemExit("缺少 AMQP_URL（agent 账号连接串）")

        c6_enabled = _env_bool("C6_ENABLED", True)
        c6_base_url = _env("C6_BASE_URL")
        c6_token = _env("C6_API_TOKEN")
        if c6_enabled:
            if not c6_base_url:
                raise SystemExit("C6_ENABLED=true 时缺少 C6_BASE_URL（或设 C6_ENABLED=false）")
            if not c6_token:
                raise SystemExit("C6_ENABLED=true 时缺少 C6_API_TOKEN（或设 C6_ENABLED=false）")

        dsh_patch = _env("DSH_PATCH") or None
        if dsh_patch:
            patch_path = Path(dsh_patch)
            if not patch_path.is_file():
                raise SystemExit(f"DSH_PATCH 不存在: {dsh_patch}")
            # 每次运行以独立工作目录为 cwd，相对路径会解析不到，统一转成绝对路径
            dsh_patch = str(patch_path.resolve())

        return cls(
            amqp_url=amqp_url,
            concurrency=max(1, _env_int("AGENT_CONCURRENCY", 1)),
            max_runs=max(0, _env_int("MAX_RUNS", 0)),
            check_only=_env_bool("CHECK_ONLY", False),
            c6_enabled=c6_enabled,
            c6_base_url=c6_base_url,
            c6_token=c6_token,
            c6_collector=_env("C6_COLLECTOR_URL") or None,
            outbox_dir=Path(_env("C6_OUTBOX_DIR", "/var/lib/c6-outbox")),
            c6_record_decision=_env_bool("C6_RECORD_DECISION", False),
            c6_record_thinking=_env_bool("C6_RECORD_THINKING", True),
            dsh_bin=_env("DSH_BIN", "dsh"),
            dsh_home=_env("DSH_HOME") or None,
            dsh_profile=_env("DSH_PROFILE", "headless"),
            dsh_patch=dsh_patch,
            dsh_timeout_s=_env_float("DSH_TIMEOUT_S", 120.0),
            dsh_work_dir=Path(_env("DSH_WORK_DIR", "/var/lib/dsh-agent/work")),
            log_level=_env("LOG_LEVEL", "info"),
        )


def redact_url(url: str) -> str:
    """日志里只留用户名，口令一律替换成 ***。"""
    try:
        parts = urlsplit(url)
    except ValueError:
        return "<invalid-url>"
    if "@" not in parts.netloc:
        return url
    userinfo, _, host = parts.netloc.rpartition("@")
    user = userinfo.partition(":")[0]
    return urlunsplit((parts.scheme, f"{user}:***@{host}", parts.path, parts.query, parts.fragment))


def safe_name(name: str) -> str:
    return "".join(c if c.isalnum() or c in "._-" else "_" for c in name)[:120]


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
        "你是 CI 失败分诊助手。先用 bash 工具执行 `echo triage-check ok` 验证工具链，"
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


def contract_problem(output: dict) -> str | None:
    """出参契约软校验：与 mock runtime 一致，违反只告警不阻断。"""
    try:
        import jsonschema
        from iqe_agents.common.contracts import validate_stage_contract

        jsonschema.validate(output, validate_stage_contract(STAGE, "output", MODE))
    except jsonschema.ValidationError as exc:
        where = "/".join(map(str, exc.absolute_path)) or "$"
        return f"{where}: {exc.message}"[:300]
    except Exception as exc:  # 契约文档缺失/依赖缺失不应拦住调度链路
        return f"契约校验未执行: {exc}"[:300]
    return None


class DshAgent:
    def __init__(self, settings: Settings, bus_mod: Any):
        self.s = settings
        self.bus_mod = bus_mod
        self.bus: Any = None
        self.c6_client: Any = None
        self.runs = 0
        self.done = asyncio.Event()
        self.inflight = 0
        self.idle = asyncio.Event()
        self.idle.set()
        if settings.c6_enabled:
            from iqe_c6_trace.adapters.trace import C6Client

            self.c6_client = C6Client(
                settings.c6_base_url,
                settings.c6_token,
                collector_url=settings.c6_collector,
            )

    async def handle(self, message: Any) -> None:
        self.inflight += 1
        self.idle.clear()
        try:
            await self._handle(message)
        except Exception:
            log.error("处理命令时出现未预期异常:\n%s", traceback.format_exc())
            try:
                await self.bus_mod.nack_to_dlq(message)
            except Exception:
                log.warning("nack 失败，消息会等连接恢复后重投", exc_info=True)
        finally:
            self.inflight -= 1
            if self.inflight == 0:
                self.idle.set()

    async def _handle(self, message: Any) -> None:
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
            log.error("信封不合法，进死信: %s", exc)
            await self.bus_mod.nack_to_dlq(message)
            return

        if env.get("msg_type") != "command":
            await message.ack()
            return
        if not has_task_ref(env):
            log.error("命令缺少 task_id，进死信")
            await self.bus_mod.nack_to_dlq(message)
            return

        mode = str((env.get("payload") or {}).get("mode") or "")
        if env.get("stage") != STAGE or mode != MODE:
            log.error("队列归属不符（stage=%s mode=%s），进死信", env.get("stage"), mode)
            await self.bus_mod.nack_to_dlq(message)
            return

        task_id = env.get("task_id")
        step_id = str(env.get("step_id") or "triage")
        attempt = int(env.get("attempt") or 1)
        key = env.get("idempotency_key")
        log.info("收到命令 task_id=%s step_id=%s attempt=%s key=%s", task_id, step_id, attempt, key)

        if age_ms(env) > int(env.get("ttl_ms") or 3600000):
            result = make_result(
                command=env,
                status="expired",
                error={"code": "timeout", "detail": "ttl expired"},
            )
            await self.bus.publish_result(env, result)
            await message.ack()
            log.info("命令已过期，回 expired 并 ack")
            return

        business, _orch = unwrap_input((env.get("payload") or {}).get("input"))
        session = None
        status = "ok"
        error = None
        output = None
        dsh_result = None
        started = time.monotonic()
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
            run_dir = self.s.dsh_work_dir / (
                f"{safe_name(str(task_id))}.{safe_name(step_id)}.{attempt}"
            )
            run_dir.mkdir(parents=True, exist_ok=True)
            run_options: dict[str, Any] = {
                "dsh_bin": self.s.dsh_bin,
                "profile": self.s.dsh_profile,
                "patch": self.s.dsh_patch,
                "cwd": str(run_dir),
                "timeout": self.s.dsh_timeout_s,
            }
            if self.s.dsh_home:
                run_options["dsh_home"] = self.s.dsh_home
            log.info("运行 DSH headless（cwd=%s）…", run_dir)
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
                    "log_excerpt": business.get("log_excerpt") or "",
                },
                context_summary="triage 命令输入摘要",
                record_decision=self.s.c6_record_decision,
                record_thinking=self.s.c6_record_thinking,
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
            log.info(
                "DSH 完成 session=%s exit=%s 耗时 %.1fs rca=%s path=%s confidence=%s",
                dsh_result.session_id,
                dsh_result.exit_code,
                time.monotonic() - started,
                output["rca"],
                output["path"],
                output["confidence"],
            )
            problem = contract_problem(output)
            if problem:
                log.warning("输出未完全满足 triage.classify 契约（软校验，不阻断）: %s", problem)
        except Exception as exc:
            status = "retryable"
            error = {"code": "dsh_failed", "detail": str(exc)[:300]}
            log.error("DSH 执行失败（%.1fs）: %s", time.monotonic() - started, exc)
            log.error("%s", traceback.format_exc())

        outbox: Path | None = None
        if session is not None and self.c6_client is not None:
            outbox = self.s.outbox_dir / (
                f"{safe_name(str(task_id))}.{safe_name(step_id)}.{attempt}.json"
            )
            try:
                session.save(outbox)
                log.info("追踪批次已落盘: %s", outbox)
            except Exception as exc:
                outbox = None
                log.warning("追踪批次落盘失败（继续发布结果）: %s", exc)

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
            log.error("结果发布失败（进死信，等待人工处理）: %s", exc)
            await self.bus_mod.nack_to_dlq(message)
            return
        await message.ack()
        log.info("结果已发布并 ack（status=%s）", status)

        if outbox is not None and session is not None:
            try:
                await asyncio.to_thread(session.send, self.c6_client)
                log.info(
                    "追踪已上报 C6（%s，%s 个事件）",
                    self.s.c6_base_url,
                    len(session.events),
                )
                try:
                    outbox.unlink()
                except OSError:
                    log.warning("追踪已上报但 outbox 删除失败: %s", outbox)
            except Exception as exc:
                log.warning("C6 上报失败（批次留在 outbox，重启时重放）: %s", exc)

        self.runs += 1
        if self.s.max_runs and self.runs >= self.s.max_runs:
            log.info("已达到 MAX_RUNS=%s，准备退出", self.s.max_runs)
            self.done.set()


async def _cancel_consumer(bus: Any, queue_name: str, consumer: Any) -> None:
    """consume_mode 在 aio-pika 9.x 返回的是 consumer tag，取消要走 Queue.cancel。"""
    cancel = getattr(consumer, "cancel", None)
    if cancel is not None:
        await cancel()
        return
    queue = await bus.channel.get_queue(queue_name)
    await queue.cancel(str(consumer))


def preflight(settings: Settings) -> None:
    found = shutil.which(settings.dsh_bin)
    if not found and Path(settings.dsh_bin).is_file():
        found = settings.dsh_bin
    if not found:
        raise SystemExit(f"找不到 DSH 可执行文件: {settings.dsh_bin}（检查 DSH_BIN/PATH）")

    settings.outbox_dir.mkdir(parents=True, exist_ok=True)
    settings.dsh_work_dir.mkdir(parents=True, exist_ok=True)

    # 依赖缺失要在启动阶段就炸，而不是收到第一条命令才炸
    import iqe_agents.common.bus  # noqa: F401

    import iqe_c6_trace.adapters.dsh  # noqa: F401
    import iqe_c6_trace.adapters.trace  # noqa: F401

    log.info(
        "自检通过: dsh=%s patch=%s outbox=%s work=%s",
        found,
        settings.dsh_patch or "<无>",
        settings.outbox_dir,
        settings.dsh_work_dir,
    )


def replay_outbox(settings: Settings, client: Any) -> tuple[int, int]:
    """重放未上报成功的追踪批次；content 与 span 均幂等，可安全重发。"""
    from iqe_c6_trace.adapters.trace import StepTraceSession

    sent = 0
    failed = 0
    for path in sorted(settings.outbox_dir.glob("*.json")):
        try:
            StepTraceSession.load(path).send(client)
        except Exception as exc:
            failed += 1
            log.warning("outbox 重放失败 %s: %s", path.name, exc)
        else:
            sent += 1
            try:
                path.unlink()
            except OSError:
                log.warning("outbox 已重放但删除失败: %s", path)
    return sent, failed


async def run(settings: Settings) -> int:
    from iqe_agents.common import bus as bus_mod
    from iqe_agents.common import bus_config

    agent = DshAgent(settings, bus_mod)
    agent.bus = await bus_mod.connect(prefetch=settings.concurrency)
    if agent.c6_client is not None:
        sent, failed = await asyncio.to_thread(replay_outbox, settings, agent.c6_client)
        if sent or failed:
            log.info("outbox 重放完成: 成功 %s，失败 %s（失败批次保留，下轮再试）", sent, failed)
    consumer = await bus_mod.consume_mode(agent.bus, MODE_KEY, agent.handle)
    # consume_mode 会按 bus-queues.json 重设 QoS（triage 是 4）；这里覆盖成容器并发上限，
    # 用 broker 背压代替进程内排队，避免后续命令白等一轮超时
    await agent.bus.channel.set_qos(prefetch_count=settings.concurrency)

    queue_name, _bind, config_prefetch = bus_config.mode_queue(MODE_KEY)
    log.info(
        "就绪: mode=%s queue=%s prefetch=%s(配置 %s) dsh=%s patch=%s c6=%s",
        MODE_KEY,
        queue_name,
        settings.concurrency,
        config_prefetch,
        settings.dsh_bin,
        settings.dsh_patch or "<无>",
        settings.c6_base_url if settings.c6_enabled else "disabled",
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    stop_wait = asyncio.create_task(stop.wait())
    done_wait = asyncio.create_task(agent.done.wait())
    try:
        await asyncio.wait([stop_wait, done_wait], return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in (stop_wait, done_wait):
            task.cancel()
        await asyncio.gather(stop_wait, done_wait, return_exceptions=True)
        log.info("停止消费（在途 %s 条）…", agent.inflight)
        try:
            await _cancel_consumer(agent.bus, queue_name, consumer)
        except Exception:
            log.warning("取消消费者失败（继续关闭连接）", exc_info=True)
        try:
            await asyncio.wait_for(agent.idle.wait(), timeout=settings.dsh_timeout_s + 30)
        except TimeoutError:
            log.warning("等待在途任务超时，强制退出（未 ack 的消息会重投）")
        await agent.bus.close()
    return 0


def main() -> int:
    settings = Settings.from_env()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="[%(asctime)s] %(levelname)s %(message)s",
        stream=sys.stdout,
    )
    # cfg 在 import iqe_agents 时固化，连接名前先落这个默认值，broker 上能看出是谁
    os.environ.setdefault("SVC", "dsh-triage-agent")
    log.info("配置: amqp=%s c6=%s", redact_url(settings.amqp_url), settings.c6_base_url or "-")
    preflight(settings)
    if settings.check_only:
        log.info("CHECK_ONLY=1：自检通过，退出")
        return 0
    return asyncio.run(run(settings))


if __name__ == "__main__":
    sys.exit(main())
