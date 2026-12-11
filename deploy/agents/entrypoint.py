#!/usr/bin/env python3
"""12 个编排层 mode 的通用 Agent 容器入口：DSH / Codex CLI 真实 LLM。

一个容器一个 mode（编排层约定：一个 mode 一条命令队列、一套 broker 账号）。
本进程只消费 ``q.agent.<stage>.<mode>``，流程与 mock agent 同构：

  收命令 → 取业务输入 → 跑 LLM 运行时（C6 适配器记录事件与正文）
  → 按 mode_profiles 的出参骨架组装结论 → 追踪批次先落盘 outbox
  → 发布 result 信封（等 publisher confirm）→ ack → 上报 C6
  （成功即删 outbox；失败留待重启重放）。

运行时由 ``AGENT_RUNTIME`` 选择：

  dsh    DSH headless（``dsh --profile ... exec``），DSH_BIN/DSH_PATCH 等配置
  codex  Codex CLI（``codex exec --json``），CODEX_BIN/CODEX_EXTRA_ARGS 等配置；
         模型与 provider 由 CODEX_HOME/config.toml 提供（start.sh 生成）

全部配置走环境变量（容器友好；启动即自检，不合法直接退出）：

  AMQP_URL            必填，agent 账号连接串
  AGENT_MODE          必填，<stage>.<mode>，必须是 12 个 mode 之一
  AGENT_RUNTIME       默认 dsh；dsh 或 codex
  AGENT_CONCURRENCY   默认 1：broker prefetch 上限。LLM 单次十几秒，
                      >1 会让后续命令排在自己进程里，编排层先判 timeout
  AGENT_TIMEOUT_S     可选，覆盖该 mode 的运行端预算（默认见 mode_profiles）
  MAX_RUNS            默认 0（常驻）；>0 处理 N 条后退出，联调用
  CHECK_ONLY          1 = 只做启动自检（依赖导入 / 运行时二进制 / 目录）后退出
  C6_ENABLED          默认 true；false 则只回 MQ 不报 C6
  C6_BASE_URL         启用 C6 时必填（如 http://c6-trace:8090）
  C6_API_TOKEN        启用 C6 时必填
  C6_COLLECTOR_URL    可选，OTLP collector
  C6_OUTBOX_DIR       追踪批次落盘目录（C6 启用时），默认 /var/lib/c6-outbox；
                      启动时重放目录里未上报成功的批次
  C6_RECORD_DECISION  默认 false；true 时把 LLM 最终回答原文作为 decision 事件入库
  C6_RECORD_THINKING  默认 true；每段 thinking/reasoning 全文作为 reasoning 事件入库
  DSH_BIN             默认 dsh
  DSH_HOME            可选，DSH 配置目录
  DSH_PROFILE         默认 headless
  DSH_PATCH           可选，DSH 叠加补丁 yml（模型/provider 配置）
  DSH_REASONING_EFFORT    由 start.sh 写入 llm.patch.yml，默认 medium（默认思考强度
                      下单步 10~20s，复杂步骤超节点超时）
  CODEX_BIN           默认 codex
  CODEX_REASONING_EFFORT  由 start.sh 写入 config.toml，默认 low（默认思考强度
                      下单次门禁 17~21s，超出节点 20s 超时）
  CODEX_EXTRA_ARGS    可选，附加给 codex exec 的参数（空格分隔），
                      默认 --skip-git-repo-check
  WORK_DIR            每次运行的独立工作目录，默认 /var/lib/llm-agent/work
  ORCH_BASE_URL       可选，reporting.subtask 拉任务详情的编排层地址
                      （如 http://127.0.0.1:8080）
  LOG_LEVEL           默认 info

状态语义：LLM 异常/超时回 ``retryable``（编排层映射 failed 并按
STAGE_MAX_ATTEMPTS 重试）；TTL 过期回 ``expired``；未知 stage/mode 进死信。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shlex
import shutil
import signal
import sys
import time
import traceback
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from mode_profiles import MODE_SPECS, ModeSpec, extract_json, project_task_detail

log = logging.getLogger("llm-agent")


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
    spec: ModeSpec
    runtime: str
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
    codex_bin: str
    codex_extra_args: list[str]
    timeout_s: float
    work_dir: Path
    orch_base_url: str
    log_level: str

    @property
    def mode_key(self) -> str:
        return self.spec.mode_key

    @classmethod
    def from_env(cls) -> Settings:
        mode_key = _env("AGENT_MODE")
        if not mode_key:
            raise SystemExit("缺少 AGENT_MODE（取 12 个 mode 之一：" + "、".join(MODE_SPECS) + "）")
        spec = MODE_SPECS.get(mode_key)
        if spec is None:
            raise SystemExit(f"未知 mode {mode_key!r}；本入口支持：" + "、".join(MODE_SPECS))

        runtime = _env("AGENT_RUNTIME", "dsh").lower()
        if runtime not in ("dsh", "codex"):
            raise SystemExit(f"AGENT_RUNTIME 只能是 dsh 或 codex，当前为 {runtime!r}")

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
        if runtime == "dsh" and dsh_patch:
            patch_path = Path(dsh_patch)
            if not patch_path.is_file():
                raise SystemExit(f"DSH_PATCH 不存在: {dsh_patch}")
            # 每次运行以独立工作目录为 cwd，相对路径会解析不到，统一转成绝对路径
            dsh_patch = str(patch_path.resolve())

        extra_default = "--skip-git-repo-check" if runtime == "codex" else ""
        codex_extra = shlex.split(_env("CODEX_EXTRA_ARGS", extra_default))

        return cls(
            amqp_url=amqp_url,
            spec=spec,
            runtime=runtime,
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
            codex_bin=_env("CODEX_BIN", "codex"),
            codex_extra_args=codex_extra,
            timeout_s=_env_float("AGENT_TIMEOUT_S", spec.timeout_s),
            work_dir=Path(_env("WORK_DIR", "/var/lib/llm-agent/work")),
            orch_base_url=_env("ORCH_BASE_URL"),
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


def fetch_task_detail(base_url: str, task_id: str, timeout: float = 8.0) -> dict | None:
    url = f"{base_url.rstrip('/')}/api/tasks/{task_id}/detail"
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            data = json.loads(response.read().decode("utf-8"))
    except Exception as exc:
        log.warning("拉取任务详情失败（报告走兜底数据）: %s", exc)
        return None
    return data if isinstance(data, dict) else None


def contract_problem(stage: str, mode: str, output: dict) -> str | None:
    """出参契约软校验：与 mock runtime 一致，违反只告警不阻断。"""
    try:
        import jsonschema
        from iqe_agents.common.contracts import validate_stage_contract

        jsonschema.validate(output, validate_stage_contract(stage, "output", mode))
    except jsonschema.ValidationError as exc:
        where = "/".join(map(str, exc.absolute_path)) or "$"
        return f"{where}: {exc.message}"[:300]
    except Exception as exc:  # 契约文档缺失/依赖缺失不应拦住调度链路
        return f"契约校验未执行: {exc}"[:300]
    return None


class LlmAgent:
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

    async def _aux_for(self, business: dict, task_id: str) -> dict | None:
        """reporting.subtask 需要任务详情；其余 mode 无副手数据。"""
        if self.s.mode_key != "reporting.subtask" or not self.s.orch_base_url:
            return None
        detail = await asyncio.to_thread(fetch_task_detail, self.s.orch_base_url, task_id)
        return project_task_detail(detail)

    def _make_session(self, task_id: str, step_id: str, attempt: int) -> Any:
        from iqe_c6_trace.adapters.trace import StepContext, StepTraceSession

        spec = self.s.spec
        context = StepContext(
            task_id=task_id,
            step_id=step_id,
            attempt=attempt,
            stage=spec.stage,
            action=spec.mode,
        )
        return StepTraceSession(context, data_source=self.s.runtime)

    def _run_llm(
        self,
        session: Any,
        prompt: str,
        business: dict,
        *,
        task_id: str,
        step_id: str,
        attempt: int,
    ) -> Any:
        """按运行时跑一次 LLM，返回 RunResult；异常时 session 已 finish 由调用方上报。"""
        spec = self.s.spec
        run_dir = self.s.work_dir / (f"{safe_name(task_id)}.{safe_name(step_id)}.{attempt}")
        run_dir.mkdir(parents=True, exist_ok=True)
        common = {
            "context_payload": business,
            "context_summary": f"{spec.mode_key} 命令输入摘要",
            "record_decision": self.s.c6_record_decision,
            "record_thinking": self.s.c6_record_thinking,
            "timeout": self.s.timeout_s,
            "cwd": str(run_dir),
        }
        if self.s.runtime == "dsh":
            from iqe_c6_trace.adapters.dsh import trace_dsh_step

            options: dict[str, Any] = {
                "dsh_bin": self.s.dsh_bin,
                "profile": self.s.dsh_profile,
                "patch": self.s.dsh_patch,
            }
            if self.s.dsh_home:
                options["dsh_home"] = self.s.dsh_home
            return trace_dsh_step(session, prompt, **common, **options)
        from iqe_c6_trace.adapters.codex import trace_codex_step

        return trace_codex_step(
            session,
            prompt,
            **common,
            codex_bin=self.s.codex_bin,
            extra_args=list(self.s.codex_extra_args),
        )

    async def _handle(self, message: Any) -> None:
        from iqe_agents.common.envelope import age_ms, has_task_ref, load, make_result

        spec = self.s.spec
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
        if env.get("stage") != spec.stage or mode != spec.mode:
            log.error(
                "队列归属不符（stage=%s mode=%s 期望 %s），进死信",
                env.get("stage"),
                mode,
                spec.mode_key,
            )
            await self.bus_mod.nack_to_dlq(message)
            return

        task_id = str(env.get("task_id"))
        step_id = str(env.get("step_id") or spec.mode)
        attempt = int(env.get("attempt") or 1)
        key = env.get("idempotency_key")
        log.info(
            "收到命令 task_id=%s step_id=%s attempt=%s key=%s",
            task_id,
            step_id,
            attempt,
            key,
        )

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

        input_part = (env.get("payload") or {}).get("input")
        business = dict(input_part) if isinstance(input_part, dict) else {}

        session = None
        status = "ok"
        error = None
        output = None
        run_result = None
        started = time.monotonic()
        try:
            aux = await self._aux_for(business, task_id)
            prompt = spec.prompt(business, aux)
            log.info(
                "运行 %s（mode=%s attempt=%s，预算 %.0fs）…",
                self.s.runtime,
                spec.mode_key,
                attempt,
                self.s.timeout_s,
            )
            session = self._make_session(task_id, step_id, attempt)
            run_result = await asyncio.to_thread(
                self._run_llm,
                session,
                prompt,
                business,
                task_id=task_id,
                step_id=step_id,
                attempt=attempt,
            )
            llm = extract_json(run_result.final_text or "")
            try:
                output = spec.output(business, llm, aux)
            except Exception:
                log.warning("出参组装失败，用空模型输出兜底:\n%s", traceback.format_exc())
                output = spec.output(business, None, aux)
            log.info(
                "%s 完成 session=%s exit=%s 耗时 %.1fs",
                self.s.runtime,
                getattr(run_result, "session_id", None) or getattr(run_result, "thread_id", None),
                run_result.exit_code,
                time.monotonic() - started,
            )
            problem = contract_problem(spec.stage, spec.mode, output)
            if problem:
                log.warning(
                    "%s 输出未完全满足 %s 契约（软校验，不阻断）: %s",
                    spec.mode_key,
                    spec.mode_key,
                    problem,
                )
        except Exception as exc:
            status = "retryable"
            code = "timeout" if "Timeout" in type(exc).__name__ else f"{self.s.runtime}_failed"
            error = {"code": code, "detail": str(exc)[:300]}
            log.error("%s 执行失败（%.1fs）: %s", self.s.runtime, time.monotonic() - started, exc)
            log.error("%s", traceback.format_exc())

        outbox: Path | None = None
        if session is not None and self.c6_client is not None:
            outbox = self.s.outbox_dir / (
                f"{safe_name(spec.mode_key)}.{safe_name(task_id)}."
                f"{safe_name(step_id)}.{attempt}.json"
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
            output=output if output is not None else None,
            error=error,
            produced_by=spec.stage,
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
    binary = settings.dsh_bin if settings.runtime == "dsh" else settings.codex_bin
    found = shutil.which(binary)
    if not found and Path(binary).is_file():
        found = binary
    if not found:
        raise SystemExit(f"找不到 {settings.runtime} 可执行文件: {binary}（检查 PATH）")

    settings.outbox_dir.mkdir(parents=True, exist_ok=True)
    settings.work_dir.mkdir(parents=True, exist_ok=True)

    # 依赖缺失要在启动阶段就炸，而不是收到第一条命令才炸
    import iqe_agents.common.bus  # noqa: F401
    import iqe_agents.common.contracts  # noqa: F401

    import iqe_c6_trace.adapters.trace  # noqa: F401

    if settings.runtime == "dsh":
        import iqe_c6_trace.adapters.dsh  # noqa: F401
    else:
        import iqe_c6_trace.adapters.codex  # noqa: F401

    log.info(
        "自检通过: mode=%s runtime=%s bin=%s patch=%s outbox=%s work=%s",
        settings.mode_key,
        settings.runtime,
        found,
        settings.dsh_patch or "<无>",
        settings.outbox_dir,
        settings.work_dir,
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

    agent = LlmAgent(settings, bus_mod)
    agent.bus = await bus_mod.connect(prefetch=settings.concurrency)
    if agent.c6_client is not None:
        sent, failed = await asyncio.to_thread(replay_outbox, settings, agent.c6_client)
        if sent or failed:
            log.info("outbox 重放完成: 成功 %s，失败 %s（失败批次保留，下轮再试）", sent, failed)
    consumer = await bus_mod.consume_mode(agent.bus, settings.mode_key, agent.handle)
    # consume_mode 会按 bus-queues.json 重设 QoS；这里覆盖成容器并发上限，
    # 用 broker 背压代替进程内排队，避免后续命令白等一轮超时
    await agent.bus.channel.set_qos(prefetch_count=settings.concurrency)

    queue_name, _bind, config_prefetch = bus_config.mode_queue(settings.mode_key)
    log.info(
        "就绪: mode=%s queue=%s prefetch=%s(配置 %s) runtime=%s c6=%s",
        settings.mode_key,
        queue_name,
        settings.concurrency,
        config_prefetch,
        settings.runtime,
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
            await asyncio.wait_for(agent.idle.wait(), timeout=settings.timeout_s + 30)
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
    os.environ.setdefault("SVC", f"llm-{settings.mode_key.replace('.', '-')}-agent")
    log.info(
        "配置: mode=%s runtime=%s amqp=%s c6=%s",
        settings.mode_key,
        settings.runtime,
        redact_url(settings.amqp_url),
        settings.c6_base_url or "-",
    )
    preflight(settings)
    if settings.check_only:
        log.info("CHECK_ONLY=1：自检通过，退出")
        return 0
    return asyncio.run(run(settings))


if __name__ == "__main__":
    sys.exit(main())
