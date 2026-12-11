# C6 Agent 采集接入指南

适用范围为 A/D 组的 DeepSeek Harness（DSH）Agent 和 B 组的 Codex CLI Agent。接入完成后，可以用编排层派发的任务和步骤标识，在 C6 下钻查询工具调用、结果、执行上下文和业务决策摘要。

本仓库已提供按编排层 12 个 `stage.mode` 容器化的现成落地（DSH 3 个 + Codex 9 个，含思考档位、失败尝试上报与 outbox 重放），部署步骤、实测数据与已知限制见 [deploy/agents/README.md](deploy/agents/README.md)。

## 1. 联调准备

| 入口 | 本机 Docker 联调地址 | 用途 |
| --- | --- | --- |
| Collector | `http://127.0.0.1:4318/v1/traces` | Agent 发送 OTLP/HTTP JSON 事件 |
| C6 HTTP | `http://127.0.0.1:18090` | 上传正文、查询时间线及单步明细 |
| C6 就绪检查 | `http://127.0.0.1:18090/readyz` | 检查 C6 与数据库连通 |

1. 向 C 组确认测试环境的两个地址和鉴权方式。本仓库自带的 C6 部署可设 `C6_ALLOW_INSECURE=true` 关闭令牌校验（内网默认）；关闭后查询、正文和 OTLP 上报都不校验 `Authorization`，客户端携带占位值或不带均可。对接要求令牌的环境时，正文上传和查询都需要该 Token，Collector 转发到 C6 时会携带配置好的 Token。
2. 从 **Agent Worker 所在环境** 检查网络。在 C6 Compose 的同一网络内，服务可使用 `http://otel-collector:4318/v1/traces` 和 `http://c6-trace:8090`。其他容器或机器使用 C 组确认的可达地址。启用鉴权时，Token 通过部署密钥注入 Worker，采集代码只在上传正文和查询时使用；免鉴权部署可保留占位值。
3. 各组选定一个已有的 `stage.mode` 作为首个接入点，沿用该阶段的 RabbitMQ 业务账号、命令队列及回执路由。联调真 Agent 时用隔离的测试队列环境，或让该测试 mode 仅由目标 Agent 消费，避免和 Mock 分到同一批任务。

C 组已提供接收、入库和查询服务。自行搭建联调环境时，先按部署说明配置 `.env`，再在 C6 仓库运行 `docker compose up -d otel-collector`。C6 宿主机端口以 `C6_HTTP_PORT` 配置为准。各组在现有 Worker 中接入下列运行时采集逻辑，并复用自己的 RabbitMQ 回执发布入口。

## 2. 两种运行端共用的接入逻辑

### 从命令信封提取关联键

| OTLP 属性 | 类型 | 取值 |
| --- | --- | --- |
| `c6.task_id` | string | 原样使用命令信封的 `task_id`，保留完整后缀 |
| `c6.sub_task_id` | string，可省略 | 对齐任务信封显式提供的 `sub_task_id`。兼容旧信封时可沿用 C6 已识别的 `case_id` |
| `c6.step_id` | string | 命令信封的 `step_id` |
| `c6.attempt` | int | 命令信封的 `attempt`，从 1 起 |
| `c6.stage`、`c6.action` | string | `stage` 和命令的 `payload.mode`，例如 `triage` 和 `classify` |
| `c6.kind` | string | 事件类型，见下表 |
| `c6.agent_seq` | int | 同一次步骤尝试内从 1 递增，由采集适配层分配 |

当前编排层的 Monitor 派发和后续工作流命令可以分别使用 `task_<时间戳>_<随机值>` 和 `task_<时间戳>_<随机值>_0` 等标识。例如，收到带 `_0` 的 `task_id` 且没有独立子任务字段，事件和正文均带完整 `task_id`，并省略 `sub_task_id`。先在 C6 时间线核对实际步骤键，再用同一组键上报。DSH 会话 ID 和 Codex thread ID 可用于运行端诊断。C6 通过任务和步骤键关联，派发顺序由 RabbitMQ 旁路采集生成。

### 保存哪些事件

| `c6.kind` | 适配层记录时机 | 推荐内容 |
| --- | --- | --- |
| `step_started` | Worker 进入本次业务步骤 | 执行起始时间 |
| `context` | 确定本步业务输入时 | 构建号、制品或上游证据引用等获准采集的上下文 |
| `tool_call` | 运行时发出工具调用事件时 | `gen_ai.tool.name`、`gen_ai.tool.call.id`、脱敏后的参数正文引用 |
| `tool_result` | 运行时发出工具结束事件时 | 同一个调用 ID、结果正文引用。退出码、错误类别和工具耗时可作为正文中的结构化字段 |
| `reasoning` | 运行时发出模型思考块时（DSH `thinking` 帧 / Codex `reasoning` item） | 思考全文以 `text/plain` 正文引用入库，`c6.summary` 保留前 2048 字符；由 `record_thinking` 控制，默认开启 |
| `decision` | Worker 或 Skill 产出可用于业务复盘的解释时 | 在 `c6.summary` 中记录结论、主要依据和证据引用，当前摘要最长 2048 字符 |
| `step_finished` | Worker 完成本次执行并形成业务回执时 | `c6.status` 取已发布回执的 `payload.status`，`c6.duration_ms` 填本步总耗时 |

在写入本地暂存前，按工具和业务场景配置字段白名单、脱敏和长度限制。决策摘要来自业务输出或证据归纳。完整会话日志、运行时指令和凭据留在运行端；模型思考块按 `record_thinking` 开关处理，默认全量入库，内容未获准进入 C6 时关闭。

`agent_seq` 按本次执行的采集顺序分配，独立于 DSH 的 `event.seq` 和 Codex 的 `item.id`。重发保持同一事件的步骤键、序号和 span ID。编排层发出新的 `attempt` 时，该次执行从 1 重新编号。

### 把发送挂在 RabbitMQ 发布确认之后

1. **执行时采集。** Worker 从命令信封建立步骤上下文，调用 DSH 或 Codex CLI，同时把筛选后的事件暂存在本次执行中。运行时回调里只采集，HTTP 发送由后台执行。
2. **回执发布前持久化。** 将本次脱敏后的事件批次、正文、稳定的业务回执 `msg_id` 和幂等键写入本地持久化待发送队列（outbox），初始状态为待确认。正文 ID 和事件序号在这一步分配。
3. **确认后释放。** 按原业务流程发布结果。收到 RabbitMQ 正向发布确认，并检查发布没有收到路由退回后，将该批追踪标为可发送。正常结果和已确认发布的失败回执都走该步骤。发布超时或断线时保留待确认状态，用原消息 ID 对账，或按现有业务幂等流程重投原回执后再释放。
4. **后台上报。** 先上传正文，再把这次尝试的事件合批发送给 Collector。`step_started` 和 `step_finished` 放在同一批，确保本次明细到达时步骤摘要落在最终状态。工具状态和耗时放正文，步骤级的 `c6.status` 和 `c6.duration_ms` 仅由 `step_finished` 上报。当前 C6 使用这两个属性更新步骤摘要。
5. **失败重试与验收。** 遇到网络超时、限流或服务暂时不可用时退避重试原批次和原正文。格式错误或鉴权错误记录原因并等待修复。Collector 返回 2xx 表示完成接收，最终入库通过 C6 查询核对。若响应明确返回 `partialSuccess.rejectedSpans > 0`，定位拒收字段并补发修正的事件。未核实 Collector 的持久入队保证时，先保留 outbox 记录，查到 C6 入库后再清理。追踪发送异常由后台处理，业务结果仍走原有发布流程。

## 3. A/D 组接入 DSH

**接入位置**。在启动 DSH 的 Worker 中调用 Python SDK 的 `harness.run(..., on_notification=...)`。若已用其他语言的 DSH SDK，订阅同一 `session.event` 通知，并限定在当前步骤关联的会话及其子会话。先在目标环境用 `dsh --version` 确认版本，并锁定生产使用的 SDK 与运行时版本。

截至 2026-12-08，`deepseek-harness-sdk` 尚未发布到 PyPI，本机实测 DSH 0.2.0-rc.2 也没有附带可安装的 Python SDK。仓库已提供基于 `dsh --profile headless --json` 的可复用适配器（见本节“headless 适配器”），可直接接入 Worker；SDK 发布后只需替换采集层，C6 事件契约不变。

1. 通过团队原有的 DSH 配置启动 `DeepSeekHarness`。新接 SDK 时，Python 包名为 `deepseek-harness-sdk`，提供 `from deepseek_harness import DeepSeekHarness`。SDK 启动时显式传入该 Agent 专用的 `dsh_home` 或 `DSH_HOME`。
2. 每次独立业务尝试分配单独的 DSH session。同一 session 内依赖历史的多次执行由 Worker 串行安排，并把每次执行关联到对应步骤。SDK 是同步接口，异步 RabbitMQ Worker 可将该调用放入工作线程。
3. 从 `notification.payload.event` 读取事件。`tool/call` 的 `data.callId` 和 `tool/result` 的 `data.message.toolCallId` 对应同一次工具调用。事件 `time` 为 Unix 毫秒，转成 OTLP 纳秒时乘以 `1_000_000`。
4. SDK 返回后，用 `final_response` 和 `finish_reason` 走团队原有的业务输出校验和回执逻辑，再由发布确认释放追踪批次。DSH 自身的轮次结束只用于判断运行结果。

下列片段中的 `emit_tool(kind, time_ns, call_id, tool_name, fields)` 由 Worker 提供。它从 `fields` 投影获准字段，生成正文引用和事件，再累积到当前步骤的批次。采集错误由 Worker 记录和计数，回调保持轻量。

```python
from uuid import uuid4


def run_dsh(harness, prompt, emit_tool):
    call_names = {}

    def on_notification(note):
        if note.method != "session.event":
            return
        event = note.payload["event"]
        event_type = event["type"]
        if event_type not in {"tool/call", "tool/result"}:
            return

        session_id = note.payload["sessionId"]
        time_ns = event["time"] * 1_000_000
        data = event["data"]
        if event_type == "tool/call":
            call_id = f"{session_id}:{data['callId']}"
            call_names[call_id] = data["name"]
            emit_tool("tool_call", time_ns, call_id, data["name"], {
                "arguments": data["arguments"],
            })
        else:
            message = data["message"]
            call_id = f"{session_id}:{message['toolCallId']}"
            emit_tool("tool_result", time_ns, call_id, call_names.get(call_id), {
                "content": message.get("content", []),
                "is_error": message.get("isError", False),
            })

    return harness.run(prompt, session_id=uuid4().hex, on_notification=on_notification)
```

`arguments` 是运行时提供的 JSON 字符串。按工具解析和筛选，解析失败时仅保留错误类别及已知的调用标识。工具结果优先取获准采集的结构化字段或文本摘要。SDK 会话中如有多个子会话，样例用 `sessionId:callId` 区分同名调用。 [DSH Python SDK](https://github.com/deepseek-ai/deepseek-harness/blob/master/python/sdk/README.zh.md) · [DSH SDK 协议](https://github.com/deepseek-ai/deepseek-harness/blob/master/packages/sdk/protocol/README.zh.md)

### headless 适配器

`iqe_c6_trace.adapters.trace` 提供 `StepContext`、`StepTraceSession` 和 `C6Client`：会话按 `agent_seq` 累积事件、生成 OTLP JSON、序列化 outbox。`send()` 先上传全部正文（超过 32MB 的正文按 UTF-8 字符边界自动分片，事件属性给出 `c6.content_parts` / `c6.content_refs` 分片清单），再按 8MB 上限分批发送 OTLP（C6 服务端限制是单条正文 64MB、单批 16MB）。`iqe_c6_trace.adapters.dsh` 负责启动 `dsh --profile headless --json`、逐行解析并映射事件。Worker 只需决定落盘与发送时机：

```python
from iqe_c6_trace.adapters.dsh import trace_dsh_step
from iqe_c6_trace.adapters.trace import C6Client, StepContext, StepTraceSession

context = StepContext(
    task_id=cmd.task_id, step_id=cmd.step_id, attempt=cmd.attempt,
    stage=cmd.stage, action=cmd.payload["mode"], sub_task_id=cmd.sub_task_id,
)
session = StepTraceSession(context, data_source="dsh")
result = trace_dsh_step(
    session, prompt,
    dsh_bin="dsh", patch="<团队模型补丁>", cwd=work_dir, timeout=300,
    context_payload={"build": build_id}, context_summary="执行上下文",
    record_thinking=True, record_decision=False,
)
session.save(outbox_path)   # 发布回执前落盘，状态为待确认
# … 发布业务回执并收到 RabbitMQ 正向确认 …
session.send(C6Client(c6_base_url, token, collector_url=collector_url))
```

| DSH 帧 | 映射行为 |
| --- | --- |
| `session` | 读取 `sessionId` 供运行端诊断，不单独上报 |
| `tool_call` | 上报 `tool_call`，`c6.agent_seq` 递增，`gen_ai.tool.name` 取 `tool`，参数写入正文 |
| `tool_result` | 按 `callId` 配对上报 `tool_result`，状态、本地耗时和结果写入正文 |
| `thinking` | 上报 `reasoning`：思考全文（`text/plain`）入库；`record_thinking=False` 时整帧忽略 |
| `status`（`turn_end`）+ 进程退出码 | 决定 `step_finished` 的 `c6.status`：`completed` 且退出码 0 为 `ok`，否则 `failed`；超时为 `timeout` |
| `final` | 仅 `record_decision=True` 时截断为 `decision` 摘要 |
| `text` 等其余帧 | 不上报，留在运行端 |

适配器自动写入 `c6.source=agent` 和 `c6.data_source=dsh`，步骤明细接口可直接查到。已知限制：

- headless 帧不带事件时间，`ts_agent` 取 Worker 读到该行的本地时间；耗时为本地观察值。
- headless 只暴露 `tool_call`/`tool_result`/`thinking` 等运行帧，没有 token 级事件；`callId` 仅在同一次运行内配对。
- 字段白名单和脱敏仍按第 2 节在 Worker 的 `arguments`/`result` 上完成；`record_decision=True` 会把最终回复写入摘要，内容未获准进入 C6 时不要开启。`record_thinking` 默认开启，思考全文入库前如含敏感原文应在 Worker 侧关闭或预处理。
- 已实测版本为 DSH 0.2.0-rc.2，升级后先用样例任务核对帧类型和字段名。

真实 DSH 的端到端冒烟（落盘 outbox → 模拟发布确认 → 上传 → 轮询核对）：

```bash
export C6_BASE_URL=http://127.0.0.1:18090
export C6_COLLECTOR_URL=http://127.0.0.1:4318/v1/traces
read -rsp 'C6 测试 Bearer Token ' C6_TOKEN
printf '\n'
export C6_TOKEN
.venv/bin/python examples/dsh_trace_smoke.py \
  --dsh-bin "$(command -v dsh)" \
  --patch examples/dsh-local-model.patch.yml \
  --collector "$C6_COLLECTOR_URL" --record-decision
```

脚本会打印每条事件和校验结果：时间线状态、事件顺序、正文可读性。校验失败时 outbox 保留在 `.c6-outbox/` 便于补发；成功后自动清理。`examples/dsh-local-model.patch.yml` 是接入本机 strata 模型的补丁样例，其他环境换成团队的模型 provider 配置即可。

## 4. B 组接入 Codex CLI

**接入位置**。在启动 Codex CLI 的 Worker 内读取 `codex exec --json` 的标准输出，每行解析一条 JSON 事件。先在目标环境运行 `codex --version` 和 `codex exec --help`，锁定已验证版本，并用团队业务样例确认会发出的工具事件类型。

```bash
codex exec --json --cd "$AGENT_WORKDIR" \
  --output-last-message "$TASK_TMP_DIR/answer.txt" \
  - < "$TASK_TMP_DIR/prompt.txt"
```

1. Worker 使用参数数组启动进程，单独读取 stdout 和 stderr。stdout 逐行解析后立即筛选所需字段，避免累积完整日志。沿用团队的工作目录、模型和工具权限配置。
2. 上报 `command_execution` 和 `mcp_tool_call` 的 `item.started`、`item.completed`。用本次运行标识和 `item.id` 配对。`item.updated` 可用于本地进度反馈。版本只给出完成事件时，保留有据可查的结果，调用开始时间留空。
3. 完成时检查 `turn.completed`、`turn.failed` 与进程退出码，并读取 `--output-last-message` 保存的最终回复进行业务校验。进程提前退出时，沿用团队的异常回执路径。RabbitMQ 发布确认后再释放追踪批次。

Worker 对 JSONL 中每个有效对象调用以下函数。`run_ref` 是 Worker 为本次 CLI 执行保存的标识，例如保存的本地执行 ID。`emit_tool` 沿用 DSH 一节的接口。没有事件时间时记录 Worker 读到该行的时间。

```python
from time import time_ns


def capture_codex(frame, run_ref, emit_tool):
    event_type = frame.get("type")
    if event_type not in {"item.started", "item.completed"}:
        return
    item = frame["item"]
    if item["type"] not in {"command_execution", "mcp_tool_call"}:
        return

    call_id = f"{run_ref}:{item['id']}"
    is_start = event_type == "item.started"
    if item["type"] == "command_execution":
        name = "shell"
        fields = {"command": item.get("command")} if is_start else {
            "exit_code": item.get("exit_code"),
            "output": item.get("aggregated_output"),
            "status": item.get("status"),
        }
    else:
        name = f"{item['server']}.{item['tool']}"
        result = item.get("result") or {}
        fields = {"arguments": item.get("arguments")} if is_start else {
            "status": item.get("status"),
            "content": result.get("content"),
            "structured_content": result.get("structured_content"),
        }
    emit_tool("tool_call" if is_start else "tool_result", time_ns(), call_id, name, fields)
```

CLI 命令行、命令输出和 MCP 返回值均按白名单投影后再进入 outbox。实际工具可能只暴露结果摘要或截断输出。合规的原始制品可通过业务证据 ID 或已授权的链接引用。 [Codex 非交互模式](https://developers.openai.com/codex/noninteractive) · [Codex CLI JSONL 事件定义](https://github.com/openai/codex/blob/main/codex-rs/exec/src/exec_events.rs)

### Codex exec 适配器

`iqe_c6_trace.adapters.codex` 实现了上面的采集逻辑：用 stdin 传入 prompt 启动 `codex exec --json`，逐行解析事件，把 `command_execution` 和 `mcp_tool_call` 的 `item.started`/`item.completed` 映射为 C6 事件，并从 `--output-last-message` 文件读取最终回复。Worker 只需决定落盘与发送时机：

```python
from iqe_c6_trace.adapters.codex import trace_codex_step
from iqe_c6_trace.adapters.trace import C6Client, StepContext, StepTraceSession

context = StepContext(
    task_id=cmd.task_id, step_id=cmd.step_id, attempt=cmd.attempt,
    stage=cmd.stage, action=cmd.payload["mode"], sub_task_id=cmd.sub_task_id,
)
session = StepTraceSession(context, data_source="codex")
result = trace_codex_step(
    session, prompt,
    codex_bin="codex", cwd=work_dir, timeout=600,
    output_last_message=f"{work_dir}/answer.txt",
    extra_args=["-c", 'model_provider="团队 provider"', "-s", "workspace-write"],
    context_payload={"build": build_id}, context_summary="执行上下文",
    record_thinking=True, record_decision=False,
)
session.save(outbox_path)   # 发布回执前落盘，状态为待确认
# … 发布业务回执并收到 RabbitMQ 正向确认 …
session.send(C6Client(c6_base_url, token, collector_url=collector_url))
```

| Codex 帧 / 字段 | 映射行为 |
| --- | --- |
| `thread.started` | 取 `thread_id` 作为调用 ID 前缀（`thread_id:item.id`），供运行端诊断，不单独上报 |
| `item.started`（`command_execution`、`mcp_tool_call`） | 上报 `tool_call`：`command` 或 `arguments` 写入正文，`agent_seq` 递增 |
| `item.updated` | 不上报，仅用于运行端进度反馈 |
| `item.completed`（`reasoning`） | 上报 `reasoning`：`text`（或 `summary` 各段拼接）全文入库；`record_thinking=False` 时忽略 |
| `item.completed`（同类工具 item） | 上报 `tool_result`：退出码、聚合输出或 MCP 结果写入正文，附状态与本地耗时 |
| `agent_message` | 不单独上报；`--output-last-message` 文件作为最终回复，文件缺失时回退最后一条 `agent_message` |
| `turn.completed` / `turn.failed` + 进程退出码 | 决定 `step_finished`：`completed` 且退出码 0 为 `ok`，否则 `failed`；超时为 `timeout` |

适配器自动写入 `c6.source=agent` 和 `c6.data_source=codex`。已知限制：

- JSONL 帧不带事件时间，`ts_agent` 取 Worker 读到该行的本地时间；工具耗时是 `item.started` 到 `item.completed` 的本地观察值，极快命令可能为 0。
- 只有 `command_execution`、`mcp_tool_call` 与 `reasoning` 三类 item 会上报；`item.updated` 和 `agent_message` 留在运行端。
- 只收到完成事件时仍会记录结果，但耗时为 null（调用开始时间未知）。
- `command` 是完整命令行，`aggregated_output` 可能较大，按第 2 节做白名单、截断和脱敏后再写入正文；单份正文上限 64 MiB。
- `record_decision=True` 会把最终回复写入摘要，内容未获准进入 C6 时不要开启。
- 已实测 codex-cli 0.174.0，升级后先用样例任务核对 item 类型和字段名。

真实 Codex 的端到端冒烟：

```bash
export C6_BASE_URL=http://127.0.0.1:18090
export C6_COLLECTOR_URL=http://127.0.0.1:4318/v1/traces
read -rsp 'C6 测试 Bearer Token ' C6_TOKEN
printf '\n'
export C6_TOKEN
.venv/bin/python examples/codex_trace_smoke.py \
  --codex-bin "$(command -v codex)" \
  --cwd "$AGENT_WORKDIR" \
  --collector "$C6_COLLECTOR_URL" \
  --codex-config 'model_provider="strata-local"' \
  --codex-config 'model="qwen3.8-flash-next-iq3_xxs"' \
  --skip-git-repo-check --record-decision
```

工作目录不是 Git 仓库时需要 `--skip-git-repo-check`；`--codex-config` 可重复，按团队实际 provider 和模型替换。脚本会打印每条事件和校验结果，失败时 outbox 保留在 `.c6-outbox/` 便于补发。

## 5. 发送到 C6

### 上传正文

`PUT /api/v1/content/{content_id}` 接收 UTF-8 JSON 或文本。携带 `Authorization: Bearer <token>`、`Content-Type`、`X-C6-Task-Id`、`X-C6-Step-Id`、`X-C6-Attempt`、`X-C6-Kind`。有独立子任务字段时加 `X-C6-Sub-Task-Id`。

每份正文分配一个大写 Crockford 格式的 ULID，保存后固定该 ID 和 UTF-8 字节，新正文使用新 ID。相同 ID 和正文重传返回 `duplicate`。相同 ID 且正文不同返回 HTTP 409。上传返回的 `content_id` 填入相应 span 的 `c6.content_ref`，正文大小可填 `c6.content_len`。当前 C6 默认正文上限 64 MiB，联调优先使用短摘要与证据引用。

### 发送 OTLP 事件

- 向 Collector 的 `POST /v1/traces` 发送 `Content-Type: application/json`。批次结构为 `resourceSpans[].scopeSpans[].spans[]`，每个 C6 事件对应一个 span。`traceId` 使用 32 位十六进制字符，`spanId` 使用 16 位。存入 outbox 后，两者在重试间保持一致。
- 时间使用 Unix 纳秒字符串。字符串属性使用 `stringValue`，整数属性使用 `intValue`，整数值按 OTLP JSON 编码成字符串，例如 `{"key":"c6.attempt","value":{"intValue":"1"}}`。`c6.source` 可省略，C6 默认填 `agent`。
- 每次步骤尝试合批，正文经 `content_ref` 关联。当前 C6 默认 OTLP 上限 16 MiB，实际批次也要满足 Collector 和网关的配置。长工具输出用正文或证据引用承载。`c6.task_id` 缺失时该事件会被拒收。缺 `step_id` 或 `attempt` 时，该事件无法通过步骤明细接口关联。

## 6. 冒烟测试和联调验收

### 运行 C6 冒烟脚本

在 Worker 能访问测试环境的机器上运行。示例需要 Python 3，显式使用联调环境 URL 和授权 Token。脚本会生成独立测试任务，向 Collector 上报四个事件，然后用 C6 接口核对顺序、步骤状态及正文。它用于验证采集通路。

```bash
export C6_COLLECTOR_URL=http://127.0.0.1:4318/v1/traces
export C6_BASE_URL=http://127.0.0.1:18090
read -rsp 'C6 测试 Bearer Token ' C6_TOKEN
printf '\n'
export C6_TOKEN
```

```python
import json
import os
import secrets
import time
import uuid
from urllib.error import HTTPError
from urllib.request import Request, urlopen

base = os.environ["C6_BASE_URL"].rstrip("/")
collector = os.environ["C6_COLLECTOR_URL"]
auth = {"Authorization": "Bearer " + os.environ["C6_TOKEN"]}
task_id = "c6-adapter-smoke-" + uuid.uuid4().hex
step_id = "smoke"
now = time.time_ns()
alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
ulid_value = ((now // 1_000_000) << 80) | secrets.randbits(80)
content_id = "".join(alphabet[(ulid_value >> shift) & 31] for shift in range(125, -1, -5))
content_url = f"{base}/api/v1/content/{content_id}"
body = b'{"build":42,"warnings":0}'


def request(url, *, method="GET", data=None, headers=None):
    with urlopen(Request(url, method=method, data=data, headers=headers or {}), timeout=5) as res:
        return res.read()


def attribute(key, value):
    typed_value = {"intValue": str(value)} if isinstance(value, int) else {"stringValue": value}
    return {"key": key, "value": typed_value}


uploaded = json.loads(request(content_url, method="PUT", data=body, headers={
    **auth, "Content-Type": "application/json",
    "X-C6-Task-Id": task_id, "X-C6-Step-Id": step_id, "X-C6-Attempt": "1",
    "X-C6-Kind": "tool_result",
}))
assert uploaded["status"] == "stored"

tool = {"gen_ai.tool.name": "read_build_summary", "gen_ai.tool.call.id": "smoke-call-1"}
specs = [
    ("step_started", {}),
    ("tool_call", tool),
    ("tool_result", {**tool, "c6.content_ref": content_id, "c6.content_len": len(body)}),
    ("step_finished", {"c6.status": "ok", "c6.duration_ms": 3}),
]
trace_id = uuid.uuid4().hex
spans = []
for seq, (kind, extra) in enumerate(specs, start=1):
    event_time = str(now + (seq - 1) * 1_000_000)
    attrs = {
        "c6.task_id": task_id, "c6.step_id": step_id, "c6.attempt": 1,
        "c6.stage": "triage", "c6.action": "classify",
        "c6.kind": kind, "c6.agent_seq": seq, **extra,
    }
    spans.append({
        "traceId": trace_id, "spanId": uuid.uuid4().hex[:16], "name": kind,
        "startTimeUnixNano": event_time, "endTimeUnixNano": event_time,
        "attributes": [attribute(key, value) for key, value in attrs.items()],
    })

payload = {"resourceSpans": [{"scopeSpans": [{"spans": spans}]}]}
accepted = request(collector, method="POST", data=json.dumps(payload).encode(),
                   headers={"Content-Type": "application/json"})
assert int(json.loads(accepted).get("partialSuccess", {}).get("rejectedSpans", 0)) == 0

path = f"{base}/api/v1/tasks/{task_id}"
expected = [(seq, kind) for seq, (kind, _) in enumerate(specs, start=1)]
for _ in range(20):
    try:
        details = json.loads(request(f"{path}/steps/{step_id}/1/agent", headers=auth))["events"]
    except HTTPError as exc:
        if exc.code != 404:
            raise
        time.sleep(0.5)
        continue
    if [(e["agent_seq"], e["kind"]) for e in details] == expected:
        break
    time.sleep(0.5)
else:
    raise RuntimeError(f"C6 步骤明细未完整入库，task_id={task_id}")

assert details[2]["content_ref"] == content_id
assert request(content_url, headers=auth) == body
timeline = json.loads(request(f"{path}/timeline", headers=auth))["timeline"]
assert len(timeline) == 1 and timeline[0]["status"] == "ok"
print(f"{task_id} OK，4 条有序事件，正文可读")
```

将 Python 代码保存为 `smoke_c6.py`，运行 `python3 smoke_c6.py`。也可以打开 C6 的 `/docs`，在相应查询接口中填写脚本打印的 `task_id` 和 `Authorization: Bearer <token>`，查看同一批数据。

已接入 DSH 或 Codex 的组可以直接运行 3 节、4 节的 `examples/dsh_trace_smoke.py` 和 `examples/codex_trace_smoke.py`。它们用真实运行端任务走完整上报路径，并自动核对时间线状态、事件顺序和正文可读性，核对面与下表一致。

| 接口 | 用于核对 |
| --- | --- |
| `GET /api/v1/tasks/{task_id}/timeline` | 业务步骤的派发顺序、状态、耗时 |
| `GET /api/v1/tasks/{task_id}/steps/{step_id}/{attempt}/agent` | 单步事件及 `agent_seq`。有独立子任务字段时可改用 `/api/v1/subtasks/{sub_task_id}/steps/{step_id}/{attempt}/agent` |
| `GET /api/v1/content/{content_id}` | 通过事件的 `content_ref` 下载脱敏正文 |

### 各组跑通一个真实阶段后核对

- 由本地编排层发一条测试命令，使用实际 DSH 或 Codex CLI 执行一次会产生工具事件的合法业务任务。确认编排成功收到回执，再在 C6 时间线上查到同一次派发和结果。
- 在单步明细按 `agent_seq` 查到工具调用与结果。两条事件的调用 ID 一致，正文引用可读。带 `agent_seq` 的运行时明细可和仅来自 RabbitMQ 的业务回执分别识别。
- 重发同一个已确认批次后核对事件无重复。让编排层发起下一次 `attempt`，核对两次尝试各自保留事件。模拟发布确认超时和 Collector 短暂不可用，分别核对批次保留待确认和恢复后补发。
- 交给 C 组的联调记录保留 Agent 版本、`stage.mode`、`task_id`、`step_id`、`attempt`、回执确认时间以及 C6 查询结果中的事件类型和序号。

| 现象 | 优先核查 |
| --- | --- |
| 时间线已有业务结果，明细只有 `step.completed` | 检查 Worker 是否订阅运行时事件、是否收到发布确认、outbox 是否释放，以及 Collector 导出状态 |
| Collector 返回 2xx，C6 查询为空 | 先查 Collector 导出日志和 C6 入库，再核对 `task_id` 后缀、`sub_task_id`、`step_id`、`attempt` 是否与命令一致 |
| 明细有记录，正文返回 404 | 检查正文上传响应，以及 `content_ref` 是否与返回的 `content_id` 一致 |
| 正文接口返回 401 或 409 | 401 核对目标环境的 Bearer Token（本仓库 C6 若已设 `C6_ALLOW_INSECURE=true` 不应出现 401，检查是否连到了鉴权模式实例）。409 核对重发是否保持同一个正文 ID 和同一份字节 |

服务部署与字段实现可查阅 [C6 部署说明](DEPLOYMENT.md) 和 [C6 架构设计](C6-架构设计.md)。
