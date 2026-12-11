# 12 mode 容器化 LLM Agent 部署（DSH + Codex）

把编排层 `s2_full` 工作流的 12 个 `stage.mode` 各封装成一个容器：容器内运行真实的
DSH headless 或 Codex CLI（MiniMax 临时 API），从 RabbitMQ 消费 `q.agent.*` 命令、
回传业务结果，并把执行过程（上下文 / 工具调用 / 思考 / 步骤状态）上报 C6。

模型配置由 `start.sh` 在启动时生成到状态卷：

- DSH：`$DSH_HOME/llm.patch.yml`（`reasoning` 默认 `medium`，`DSH_REASONING_EFFORT` 可覆盖）
- Codex：`$CODEX_HOME/config.toml`（`model_reasoning_effort` 默认 `low`，`CODEX_REASONING_EFFORT` 可覆盖）

## 1. 运行时分配

运行端预算（`mode_profiles.py` 的 `MODE_TIMEOUTS`）比编排层节点超时略小：模型超时也能
在编排层判超时之前回一条 `retryable`，让编排层重试并留下可查回执。

| mode | 运行时 | 运行端预算 | 节点超时 | 说明 |
| --- | --- | --- | --- | --- |
| monitor.scan | DSH | 24s | 30s | 扫描观察（manual run 不走该步） |
| triage.classify | DSH | 24s | 30s | 分诊；medium 档保留 thinking 帧 |
| reviewer.gate1 | Codex | 15s | 20s | 只决定路径；`rework` 归一为 `needs_info` 打回 triage |
| remediation.fix | DSH | 55s | 60s | 内部修复方案 |
| reproduction.verify | Codex | 55s | 60s | 纸面演练：`fix_verified` 跟随 `remediation.fixed` |
| reviewer.gate2 | Codex | 15s | 20s | 复核内部修复 |
| reproduction.evidence | Codex | 55s | 60s | 外部取证 |
| regression.check | Codex | 24s | 30s | 回归判定 |
| regression.bisect | Codex | 85s | 90s | 定位补丁 |
| ticketing.create | Codex | 17s | 20s | 建单；偶发需重试 |
| reviewer.gate3 | Codex | 15s | 20s | 复核工单三段（rca/repro/evidence） |
| reporting.subtask | Codex | 24s | 30s | 生成复盘报告 |

运行时选择原因：判定/取证类提示词会让 DSH+MiniMax 在容器里自行探索（曾 21~26 次工具调用
烧穿 55s 预算），Codex low 档同类提示词下 2 条命令即收敛；DSH 保留一次 `echo` 即收敛的
mode。两个运行时的思考档位都按实测延迟选定（Codex 默认档单次门禁 17~21s 会超 15s 预算）。

## 2. 前置条件

- Linux 本机（12 个 agent 用 `network_mode: host` 直连 127.0.0.1 上的 broker/编排层/C6）。
- 编排层 all-in-one 镜像 `local/iqe-allinone:develop-20261207-1502-3d77930`（作为基础镜像）。
- 宿主机只读挂载（路径按本机修改 compose）：
  - DSH：`/home/amd/node`（内置 `dsh` 0.2.0-rc.2）与 `/home/amd/.dsh/profiles/headless`
  - Codex：`/home/amd/.codex/packages/app-server-daemon/releases/0.174.0-x86_64-unknown-linux-musl`
- C6 服务另行启动（本机复用既有 `c6-trace-it`，HTTP `127.0.0.1:18091`）。

## 3. 配置

```bash
cp .env.example .env   # 填模型 key、演示口令；C6 免鉴权部署的 token 填占位值即可
```

`.env` 经 `env_file` 注入全部容器，同时用于 compose 变量插值；该文件已被仓库根
`.gitignore` 忽略，禁止提交任何真实凭据。关键变量：

| 变量 | 说明 |
| --- | --- |
| `MINIMAX_API_KEY` / `MINIMAX_BASE_URL` / `MINIMAX_MODEL` | 模型接入（临时 API） |
| `CI_DEMO_PASS` | all-in-one 内 PG/RabbitMQ 统一演示口令（agent 账号同口令） |
| `C6_ENABLED` / `C6_BASE_URL` / `C6_API_TOKEN` | C6 上报与查询；C6 设 `C6_ALLOW_INSECURE=true` 时 token 可为占位值 |
| `C6_RECORD_THINKING` | 默认 true：全程思考文本作为 `reasoning` 事件入库 |
| `C6_OUTBOX_DIR` | 追踪批次落盘目录（named volume 内，重启可重放） |
| `ORCH_BASE_URL` | `reporting.subtask` 拉取任务详情（`http://127.0.0.1:18082`） |
| `AGENT_CONCURRENCY` | broker prefetch，默认 1（LLM 单次十几秒，>1 只会排队） |
| `CODEX_REASONING_EFFORT` / `DSH_REASONING_EFFORT` | 思考档位覆盖（默认 low / medium） |

## 4. 构建与启动

```bash
./build.sh                 # 组装临时上下文构建 local/iqe-llm-agent:dev（含 iqe_c6_trace）
docker compose up -d       # 拉起 all-in-one + 12 个 agent
docker compose ps          # 12 个容器均应为 running
docker logs <容器名> | grep 就绪   # "DSH 就绪" / "Codex 就绪" + 队列名
```

改 `mode_profiles.py` / `entrypoint.py` / `start.sh` 后需重新 `./build.sh` 并
`docker compose up -d --force-recreate <服务...>`；只改 compose 时直接 recreate。

## 5. 触发与验证

手工触发一次 internal 路径（相当于 UI 手动运行工作流）：

```bash
curl -s -X POST http://127.0.0.1:18082/api/workflows/s2_full/run \
  -H 'Content-Type: application/json' \
  -d '{"from_step":"triage","job":"ci-infra-apt-sync","build":1215,"signal":"error","scenario":"infra-timeout"}'
```

轮询终端状态（`closed` 为完成）：

```bash
curl -s http://127.0.0.1:18082/api/tasks/<task_id> | python3 -m json.tool
```

external 路径用产品/驱动类 job（两轮实测稳定判 external）：

```bash
-d '{"from_step":"triage","job":"amdgpu-driver-smoke","build":1213,"signal":"error","scenario":"driver-hang"}'
```

C6 侧核对（内网部署已设 `C6_ALLOW_INSECURE=true`，查询不需要令牌；若 C6 启用鉴权，
再从 `.env` 读取 token，不打印）：

```bash
curl -s "http://127.0.0.1:18091/api/v1/tasks/<task_id>/timeline"
curl -s "http://127.0.0.1:18091/api/v1/tasks/<task_id>/steps/<step_id>/<attempt>/agent"
```

outbox 检查（正常应为空；非空表示上报失败、等待重启重放）：

```bash
for c in $(docker ps --format '{{.Names}}' | grep iqe-llm-agents-agent-); do
  echo "$c $(docker exec $c sh -c 'ls /var/lib/llm-agent/c6-outbox | wc -l')"
done
```

### 本次联调实测（2026-12-10）

- internal（build 1215）：t1 8.7s → g1 4.9s → r1 7.1s → v1 5.5s → g2 7.2s → p1 11.4s，
  任务 `closed`；C6 时间线完整（每步 `step_started`/`context`/`step_finished`，DSH 步含
  `tool_call`/`tool_result`/`reasoning`，Codex 步在模型产出思考块时补录 `reasoning`）。
- external（build 1213）：t1 首次超时重试后 10.7s → g1 7.1s → e1 7.3s → c1 7.4s →
  k1 首次 17s 超时重试后 7.5s → g3 6.1s → p1 9.5s，任务 `closed`。
- 失败尝试可追溯：强推 3s 预算的 triage 在 C6 时间线留下 `t1 attempt 1/2 status=timeout`；
  运行端超时同样落 outbox 并上报（`step_finished` 状态 `timeout`）。
- 12 个容器 outbox 全部清空（先落盘 → 发布 → ack → 上报 → 删除链路完整）。

完整用例、数据与覆盖情况见 [测试报告-2026-12-10.md](测试报告-2026-12-10.md)。

## 6. 已知限制

- **平台限定**：`network_mode: host` 只适用 Linux 本机；挂载路径与 DSH/Codex 版本绑定，
  换机需改 compose 并验证二进制可用。
- **模型延迟波动**：MiniMax 单步延迟抖动明显（triage 偶发 24s、ticketing 偶发 17s 超预算），
  依赖 `retryable` 重试兜底；失败尝试同样上报 C6，可在时间线看到 `timeout`。
- **路径判定存在随机性**：同一 `os-staging-test` 曾在 triage 判 external 后被 gate1 判
  `wrong_path` 打回（gate1 的 `rework` 已归一为 `needs_info`，最多回流 2 次）；
  `amdgpu-driver-smoke` + `driver-hang` 两轮稳定走 external。
- **纸面演练语义**：manual run 无原始日志与真实仓库。gate 以上游阶段产物为证据；
  `reproduction.verify` 的 `fix_verified` 固定跟随 `remediation.fixed`（否则 gate2 会无限
  rework）；`evidence` 可能判 `reproducible=blocked`，`regression.check` 相应走
  `not_regression` 分支跳过 bisect。
- **Codex reasoning 依赖会话文件补录**：本版本 `codex exec --json` 的 stdout 不推送
  reasoning 项，适配器在运行结束后按 thread_id 从 `CODEX_HOME/sessions` 的 rollout 文件
  补录；low 档模型偶尔整步不产生思考块（该步 C6 无 reasoning 事件属正常）。
- **MiniMax 模型元数据告警**：Codex 日志会出现 `Model metadata for ... not found` 的
  error 项，属回退默认元数据的提示，不影响运行与结果。
- **mock 监视夹具不适用**：LLM monitor 不能复用 mock 观察数据，验证工作流请用 manual
  workflow run（`source=manual`）。
- **gate1 只认五类转移**：internal/external/approve/needs_info/reject；模型输出 `rework`
  会被归一为 `needs_info`。

## 7. 排障

- 容器日志：`docker logs iqe-llm-agents-agent-<mode>-1`（收到命令 / 运行预算 / 耗时 /
  追踪落盘与上报都有 INFO 行）。
- DSH 会话日志：状态卷内 `dsh-home`；会话文件是 zstd，可 `docker cp` 后用宿主机 `zstd -d`
  查看逐帧工具调用。
- Codex 会话：状态卷内 `codex-home/sessions/<Y/M/D>/rollout-*.jsonl`（thread_id 即编排层
  日志里的 session）。
- 上报失败：批次留在 `c6-outbox/`，容器重启时自动重放；先查 C6 连通（启用鉴权时再查 token）。
- 超时集中出现：确认宿主机负载与 MiniMax 网络，必要时临时调大 `AGENT_TIMEOUT_S`
  （仍应小于节点超时）。
