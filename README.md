# iqe_multi_agent_tracing

C6 sidecar trace service for the IQE Agent workflow: OTLP span ingest, read-only RabbitMQ observation, PostgreSQL storage, query and content APIs with optional bearer-token auth, plus headless trace adapters for DSH and Codex CLI.

## 文档

- [C6 架构设计](C6-架构设计.md)
- [C6 Agent 接入操作指南](C6-Agent接入操作指南.md)
- [C6 × 编排层联调测试](C6-编排层联调测试.md)
- [12 mode 容器化 Agent 部署（DSH + Codex）](deploy/agents/README.md)
- [部署说明](DEPLOYMENT.md)

## 开发

```bash
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -q
.venv/bin/ruff check src tests
```

## 冒烟脚本

- `examples/dsh_trace_smoke.py` — DSH headless 端到端追踪冒烟
- `examples/codex_trace_smoke.py` — Codex CLI exec 端到端追踪冒烟
- `examples/orchestrator_trace_it.py` — 与编排层 all-in-one 的联调冒烟（真实扫描 → C6 时间线）
- `examples/orchestrator_dsh_agent.py` — 桥接 agent：消费真实 `triage.classify` 命令，DSH 分诊并回传结果 + C6 处理过程
- `examples/orchestrator_agent_detail_proxy.py` — 代理原型：按 `task_id + step_id + attempt` 合并编排层任务详情与 C6 agent 事件/正文
