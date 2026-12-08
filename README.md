# iqe_multi_agent_tracing

C6 sidecar trace service for the IQE Agent workflow: OTLP span ingest, read-only RabbitMQ observation, PostgreSQL storage, authenticated query and content APIs, plus headless trace adapters for DSH and Codex CLI.

## 文档

- [C6 架构设计](C6-架构设计.md)
- [C6 Agent 接入操作指南](C6-Agent接入操作指南.md)
- [C6 × 编排层联调测试](C6-编排层联调测试.md)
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
