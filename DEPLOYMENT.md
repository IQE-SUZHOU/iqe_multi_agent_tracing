# iqe-c6-trace

C6 sidecar trace service for the IQE Agent workflow. It observes RabbitMQ command/result messages, accepts agent spans through an OpenTelemetry Collector, stores execution summaries and ordered events in PostgreSQL, and exposes query and content APIs with optional bearer-token auth.

## Run locally

Requirements: Python 3.11+, PostgreSQL 15+, and optionally the existing CI RabbitMQ.

```bash
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
export C6_DATABASE_URL=postgresql://c6:c6@127.0.0.1:5432/c6
export C6_ALLOW_INSECURE=true   # 内网/本地免令牌；需要鉴权时改用 C6_API_TOKENS=dev-token
.venv/bin/c6-trace serve --host 0.0.0.0 --port 8090
```

The service applies SQL migrations at startup. Configure `C6_AMQP_ENABLED=true` and `C6_AMQP_URL` to attach the read-only RabbitMQ sidecar. It binds durable C6 queues to `ci.cmd.#`, `ci.result.#`, and `ci.event.#`. The RabbitMQ user needs configure permission on the sidecar queues, read permission on those queues, and read permission on the source exchanges.

For a container-based local deployment, copy `.env.example` to `.env` (the template defaults to `C6_ALLOW_INSECURE=true` for intranet use), set the PostgreSQL password, and run:

```bash
docker compose up --build
```

The compose stack starts PostgreSQL, C6, and an OpenTelemetry Collector Contrib with a persistent on-disk export queue. Set `C6_AMQP_ENABLED=true` and the RabbitMQ URL in `.env` to enable business-message observation. The collector forwards to C6 with `C6_API_TOKENS` when token auth is enabled.

### Token authentication

Intranet deployments can run without bearer tokens: set `C6_ALLOW_INSECURE=true` and leave `C6_API_TOKENS` empty (the provided `.env.example` does this by default). In this mode the Web UI, query APIs, content APIs, and OTLP ingest accept requests without an `Authorization` header. This does not authenticate clients, so only enable it on a controlled network.

To require tokens, set `C6_ALLOW_INSECURE=false` and configure `C6_API_TOKENS` (comma-separated). Clients must then send `Authorization: Bearer <token>`.

### Attach to a RabbitMQ inside an existing bridge-network container

If the orchestrator runs inside a container on Docker's default `bridge` network, attach C6 to that same network and set `C6_AMQP_URL` to the broker's bridge IP and the orchestrator's virtual host. For the local C6 stack, set:

```dotenv
C6_AMQP_ENABLED=true
C6_AMQP_URL=amqp://c6_trace:<dedicated-password>@<broker-bridge-ip>:5672/ci
```

Create a dedicated RabbitMQ user and grant access to the source exchanges plus C6-owned queue names. C6 declares and binds durable queues named `q.c6.cmd`, `q.c6.results`, and `q.c6.events`. The account should not consume the orchestrator's application queues. Check the broker container's bridge address with `docker inspect <broker-container>` and verify the required command/result/event exchange names and vhost before starting C6. Exchange bindings are read-only observations of the business messages.

For an isolated local RabbitMQ smoke-test broker, also set `C6_RABBITMQ_PASSWORD`, enable the sidecar with `C6_AMQP_ENABLED=true`, and set:

```dotenv
C6_AMQP_URL=amqp://c6:<same-local-password>@rabbitmq:5672/
```

Then start the broker profile with `docker compose --profile bus up --build`. The profile's fallback RabbitMQ password is for local testing only. Production deployments should use the organization's managed broker and a dedicated C6 account.

For local-only tests without the token stack, keep `C6_ALLOW_INSECURE=true`; never enable it on a network reachable by untrusted clients.

## Agent trace reporting

Agents send OTLP/HTTP JSON spans to the Collector at `http://<collector-host>:4318/v1/traces`. Every span must carry `c6.task_id` and should carry `c6.sub_task_id`, `c6.step_id`, `c6.attempt`, `c6.agent_seq`, `c6.kind`, and `c6.content_ref` as applicable. The agent adapter must retain the batch in its local outbox until it has confirmed the Collector accepted it. The service deduplicates spans by task, subtask, step, attempt, and agent sequence, falling back to span ID.

Reusable worker adapters live in `iqe_c6_trace/adapters/`. `trace.py` provides `StepContext`, `StepTraceSession` (event ordering, OTLP payload, outbox save/load) and `C6Client` (content upload, OTLP send, query reads). `dsh.py` runs `dsh --profile headless --json`, pairs `tool_call`/`tool_result` frames by `callId`, and records `step_started`/`context`/tool events/`decision`/`step_finished` with `c6.source=agent` and `c6.data_source=dsh`. `codex.py` runs `codex exec --json` with the prompt on stdin, pairs `command_execution`/`mcp_tool_call` items by `run_ref:item.id`, reads `--output-last-message` for the final reply, and records the same event set with `c6.data_source=codex`. Both example smokes verify the whole path against a live stack:

```bash
C6_TOKEN=<token> .venv/bin/python examples/dsh_trace_smoke.py \
  --dsh-bin "$(command -v dsh)" --patch examples/dsh-local-model.patch.yml

C6_TOKEN=<token> .venv/bin/python examples/codex_trace_smoke.py \
  --codex-bin "$(command -v codex)" --cwd /path/to/workspace \
  --codex-config 'model_provider="..."' --codex-config 'model="..."'
```

Upload full UTF-8 text or JSON separately:

```bash
curl -X PUT \
  -H 'Authorization: Bearer dev-token' \
  -H 'Content-Type: application/json' \
  -H 'X-C6-Task-Id: T100' \
  -H 'X-C6-Sub-Task-Id: T100_001' \
  -H 'X-C6-Step-Id: t1' \
  -H 'X-C6-Attempt: 1' \
  --data-binary @tool-result.json \
  http://127.0.0.1:8090/api/v1/content/01ARZ3NDEKTSV4RRFFQ69G5FA1
```

Publish the business output and wait for its RabbitMQ publisher confirm before releasing the trace batch from the agent outbox.

## Query APIs

All trace and content endpoints require `Authorization: Bearer <token>` unless `C6_ALLOW_INSECURE=true` (intranet tokenless mode).

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/tasks/{task_id}/timeline` | Task summary and ordered step attempts |
| `GET /api/v1/subtasks/{sub_task_id}/timeline` | Ordered step attempts for one subtask |
| `GET /api/v1/tasks/{task_id}/events?after_id=0&limit=100` | Task events, paginated by event ID |
| `GET /api/v1/subtasks/{sub_task_id}/events?after_id=0&limit=100` | Subtask events |
| `GET /api/v1/tasks/{task_id}/steps/{step_id}/{attempt}/agent` | Agent detail events for a task step. Continue with `next_after_agent_seq` and `next_after_id`. |
| `GET /api/v1/subtasks/{sub_task_id}/steps/{step_id}/{attempt}/agent` | Agent detail events for a subtask step. Continue with `next_after_agent_seq` and `next_after_id`. |
| `GET /api/v1/content/{content_id}` | Read a content body. Supports byte Range requests. |
| `POST /v1/traces` | OpenTelemetry Collector OTLP/HTTP JSON receiver |
| `GET /healthz`, `GET /readyz` | Liveness and database readiness |

The C6 dispatch sequence records the first observed command order. It is not a global execution order for parallel subtasks. Agent spans use `c6.agent_seq` to preserve order within one step attempt. Query result sizes are capped, and event APIs expose an `after_id` cursor.

## Development

```bash
.venv/bin/pytest -q
.venv/bin/ruff check src tests
```

Initial validation focuses on message normalization and OTLP JSON attributes. PostgreSQL and RabbitMQ integration tests should be run against the target deployment topology before production rollout.
