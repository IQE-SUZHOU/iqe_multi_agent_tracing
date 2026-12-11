#!/usr/bin/env bash
# 12 mode 通用 LLM Agent 容器启动脚本。
#
# 职责只有一件事：按 AGENT_RUNTIME 把模型接入配置生成到可写目录（named volume），
# 然后 exec entrypoint.py。镜像里的 node / dsh profile / codex 都是只读挂载，
# 这里生成的 dsh patch 与 codex config.toml 是唯一可变的模型配置。
set -euo pipefail

MODE="${AGENT_MODE:?缺少 AGENT_MODE（<stage>.<mode>）}"
RUNTIME="${AGENT_RUNTIME:-dsh}"
STATE_DIR="${STATE_DIR:-/var/lib/llm-agent}"

log() { printf '[start] %s\n' "$*"; }
die() { printf '[start] FATAL: %s\n' "$*" >&2; exit 1; }

[ -n "${MINIMAX_API_KEY:-}" ] || die "缺少 MINIMAX_API_KEY（经 env_file 注入）"
BASE_URL="${MINIMAX_BASE_URL:-https://api.minimax.cn/v1}"
MODEL="${MINIMAX_MODEL:-MiniMax-M3.1-Flash}"

mkdir -p "$STATE_DIR"

case "$RUNTIME" in
  dsh)
    [ -x /opt/node/bin/dsh ] || die "缺少 /opt/node/bin/dsh（检查 /home/amd/node 挂载）"
    export PATH="/opt/node/bin:$PATH"
    export DSH_BIN="${DSH_BIN:-/opt/node/bin/dsh}"
    export DSH_PROFILE="${DSH_PROFILE:-headless}"
    export DSH_HOME="${DSH_HOME:-$STATE_DIR/dsh-home}"
    profile_dir="$DSH_HOME/profiles/$DSH_PROFILE"
    mkdir -p "$profile_dir"
    # profile 模板在镜像里是只读挂载；每次启动覆盖拷贝，保证与挂载版本一致
    cp -f /opt/dsh-profile/. "$profile_dir"/ 2>/dev/null || true
    # MiniMax 默认思考强度下单步 10~20s，复杂步骤（verify）会超节点超时；
    # medium 实测与 low 同速且仍产出 thinking 帧（C6 reasoning 采集不丢），
    # low 更快但可能没有 thinking 帧。可用 DSH_REASONING_EFFORT 覆盖
    EFFORT="${DSH_REASONING_EFFORT:-medium}"
    cat > "$DSH_HOME/llm.patch.yml" <<EOF
- id: llm-pi-ai
  config:
    providers:
      minimax-cn:
        apiKeyEnv: MINIMAX_API_KEY
        api: openai-completions
        baseURL: ${BASE_URL}
        reasoning: ${EFFORT}
        models:
          - id: ${MODEL}
            name: ${MODEL}
            contextWindow: 131072
            input:
              - text
            reasoningEfforts:
              low: low
              medium: medium
              high: high
- id: agent-default-model
  config:
    provider: minimax-cn
    model: ${MODEL}
- id: permission
  config:
    defaultPreset: danger-full-access
EOF
    export DSH_PATCH="$DSH_HOME/llm.patch.yml"
    log "DSH 就绪: mode=$MODE home=$DSH_HOME profile=$DSH_PROFILE model=$MODEL"
    ;;
  codex)
    [ -x /opt/codex/bin/codex ] || die "缺少 /opt/codex/bin/codex（检查 codex 挂载）"
    export CODEX_BIN="${CODEX_BIN:-/opt/codex/bin/codex}"
    export CODEX_HOME="${CODEX_HOME:-$STATE_DIR/codex-home}"
    mkdir -p "$CODEX_HOME"
    # MiniMax 推理模型在默认思考强度下单个门禁判断要 17~21s，超过节点 20s 超时；
    # low 档实测 9~10s 且判定质量不变，默认 low，可用 CODEX_REASONING_EFFORT 覆盖
    EFFORT="${CODEX_REASONING_EFFORT:-low}"
    cat > "$CODEX_HOME/config.toml" <<EOF
model = "${MODEL}"
model_provider = "minimax"
model_reasoning_effort = "${EFFORT}"
approval_policy = "never"
sandbox_mode = "danger-full-access"

[model_providers.minimax]
name = "MiniMax"
base_url = "${BASE_URL}"
env_key = "MINIMAX_API_KEY"
wire_api = "responses"
EOF
    log "Codex 就绪: mode=$MODE home=$CODEX_HOME model=$MODEL"
    ;;
  *)
    die "未知 AGENT_RUNTIME=$RUNTIME（只支持 dsh / codex）"
    ;;
esac

exec python3 /opt/agent/entrypoint.py
