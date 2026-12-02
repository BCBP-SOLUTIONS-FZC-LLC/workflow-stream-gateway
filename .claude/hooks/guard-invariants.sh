#!/usr/bin/env bash
# PreToolUse guard (Edit|Write|MultiEdit): blocks edits that CI would reject later.
# Exit 2 = block; stderr is fed back to Claude as the reason.
#   1. .env                    local secrets and config; edit .env.example instead.
#   2. check-database-access.sh   this service has no database: no driver, pool or platform-pgcommon.
#   3. check-events-platform.sh   no SNS/SQS SDK, no outbox or inbox, no publisher or consumer, no built envelope.
#   4. Platform libraries      log, log/slog, zap, otel sdk/exporters, prometheus/client_golang (outside internal/observability).
#   5. Error format            no hand-written error body: every HTTP error is gincommon's shared problem.
#   6. .go-arch-lint.yml       internal/domain and internal/usecase importing an adapter.
# Only the text being written is checked (Write content, Edit new_string).
# Fails closed: any unexpected error (missing jq, bad JSON) blocks the edit.
# Best-effort only: file changes made through Bash are not seen; CI and `make platform-guards` are the gate.
set -euo pipefail
trap 'echo "guard-invariants.sh failed unexpectedly (line $LINENO); edit blocked. Install jq or fix the hook." >&2; exit 2' ERR

command -v jq >/dev/null || { echo "guard-invariants.sh needs jq (brew install jq); edit blocked." >&2; exit 2; }

input=$(cat)
file=$(jq -r '.tool_input.file_path // empty' <<<"$input")
[ -z "$file" ] && exit 0

case "$file" in /*) ;; *) file="${CLAUDE_PROJECT_DIR:-$PWD}/$file" ;; esac
dir=$(dirname "$file")
while [ ! -d "$dir" ]; do dir=$(dirname "$dir"); done
file="$(cd "$dir" && pwd -P)${file#"$dir"}"
path="/${file#/}"
base=$(basename "$path")

content=$(jq -r '[.tool_input.content, .tool_input.new_string, (.tool_input.edits // [] | .[].new_string)] | map(select(. != null)) | join("\n")' <<<"$input")
code=$(grep -v '^[[:space:]]*//' <<<"$content" || true)

block() { echo "Blocked ($1): $2" >&2; exit 2; }

# 1. .env
[[ "$base" == ".env" ]] && block ".env" ".env holds local config and secrets and is not edited by Claude. Edit .env.example instead, or ask the user to change .env."

is_prod_go=false
if [[ "$path" == *.go && "$path" != *_test.go && ( "$path" == */cmd/* || "$path" == */internal/* ) && "$path" != */test/* ]]; then
  is_prod_go=true
fi

if $is_prod_go; then
  # 2. check-database-access.sh
  if grep -Eq '"(database/sql|github\.com/lib/pq|github\.com/jmoiron/sqlx|github\.com/jackc/pgx/v5[^"]*|github\.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon[^"]*)"' <<<"$code"; then
    block "check-database-access" "this service keeps its state in Valkey and has no database. A database would go through platform-pgcommon, and the guard scripts change with it."
  fi
  # 3. check-events-platform.sh
  if grep -Eq '"github\.com/aws/aws-sdk-go-v2/service/(sns|sqs)(/[a-z0-9]+)*"' <<<"$code"; then
    block "check-events-platform" "events arrive over POST /api/v1/internal/events from the shared Workflow-Events Consumer; this service imports no SNS or SQS SDK."
  fi
  if grep -Eq '"github\.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/(outbox|inbox)"|\bevents\.(NewSNSPublisher|NewSQSConsumer|NewSQSBatchConsumer|NewEnvelope)[[:space:]]*\(' <<<"$code"; then
    block "check-events-platform" "this service publishes, stores and consumes no events of its own; it parses forwarded envelopes with events.ParseEnvelope."
  fi
  if grep -Eq '\bevents\.Envelope(\[[^]]*\])?\{[[:space:]]*[^}[:space:]]' <<<"$code"; then
    block "check-events-platform" "an envelope is only ever parsed (events.ParseEnvelope), never built."
  fi
  if [[ "$path" != */internal/observability/* ]] && grep -Eq '\bevents\.InitMetrics[[:space:]]*\(' <<<"$code"; then
    block "check-events-platform" "events.InitMetrics is called only from internal/observability."
  fi
  # 4. Platform libraries
  if grep -Eq '"(log|log/slog|go\.uber\.org/zap)"' <<<"$code"; then
    block "platform-libraries" "logs go through platform-gincommon's logger only."
  fi
  if grep -Eq '"go\.opentelemetry\.io/otel/(sdk|exporters)[^"]*"' <<<"$code"; then
    block "platform-libraries" "the tracing pipeline is initialised by platform-gincommon only."
  fi
  if [[ "$path" != */internal/observability/* ]] && grep -Eq '"github\.com/prometheus/client_golang[^"]*"' <<<"$code"; then
    block "platform-libraries" "collectors are built in internal/observability with platform-gincommon constructors."
  fi
  # 5. Error format
  if grep -Eq '\bAbortWithStatusJSON[[:space:]]*\(|gin\.H\{[[:space:]]*"(error|message)"|application/problem\+json|\bgin\.(Default|Recovery|CustomRecovery)[[:space:]]*\(' <<<"$code"; then
    block "error-format" "every HTTP error is gincommon's shared RFC 9457 problem, written with gincommon.AbortWithProblem (internal/adapter/inbound/http/errors.go); no hand-written body, content type or recovery."
  fi
  # 6. Clean Architecture
  if [[ "$path" == */internal/domain/* || "$path" == */internal/usecase/* ]]; then
    hits=$(grep -Eo '"github\.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/(adapter|config|observability)[^"]*"' <<<"$code" || true)
    if [ -n "$hits" ]; then
      block "arch-lint" "internal/domain and internal/usecase must not import an adapter, the config or observability ($(tr '\n' ' ' <<<"$hits")). Add an interface in the use case and implement it in the adapter."
    fi
  fi
fi

exit 0
