#!/usr/bin/env bash
# Enforces the Enterprise Platform Events Standard for a service that only receives events: every
# envelope is parsed by platform-events, and the Stream Gateway publishes, stores and consumes nothing
# on its own.
#
# Rules:
#   1. No aws-sdk-go-v2 sns or sqs import: events arrive over HTTP from the shared Workflow-Events
#      Consumer.
#   2. No platform-events outbox or inbox import and no events.NewSNSPublisher, events.NewSQSConsumer
#      or events.NewEnvelope call: the service publishes nothing and keeps no dedup ledger.
#   3. No non-empty events.Envelope struct literal: an envelope is only ever parsed.
#   4. events.InitMetrics (the platform-events metrics identity) is called only from
#      internal/observability.
#
# Scope: cmd/ and internal/, production Go files. GUARD_ROOT overrides the checkout to scan.
set -euo pipefail

root="${GUARD_ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
cd "$root"
failed=0

scan() {
  grep -rnE --include='*.go' --exclude='*_test.go' "$1" cmd internal 2>/dev/null || true
}

report() {
  local hits="$1" rule="$2"
  if [ -n "$hits" ]; then
    echo "✗ events platform: $rule" >&2
    echo "$hits" >&2
    failed=1
  fi
}

report "$(scan '"github\.com/aws/aws-sdk-go-v2/service/(sns|sqs)"')" \
  "no SNS or SQS client; events arrive over HTTP from the shared consumer"
report "$(scan '"github\.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/(outbox|inbox)"|events\.(NewSNSPublisher|NewSQSConsumer|NewSQSBatchConsumer|NewEnvelope)\(')" \
  "this service publishes, stores and consumes no events of its own"
report "$(scan 'events\.Envelope(\[[^]]*\])?\{[^}]')" \
  "an envelope is only parsed (events.ParseEnvelope), never built"
report "$(scan 'events\.InitMetrics\(' | grep -v '^internal/observability/' || true)" \
  "events.InitMetrics is called only from internal/observability"

if [ "$failed" != 0 ]; then
  exit 1
fi
echo "✓ events platform: envelopes are parsed by platform-events; nothing is published or consumed"
