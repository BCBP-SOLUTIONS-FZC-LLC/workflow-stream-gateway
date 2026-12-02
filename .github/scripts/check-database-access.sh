#!/usr/bin/env bash
# Enforces the Enterprise Platform Database Access Standard for a service without a database: the
# Stream Gateway keeps its state in Valkey only, so no production file may import a database driver,
# a pool or platform-pgcommon. A database added later goes through platform-pgcommon, and this guard
# is then replaced by the reference services' version.
#
# It complements golangci-lint's depguard rules (.golangci.yml) with a plain source scan, so the
# enforcement survives a linter upgrade that changes how a rule resolves an import.
#
# Scope: cmd/ and internal/, production Go files. GUARD_ROOT overrides the checkout to scan.
set -euo pipefail

root="${GUARD_ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}"
forbidden='"(database/sql|github\.com/lib/pq|github\.com/jmoiron/sqlx|github\.com/jackc/pgx/v5[^"]*|github\.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon[^"]*)"'

hits="$(cd "$root" && grep -rnE --include='*.go' --exclude='*_test.go' "$forbidden" cmd internal 2>/dev/null || true)"
if [ -n "$hits" ]; then
  echo "✗ database access: this service has no database; these files import a driver, a pool or platform-pgcommon:" >&2
  echo "$hits" >&2
  exit 1
fi
echo "✓ database access: no driver, pool or platform-pgcommon import"
