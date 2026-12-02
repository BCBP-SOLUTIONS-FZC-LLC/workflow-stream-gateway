# CLAUDE.md

## What This Repo Is

`workflow-stream-gateway` is a Go HTTP service that pushes workflow task and instance events to the browser as Server-Sent Events. It is stateless: Valkey holds tickets, per-user event streams and connection counters, and events arrive through the shared Workflow-Events Consumer at `POST /api/v1/internal/events`. It publishes no events and has no database.

## Getting Started

Run `make help` for the targets, or see [README.md](../README.md). Use `make test`, `make lint`, `make arch-lint`, `make check` rather than calling the tools directly.

## Critical Rules

- **Logs, metrics and traces go through `platform-gincommon` only; every event type and envelope through `platform-events` only.** Collectors are built in `internal/observability` as `workflow_stream_gateway_*`; `make metrics-lint` enforces it (with `-deny-deprecated`), and `make metrics-inventory` follows every `platform-gincommon` bump. `observability.InitTelemetry` runs before any collector is created. The service has no database and publishes nothing; `make platform-guards` and the `.claude` guard hook hold that.
- **Every HTTP error is `platform-gincommon`'s shared RFC 9457 problem**, written by `gincommon.AbortWithProblem`: no hand-written body, struct or middleware. Codes live in one codes file; a detail is fixed text. A gap in a platform library is written up for Platform in `Notes/cross-team` (outside this repo), never built here.
- Gate scripts live in `.github/scripts`. The key files are listed in [key-files.md](key-files.md).
- Never add a `replace` directive to `go.mod`, and never import from a local path.
- Non-test code carries no comments except `//go:` and `//nolint`; names carry the meaning and the LLD carries the rationale.
- Dependency direction is `domain ← usecase ← adapter`, enforced by `make arch-lint`.
- A route or event change is a contract change: the parity tests in `internal/adapter/inbound/http` fail when `docs/swagger/openapi.yaml`, `api/asyncapi.yaml` and the code differ.
- Update the README, ARCHITECTURE, the LLD (in-repo and design repo copies, content-identical) and the CHANGELOG with the change; do not bloat this file with code specifics.
