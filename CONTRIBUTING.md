# Contributing to workflow-stream-gateway

## Prerequisites

| Tool | Install |
| --- | --- |
| Go 1.27.5+ | [go.dev/dl](https://go.dev/dl) |
| Docker, for integration tests and `docker compose` | [docs.docker.com](https://docs.docker.com/get-docker/) |
| Private module access | `go env -w GOPRIVATE=github.com/BCBP-SOLUTIONS-FZC-LLC/*` and SSH access to the organisation |

## Workflow

```bash
make tools && make setup
make check          # what CI gates on, locally
```

The pre-commit hook runs tidy, format, lint, arch-lint and the platform guards; the pre-push hook runs the Trivy scan (`make docker-trivy`, needs `make tools`; skip once with `SKIP_TRIVY=1`). `make install-hooks` installs both. Gate scripts live in `.github/scripts`.

## Conventions

- Dependency direction is `domain ← usecase ← adapter`; `make arch-lint` enforces it.
- Non-test code carries no comments except `//go:` and `//nolint` directives.
- Logs, metrics and traces go through `platform-gincommon`, and events through `platform-events`. New metrics are `workflow_stream_gateway_*` collectors built in `internal/observability`, and `make metrics-lint` must pass; run `make metrics-inventory` after a `platform-gincommon` bump. `make lint` and `make platform-guards` enforce it: a database driver, `log`, `log/slog`, `zap`, the OpenTelemetry SDK and exporters, the AWS SNS and SQS clients, the events outbox and inbox, and the Prometheus client (outside `internal/observability`) cannot be used from non-test code.
- Every HTTP error goes through `gincommon.AbortWithProblem`. A new code is a constant in `internal/adapter/inbound/http/codes.go`, uses the library's type when the library defines one, and is listed in the OpenAPI response, the README table and the LLD (§5.4). A detail is fixed text; never put a cause or a parser message in it. A gap in the library is reported to Platform, not built here.
- A fix starts with a test of the correct behaviour that fails, then the change.
- Never add a `replace` directive to `go.mod`.

## Adding a consumed event type

Add the type to the routing in the fan-out use case, its message to `api/asyncapi.yaml`, and its route in the consumer's topology; the parity test fails until the first two agree. A new recipient dimension needs its own Valkey key shape in the LLD.

## Specifications and documents

A change to a route updates `docs/swagger/openapi.yaml`. A change to behaviour updates the LLD, the README, `ARCHITECTURE.md` and the CHANGELOG in the same pull request; the in-repo LLD and both specs stay content-identical to the design repository copies (`make design-sync-check`). The event consumer holds a copy of the OpenAPI: a change a caller can see is announced with a **Migration** bullet, and `make contract-breaking` lists what to announce.

## Pull requests

Open pull requests as drafts while iterating, fill every section of the template, and add a CHANGELOG entry under `[Unreleased]` for any change to code or contracts. Tags are cut after merge, never inside a pull request.
