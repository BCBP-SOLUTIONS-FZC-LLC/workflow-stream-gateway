# Key Files to Know

Critical implementation files for `workflow-stream-gateway`. See [ARCHITECTURE.md](../ARCHITECTURE.md) for the layer model, flows and package map.

- **`cmd/server/main.go`**, **`wire.go`** — the composition root: configuration, telemetry before any collector, the Valkey client, the routing file, the use cases, the router, the API and metrics listeners, and graceful shutdown that ends open streams.
- **`internal/domain/`** — the ticket snapshot (`ticket.go`), the SSE frame (`frame.go`), the routing table and its caller rules (`routing.go`), the reserved system caller (`system_caller.go`).
- **`internal/usecase/ticket.go`** — ticket mint with the per-user rate check. **`stream.go`** — ticket validation, the connection cap, backfill from `Last-Event-ID`, the live read loop and the heartbeat. **`fanout.go`** — routing lookup, the caller check, recipient resolution and the per-user, tenant-admin and department appends. **`cursor.go`** — stream-id cursors.
- **`internal/adapter/inbound/http/router.go`** — middleware order, the route groups, the encoded-slash refusal, readiness. **`codes.go`** and **`errors.go`** — the error codes and the one place a refusal becomes gincommon's shared problem. **`events_handler.go`**, **`ticket_handler.go`**, **`stream_handler.go`** — the three routes. **`caller_identity.go`** — the mesh caller from `X-Forwarded-Client-Cert`.
- **`internal/adapter/inbound/http/middleware/internalauth.go`** — `RequireSystemCaller` and the 10 MiB body limit.
- **`internal/adapter/outbound/valkey/`** — the ticket store, the connection limiter (an atomic script), the event and stream stores.
- **`internal/adapter/outbound/routingfile/load.go`** — reads and validates the routing file.
- **`internal/observability/`** — the `workflow_stream_gateway_*` collectors (`metrics.go`) and `InitTelemetry` (`telemetry.go`).
- **`internal/config/config.go`** — every environment variable, its default and its validation.
- **`docs/swagger/openapi.yaml`**, **`api/asyncapi.yaml`**, **`config/routing.yaml`** — the contracts; the parity tests in `internal/adapter/inbound/http` and `make contract-breaking` guard them.
- **`deploy/helm/`** — the chart, its PrometheusRule, AuthorizationPolicy, NetworkPolicy and the gateway routes; `make helm-lint` checks them.
- **`.github/scripts/check-*.sh`** — the `make platform-guards` source scans. **`.claude/hooks/guard-invariants.sh`** blocks the same violations at edit time.
- **`test/integration/valkey/`** — the stores and scripts against a real Valkey; **`test/hurl/`** — the black-box scenarios behind `make blackbox`.
