# Architecture

How `workflow-stream-gateway` is built. Behaviour is specified in the LLD in [docs/lld/](docs/lld/).

## Process

One binary, `cmd/server`, with two listeners: the API on `:8080` and metrics on `:9090`. There is no background consumer, no database and no Temporal dependency. Telemetry initialisation runs first, so the identity (`domain`, `service`, `environment`) is fixed before any collector exists.

## Layers

```text
domain ← usecase ← adapter
```

- `internal/domain`: the ticket and stream frame types.
- `internal/usecase`: ticket minting and validation, fan-out recipient resolution, and the stream loop (backfill, live tail, heartbeat, resync marker).
- `internal/adapter/inbound/http`: the Gin router, handlers and middleware.
- `internal/adapter/outbound/valkey`: the ticket store, the Stream reads and writes, and the connection and rate counters.

## Data flow

1. The browser mints a ticket: the router checks the gateway identity, the use case applies the per-user rate limit and stores the identity snapshot under a random token.
2. The browser opens `GET /api/v1/stream?ticket=…`. The handler validates the ticket, acquires a slot in the per-user connection counter and serves frames until the client disconnects. Each wake-up of the loop refreshes the counter, and the slot is released when the connection ends.
3. A publisher's consumer (the Workflow-Events Consumer, or the LLM subsystem's own) forwards an event to `POST /api/v1/internal/events`. The handler removes the Glue header from a schema-registry payload (an envelope with `dataschema`), so `data` is plain JSON. The use case looks up the routing file's section by source and type, reads the payload's `recipients` list (users and departments), removes the section's `withheld_fields` from the payload, and appends the envelope to each named user's and department's Stream, and to the tenant-wide Stream when the section reaches administrators, trimmed to the retention window.
4. A reconnect carries a cursor of one position per tailed Stream. A position older than the retention window yields a resync marker.

## Valkey keys

| Key | Holds |
| --- | --- |
| `ssegw:ticket:<token>` | The identity snapshot of a ticket |
| `sse:ticketrate:<tenant>:<user>` | The fixed-window mint counter |
| `sse:conncount:<tenant>:<user>` | The open-connection counter |
| `sse:events:<tenant>:<user>` | A user's personal Stream |
| `sse:events:broadcast:<tenant>[:<department>]` | The tenant-wide and per-department Streams |

## Errors

Every HTTP error is `platform-gincommon`'s shared RFC 9457 problem. The codes and titles are constants in `internal/adapter/inbound/http/codes.go`. `errors.go` is the one place a refusal becomes a `problem.Error`: library codes use the platform types, and the gateway's own (`INVALID_PAYLOAD`, `CONNECTION_CAP_EXCEEDED`, `INGEST_FAILED`) are `stream-gateway` types. Handlers and the system-caller middleware answer through `gincommon.AbortWithProblem`; the library writes the unrouted-path, refused-method, timeout, missing-identity and panic problems itself. A refusal's detail is fixed text, and its cause is never sent. The library's `problem response` log records the trace id, type, status and code. For a `5xx` with a cause, such as a Valkey failure behind a `502` or `503`, it adds `error_type` and `error_chain`: the Go types of the cause, never its text. An ingest body the envelope parser refuses goes through the library's binding error, so it is `400 VALIDATION_FAILED` with the library's fixed detail. A missing `id`, `type`, `source` or `time` is also named in `validationErrors`, taken from the field of platform-events' `EnvelopeFieldError`; no value is repeated.

## Platform libraries

| Concern | Library | Held by |
| --- | --- | --- |
| Logs, metrics, traces, HTTP middleware, error format | `platform-gincommon` v2 | depguard, `make metrics-lint`, the problem-schema parity tests |
| Event envelope (parse only) | `platform-events` v2 | `make platform-guards`, depguard |
| Database | none: Valkey only | `make platform-guards`, depguard |

The `.claude` guard hook blocks the same imports at edit time; CI and `make platform-guards` are the gate.

## Observability

Collectors are built in `internal/observability` with `platform-gincommon` constructors. The request timeout middleware wraps the ticket and internal groups only, so it never cuts off an open stream. [docs/observability/](docs/observability/) documents the tiers and the generated inventory.

## Specifications

| File | Describes | Checked by |
| --- | --- | --- |
| `docs/swagger/openapi.yaml` | The HTTP surface | a parity test against the router; the problem schemas against `platform-gincommon`; `make contract-breaking` (report only) |
| `api/asyncapi.yaml` | The consumed event types | a parity test against the `workflow` section of `config/routing.yaml` |
