# Workflow Stream Gateway — Low-Level Design

> **In-repo copy.** This file is this repo's own copy of this document, kept content-identical to the design repo's published copy. The two are intentionally allowed to differ only on embed-vs-link mechanics — never on content.

## Workflow Engine Platform — Real-Time Dashboard Push

| Field | Value |
| --- | --- |
| Document Type | Low-Level Design (LLD) |
| Service | Workflow Stream Gateway (`workflow-stream-gateway`) |
| Supersedes | `dashboard_stream_gateway.md` (proposal, rev 1.2) — see that document's own superseded banner |
| Subsystem | Workflow Engine — real-time dashboard push |
| Version | 1.28 |
| Date | 2026-12-24 |
| Status | Approved |
| Audience | Workflow Engine team, platform/infra |
| Owner database | None — Valkey only (stateless service) |

### Revision history

| Version | Date | Notes |
| --- | --- | --- |
| 1.0 | 2026-08-21 | Initial formal LLD, superseding the `dashboard_stream_gateway.md` proposal. Carries forward every still-sound design decision from that document (ticket-authenticated SSE, per-`(tenant_id,user_id)` Valkey Stream fan-out, wire format, reconnection/backfill, isolation model) at full spec rigor (exact Valkey key schema, exact REST contracts, a companion OpenAPI file). One decision reversed after re-derivation from first principles, not carried forward as-is: event ingestion routes through the platform's existing shared Workflow-Events Consumer (`event_consumer`) via a standard `POST /internal/events` handler, rather than this service running its own dedicated SQS consumer — the proposal's stated reason for rejecting that (`dashboard_stream_gateway.md` Design Decision #2) does not survive scrutiny once its own §7 confirms this service needs no delivery-idempotency guarantee at all (§9.2 below). This removes an entire SQS/SNS-consumer component from this service's own scope. |
| 1.1 | 2026-08-24 | All 5 build phases implemented and committed (repo `workflow-stream-gateway`) — this document now describes shipped code, not a pre-build design. `WorkflowInstanceStarted` removed from the consumed-event set (§3.1), resolving this document's own previously-flagged routing/spec contradiction by siding with `execution_service`'s `asyncapi.yaml`. Flagged, not resolved: whether this service's generic event relay is sufficient for business-service-owned UI surfaces, or whether such services need their own push channel (Appendix B). |
| 1.2 | 2026-08-24 | Tenant-wide/per-department broadcast (§6) implemented and committed, superseding this document's own "no tenant-wide or role-based broadcast mode exists today" position (originally carried from `dashboard_stream_gateway.md`'s identically-unresolved Appendix B item). Two tiers, not an admin-only bypass: `tenant_admin`/`tenant_owner` get every known event tenant-wide; any role held in a department gets that department's task-scoped events. Required first fixing a genuine, independent pre-existing bug in `execution_service` (`x-departments`' `:role` half was never parsed before comparison, so department-scoped visibility silently never worked) — landed as its own fix in that repo, not folded into this service's own change. Backfill remains personal-tier-only (§8); the broadcast tiers' own lack of backfill is a new, deliberate limitation, not an oversight. |
| 1.3 | 2026-08-24 | Resolves this document's own rev 1.1-flagged open item: whether the generic event relay is sufficient for business-service-owned UI surfaces. Workflow's own UI (configuring workflows, viewing graphs) and Tender's UI are distinct surfaces by design — this service relays generic facts, and each consuming business service (Tender included) renders its own UI from them. No bespoke per-consumer channel needed (Appendix B). |
| 1.4 | 2026-08-24 | Reverses rev 1.2's "backfill remains personal-tier-only" limitation: the SSE `id:` line is now a compound cursor (§8, Appendix A Decision 16, superseding Decision 15), carrying a resume position per stream key a connection tails. A reconnecting `tenant_admin`/department-role connection now backfills its broadcast tier(s) too, not just its personal stream; any one tier's retention window being exceeded still resyncs the whole connection rather than partially replaying. Implemented and committed, not just designed. |
| 1.5 | 2026-08-30 | Audited against the platform's own `gincommon`/`pgcommon` conventions and brought into line, not against any other service's choices. `cmd/server/router.go` (route-table wiring *and* full business-object construction inline, in `package main`) split into `internal/adapter/inbound/http/router.go` (route table + middleware only) and `cmd/server/wire.go` (composition root) — §10.1 updated. `gincommon.ObservabilityMiddlewares` added at the root — previously zero gincommon middleware applied to `GET /api/v1/stream` or `POST /internal/events`, and `gincommon.Config.Logger` had never been set, silently disabling gincommon's own request/panic logging since day one; a new `sglog` adapter fixed that — §11 updated. `gincommon.TimeoutMiddleware` scoped to `/api/v1`/`/internal` only, never root-wide (would cut off the SSE stream). Found and fixed a genuine operational risk while in there: liveness and readiness had shared one Valkey-ping endpoint — split into a trivial `/healthz` and a Valkey-checking `/readyz` (new §10.4, Appendix A Decision 17), so a transient Valkey blip no longer restarts the pod. |
| 1.6 | 2026-08-31 | The rev 1.5 `sglog` adapter is replaced with `platform-gincommon/pkg/logger.NewLogger` (Zap-backed) called directly, matching `execution_service`/`definition_service`/`iam-user-profile`'s already-established logger convention (Appendix A Decision 18) — verified directly against those three repos and against `platform-gincommon/pkg/logger`'s own package doc comment, not assumed. The returned logger already satisfies `gincommon.Config.Logger`'s port, so no adapter package is needed at all; `internal/adapter/outbound/sglog` is deleted (§10.1, §11 updated). |
| 1.7 | 2026-09-10 | All 11 consumed wire types are PascalCase (`WorkflowTaskCreated`, etc.), matching `execution_service`'s own outbound event-catalogue migration and the platform-wide IAM naming convention — not dotted-lowercase as previously documented and implemented. §3.1's const block, its routing-config example, and §6's payload-reference table (which previously carried the dotted form and the AsyncAPI message name as two separate columns — now the same string, collapsed to one column) are all updated; `internal/usecase/fanout.go` and its tests are the corresponding code change. |
| 1.8 | 2026-09-22 | §3.2's handler-behaviour step 2 said "12 known wire types" where §3.1's const block, `internal/usecase/fanout.go` and this document's own rev 1.7 row and §3.2 filter-policy note all carry 11. Corrected to 11. **Appendix B** gains the four items the body already pointed at it for and it did not carry (three infrastructure-provisioning items in one entry, plus producer onboarding): the `wf-workflow-dash-q` filter policy (§3.2), the ingress idle-timeout the heartbeat interval is provisional against (§7, §11, §12), replica/HPA/drain behaviour (§10.3), and `tender.events`/`notification.events` onboarding (§1). |
| 1.9 | 2026-10-09 | **Platform observability standard and connection-counter hardening** (§4, §11, §12, §13). Metrics are built through `platform-gincommon` and named `workflow_stream_gateway_*`, replacing the `sse_*` names; the chart gains alert rules and the `OTEL_*` settings. `APP_ENV` is validated against `local`, `dev`, `test`, `staging`, `prod`, the internal token is required outside dev and local, and a malformed value fails startup. The ticket and internal routes cap request bodies at 10 MiB. The connection counter is refreshed while a connection is open and released without going negative; before this a connection open longer than the counter lifetime dropped out of the cap and a stray release raised it. `api/asyncapi.yaml` documents the 11 consumed event types. |
| 1.10 | 2026-10-26 | **The route carve-out lives in this service's chart** (§5.2, §10.3, Appendix A Decision 3, Appendix B). `GET /api/v1/stream` and `POST /api/v1/stream/tickets` are separate HTTPRoutes, each with its own SecurityPolicy. The ticket policy merges with the Gateway's JWT and authorisation filter. The stream policy sets no merge type, so it replaces the Gateway policy for that route and removes both filters there. One policy for both paths, as the chart held before, would have removed JWT validation and the identity headers from the ticket route as well. The stream policy renders whenever the routes are exposed, with CORS only when `securityPolicy.enabled` and `cors.enabled` are set, so a same-origin deployment keeps the carve-out; the ticket policy exists to add CORS and renders with those two settings. The platform's confirmation that a service chart may replace the Gateway policy on a route is the one open item. |
| 1.11 | 2026-10-27 | **The standardization pass the other Workflow services had** (§5.4, §11, §13). Every problem document carries `trace_id` and `request_id`, equal to the `X-Trace-ID` and `X-Request-ID` response headers; a path no route matches answers a `not-found` problem instead of plain text, and the internal-token refusal uses the lowercase `unauthorized` code like every other refusal. §5.4 states the error shape and the refusals the platform middleware writes in its own envelope. Every alert carries a `runbook` annotation naming its entry in the runbooks. The eight defect-class linters run (`bodyclose`, `noctx`, `nilerr`, `gosec`, `contextcheck`, `gocritic`, `nolintlint`, `sqlclosecheck`), and `make design-sync-check` keeps this LLD and both specs equal to their design copies. |
| 1.12 | 2026-11-01 | **The gateway renders the Execution Service's full catalog** (§3.1, §3.2, §4, Appendix B). The gateway knew eleven of the 18 event types. `WorkflowTaskClaimed`, `WorkflowTaskSuperseded` and `WorkflowTaskFailed` fan out to their assignees and department like the other task events; `WorkflowInstanceDegraded` and `WorkflowInstanceFailed` go to `started_by_user_id`, which the Execution Service now adds to both. That makes sixteen. `WorkflowInstanceStarted` and `WorkflowInstanceForceRouted` are not consumed and stay unknown types, acknowledged and counted. |
| 1.13 | 2026-11-01 | **The task and instance counts in §4 and §6 follow the sixteen types** (§4, §6.2, §6.3). The department stream, the tenant-wide write and the department tier still counted six task-scoped and five instance-scoped types; the gateway renders nine and seven. |
| 1.14 | 2026-11-03 | **The header matches the revision history, and Execution's dedup table is named as built** (header, §9.2). The header still said version 1.10 of 2026-10-26. §9.2 said the Execution Service dedups through a `processed_event` table; it is the `platform-events` inbox table `processed_events`. |
| 1.15 | 2026-11-11 | **The internal route admits the system caller identity and no shared token** (§2.1; §3.1; §3.2; §9.5; §10.1; §12; Appendix A). `/api/v1/internal/events` admits a request whose `x-tenant-roles` holds `iam-system` and whose `x-user-id` is set, and answers `401` otherwise; mesh identity, an authorization policy and the NetworkPolicy decide who can call. `WORKFLOW_STREAM_GATEWAY_TOKEN` no longer exists. |
| 1.16 | 2026-11-11 | **One authorization rule per internal route, a render guard, the raw-path router and the metric labels** (§3.2; §5.4; §9.5; §11). The authorization policy holds one rule per internal route group: the route `POST /api/v1/internal/events`, named by its exact path, with the shared events consumer as its caller. The chart refuses to render with the policy off for `staging` and `prod` unless it is explicitly allowed. The policy needs a sidecar with mutual TLS, and `PeerAuthentication` is Platform's. The router matches the raw path and answers `404` for any path that contains an encoded slash. The `event_type` label of the ingest counter is a handled type or `unknown`. A new counter, `workflow_stream_gateway_internal_auth_rejected_total{reason}`, counts internal requests refused for a missing identity (`missing_user`, `missing_role`). |
| 1.17 | 2026-11-22 | **The reassigned event names the old assignee only when there was one** (§3.1; §6.1; §13). `old_user_id` is optional on `WorkflowTaskReassigned`; the event reaches the new assignee alone when it is absent. |
| 1.18 | 2026-11-24 | **Routing is a file keyed by publishing service, and the SSE event name carries the service** (§3.1; §3.2; §4; §6; §7; §12; Appendix A decisions 5 and 19; Appendix B). Which events are rendered, and to whom, comes from a routing file read at start-up: one section per publishing service, matched by the envelope `source`, each listing its event types with their recipient fields and optional department field. Execution's 16 types are the shipped `workflow` section; Tender and LLM join as sections once their events are known, with no code change. A pair of `source` and type the file does not list is acknowledged with `200` and ignored. The `event:` line is `<service>.<type>`. A malformed file fails start-up, and a change reaches the pods by a rollout. |
| 1.19 | 2026-11-25 | **Every publisher names its readers in one `recipients` list, and LLM generation events are the second section** (§1; §3.1; §3.2; §4; §6; §9.5; §11; §12; §13; Appendix A decisions 5, 14, 19, 20 and 21; Appendix B). Each routed payload carries `recipients`, a list of `{kind, id}` with `kind` `user` or `department`; the routing file no longer names payload fields, and lists per service its source, whether its events reach the tenant's administrators, and its event types. The `llm` section (source `llm-retrieval-generation`) routes the ten generation types, forwarded by the LLM subsystem's own consumer, and does not reach administrators. Each section also names the mesh identities allowed to post its events, checked against the caller identity the sidecar sets; another caller is refused with `403`. `recipients` is required, and every `id` is a lower-case UUID. |
| 1.20 | 2026-11-25 | **Live tail never skips an event, the per-user counters always carry an expiry, identities are canonical ids, and a stopping replica drains its streams** (§4; §5.1; §6; §8; §9.3; §10.2; §10.4; §11; §12; Appendix B). A ticket is minted only for a tenant, user and departments whose ids are lower-case UUIDs, since those ids form the Valkey keys. A replica told to stop ends each open stream at its next wake-up and waits one heartbeat interval plus five seconds, so browsers reconnect elsewhere and resume from their cursor. Open streams use a Valkey connection pool of their own, so they can no longer starve ingest and ticket minting (§12). Ingest refuses an envelope `tenant_id` that is not a lower-case UUID with `400` (§3.2). A resume cursor id that is not a stream id is dropped and one beyond the newest entry is clamped to it (§8). The millisecond durations must be at least one millisecond (§12). A method a known path does not serve is answered `405` with an `Allow` header (§5.4). Fuzzing, black-box checks, alert-rule unit tests and a contract breaking-change gate join the testing strategy (§13). A stream sends its response headers at once, so a browser's `EventSource` opens without waiting for the first heartbeat (§5.2). The resume cursor names every tailed stream that holds an entry from the first frame, so a reconnect after a resync no longer resyncs again (§7), and a payload with line breaks is written as one `data:` line per payload line. A live read starts after the entry last delivered on each stream, beginning from the newest entry at connect, instead of at the current time, so an event written while the previous frame is sent is no longer lost. The connection cap check, its increment and its expiry are one atomic step, as are the ticket-mint counter and its window, so a failure can no longer leave a counter without an expiry that refuses the user for good, and a refused connect leaves the counter unchanged. A failed renewal of an open connection's claim is tolerated. The start-up limits on settings, the separate metrics listener, the start-up dependency checks, the zero-initialised series and the naming rule for service names and event types are stated. |
| 1.21 | 2026-11-26 | **Schema-registry payloads are decoded on ingest** (§3.2). An envelope with a `dataschema` carries `data` as a base64 Glue frame, as Execution Service publishes every event; the service removes the 18-byte header, stores the envelope with plain JSON `data` and no `dataschema`, and refuses a frame it cannot decode with `400`. Every Execution event used to be refused with `400` and dead-lettered, so no task or instance event reached a dashboard. |
| 1.22 | 2026-12-02 | **Every error is the platform's shared RFC 9457 problem** (§3.2, §5.4, §10.4, §11, §13). The body is `{type, title, status, detail, instance, traceId, errorCode, tenantId?, timestamp, validationErrors?}`; the service's own body with `code`, `trace_id` and `request_id`, and the library's older flat envelope, are gone. Codes are upper case: library codes use the platform types, and `INVALID_PAYLOAD`, `CONNECTION_CAP_EXCEEDED` and `INGEST_FAILED` are Stream Gateway types. Statuses are unchanged. An ingest body that cannot be bound as an envelope is `400 VALIDATION_FAILED` with a fixed detail; no refusal repeats a parser's message. A failed readiness check answers the library's `503` problem. The metric linter now also fails on a deprecated metric name and checks the chart's alert rules; the breaking-change check of the OpenAPI reports and no longer fails the build; source scans keep the service off any database and its events on `platform-events`. |
| 1.23 | 2026-12-05 | **The internal route's caller roles are configured, and the LLM subsystem's consumer is admitted** (§3.2, §6, §12). `/api/v1/internal/events` admits a request whose `x-tenant-roles` holds any role of the configured list, `iam-system` and `llm-system` by default; another role is refused with `401`. The LLM subsystem's consumer is bound to the namespace `llm-rag` in the routing file, the network policy and the authorization policy. |
| 1.24 | 2026-12-05 | **Notification events reach the browser** (§6; Notification hand-off C-WF-2). A routing section may set `recipient_field`, naming the payload field of the one user an event is for, and the `notification` section (source `notification-svc`, fed by the Workflow-Events Consumer's `notification-workflow-q`) carries `NotificationCreated` and `NotificationRead` to that user alone, never to tenant administrators. |
| 1.25 | 2026-12-16 | **Automatic steps' inputs and outputs do not reach the browser** (§1, §3.2, §6, §7, Appendix A decisions 6 and 22). A routing section may list `withheld_fields`, payload fields removed before the event is written to any tier. The `workflow` section withholds `resolved_inputs`, `output_mapping` and `mapped_outputs`, which the event bus carries for the connector worker and the Tender Service. |
| 1.26 | 2026-12-17 | **The Tender Service's events reach the browser, and a Tender's workflow events reach the step's holders only** (§1, §6, §6.1, §6.2, Appendix A decision 23, Appendix B). The `tender` section (source `tender-service`, fed by the Workflow-Events Consumer's `tender-gateway-q`) carries ten events to the readers they name, never to tenant administrators, and withholds `contract_value` and `currency`. A section may list `tenant_admins_except_subjects`; the `workflow` section lists `tender`. |
| 1.27 | 2026-12-23 | **A refused envelope names the missing field** (§5). The service runs `platform-gincommon` v2.13.0 and `platform-events` v2.7.0. An ingest body without `id`, `type`, `source` or `time` stays `400 VALIDATION_FAILED` with the same detail, and `validationErrors` names the field. `instance` is the escaped request path. The log entry of a `5xx` with a cause carries the types of the cause. No route, status, code or event changes. |
| 1.28 | 2026-12-24 | **The current platform library.** The service runs `platform-gincommon` v2.13.1. The release changes only the strict reading of request bodies, which this service does not use. No route, status, code, event, metric or configuration changes. |

---

## Table of Contents

1. [Overview & Scope](#1-overview--scope)
2. [Architecture](#2-architecture)
3. [Inbound Event Contract](#3-inbound-event-contract)
4. [Valkey Key Schema](#4-valkey-key-schema)
5. [REST API](#5-rest-api)
6. [Fan-Out Routing](#6-fan-out-routing)
7. [Wire Format](#7-wire-format)
8. [Reconnection & Backfill](#8-reconnection--backfill)
9. [Security & Isolation](#9-security--isolation)
10. [Deployment](#10-deployment)
11. [Observability](#11-observability)
12. [Configuration](#12-configuration)
13. [Testing Strategy](#13-testing-strategy)

- [Appendix A: Design Decisions](#appendix-a-design-decisions)
- [Appendix B: Open Items](#appendix-b-open-items)

---

## 1. Overview & Scope

The Workflow Stream Gateway projects Execution Service's outbound domain events to the browser in near-real-time over Server-Sent Events (SSE), so a tenant's dashboard reflects task/instance state changes without polling. It is a standalone service — not part of Execution Service, Definition Service, or the retired "Management Service" concept (`workflow_management_service.md`, retired 2026-08-21) — because its scaling axis (open SSE connection count) is unrelated to either of those services' own scaling axes, and it was never dependent on any of Management Service's other three (now-dissolved) responsibilities.

It relays domain events as published, except the payload fields the routing file withholds (§6) — no aggregation, no enrichment, no diffing. The frontend's own reducer folds each event into local state; UUID→display-name enrichment is the frontend's own concern (composing IAM's `/users:batch`/`/departments` directly), unchanged by anything in this document.

**In scope:** consuming Execution's outbound event stream (via `event_consumer`, §3) and the LLM subsystem's generation events (via its own consumer, §3), fan-out routing to the correct browser connections — personal, tenant-wide, and per-department (§6) — the SSE connection/ticket-auth lifecycle (§5, §9), and reconnection/backfill (§8).

**Out of scope:** the event types themselves, which their publishers own. LLM Ingestion joins as a section of the routing file (§6) once its event types are defined, tracked in Appendix B.

---

## 2. Architecture

### 2.1 Component diagram

```mermaid
flowchart LR
    EX["Execution Service<br/>outbox"] -->|SNS publish| TOPIC[("wf-workflow-events")]
    TOPIC -->|filtered subscription| Q[("wf-workflow-dash-q")]
    Q --> EC["event_consumer<br/>(shared Workflow-Events Consumer)"]
    EC -->|POST /api/v1/internal/events<br/>system caller identity| GW["Workflow Stream Gateway<br/>cmd/server"]
    GW -->|XADD| VK[("Valkey<br/>tickets, streams, counters")]
    Browser["Browser<br/>EventSource"] -->|"POST /api/v1/stream/tickets<br/>(gateway-authenticated)"| GW
    Browser -->|"GET /api/v1/stream?ticket=...<br/>(carved out of JWT chain)"| GW
    GW -->|XREAD/XRANGE| VK

    classDef svc fill:#f4ede0,stroke:#c9a96b,color:#1a1a1a;
    classDef ext fill:#ecf4ee,stroke:#6b9c7a,color:#1a1a1a;
    class GW svc;
    class EX,EC,TOPIC,Q,VK,Browser ext;
```

### 2.2 Process model

One binary, `cmd/server`, one deployable. Unlike Execution Service (`cmd/server`+`cmd/worker`) or the retired Management Service concept, this service runs no background consumer goroutine and no Temporal dependency — every inbound path (ticket mint, SSE stream, event ingest) is an ordinary HTTP handler. This is a direct consequence of §3's event_consumer-routing decision: there is no SQS/SNS client anywhere in this codebase.

### 2.3 Dependencies

| Dependency | Purpose | Failure mode |
| --- | --- | --- |
| Valkey | Ticket store, per-user event streams, connection/rate counters — the service's *only* state | Fail-closed on ticket mint/validate (§9); an already-open connection's live `XREAD` loop degrades per Appendix B |
| `event_consumer` | Delivers `wf-workflow-events` envelopes via `POST /internal/events` | This service is a passive HTTP target; `event_consumer` owns SQS receive/retry/DLQ semantics entirely (§3) |
| Envoy Gateway | Standard JWT/`ext_authz` chain for `POST /api/v1/stream/tickets`; the stream route's own policy replaces the Gateway's for `GET /api/v1/stream` (§10.3); `POST /internal/events` is never routed through it (§9) | N/A — routing config, not a runtime dependency |

### 2.4 Why Execution doesn't hold these connections itself

`workflow_hld.md` historically carried two mutually exclusive descriptions of how a state change reaches the browser: one where Execution Service itself holds SSE connections, driven by a Postgres `NOTIFY` trigger (§8.3), and one where a separate gateway subscribes to domain events and holds the connections instead (§9.1). This document's model — and the superseded proposal's before it — adopts the latter and rejects the former outright, not as complementary paths:

- **The Signal-Only API pattern** (Execution's own architectural principle, `execution_service.md` §1.2) already commits Execution's HTTP/gRPC layer to holding no long-lived per-client state; a DB-trigger-driven, Execution-hosted SSE connection is exactly the kind of statefulness that principle exists to keep out of that process.
- **The Outbox pattern** already produces the event this service needs (`WorkflowTaskCompleted` and the rest of the catalogue, §3.1) with a durability guarantee a `NOTIFY` firing with no listener attached does not have — `NOTIFY` is fire-and-forget; a missed notification is lost forever, unlike an outbox row, which survives until a consumer actually delivers it.
- The stated purpose of real-time sync — near-real-time updates "without stressing the backend services with thousands of long-lived connections" — is only true if Execution *doesn't* hold those connections itself.

The same Temporal Activity transaction that writes `workflow_task`/`workflow_instance` already inserts the corresponding outbox row (`execution_service.md` §7) — nothing on Execution's side changes because this service exists.

### 2.5 websocket

A websocket was considered for both hops this service is involved in, and rejected for each independently:

- **Upstream (this service ← `event_consumer`, §3).** A websocket would only pay off if this service ever needed to *ask* the upstream side something mid-stream (a pull, a query, a bidirectional handshake beyond plain delivery). It doesn't: the entire upstream relationship is "receive an envelope, act on it" — a one-directional push `event_consumer` already delivers via its ordinary `POST /internal/events` HTTP convention (§3.2). Introducing a websocket here would add a persistent-connection-management burden to the one hop that has no bidirectional need at all.
- **Downstream (browser ← this service, §5.2).** The browser side is deliberately one-directional too — the frontend never needs to send anything over this channel beyond the initial ticket-mint REST call (§5.1); every state-changing action it takes goes through Execution's/Definition's own ordinary REST APIs, unrelated to this stream. `EventSource`/SSE already gives native reconnect and `Last-Event-ID` handling for exactly this one-directional shape (§5.1's "alternatives considered" already rejects `fetch`+`ReadableStream` for the same reason) — a websocket would mean hand-rolling that reconnect state machine for a capability (bidirectional messaging) this design never uses.

---

## 3. Inbound Event Contract

### 3.1 Ingestion path

This service runs **no SQS/SNS consumer of its own**. `event_consumer` — the same shared Workflow-Events Consumer that already fronts Execution's and Definition's own `POST /internal/events` handlers — is configured (via its own `config/topology.yaml`, a config-only change, no code) with a new target entry for this service and a new queue entry for `wf-workflow-dash-q`, and forwards every message on that queue here.

**Companion action, outside this repo:** `event_consumer`'s `config/topology.yaml` gains:

```yaml
targets:
  - name: workflow-stream-gateway
    addr: http://workflow-stream-gateway.internal
queues:
  - name: dashboard
    url: https://sqs.<region>.amazonaws.com/<account>/wf-workflow-dash-q
routes:
  WorkflowTaskCreated: [workflow-stream-gateway]
  WorkflowTaskClaimed: [workflow-stream-gateway]
  WorkflowTaskCompleted: [workflow-stream-gateway]
  WorkflowTaskDeferred: [workflow-stream-gateway]
  WorkflowTaskReassigned: [workflow-stream-gateway]
  WorkflowTaskSuperseded: [workflow-stream-gateway]
  WorkflowTaskFailed: [workflow-stream-gateway]
  WorkflowTaskSlaWarning: [workflow-stream-gateway]
  WorkflowTaskSlaBreached: [workflow-stream-gateway]
  WorkflowInstancePaused: [workflow-stream-gateway]
  WorkflowInstanceResumed: [workflow-stream-gateway]
  WorkflowInstanceCancelled: [workflow-stream-gateway]
  WorkflowInstanceTerminated: [workflow-stream-gateway]
  WorkflowInstanceDegraded: [workflow-stream-gateway]
  WorkflowInstanceFailed: [workflow-stream-gateway]
  WorkflowInstanceFinished: [workflow-stream-gateway]
  WorkflowInstanceStarted: []
  WorkflowInstanceForceRouted: []
```

The `wf-workflow-dash-q` SNS subscription's own filter policy (on the `EventType` message attribute, scoped to exactly the 16 types above) is infra provisioning outside any application repo — tracked in Appendix B, not designed here.

**`WorkflowInstanceStarted` and `WorkflowInstanceForceRouted` are not consumed.** The creating client already knows a start synchronously, and a force-route is an operator-facing event. The filter excludes both and the consumer's routes drop them if they ever arrive."

**Consumed event payload reference.** All 16 types above are owned and registered by `workflow-execution-svc` — this service never re-derives or re-documents their field-level schemas, only what each means for dashboard push. The authoritative payload shape for each lives in `execution_service`'s own `api/asyncapi.yaml` (`components.messages.<Name>`, the same PascalCase name as the wire type itself); this table is the business-meaning layer on top, matching the convention `execution_service.md` §6.2 and `definition_service.md` §7.4 already use for their own consumed events, following IAM's own AsyncAPI second-layer-documentation convention (per-field description, not just wire shape).

| Wire type | Business meaning (for dashboard push) |
| --- | --- |
| `WorkflowTaskCreated` | A task was assigned; add it to the recipient's live list. |
| `WorkflowTaskClaimed` | A multi-assignee task was claimed by its lead assignee; the other assignees see live that it is taken. |
| `WorkflowTaskCompleted` | A task's stage transitioned (incl. a caller-agnostic Complete); reconcile any optimistic UI update. |
| `WorkflowTaskDeferred` | A task regressed to an earlier node (stage-defer); tell the preparator it was sent back. |
| `WorkflowTaskReassigned` | A task moved between assignees (admin reassign, node-override, or delegation reroute) — routes to `new_user_id` (add to list) and, when the event names one, `old_user_id` (remove from list), per §6. |
| `WorkflowTaskSuperseded` | A task was bypassed by a force-forward and closed; remove it from the recipients' lists. |
| `WorkflowTaskFailed` | A task failed, swept up by an instance cancel, terminate or failure or failed by its own connector stage; remove it from the recipients' lists. |
| `WorkflowTaskSlaWarning` | A task's follow-up deadline elapsed unresolved; nudge the assignee. |
| `WorkflowTaskSlaBreached` | A task's due-date elapsed unresolved; escalate. |
| `WorkflowInstancePaused` | An instance paused (admin action, tenant-state dispatch, or OOO safety-net); reflect the paused state live. |
| `WorkflowInstanceResumed` | An instance resumed (admin action, tenant-state dispatch, OOO-restored, or a DEGRADED instance's force-forward/force-back resolution). |
| `WorkflowInstanceCancelled` | An instance was cancelled; every active task failed/vacated. |
| `WorkflowInstanceTerminated` | An instance was terminated directly (admin action); its open tasks failed. |
| `WorkflowInstanceDegraded` | A parallel branch failed unrecoverably and the instance is parked until an administrator acts; show that intervention is needed. |
| `WorkflowInstanceFailed` | A main-path failure ended the instance; its open tasks failed. |
| `WorkflowInstanceFinished` | An instance reached its BPMN terminal node cleanly. |

**LLM generation events.** The LLM subsystem's own consumer subscribes a queue to its `llm-generation-events` topic and forwards each event, unchanged, to the same `POST /api/v1/internal/events` (§3.2), with the same system caller identity. Ten types reach the browser, each owned and registered by `llm-retrieval-generation`:

| Wire `type` | Dashboard meaning |
| --- | --- |
| `GenerationStarted` | A generation run was admitted. |
| `GenerationProgressed` | A run moved to a new stage; `progress_seq` orders a run's events, and the browser keeps the highest. |
| `OutlineReady` | The run waits for the user to approve its outline. |
| `SectionCompleted` | One section of the run finished. |
| `GenerationCompleted` | The run finished. |
| `GenerationFailed` | The run failed. |
| `GenerationCancelled` | The run was cancelled. |
| `GenerationGapReported` | The run is blocked until the user supplies a missing input. |
| `ArtefactRegenerated` | A regeneration produced a new document version. |
| `ExtractionCompleted` | A structured extraction finished; the view of its results refreshes. |

**Routing file.** Which events this service renders comes from one routing file read at start-up (§6). It holds one section per publishing service, matched by the envelope's `source`: the `workflow` section (source `workflow-execution-svc`) lists the 16 workflow types above, and the `llm` section (source `llm-retrieval-generation`) the ten generation types. A new section needs no code change.

### 3.2 `POST /internal/events`

Identical contract shape to Execution Service's and Definition Service's own `/internal/events` endpoints (`execution_service.md` §6.1, `definition_service.md` §3.3.17) — this is a platform-wide convention, not reinvented here.

- **Route.** `POST /api/v1/internal/events`, under the `/api/v1/internal` route group. **Not** exposed via the Envoy Gateway — no gateway identity headers ever reach it. The router matches the raw path and answers `404` for any path that contains an encoded slash, so an encoded slash is never read as part of the internal prefix.
- **Auth.** A system caller identity check, the convention the IAM services use among themselves: the request must carry `x-tenant-roles` holding one of the configured caller roles and an `x-user-id`. The roles are a setting, not a constant: `iam-system` for the IAM services and the shared events consumer, and `llm-system` for the LLM subsystem's consumer by default. A role outside the list is refused with `401`. The headers are not a credential: mutual TLS in the mesh names the caller, and the authorization policy holds one rule per internal route group. The one group is the route `POST /api/v1/internal/events`, named by its exact path because a wildcard path never matches the prefix itself, and its callers are the shared events consumer (`workflow-app/workflow-events-consumer`) and the LLM subsystem's consumer (service account `llm-retrieval-generation`, namespace `llm-rag`). A route group with no caller has no rule and stays closed. The NetworkPolicy admits the events consumer as a pod of the same namespace, and the LLM subsystem's consumer as a pod of its own namespace. The policy needs a sidecar with mutual TLS on both ends, and the mesh-wide `PeerAuthentication` is Platform's. The chart refuses to render with the policy off for `staging` and `prod` unless it is explicitly allowed. A request without both identity headers returns `401 UNAUTHORIZED` (§5.4). **The source is bound to its caller.** The mesh policy admits every listed caller onto the route, so a second check ties each section of the routing file (§6) to its own callers: the pod's sidecar writes the caller's mesh identity into `X-Forwarded-Client-Cert`, replacing any value the client sent, and the handler reads the namespace and service account from the URI of its last element. An event whose section does not name that caller returns `403 FORBIDDEN` and writes nothing, so one service's consumer cannot post another service's events, for any tenant. Without a mesh (`local`, `dev`, `test`) the check may be switched off (§12).
- **Request body.** One `events.Envelope[json.RawMessage]` (`platform-events/v2/pkg/events`, the exact 13-field shape specified in §7 below), forwarded verbatim by the publisher's consumer.
- **Handler behavior.**
  1. Decode the envelope. A malformed body (unparseable JSON, or missing any of `id`/`type`/`source`/`time` — the envelope validation of `platform-events`) → `400 VALIDATION_FAILED`, non-retryable, with the shared library's fixed detail. A missing `id`, `type`, `source` or `time` is named in `validationErrors` with the message `is required`. The parser's own message and the envelope's values are never sent.
  2. An envelope with a `dataschema` carries a schema-registry payload: `data` is a base64 string of an 18-byte Glue header followed by the JSON payload, as Execution Service publishes every event. The service removes the header with `platform-events`' Glue decode codec (no registry call), puts the JSON in `data` and clears `dataschema`, and from then on works on that rewritten envelope, so the SSE frame (§7) always carries a plain JSON `data`. A `data` that is not a base64 string, a frame shorter than the header, a header version other than 3, a compressed frame, or a body after the header that is not JSON → `400 INVALID_PAYLOAD`, non-retryable. An envelope without `dataschema` is used exactly as received, apart from withheld fields (§6).
  3. If the routing file (§6) does not list the pair of `source` and `type` → log, count, `200` — the same forward-compatibility convention every other `/internal/events` handler in this platform uses (`execution_service.md` §6.1: "unknown event types are accepted and ignored with 200"), so an upstream team adding a new event type never breaks delivery here.
  4. Otherwise, check the caller against the section (above) → `403` on a mismatch. An envelope `tenant_id` that is not a lower-case UUID → `400 INVALID_PAYLOAD`, non-retryable: the tenant forms every stream key (§4), and any other value could name a key of another kind. Then read the payload's `recipients` list (§6). A payload that is not a JSON object, a missing or `null` `recipients`, a `recipients` that is not a list, or an entry that is not an object with a `kind` of `user` or `department` and an `id` that is a lower-case UUID → `400 INVALID_PAYLOAD`, non-retryable.
  5. `XADD` the rendered SSE frame (§7) to each named user's stream, to the tenant-wide stream when the section reaches administrators, and to each named department's stream (§4, §6).
  6. Respond `200` only once every `XADD` in step 5 has succeeded. A single Valkey write failure aborts the handler and responds `502 INGEST_FAILED` — transient, safe to retry. **A retry that re-delivers to recipients whose `XADD` already succeeded is harmless**: §8 already establishes duplicate SSE delivery as a no-op for an idempotent frontend reducer, and this service holds no dedup table of its own (§9.2 explains why one isn't needed, unlike Execution's/Definition's own `processed_event`-backed handlers).
- **Retry/DLQ ownership.** Entirely the forwarding consumer's — per-queue visibility timeout, `maxReceiveCount`, and DLQ routing are that service's infra config, not this service's application code (matching `execution_service.md` §6.1's identical delegation).

---

## 4. Valkey Key Schema

| Key pattern | Contents | TTL | Written by | Read by |
| --- | --- | --- | --- | --- |
| `ssegw:ticket:<token>` | JSON: `{tenant_id, user_id, tenant_roles[], departments[{department_id, role}], plan, feature_flags[], issued_at}` — a snapshot of the caller's own gateway-injected headers at mint time, `x-departments`' `<department_id>:<role>` pairs parsed into structured entries (not left as raw strings) | 60s | `POST /api/v1/stream/tickets` | `GET /api/v1/stream` (ticket validation, and broadcast-eligibility computation, §6) |
| `sse:events:<tenant_id>:<user_id>` | Personal Valkey Stream; each entry is one rendered SSE frame (§7), `XADD`ed with `MINID ~` trimming to a 10-minute retention window | `EXPIRE 900`, refreshed on every write | `POST /internal/events` fan-out (§3.2 step 4) | `GET /api/v1/stream` (`XREAD` for live tail, `XRANGE` for reconnect backfill, §8) |
| `sse:events:broadcast:<tenant_id>` | Tenant-wide Valkey Stream (§6) — every event of a section that reaches administrators, same trim/TTL shape as the personal key | `EXPIRE 900`, refreshed on every write | `POST /internal/events` fan-out, for every routed event of such a section | `GET /api/v1/stream` (`XREAD` for live tail, `XRANGE` for reconnect backfill via the compound cursor, §8) — for a ticket whose `tenant_roles` includes `tenant_admin`/`tenant_owner` |
| `sse:events:broadcast:<tenant_id>:<department_id>` | One department's Valkey Stream (§6) — every event whose `recipients` names the department, same trim/TTL shape | `EXPIRE 900`, refreshed on every write | `POST /internal/events` fan-out, once per department entry | `GET /api/v1/stream` (`XREAD` for live tail, `XRANGE` for reconnect backfill via the compound cursor, §8) — for a ticket holding any role in that department |
| `sse:conncount:<tenant_id>:<user_id>` | Integer counter of currently-open SSE connections for this user | Set in one atomic step with the cap check and the increment, to a value longer than the ticket TTL, so a refused attempt leaves the counter unchanged and the counter never exists without an expiry; the expiry is and refreshed on every wake-up of the open connection, so a long-lived connection stays counted; release deletes the key at zero and never leaves it negative | `GET /api/v1/stream` on connect (increment) / disconnect (decrement) | `GET /api/v1/stream` on connect (cap check, §9.3) |
| `sse:ticketrate:<tenant_id>:<user_id>` | Fixed-window counter, mint attempts in the current rolling minute | 60s, set in the same atomic step as the first mint of a window, so the counter never exists without an expiry and a user is never refused beyond one window | `POST /api/v1/stream/tickets` | `POST /api/v1/stream/tickets` (rate check, §9.3) |

No dedup/idempotency key exists in this schema — see §9.2 for why one isn't needed, unlike every DB-backed `/internal/events` handler elsewhere in this platform.

---

## 5. REST API

### 5.1 `POST /api/v1/stream/tickets`

Ordinary gateway-authenticated endpoint (`ProtectedMiddlewares`/`RequestContext`, same as any other REST call in this platform) — solves `EventSource`'s inability to set custom headers by minting a short-lived, opaque, ticket the subsequent `GET /api/v1/stream` call authenticates with instead.

- **Auth.** Standard gateway headers (`x-tenant-id`, `x-user-id`, `x-tenant-roles`, `x-departments`, `x-plan`, `x-feature-flags`) — the full 6-header set is snapshotted into the ticket at mint time.
- **Identity form.** The tenant, the user and every department id must be lower-case UUIDs, the form IAM issues. Any other value is refused with `401`: these ids form the stream and counter keys (§4), and a value carrying a key separator could name another tenant's or user's key.
- **Request body.** None.
- **Response `201 Created`:**

  ```json
  { "ticket": "kQ2f-7bVvN9x...", "expires_in": 60 }
  ```

  `ticket` is a 256-bit `crypto/rand` value, base64url-encoded.
- **Response `429 Too Many Requests`:** `sse:ticketrate:<tenant_id>:<user_id>` (§4) already at 10 mints in the current rolling minute.
- **Response `503 Service Unavailable`:** Valkey unreachable — fail-closed (§9.4), unlike this platform's compiled-plan-cache fail-open precedent elsewhere.

**Why the ticket is reusable within its 60-second TTL, not single-use.** A single-use ticket would be consumed by the first successful connection, breaking the browser's own native `EventSource` reconnect behavior on a brief network blip — native reconnect resends the identical URL unmodified, with no chance for client JS to intervene before the retry fires. A reusable-within-TTL ticket lets ordinary blips reconnect transparently; only a drop lasting longer than the TTL needs client-side intervention (a fresh `POST /stream/tickets` call, then a newly-constructed `EventSource` at `?ticket=<new>&last_event_id=<last-tracked-id>` — a freshly-constructed `EventSource` object has no memory of a prior instance's last-seen ID, so the client must track and pass it explicitly).

**Alternatives considered for the ticket mechanism itself:**

- *`HttpOnly` session cookie*, set on the ticket-mint response, sent automatically by `EventSource` for same-origin requests. Rejected as primary: it requires standing up a session-cookie issuance/rotation/invalidation mechanism this otherwise fully header-injection-based platform has nowhere else, to serve exactly one endpoint. A credible runner-up if the platform later standardizes on cookie-based browser auth more broadly.
- *`fetch` + `ReadableStream` instead of `EventSource`*, letting the client set `Authorization` directly. Rejected: forfeits `EventSource`'s native reconnect state machine and native `Last-Event-ID` handling, meaning the entire reconnect/backfill protocol (§8) would need to be hand-rolled client-side for no capability this design actually needs (no request body, no non-`GET` verb).

### 5.2 `GET /api/v1/stream`

The actual SSE endpoint. Carved out of the standard gateway JWT-validation/`ext_authz` chain by this service's own route policy (§10.3) — no `Authorization` header will ever reach this route, matching the class of exception `/internal/events` endpoints already establish platform-wide, for a different reason (this is browser-facing and machine-unauthenticatable via `EventSource`, not machine-to-machine).

- **Query params.** `ticket` (required), `last_event_id` (optional).
- **Header.** `Last-Event-ID` (optional) — takes precedence over the `last_event_id` query param if both are present, matching native browser `EventSource` reconnect behavior.
- **Auth.** The `ticket` is validated against `ssegw:ticket:<token>` (§4) — the ticket's stored snapshot is the *only* source of connection identity; no client-supplied value is ever trusted.
- **Response `200 OK`.** `Content-Type: text/event-stream; charset=utf-8`, `Cache-Control: no-cache, no-transform`, `Connection: keep-alive`, `X-Accel-Buffering: no`. Body streams SSE frames per §7 indefinitely (heartbeat comment every 15s, §11).
- **Headers sent at once.** The `200` and its headers are flushed before the first wait for events, so `EventSource` fires `open` immediately rather than at the first heartbeat.
- **Response `401 Unauthorized`.** Ticket missing, expired, or not found in Valkey.
- **Response `429 Too Many Requests`.** `sse:conncount:<tenant_id>:<user_id>` (§4) already at the connection cap (5, §9.3) — checked and incremented atomically before the stream opens.
- **Response `503 Service Unavailable`.** Valkey unreachable at ticket-validation time — fail-closed.

### 5.3 `POST /internal/events`

Specified in full in §3.2.

### 5.4 Errors

Every error the service answers is the platform's shared RFC 9457 problem, served as `application/problem+json`: `{type, title, status, detail, instance, traceId, errorCode, tenantId?, timestamp, validationErrors?}`. The service has no error format of its own. The shared platform library writes the problem, and it also writes the ones it raises itself: a missing or ambiguous gateway identity, a request that outlives its deadline, a recovered panic, a path no route serves and a method a path does not serve. `errorCode` is the stable machine-readable code. `traceId` is the trace id of the request's `traceparent`, or the request id when there is none; the request id itself travels only in the `X-Request-ID` response header, so a caller reporting a failure quotes the headers. A code the library defines uses the platform type under `https://errors.company.com/platform/<slug>`; every other code is a Stream Gateway type under `https://errors.company.com/stream-gateway/<slug>`. A refusal's detail is the refusal's own fixed text: it never repeats a parser's message, a wrapped cause, a key or tenant data. `instance` is the escaped request path as received. The shared library logs each problem once with its trace id, type, status and code. For a `5xx` with a cause, such as a store failure behind a `502` or `503`, the entry also carries `error_type` and `error_chain`, which are the types of the cause and never its text. A `500` carries no detail.

| `errorCode` | Status | When |
| --- | --- | --- |
| `UNAUTHORIZED` | 401 | A gateway identity that is missing, ambiguous or not in canonical form (§5.1); a stream request without a ticket, or with one that is missing or expired (§5.2); an internal call without the system caller identity (§3.2) |
| `FORBIDDEN` | 403 | The caller's mesh identity is not among the callers of the event's routing-file section (§3.2) |
| `ROUTE_NOT_FOUND` | 404 | A path no route serves, and any path that contains an encoded slash |
| `METHOD_NOT_ALLOWED` | 405 | A method a known path does not serve, with an `Allow` header naming the route's method |
| `PAYLOAD_TOO_LARGE` | 413 | A request body over 10 MiB |
| `VALIDATION_FAILED` | 400 | An ingest body that cannot be read or bound as an envelope: not JSON, not a JSON object, or missing `id`, `type`, `source` or `time`. The detail is the library's fixed text for a body that is not JSON, or for one that cannot be bound. A missing field is named in `validationErrors` |
| `INVALID_PAYLOAD` | 400 | An envelope whose `tenant_id` is not a lower-case UUID, whose payload breaks the recipients contract (§3.2 step 4), or whose schema-registry `data` cannot be decoded (§3.2 step 2) |
| `RATE_LIMIT_EXCEEDED` | 429 | The ticket-mint rate limit (§5.1) |
| `CONNECTION_CAP_EXCEEDED` | 429 | The per-user connection cap (§5.2), with no `Retry-After` |
| `INGEST_FAILED` | 502 | A Valkey write of the fan-out failed; safe to retry (§3.2 step 6) |
| `SERVICE_UNAVAILABLE` | 503 | Valkey is unreachable while minting, validating a ticket or counting connections (fail-closed), readiness fails, or a ticket or ingest request outlives its 30-second deadline (`errorCode` `REQUEST_TIMEOUT`) |
| `INTERNAL_ERROR` | 500 | An unexpected failure or a recovered panic, with no detail |

A schema-registry payload that cannot be decoded is answered `400`, non-retryable, where the Execution Service answers the same case `502 EVENT_DECODE_FAILED` as retryable. The difference is deliberate for now: a frame that cannot be decoded here will not decode on a retry.

---

## 6. Fan-Out Routing

Every routed event is written to up to three tiers of Valkey Stream (§4) — decided 2026-08-24, after rejecting an admin-only-bypass design in favor of a general (tenant, role) / (department, role) model: every role gets a complete feed for its own scope, not just a privileged subset, and a user holding roles in multiple departments gets all of them.

**Recipients.** The publisher names the readers of every routed event in the payload, in one structure shared by every service:

```json
"recipients": [ { "kind": "user", "id": "<user id>" }, { "kind": "department", "id": "<department id>" } ]
```

- A `user` entry writes the event to that user's stream in the envelope's tenant (§6.1); a `department` entry to that department's stream (§6.3).
- The list is required; an empty list names no one. `kind` is `user` or `department`, and `id` is a lower-case UUID, the form of every IAM user and department ID and of the ticket's identity, so it can only name a stream a ticket reads; any other entry refuses the event (§3.2). A repeated entry is written once.
- A section may instead set `recipient_field`, the payload field holding the one user the event is for (the notification section uses `user_id`); the gateway then reads that field alone, which must be a lower-case UUID, and ignores `recipients`. This is how Notification's `NotificationCreated` and `NotificationRead` reach only the addressed user.
- A section may list `withheld_fields`, top-level payload fields that are removed before the event is written to any tier, the administrators' included. The `workflow` section withholds `resolved_inputs`, `output_mapping` and `mapped_outputs`: the inputs, output mapping and outputs of an automatic step can hold message bodies, addresses and document references, and Execution's task read shows a step's inputs to administrators only (`execution_service.md` §5). An event that carries none of the listed fields is stored byte for byte as received.
- The `tender` section withholds `contract_value` and `currency`: an award's value is commercial, and the browser reads it through the Tender Service, which checks who may see it.
- A section whose `tenant_admins` is true may list `tenant_admins_except_subjects`. An event whose payload `subject_type` is in the list is not written to the administrators' stream (§6.2).
- The gateway reads no other payload field, so a new event type needs no gateway change beyond its entry in the routing file.

**Routing file.** Routing is data. A YAML file lists, per publishing service, its envelope `source`, the mesh identities (`<namespace>/<service account>`) allowed to post its events (§3.2), whether its events reach the tenant's administrators, and its event types:

```yaml
version: 1
services:
  workflow:
    source: workflow-execution-svc
    callers: [workflow-app/workflow-events-consumer]
    tenant_admins: true
    tenant_admins_except_subjects: [tender]
    withheld_fields: [resolved_inputs, output_mapping, mapped_outputs]
    events: [WorkflowTaskCreated, WorkflowTaskReassigned, WorkflowInstancePaused]
  llm:
    source: llm-retrieval-generation
    callers: [llm-rag/llm-retrieval-generation]
    tenant_admins: false
    events: [GenerationStarted, GenerationProgressed, OutlineReady]
  notification:
    source: notification-svc
    callers: [workflow-app/workflow-events-consumer]
    tenant_admins: false
    recipient_field: user_id
    events: [NotificationCreated, NotificationRead]
  tender:
    source: tender-service
    callers: [workflow-app/workflow-events-consumer]
    tenant_admins: false
    withheld_fields: [contract_value, currency]
    events: [TenderDocumentIndexed, TenderSectionSubmitted, TenderSubmissionIssued]
```

- An event is looked up by the envelope's `source` and `type`; two services may use the same type name. A pair the file does not list is acknowledged and ignored (§3.2).
- The file is read once at start-up. A file with an unknown key, more than one document, a version other than 1, no services, a service name that is not a lowercase letter followed by lowercase letters, digits and dashes, a service with no source, a `recipient_field` that is not lower-case snake_case, a `withheld_fields` entry that is not lower-case snake_case, is listed twice, or is `recipients` or the section's `recipient_field`, a `tenant_admins_except_subjects` entry that is not lower-case snake_case, is listed twice, or stands in a section whose `tenant_admins` is false, no callers, no `tenant_admins` or no events, a caller that is not `<namespace>/<service account>` or that is listed twice, a source shared by two services, or an event type that is not a letter followed by letters, digits, dots, dashes and underscores, or that is listed twice, fails start-up.
- A change reaches the pods by a rollout, which the chart triggers when the file changes; the service never re-reads the file while running.

### 6.1 Personal tier

Routing key: `(tenant_id, user_id)`, one per `user` entry — no lookup, no enrichment. For each, the `/internal/events` handler (§3.2) writes one entry into that user's Valkey Stream; a task with three assignees produces three `XADD` calls from one ingested envelope.

The Workflow Execution Service names:

| Event class | Users named |
| --- | --- |
| Task-scoped (`WorkflowTask*`, except reassigned) | every assignee |
| `WorkflowTaskReassigned` | the new assignee always ("added to your list"); the previous assignee too when there was one ("removed from your list") |
| Instance-scoped (`WorkflowInstance*`) | the user who started the instance |

For an instance that runs for a Tender (`subject_type` `tender`) Execution names the assignees only: no department on a task-scoped event, and no one on an instance-scoped one.

The Tender Service names users and departments on its 10 relayed events, and users alone on a restricted Tender.

The LLM subsystem names the users the request that started the run named, as Tender sent them; the list is the same on every event of one run.

### 6.2 Tenant-wide tier

Every routed event of a section whose `tenant_admins` is true is additionally written to `sse:events:broadcast:<tenant_id>` (§4) — one extra `XADD` per ingested envelope, independent of how many recipients it names. The `workflow` section reaches administrators, because they oversee every task, except for a Tender's instances: a Tender can be restricted to named people, administrators included, so `tenant_admins_except_subjects` holds `tender` and these events reach the people assigned to the step. The `tender` section does not reach administrators, for the same reason. The `llm` section does not either: generation progress, `SectionCompleted` above all, would reach every open administrator connection for every user's run, with nothing for an administrator to act on.

**Eligibility.** A `GET /api/v1/stream` connection also live-tails this stream iff the ticket's `tenant_roles` includes `tenant_admin` or `tenant_owner` — the exact role names `execution_service`'s own `isAdmin()`/`requireAdmin()` gate on (`internal/adapter/inbound/http/handler/handler.go:20-24`), not a bare `"admin"` string, since this platform has no platform-level "admin" role at all (`x-tenant-roles` is fully open-ended, syntax-validated only).

### 6.3 Department tier

An event is additionally written to `sse:events:broadcast:<tenant_id>:<department_id>` (§4) once for each `department` entry in its `recipients`. The Workflow Execution Service names the task's department on the 9 task-scoped types. **It names no department on instance-scoped events** — `workflow_instance` has no `department_id` at all in `execution_service`'s domain model, and a single instance's tasks can legitimately span multiple departments over its lifecycle; there is no well-defined "the instance's department" to key on. The LLM subsystem names the departments the run's request named.

**Eligibility.** A connection live-tails one department's stream for every distinct `department_id` present in the ticket's parsed `x-departments` entries — **any role** in that department qualifies, not a privileged subset (the user's own framing: "complete for each role"). A ticket eligible for the tenant-wide tier (§6.2) does **not** also separately subscribe to its department tier(s) — the tenant-wide stream already holds every event of a section that reaches administrators, and subscribing to both would only produce duplicate frames. So an administrator receives an event of a section that does not reach administrators only when it names that administrator as a user.

### 6.4 Delivery mechanics and isolation

A connection eligible for N tiers live-tails all N Valkey Stream keys in one multi-key `XREAD BLOCK` call (§8), not N separate blocking calls. Frames from different keys are flattened in a fixed order (personal, then tenant-wide-or-departments) — cross-stream chronological interleaving between tiers is **not** guaranteed, consistent with this service's existing no-aggregation stance (§7); a frontend reducer already treats every frame as an independent, idempotently-applicable fact.

**Isolation property.** Every key a connection ever reads is derived entirely from its own ticket's stored snapshot (`tenant_id`, `user_id`, `tenant_roles`, parsed `departments`) — never a client-supplied value. Cross-tenant leakage is structurally impossible; cross-user leakage within a tenant is possible only through the tenant-wide/department tiers exactly as designed (a `tenant_admin` seeing another user's tasks is the point, not a leak).

---

## 7. Wire Format

The `data:` field of every SSE frame is the domain event's own envelope and payload without its withheld fields (§6) — not a JSON Patch. A real JSON Patch model would require this service to hold a canonical, addressable client-state document to diff against, making it a stateful projection engine — categorically bigger than its actual scope (pure SSE fan-out of domain events already fully described by their own envelope).

Frame shape:

```text
id: 1721734567123-0
event: workflow.WorkflowTaskCompleted
data: {"id":"018f2c3e-6b1a-7c40-9e2f-...","type":"WorkflowTaskCompleted","source":"workflow-execution-svc","specversion":"1","tenant_id":"6f1e2b90-...","trace_id":"7e115i6800e67gd9d6f252g313b7069","correlation_id":"","subject":"instances/b6e2b6f0-.../tasks/...","actor":"","ip_address":"","user_agent":"","dataschema":"","time":"2026-07-23T10:02:33.100Z","data":{"workflow_instance_id":"b6e2b6f0-...","business_key":"TND-2026-04471","task_id":"...","node_key":"approve-final","assignee_user_ids":["..."],"completed_by_user_id":"...","recipients":[{"kind":"user","id":"..."},{"kind":"department","id":"..."}]}}

```

- `id:` is the Valkey Stream entry ID (`<ms-timestamp>-<seq>`) — the transport-level resume token, distinct from the UUID inside `data:` (the envelope's own `id`).
- `event:` is the publishing service and the wire type, `<service>.<type>` (for example `workflow.WorkflowTaskCompleted`), so a browser can tell two services' events apart even when they share a type name.
- `data:` is exactly `platform-events`' `Envelope[T]` shape (`platform-events/v2/pkg/events/envelope.go`, verified this session — 13 fields: `id`/`type`/`source`/`specversion`/`tenant_id`/`trace_id`/`correlation_id`/`subject`/`actor`/`ip_address`/`user_agent`/`dataschema`/`time`, plus `data`), empty-string `omitempty` fields included here for wire-shape completeness even when unset by the producer. **Correction from the superseded proposal:** its own worked example omitted `correlation_id`/`actor`/`ip_address`/`user_agent`/`dataschema` — this section's example is the corrected, complete shape.
- A payload that holds line breaks (pretty-printed JSON, for example) is written as one `data:` line per payload line, as the SSE format requires; `EventSource` joins them back with line feeds, so no line of a payload can start another field or end the event.
- Heartbeat: a `: keep-alive` comment frame every 15 seconds (§11) — ignored by `EventSource`'s parser, holds the connection through an intermediary idle timeout (Appendix B: exact ingress idle-timeout unconfirmed against real infra).
- `retry:` left at the browser default (~3000ms) unless a deploy-time reconnect-storm problem is observed.

---

## 8. Reconnection & Backfill

**Store: Valkey Streams** (§4) — unifies live delivery and backfill in one mechanism and one data structure. No Gateway replica needs to "own" a given user in memory, and no sticky/consistent-hash routing is required at the load balancer: any replica that accepts a connection or reconnection can serve it, since it reads the same Valkey keys any other replica would.

- **Fresh connection** (no `last_event_id`): the newest entry of every stream key the connection is eligible for (§6.4) at connect is its starting position, and one multi-key `XREAD BLOCK` call reads after it.
- **Live tail resumes from the last entry delivered on each key.** Every read starts after the entry last sent on that key, or after its starting position, never at the current time, so an event written while the previous frame is being sent arrives on the next read and an open connection never skips an event.
- **The SSE `id:` line is a compound cursor, not a bare Stream ID**: `"<key1>=<id1>|<key2>=<id2>"`, one pair per stream key the connection is currently tailing that holds an entry (§4's key-naming scheme; a key with no entry yet is left out until its first frame, and after a resync every key starts at its newest entry at connect), reflecting the connection's full resume position across every tier after each frame — not just the ID of the stream that frame happened to come from. This is necessary because a browser's native `EventSource` remembers exactly one `Last-Event-ID` value and echoes it back verbatim on reconnect; a connection tailing 2–4 streams at once (personal plus tenant-wide, or personal plus N departments) needs that one string to carry every stream's position, not just whichever one emitted most recently.
- **Reconnecting** (`last_event_id` present, via header or query param, compound-formatted): decode it into per-key positions, keep only the keys matching streams this connection is *currently* eligible for (a key from a department the ticket no longer holds is dropped, never trusted as identity — §9.1's "identity from the ticket, never the client" stance extends to this string's contents too), then `XRANGE key (<last_id> +` per surviving key, replay oldest-first per key, then continue live-tailing every eligible key. A key absent from the incoming cursor (fresh connection, or a tier the ticket only just gained) gets no backfill for that one stream — not an error, the same "no `last_event_id` → replay nothing" behavior as before, just decided per-key instead of connection-wide. A malformed or pre-2026-08-24 bare-ID `last_event_id` decodes to no valid pairs at all and degrades the same way as a fresh connection. A pair whose id is not a stream id (digits, optionally a dash and digits, each within 64 bits) is dropped the same way, and an id beyond the newest entry at connect is taken as that newest entry, so no position can make a read fail or wait for entries that will not come.
- **Beyond the 10-minute window** (or a stream key itself expired), for *any* one of the keys being backfilled: no partial replay is attempted for that key, and the **whole connection** gets `event: resync-required` / `data: {"reason":"backfill_window_exceeded"}`, then resumes live-tailing every eligible key from its newest entry at connect. Partial replay — some streams caught up, others silently gapped — was judged worse than the frontend's existing full-REST-refetch fallback, so one lagging tier still resyncs the whole connection rather than resyncing just itself.
- **No dedup table.** A duplicate SSE delivery (native reconnect, or an `/internal/events` retry per §3.2) is harmless — an idempotent frontend reducer applying "task X completed" twice is a no-op.

---

## 9. Security & Isolation

### 9.1 Ticket-store-only identity

`GET /api/v1/stream`'s connection identity comes exclusively from the ticket's stored Valkey snapshot (§4) — never from a client-supplied header or query value. The Valkey Stream key namespace (`sse:events:<tenant_id>:<user_id>`) structurally prevents cross-tenant/cross-user reads.

### 9.2 Why no delivery-idempotency mechanism exists here, unlike every DB-backed `/internal/events` handler

Execution's own `/internal/events` handler dedups through the `platform-events` inbox table `processed_events`, because its handlers perform durable, non-idempotent-by-default writes (state transitions, side effects) that a redelivered envelope could double-apply. Definition carries no such table: both types it consumes converge on the same state when reprocessed (`definition_service.md` §2.3.1, §10.9). This service's only "write" is an `XADD` appending a self-describing fact to a stream a reducer folds in idempotently — a redelivered envelope produces, at worst, a harmless duplicate frame (§8). Building a `processed_event`-style dedup table here (which would also require this service to gain a Postgres dependency it otherwise has zero reason to carry) would add weight inconsistent with this component's deliberately thin scope. This is the same reasoning the superseded proposal already reached in its own §7 — restated here as the explicit reason §3's event_consumer-routing reversal introduces no new correctness requirement.

### 9.3 Abuse/resource-exhaustion controls

Per-user connection cap (`sse:conncount`, 5, §4) and ticket-mint rate limit (`sse:ticketrate`, 10/min, §4) — both provisional numbers, not validated against real usage data (Appendix B). An open connection renews its claim on the cap on every wake-up of its read loop. A failed renewal does not close the stream, so during a Valkey fault a claim can lapse and the user briefly exceed the cap until the stream ends; closing healthy streams over a counter fault would cost more than that short excess.

### 9.4 Fail-closed on Valkey unavailability

Both `POST /api/v1/stream/tickets` and `GET /api/v1/stream`'s ticket validation return `503` if Valkey is unreachable. This is an availability dependency, not a correctness one, and is treated as auth-critical (fail-closed) rather than matching the compiled-plan cache's benign fail-open posture elsewhere in this platform.

### 9.5 `/internal/events` trust boundary

Guarded by the system caller identity check (§3.2) and never reachable via the Envoy Gateway. The chart ships an authorization policy with one rule per internal route group, which admits the shared events consumer and the LLM subsystem's consumer on this route, next to the `NetworkPolicy`, and the handler binds each event's source to the callers its routing-file section names, so an admitted caller posts only its own service's events; the chart refuses to render with the policy off for `staging` and `prod` unless it is explicitly allowed. The policy needs a sidecar with mutual TLS on both ends. Whether same-namespace `NetworkPolicy` scoping can be trusted for header-carried identity is a platform-wide question owned by Platform and IAM tracked by them; this service inherits the answer like every other service with an `/internal/*` route group.

---

## 10. Deployment

### 10.1 Repo skeleton

```s
workflow-stream-gateway/
├── cmd/server/
│   ├── main.go                       # process lifecycle only — listen, signal handling, shutdown
│   └── wire.go                       # composition root: builds the ticket/fanout/stream service
│                                      # graphs and their handlers, then calls sgHTTP.NewRouter
├── internal/
│   ├── domain/                       # ticket, connection, event-frame and routing-table types
│   ├── usecase/
│   │   ├── ticket.go                 # mint/validate (§5.1)
│   │   ├── stream.go                 # SSE connection handling, XREAD/XRANGE (§8)
│   │   └── fanout.go                 # ingested envelope → per-recipient XADD (§3.2, §6)
│   ├── adapter/
│   │   ├── inbound/
│   │   │   └── http/
│   │   │       ├── router.go         # NewRouter — route table + middleware only (§11); the
│   │   │       │                     # single source of truth for this service's HTTP surface
│   │   │       ├── ticket_handler.go
│   │   │       ├── events_handler.go
│   │   │       ├── stream_handler.go
│   │   │       └── middleware/       # system caller identity check (§3.2)
│   │   └── outbound/
│   │       ├── valkey/               # ticket store, streams, counters (go-redis/v9)
│   │       └── routingfile/          # loads and checks the routing file (§6)
│   └── config/
├── config/routing.yaml               # shipped routing file: the workflow and llm sections (§6)
├── deploy/helm/templates/
│   ├── configmap-routing.yaml        # the routing file from the chart's routing values
│   ├── httproute.yaml                # one HTTPRoute per path: tickets, stream (§10.3)
│   ├── securitypolicy-tickets.yaml   # merges with the Gateway's JWT and authorisation filter
│   ├── securitypolicy.yaml           # stream route: replaces the Gateway policy (the ticket is the credential)
│   └── networkpolicy.yaml            # standard ingress-controller + same-namespace rules
├── docker-compose.yml                # Valkey and the service, with the local routing file mounted
└── go.mod
```

Route-table wiring and business-object construction are split across two files: `wire.go` builds every service/handler and the shared `gincommon.Config`, `router.go` only wires paths, groups, and middleware — mirroring the same composition-root/router split already established in `execution_service`'s and `definition_service`'s own `cmd/server`/`internal/adapter/inbound/http` layout.

### 10.2 Scaling

Scales on open-connection count, not request QPS — a different signal from every other service in this platform. Replica count and the HPA metric are infra-owned, not designed in this document (Appendix B).

**Drain on shutdown.** When a replica is told to stop, it stops accepting connections and ends every open stream at that stream's next wake-up, at most one heartbeat interval later. The browser's `EventSource` reconnects through the load balancer to another replica and resumes from its compound cursor (§8), so a rolling deploy loses no event within the retention window. The replica waits for its streams for one heartbeat interval plus five seconds, and never less than ten seconds; the pod's termination grace period covers that wait.

### 10.3 Envoy route configuration

The ticket route and the stream route are separate HTTPRoutes in this service's chart, each with its own Envoy Gateway SecurityPolicy. The ticket route's policy sets `mergeType: StrategicMerge`, so it keeps the Gateway's JWT validation and authorisation filter and adds CORS. The stream route's policy sets no merge type; a route policy without one replaces the Gateway's, which removes JWT validation and the authorisation filter for `GET /api/v1/stream`. The ticket in the query is that route's only credential (§5.2). The stream route sets its request timeout to zero: the gateway's default request timeout of 15 seconds would end every stream, and the 15-second heartbeat (§7) keeps the connection alive through idle timeouts. The stream policy is rendered with the route, with or without CORS: a stream route left behind the Gateway's authentication refuses every browser connection, because `EventSource` cannot send `Authorization`. Merging requires Envoy Gateway 1.8 or later. Whether the platform admits a service chart replacing the Gateway policy on a route is for the platform team to confirm (Appendix B).

### 10.4 Health probes

`GET /healthz` is a trivial liveness check — process is running, no dependency call — and backs Kubernetes' `livenessProbe`. `GET /readyz` pings Valkey and backs `readinessProbe` only. The two are deliberately not the same endpoint: failing `/readyz` only pulls the pod out of Service/HTTPRoute rotation, while failing `/healthz` kills and restarts the process — a transient Valkey blip is exactly the kind of dependency hiccup this service didn't cause and shouldn't be restarted over (rev 1.5, Appendix A Decision 17). Start-up itself fails when Valkey does not answer within its dial timeout or telemetry cannot be set up; after start-up, a Valkey outage only fails readiness. A ready answer is `200` with an empty body; a failed one is `503` with the shared library's `SERVICE_UNAVAILABLE` problem (§5.4), which the probe reads only by its status.

---

## 11. Observability

**gincommon middleware:** `gincommon.ObservabilityMiddlewares` is applied at the root engine, ahead of every route — including `GET /api/v1/stream` and `POST /internal/events`, neither of which sits under `/api/v1`'s `ProtectedMiddlewares` group and would otherwise get no gincommon instrumentation at all. This gives every route gincommon's own `http_requests_total`/`http_request_duration_seconds`/tracing spans on top of the custom metrics below — one consequence worth noting: the SSE endpoint's request-duration/tracing span only completes at connection close, so it reports as one very-long-duration observation rather than per-request granularity, an inherent mismatch with a long-lived connection, not a bug. `gincommon.TimeoutMiddleware` is scoped to the `/api/v1` and `/internal` groups only — never applied root-wide, since that would also cut off the SSE stream, which must stay open (rev 1.5, Appendix A Decision 17). Registers via `gincommon.MetricsRegisterer()`, not `prometheus.MustRegister` on the default registry directly.

**Metrics.** Every collector is built through `platform-gincommon`, which injects the constant labels `domain` (`workflow`), `service` (`workflow-stream-gateway`) and `environment` (`APP_ENV`) and rejects a name or label outside the platform standard. The platform libraries emit the shared `platform_*` series (`platform_http_*`, `platform_build_info`, `platform_library_info`); there are no workflow domain-shared series yet; the service-specific series are:

- `workflow_stream_gateway_tickets_minted_total{result}` (`result ∈ {ok, rate_limited, valkey_unavailable}`)
- `workflow_stream_gateway_connections_open` (Gauge): the open-connection count, the scaling signal (§10.2)
- `workflow_stream_gateway_connections_rejected_total{reason}` (`reason ∈ {cap_exceeded, invalid_ticket, valkey_unavailable}`)
- `workflow_stream_gateway_internal_events_ingest_total{event_type, result}` (`result ∈ {ok, bad_payload, error}`); `event_type` is a handled type or `unknown`, so a caller cannot create a series per value
- `workflow_stream_gateway_internal_auth_rejected_total{reason}` (`reason ∈ {missing_user, missing_role, caller_not_allowed}`): internal-route requests refused for a missing system caller identity, or for a caller the event's section does not name
- `workflow_stream_gateway_frames_written_total{event_type}`

Series whose labels form a closed set exist at zero from start-up, so rates and absence alerts work from the first scrape; series labelled by `event_type` appear on first use, because that set is open. Metrics are served on their own listener (`METRICS_PORT`), never on the API port (`HTTP_PORT`); a port that cannot be bound, including the two being the same, fails start-up. `docs/observability/metric-registry.md` lists the series from a real scrape. The chart's `PrometheusRule` alerts on the absence of a healthy replica, a replica count below two, a sustained `5xx` rate, a handler panic, Valkey unavailability on the ticket and stream routes, sustained ingest errors, and clients hitting the per-user cap. Every alert carries a `runbook` annotation naming its entry in the service's runbooks, which say what the alert means and the first steps to take. The platform's metric linter checks a real scrape against the observability registry, and checks every metric the alerts, the chart's rules (rendered to plain rule groups), the dashboards and the runbooks name; a legacy, deprecated or unregistered name fails CI. Tracing exports over OTLP; `OTEL_EXPORTER_OTLP_ENDPOINT` unset or `none` disables export while trace and request ids keep working.

**Heartbeat:** a `: keep-alive` comment frame every 15 seconds on every open connection (§7).

**Logs:** structured JSON via `platform-gincommon/pkg/logger.NewLogger` (Zap-backed), the same shared logger `execution_service`/`definition_service`/`iam-user-profile` already use — passed directly into `gincommon.Config.Logger`, no adapter needed since the returned type already satisfies it. Every line carries `trace_id`/`tenant_id`/`user_id` where available, including gincommon's own request/panic logs (rev 1.6).

---

## 12. Configuration

| Setting | Default | Notes |
| --- | --- | --- |
| Ticket TTL | 60s | §4, §5.1 |
| Per-user Valkey Stream retention | 10 minutes (`MINID ~` trim) + 15-minute key `EXPIRE` | §4, §8 |
| Connection cap | 5 concurrent connections per `(tenant_id, user_id)` | §9.3 — provisional |
| Ticket-mint rate | 10 mints/minute per `(tenant_id, user_id)` | §9.3 — provisional |
| Heartbeat interval | 15s | §7, §11 — provisional pending real ingress idle-timeout confirmation (Appendix B) |
| `APP_ENV` | `dev` | One of `local`, `dev`, `test`, `staging`, `prod`; any other value fails startup |
| `OTEL_SERVICE_NAME` | `workflow-stream-gateway` | The `service` metric label and trace service name |
| `ROUTING_CONFIG_PATH` | `config/routing.yaml` | The routing file (§6); the image holds none, so it is always mounted: the chart mounts it from its `routing` values and rolls the pods when it changes |
| `INTERNAL_CALLER_ROLES` | `iam-system,llm-system` | The roles the internal events route admits in `x-tenant-roles`, separated by commas; the list may not be empty or hold a blank entry (§3.2) |
| `CALLER_IDENTITY_CHECK` | `true` | Binds each section's source to its callers (§3.2); `false` is accepted only when `APP_ENV` is `local`, `dev` or `test`, where no mesh sets the caller identity |
| Malformed values | startup fails | A number or duration that does not parse is an error, never a silent default |
| Value limits | startup fails | Every duration, the ticket-mint rate, the connection cap and both pool sizes must be greater than zero, and the stream key expiry longer than the retention window, so a key never expires before its entries are trimmed. The ticket TTL, the mint window, the retention window and the heartbeat interval must be at least one millisecond, since Valkey takes them in whole milliseconds and a zero would mean no expiry or a read that never returns |
| `VALKEY_ADDR` / `VALKEY_PASSWORD` / `VALKEY_DIAL_TIMEOUT` / `VALKEY_READ_TIMEOUT` / `VALKEY_WRITE_TIMEOUT` | matches `event_consumer`'s own env-var naming | platform-wide Valkey client convention |
| `VALKEY_POOL_SIZE` / `VALKEY_STREAM_POOL_SIZE` | 20 / 1000 | Two connection pools: one for tickets, ingest, counters and readiness, one for open streams, each of which holds a connection while it waits for events. Kept apart so open streams can never take the connections ingest and ticket minting need; a stream that finds its pool full ends and the browser reconnects |

---

## 13. Testing Strategy

- **Ticket lifecycle:** mint → validate → expire; reusable-within-TTL behavior (a second `GET /api/v1/stream` with the same still-valid ticket succeeds, matching native `EventSource` reconnect on a brief blip).
- **Fan-out correctness:** one ingested envelope naming N users produces exactly N personal `XADD` calls, correct key per user, one per named department, and one tenant-wide write only for a section that reaches administrators; a repeated entry is written once, and each malformed `recipients` shape is refused with `400` before any write.
- **Partial-failure retry semantics (§3.2):** simulate a Valkey write failure on recipient 2 of 3 — assert `502`, and that a subsequent retry's duplicate `XADD` to recipients 1 and 3 is harmless (stream contains the duplicate, not an error).
- **Reconnect/backfill:** `XRANGE`-based replay within the 10-minute window; `resync-required` frame beyond it.
- **Isolation:** a ticket minted for `(tenant A, user 1)` can never read `(tenant A, user 2)`'s or `(tenant B, user 1)`'s stream — construct a `GET /api/v1/stream` call attempting to pass a client-supplied `tenant_id`/`user_id` and assert it's ignored entirely (identity comes only from the ticket).
- **Connection counter:** the cap holds under concurrent connects, a release never leaves the counter below zero, and an open connection refreshes the counter so it outlives its initial lifetime; verified against a real Valkey.
- **Request size:** a body over 10 MiB on the ticket and internal ingest routes is rejected with `413`.
- **Contracts:** the OpenAPI lists exactly the routes the router serves, and the AsyncAPI documents, channel by channel, exactly the event types each section of the routing file routes, each with the `recipients` list.
- **Fail-closed:** both ticket endpoints under a simulated Valkey outage return `503`, never a silent allow.
- **Errors:** every error is the shared problem with the documented status, type and `errorCode`, a trace id and a timestamp, an unknown path, a refused method and a recovered panic included; no `5xx` carries internal text, and no refusal repeats a parser's message. The OpenAPI's `ProblemDetails` and `ValidationError` schemas equal the shared library's, and every error response it declares uses them.
- **Alerts:** each alert's `runbook` annotation names an entry the runbooks document.
- **Static checks:** the eight defect-class linters run over the code and the build-tagged tests; this LLD and both specs are compared with their design copies.
- **Parsers under fuzzing:** the resume cursor, the stream id order, the caller identity header, the department header, the SSE data lines, the ingest payload and the routing file are fuzzed; each keeps its invariant (only clean pairs, a total order, one caller or none, no injected field, only canonical recipients, a table or an error) for any input.
- **Black box against a running stack:** scenario files exercise health, unmatched routes, ticket mint and its identity rules, the stream's refusals and event ingest over HTTP, and a schema-driven fuzzer exercises every route of the OpenAPI as the gateway and as the system caller; CI runs both against a stack it starts in the test job.
- **Alert rules:** every rule the chart renders is unit-tested for when it fires and when it does not, including series of another service.
- **Contract stability:** CI reports, as a warning, every change to the OpenAPI that would break a caller of the base branch's version, so it is announced in the CHANGELOG; it does not fail the build.
- **Platform libraries:** source scans fail CI when the code imports a database driver, an SNS or SQS client, or the events outbox or inbox, builds an envelope instead of parsing one, or sets up the events metrics outside observability; the lint rules deny the same imports, and an edit-time guard blocks them.
- **Load test:** connection-count ramp (not QPS) to whatever cap Appendix B's provisional numbers settle on, once real usage data exists.

---

## Appendix A: Design Decisions

| # | Decision | Rationale |
| --- | --- | --- |
| 1 | Event ingestion routes through `event_consumer` via a standard `POST /internal/events` handler; this service runs no SQS/SNS consumer of its own | Reversed from the superseded proposal. Verified against `event_consumer`'s actual code: `event_consumer` sends each event as a plain `POST <addr>/api/v1/internal/events` with the system caller identity, the same shape every other internal events handler receives; `config/topology.yaml` documents onboarding a new target as config-only, no code change. The proposal's stated reason for rejecting this ("no idempotent-DB-ingest need to justify the extra hop") doesn't hold: this service needs no idempotency guarantee either way (Decision 9 below), so there's no requirement the shared consumer's model fails to satisfy. Removes an entire component (SQS/SNS client, receive/retry/DLQ logic) from this service's scope. |
| 2 | SSE auth: short-lived (60s), reusable-within-TTL, opaque Valkey ticket minted via an authenticated REST call, passed as `?ticket=` on `GET /api/v1/stream` | Solves `EventSource`'s no-custom-headers limitation without a new session-cookie mechanism; reusability preserves native browser reconnect on brief blips. Carried from the superseded proposal, unaffected by Decision 1. |
| 3 | `GET /api/v1/stream` is carved out of the standard gateway JWT-validation chain by this service's own route policy; this service validates the ticket itself | The carve-out lives with the service that implements the replacement authentication, as every Workflow service owns its own route policy (§10.3). No `Authorization` header will ever reach this route — the same class of exception `/internal/events` routes already establish, for a different reason (browser-unauthenticatable vs. machine-to-machine). |
| 4 | Ticket-store lookups fail closed (`503`) on Valkey unavailability | Auth-critical, unlike the fail-open compiled-plan-cache precedent elsewhere in this platform. |
| 5 | Fan-out routing key is `(tenant_id, user_id)`, one per `user` entry of the payload's `recipients` list (§6) | No lookup is needed: the publisher already knows who an event concerns. |
| 6 | `data:` is the domain event's own envelope and payload, without its withheld fields (§6) | A real JSON Patch model needs a canonical-state-diffing engine this component explicitly isn't; the frontend's existing reducer pattern already handles self-describing facts. |
| 7 | Backfill store is one Valkey Stream per target (personal, tenant-wide, or per-department), each `MINID`-trimmed to ~10 minutes, read via plain `XREAD`/`XRANGE` for both live-tail and reconnect | Reuses already-adopted infra; unifies live delivery and backfill in one mechanism; removes any need for sticky/consistent-hash connection routing. |
| 8 | Beyond the 10-minute window: emit `event: resync-required`, client performs one REST re-fetch then resumes SSE | Grounds the platform's original vague "falls back to REST polling" language into a concrete, bounded mechanism. |
| 9 | No dedup table anywhere in this service, including for the `/internal/events` ingestion path (Decision 1) | Duplicate SSE delivery is harmless under an idempotent client-side reducer; a `processed_event`-style table would add a Postgres dependency and weight inconsistent with this component's deliberately thin scope (§9.2). |
| 10 | Per-user connection count and ticket-mint rate are capped via two Valkey counters, rejecting with `429` over the limit | Closes an abuse/resource-exhaustion vector using the same Valkey instance already required for tickets and backfill — no new infrastructure. Numbers are provisional (Appendix B). |
| 11 | New standalone repo (`workflow-stream-gateway`), not nested inside Execution Service's or any other service's repo | This is cross-service infrastructure with its own scaling axis (connection count, not QPS/Temporal-worker-throughput), never dependent on the retired Management Service's other three responsibilities, and was never designed to share a deploy unit with Execution or Definition. |
| 12 | No websocket anywhere in this design — neither the `event_consumer`-facing hop nor the browser-facing hop | Both hops are one-directional push only; a websocket only pays off when a bidirectional need exists, and neither side of this service has one (§2.5). |
| 13 | Broadcast (§6) is a two-tier (tenant-wide, per-department) model, not an admin-only bypass — every role gets a complete feed for its own scope, and a user with roles in multiple departments gets all of them | Decided 2026-08-24 after rejecting an earlier "admin sees everything, nobody else gets anything extra" design. Eligibility reuses `execution_service`'s real `tenant_admin`/`tenant_owner` role names (this platform has no platform-level `"admin"` role at all). Required fixing an independent, pre-existing bug in `execution_service` first: `x-departments`' `<department_id>:<role>` pairs were never split on `:` before comparison, so department-scoped visibility silently never matched. |
| 14 | Workflow instance-scoped events name no department | `workflow_instance` has no `department_id` in `execution_service`'s domain model at all — confirmed structurally, not assumed — and a single instance's tasks can legitimately span multiple departments over its lifecycle, so there is no well-defined "the instance's department" to key a department stream on. |
| 15 | Superseded — see Decision 16 and Revision history. | — |
| 16 | The SSE `id:` line is a compound cursor (`"<key>=<id>\|<key>=<id>..."`), one pair per stream key the connection tails, not a bare Stream ID (§8) | `EventSource` remembers exactly one `Last-Event-ID` value; a connection tailing 2+ streams needs that one string to carry every stream's resume position, or a quiet stream's position gets silently lost across reconnects. |
| 17 | Liveness (`/healthz`) and readiness (`/readyz`) are separate endpoints, not one dependency-checking endpoint backing both | Sharing one dependency-checking endpoint between liveness and readiness means a transient Valkey blip causes Kubernetes to kill and restart the pod (liveness failure) rather than just pull it from load-balancer rotation (readiness failure) — a real operational risk, not a cosmetic gap. `/healthz` is a bare "process is running" 200; `/readyz` carries the Valkey ping. |
| 18 | `gincommon.Config.Logger` is `platform-gincommon/pkg/logger.NewLogger` (Zap-backed), not a bespoke adapter over a different logging library | `execution_service`, `definition_service`, and `iam-user-profile` all already construct their logger this exact way and pass the result straight into `gincommon.Config{Logger: ...}` — the returned type already satisfies gincommon's port, so no adapter is needed at all. Matching this closes a real gap rather than trading one valid option for another. |
| 19 | Routing is a file keyed by publishing service, then event type, and the SSE `event:` name is `<service>.<type>` | Services beyond Workflow publish to the gateway, some with event types not yet defined; a file makes each one a configuration change, keying by service lets two services use the same type name, and the prefixed name keeps them apart in the browser. The file is read at start-up and changed by rollout rather than reloaded, so every replica routes the same way and a bad file never replaces a working one. |
| 20 | Every publisher names its readers in one `recipients` list of `{kind, id}`, and each service section says whether its events reach the tenant's administrators | The publisher knows who an event concerns, so the gateway reads one structure and maps no payload fields per event; one event can name several users and several departments; the LLM subsystem had already designed this shape with Tender. Administrators follow every workflow task, but a feed of every user's generation progress gives them nothing to act on, so the switch is per service. |
| 21 | Each routing-file section names the callers allowed to post its events, checked against the mesh identity the sidecar sets | The mesh policy admits callers per route, not per event, and the route serves every publisher; without the binding, one service's consumer could post another service's events, for any tenant, including events that reach every administrator. The sidecar replaces any client-sent identity header, and the gateway reads only the element it appended. |
| 22 | Payload fields a browser must not receive are listed per service in the routing file and removed for every tier | The dashboard shares one event with the services that need the fields, so the publisher cannot leave them out. The gateway keeps no per-role copy of an event: one stored form serves every reader, and an administrator reads a step's inputs from Execution's task read. |
| 23 | A section may keep the events of named subject types from the tenant's administrators | A Tender can be restricted to named people. The publisher knows what its event is about and the section knows who oversees it, so one payload field decides and no second section or event type is needed |

---

## Appendix B: Open Items

- **Platform confirmation of the route carve-out for `GET /api/v1/stream`** (§5.2, §10.3). The policy is in this service's chart; the platform team confirms that a service chart may replace the Gateway policy on a route, and that no admission rule refuses it.
- **Resolved 2026-08-24 — whether this service's generic event relay is sufficient for business-service-owned UI surfaces (e.g. Tender's own dashboard needs): yes.** Workflow's own UI (configuring workflows, viewing graphs, etc.) is a distinct surface from Tender's UI — this service was never meant to serve Tender's UI directly. Workflow sends its generic `WorkflowTask*`/`WorkflowInstance*` facts to Tender; Tender renders whatever its own UI needs from those facts. No bespoke per-consumer channel is required.
- **Task-scoped broadcast beyond the department tier is deferred** — a genuine tenant-wide "every task event, not just instance events" firehose already exists for `tenant_admin`/`tenant_owner` (§6.2 already carries all types), but no additional broadcast shape beyond the two tiers built 2026-08-24 (tenant-wide, per-department) has been designed. Revisit if a real requirement emerges.
- **Infrastructure provisioning this document references but does not design.** Three items the prose points here for, each owned outside any application repo:
  - The `wf-workflow-dash-q` SNS subscription's filter policy on the `EventType` message attribute, scoped to exactly the 16 types of §3.1 (§3.2).
  - The real ingress idle-timeout, against which this document's 15-second heartbeat is provisional (§7, §11, §12).
  - Replica count and the HPA metric — this service scales on open-connection count, not request QPS (§10.2). The service's own drain on shutdown is designed in §10.2.
- **Resolved 2026-12-17 — Tender onboarding** (§1, §6): the `tender` section routes the Tender Service's ten browser events (rev 1.26).
- **LLM Ingestion events** (§1, §6) — whether Ingestion publishes events for a browser, under which `source`, and with `recipients`, is for the LLM subsystem to state.
- **The LLM subsystem consumer's namespace** (§3.2) — the platform team sets it; the authorization policy and the NetworkPolicy carry a placeholder until then, and its calls are refused meanwhile.
- **Broadcast connection-count impact is unmeasured** — a `tenant_admin` connection now live-tails N+1 (or more) Valkey Streams per open SSE connection instead of 1; the existing `sse:conncount` cap (§9.3, still counted per-connection, not per-stream-read) and the `XREAD` fan-in cost at scale haven't been load-tested against this.
