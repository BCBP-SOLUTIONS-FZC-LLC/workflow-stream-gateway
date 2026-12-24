# Changelog

All notable changes to `workflow-stream-gateway` are documented in this file.

Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Changed

- **`platform-gincommon/v2` v2.13.0 → v2.13.1.** The release changes only the library's strict JSON binding, which this service does not use, so nothing changes for a caller. `docs/observability/metric-registry.md` names the new version; the registry is unchanged.
- **`platform-gincommon/v2` v2.12.0 → v2.13.0 and `platform-events/v2` v2.5.0 → v2.7.0.** An ingest envelope missing `id`, `type`, `source` or `time` is still `400 VALIDATION_FAILED` with the same detail and now names the field in `validationErrors`, never a value. The problem member `instance` is the escaped path as received, so an encoded slash is no longer shown as `/`, and the library's 5xx problem log adds the error types. `make metrics-lint` checks that the chart's rules render with `metricslint refs -require-rules`, and a test holds that start-up refuses no metric registration. `docs/observability/metric-registry.md` names the new registry version.
- **`platform-gincommon/v2` v2.10.2 → v2.12.0.** The registry adds entries for the browser SDK and approves the encryption library's three metrics; no metric of this service changes. `docs/observability/metric-registry.md` names the new registry version.

## [0.2.0] — 2026-12-16

A MINOR release under `0.x` that carries a **breaking** change to the error body of every HTTP route: every error is the platform's shared RFC 9457 problem. It also admits the LLM subsystem's consumer and carries Notification events to the browser. Read the **Migration** bullets before deploying; the service is not yet deployed to a live environment. LLD revision 1.26.

### Added

- `INTERNAL_CALLER_ROLES` (default `iam-system,llm-system`, set in the chart's `env`): the roles the internal events route admits in `x-tenant-roles`, separated by commas. An empty list or a blank entry fails startup. The role is no longer a constant in the code.
- **Notification events reach the browser** (Notification hand-off C-WF-2). A routing section for `notification-svc` carries `NotificationCreated` and `NotificationRead` as `notification.NotificationCreated` and `notification.NotificationRead`. A section may name a `recipient_field`, the payload field holding the one user the event is for (`user_id` here), where the other sections read the `recipients` list. Notification events never reach tenant administrators.
- **The Tender Service's events reach the browser** (LLD rev 1.26). A routing section for `tender-service` carries ten events, for example `tender.TenderSectionSubmitted`, to the users and departments they name. They never reach tenant administrators, and `contract_value` and `currency` are removed.

### Security

- **A Tender's workflow events no longer reach tenant administrators** (LLD rev 1.26). A Tender can be restricted to named people. A routing section may now list `tenant_admins_except_subjects`, and the shipped file and the chart list `tender` for the workflow section. A deployment with its own routing file must add the line. The Execution Service sends `subject_type` from its LLD rev 1.190.
- **Automatic steps' inputs and outputs no longer reach the browser** (LLD rev 1.25). Every reader of a workflow event received the `resolved_inputs` and `output_mapping` of `WorkflowTaskCreated`, and would have received the new `mapped_outputs` of `WorkflowTaskCompleted`. A routing section may now list `withheld_fields`, payload fields removed before the event is stored for any reader, administrators included. The shipped file and the chart withhold these three. A deployment with its own routing file adds the setting itself.

### Changed

- **Go 1.27.5** builds and tests the gateway, with golangci-lint v2.16.0 and govulncheck v1.11.0.
- **CI runs OWASP Dependency-Check on `go.mod`** (`validate-dependencies.yml`), as the platform libraries do. A finding of CVSS 7 or above fails the pull request, `main` and the release. A suppression lives only in `config/dependency-check-suppressions.xml`, one CVE at a time, with its reason, owner and an expiry of 16 March 2027. It needs the organization secret `NVD_API_KEY`; a pull request without access to it is skipped with a notice.
- **A pull request shows only the required checks and the dependency scan.** The jobs, their names and their order are those of the IAM services' pipelines: Trivy and the smoke test run after the tests and the image build. The CHANGELOG check is a step of the quality job, the architecture lint a step of the test job, and the separate `CI gate` and `CHANGELOG updated` checks are gone. A draft or a pull request labelled `skip-ci` still skips the jobs; one that changes only documentation now runs them.
- The LLM subsystem's consumer is admitted: its role `llm-system` was refused with `401`. Any role outside the list is still refused with `401`.
- The LLM subsystem's consumer runs in the namespace `llm-rag`: the `llm` routing section, the network policy and the authorization policy name `llm-rag/llm-retrieval-generation` (the service account is unchanged). The old namespace was refused with `403` by the routing binding.

### Changed (**breaking**: every HTTP error is the shared RFC 9457 problem)

- **One error format, owned by `platform-gincommon` v2.** The service no longer has an error body of its own. Every error is `application/problem+json` written by the library: `{type, title, status, detail, instance, traceId, errorCode, tenantId, timestamp, validationErrors}`. The refusals the library raises itself (a missing gateway identity, the request timeout, a recovered panic, an unrouted path, a refused method) use the same format, so the second, flat `{error, status, trace_id, request_id}` body is gone, and so is the `PlatformError` schema in the OpenAPI.
- **Members and codes renamed.** Statuses are unchanged.

  | Was | Is |
  | --- | --- |
  | `code` | `errorCode`, upper case |
  | `trace_id` | `traceId` (the request's `traceparent` trace id, otherwise the request id) |
  | `request_id` in the body | removed; the id is the `X-Request-ID` response header only |
  | `type` `https://errors.bcbp.io/workflow-stream-gateway/<code>` | `https://errors.company.com/platform/<slug>` for library codes, `https://errors.company.com/stream-gateway/<slug>` for the gateway's own |
  | `unauthorized`, `forbidden`, `payload-too-large` | `UNAUTHORIZED`, `FORBIDDEN`, `PAYLOAD_TOO_LARGE` |
  | `not-found`, `method-not-allowed` | `ROUTE_NOT_FOUND`, `METHOD_NOT_ALLOWED` (written by the library; `405` keeps its `Allow` header) |
  | `rate-limited`, `unavailable` | `RATE_LIMIT_EXCEEDED`, `SERVICE_UNAVAILABLE` |
  | `malformed-envelope` | `VALIDATION_FAILED`, with the library's fixed detail (`The request body is not valid JSON.` or `The request could not be bound.`) |
  | `invalid-payload`, `connection-cap-exceeded`, `ingest-failed` | `INVALID_PAYLOAD`, `CONNECTION_CAP_EXCEEDED`, `INGEST_FAILED` |

- **Behaviour that changes with it.** A refusal's `detail` is fixed text: an envelope the parser refuses, a payload that breaks the recipients contract and a schema-registry frame that cannot be decoded no longer echo the parser's message, which is logged instead. A `500` carries no `detail`. A failed readiness check answers `503` with the library's `SERVICE_UNAVAILABLE` problem instead of an empty body. The detail of an unrouted or encoded-slash path is `No route matches the request path.`.
- **Migration (callers).** The event consumer classifies forwards by status only, so its retries and dead-lettering are unchanged; its copy of this OpenAPI is refreshed in its own release. A client branches on `errorCode`, never on `detail`, and quotes `X-Request-ID` and `traceId` when reporting a failure. `make contract-breaking` reports the removal of `code` and the format change of `type`: both are intended.
- **Specs and tests.** The OpenAPI carries `platform-gincommon`'s `ProblemDetails` and `ValidationError` schemas verbatim, every error response references them and names its codes, and each route declares the `500` the library can write. Tests fail when either schema drifts from the library or an error response uses another body. Error codes and titles are constants in one file. The handler, router, middleware, integration and Hurl tests assert the new format.

### Security

- `golang.org/x/net` v0.63.0 → v0.64.0 for CVE-2026-97044 and CVE-2026-97047, and Go 1.26.11 → 1.27.5, which carries the fixes for GO-2026-7037, GO-2026-7039, GO-2026-7049, GO-2026-7051 and GO-2026-7052 in the standard library.

### Changed (platform libraries)

- **`platform-gincommon` v1.6.0 → v2.10.2.** A new major version: the module path is `github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2`. The registry adds `platform_unclassified_errors_total`, now in `docs/observability/metric-registry.md`. OpenTelemetry moves to 1.47.0 (GO-2026-6974, GO-2026-6975).
- **`platform-events` v2.2.1 → v2.5.0**, additive.
- **Dependencies refreshed (`go get -u ./...`):** go-redis 9.24.1, gRPC 1.85.0, testcontainers-go 0.45.0 and the indirect modules to their latest.

### Changed (checks, local stack and CI layout)

- **`metricslint -deny-deprecated`.** `make metrics-lint` fails on a deprecated metric name, and checks the chart's alert rules too (rendered to plain rule groups, which the linter reads).
- **Platform guards.** `make platform-guards` (in `make check`, the pre-commit hook and the quality job) fails when production code imports a database driver, an SNS or SQS client, or the events outbox or inbox, builds an envelope, or sets up the events metrics outside `internal/observability`. The lint rules deny the same imports.
- **The breaking-change check reports and never fails.** `make contract-breaking` and the CI step `Contract breaking-change report` in the quality job list every breaking change against `origin/main` as a warning to announce here; they fail only when oasdiff cannot compare the specs.
- **Scripts live in `.github/scripts`**, the IAM services' layout; `scripts/` is gone, since compose mounts none of them.
- **Valkey `9.2-alpine`** in compose and the integration tests (was `8-alpine` and `8`).
- **A pre-push hook** runs the Trivy scan (`make docker-trivy`); `make install-hooks` installs it with the pre-commit hook. Skip once with `SKIP_TRIVY=1`.
- **`.claude/`** carries the shared settings, an edit-time guard hook, a gofmt hook, read-only reviewer agents and a key-files map.

## [0.1.1] — 2026-11-26

### Fixed

- Ingest decodes schema-registry payloads. Execution Service publishes every event with `data` as a base64 Glue frame and `dataschema` set; ingest refused each one with `400`, so the consumer dead-lettered it and no task or instance event reached a dashboard. The handler now removes the Glue header and stores the envelope with plain JSON `data` and no `dataschema`, and refuses a frame it cannot decode with `400`.

## [0.1.0] — 2026-11-26

### Fixed

- Live delivery no longer skips events: each read starts after the entry last delivered on each stream (beginning from the newest entry at connect, the resume cursor or the last backfilled entry), instead of waiting only for entries newer than the read itself, so an event written while a frame was being sent is delivered.
- The ticket-mint rate counter and the connection counter set their expiry in the same atomic step as the increment. A failed second command used to leave a counter without an expiry, refusing the user for good; the connection cap is now checked before the increment, so a refused connect leaves the count unchanged.
- A replica told to stop ends its open streams at their next wake-up and waits one heartbeat interval plus five seconds (at least ten), and always shuts down both listeners. Shutdown with a connected browser used to run into the timeout and exit with an error.
- The resume cursor names every tailed stream that holds an entry from the first frame, so a reconnect after a resync no longer resyncs again; and a payload with line breaks is written as one `data:` line per payload line, so it can no longer start another SSE field or end the event early.
- Open streams use a Valkey connection pool of their own (`VALKEY_STREAM_POOL_SIZE`, default 1000; the other pool is `VALKEY_POOL_SIZE`, default 20). Each open stream holds a connection while it waits, and a few dozen open streams used to take every connection, so ingest answered 502 and ticket minting 503.
- Ingest refuses with 400 an envelope whose `tenant_id` is not a lower-case UUID, since the tenant forms every stream key.
- A resume cursor id that is not a stream id is dropped, and one beyond the newest entry is taken as the newest entry; a malformed id used to end the stream and a future one left it silent.
- The ticket TTL, mint window, retention window and heartbeat interval must be at least 1 ms; below that Valkey reads them as 0, which disables the expiry or makes a read wait forever.
- A stream flushes its `200` and headers before it first waits for events, so a browser's `EventSource` opens at once instead of at the first heartbeat (up to 15 s later).
- A method a known path does not serve is answered `405` with an `Allow` header instead of `404`. The OpenAPI documents the shared middleware's flat `application/json` body on the mint route's `401`.
- A problem response names the path as it was sent: a refused `/api/v1/internal%2Fevents` used to read "no route matches POST /api/v1/internal/events", a path that does have a route.
- A ticket is minted only when the tenant, user and every department id are lower-case UUIDs; any other value is refused with 401, since these ids form the Valkey keys and a key separator in one could name another tenant's key.

### Changed

- `make test` and `make test-integration` run and count `cmd/`, which no target ran before, and the integration run also includes integration-tagged tests under `internal/`; start-up, shutdown and exit codes of the server are tested.
- CI, inside the existing jobs: the test job runs `make blackbox` (Hurl and Schemathesis against a stack it starts); the quality job runs `make alerts-test` (promtool unit tests for every alert rule the chart renders, also in `make check`) and `make contract-breaking` (oasdiff against `main`). `make test` now runs the alert runbook test in `test/monitoring`, which no target ran before.
- `make fuzz` fuzzes every parser of untrusted input (resume cursor, stream id order, caller identity header, department header, SSE data lines, ingest payload, routing file); `make hurl` runs HTTP scenarios and `make fuzz-api` / `make fuzz-internal-api` run Schemathesis against a running stack.
- The coverage gate is 97% overall and per package (from 90%), with lower floors only for `internal/observability` (90) and `cmd/server` (85), whose remaining lines exit the process or fail only when a platform library refuses its own identity.
- Tests: request-body limit, readiness, unmatched routes, ticket edge cases, stream failures, metric pre-initialisation and Valkey adapter boundaries. The Valkey integration test that slept before appending now waits until the reader is blocked.
- The OpenAPI envelope `type` no longer lists the old twelve dotted-lowercase types: a type is PascalCase and matched with `source` against the routing file, and a type its section does not list is accepted and ignored with 200.
- CI: the PR summary reports a failed or cancelled gate as failed instead of "All checks passed", and counts a run as skipped only when the gate says so.
- Every routed payload names its readers in `recipients`, a list of `{kind, id}` (`kind` `user` or `department`); a `user` entry reaches that user, a `department` entry that department's tier, and a repeated entry is written once. The routing file names no payload fields: each section lists its `source`, `tenant_admins` (whether its events also reach the tenant's administrators) and its event types.
- Each routing section names its `callers`, the mesh identities (`<namespace>/<service account>`) allowed to post its events; the pod's sidecar sets `X-Forwarded-Client-Cert` (`SANITIZE_SET`), and another caller is refused with 403 (`code: forbidden`) and counted as `caller_not_allowed` in `workflow_stream_gateway_internal_auth_rejected_total`. `CALLER_IDENTITY_CHECK=false` switches the check off, accepted only with `APP_ENV` `local`, `dev` or `test`; docker compose and the smoke test set it. `recipients` is required, and every `id` is a lower-case UUID.
- The `llm` section routes the ten LLM generation types (source `llm-retrieval-generation`) as `llm.<type>`, forwarded by the LLM subsystem's own consumer, and does not reach the tenant's administrators. The chart admits that consumer on the internal events route (`authorizationPolicy.internalRoutes`, `networkPolicy.otherNamespaceCallers`), with its namespace a placeholder until the platform team sets it.
- Routing comes from a routing file read at start-up (`config/routing.yaml`, `ROUTING_CONFIG_PATH`; the chart's `routing` values, mounted from a ConfigMap whose change rolls the pods). It holds one section per publishing service, matched by the envelope `source`, each listing its event types; the shipped `workflow` section routes the sixteen Execution Service types. A pair of source and type the file does not list is acknowledged with 200 and ignored. A malformed file fails start-up. Tender joins as a section once its events are defined.
- Dependencies: OpenTelemetry moves from v1.46.0 to v1.47.0 (fixes GO-2026-6975 and GO-2026-6974) and `otelhttp` to v0.72.0; both are indirect, through `platform-gincommon`.
- The SSE `event:` line and the `event_type` metric labels are `<service>.<type>`, for example `workflow.WorkflowTaskCreated`.
- A payload that is not a JSON object (including `null`), or a `recipients` list of another shape, is refused with 400.
- CI: marking a draft ready runs CI, adding or removing `skip-ci` re-runs the gate, and a draft, a documentation-only change or `skip-ci` skip the same way with every required check still reporting. The `paths-ignore` filters are gone, and a change under `docs/observability/` (read by the metric and alert checks) is not treated as documentation only. The PR summary counts a skipped run as passed. Images stay published on a version tag only (LLD rev 1.18).

### Added

- A request the internal-route caller check refuses is counted in `workflow_stream_gateway_internal_auth_rejected_total{reason}` (`missing_user` or `missing_role`). The caller identity `iam-system` is one constant (`domain.SystemCaller`). A test holds that a ticket mint with the gateway identity and no `iam-system` role still succeeds.
- The LLD counts nine task-scoped and seven instance-scoped event types in its stream and fan-out sections, as the code does (LLD rev 1.13).
- The gateway renders sixteen Execution Service event types, up from eleven: `WorkflowTaskClaimed`, `WorkflowTaskSuperseded` and `WorkflowTaskFailed` fan out to their assignees and department, and `WorkflowInstanceDegraded` and `WorkflowInstanceFailed` go to the instance's starter. `WorkflowInstanceStarted` and `WorkflowInstanceForceRouted` stay unknown types (LLD rev 1.12).
- Problem documents carry `trace_id` and `request_id`, equal to the `X-Trace-ID` and `X-Request-ID` response headers; the OpenAPI declares them (LLD rev 1.11).
- A path no route matches answers a `not-found` problem document instead of plain text.
- The eight defect-class linters run (`bodyclose`, `noctx`, `nilerr`, `gosec`, `contextcheck`, `gocritic`, `nolintlint`, `sqlclosecheck`), with build tags; two deliberate nil returns on a client closing its stream carry their reason.
- Every alert carries a `runbook` annotation naming its entry in `docs/observability/runbooks.md`; a test holds each to a documented entry.
- `make design-sync-check` (local, `DESIGN_DIR`) compares the LLD and both specs with their design copies; `make check` runs the script's own test.
- `workflow_stream_gateway_*` collectors built through `platform-gincommon`, with the `platform_*` series from the platform libraries in every scrape; `make metrics-lint`, a generated `docs/observability/metric-registry.md` and a scrape test.
- `api/asyncapi.yaml` documenting the 11 consumed event types, with tests that fail when the OpenAPI differs from the router or the AsyncAPI from the routed event types.
- A 10 MiB request body limit on the ticket and internal ingest routes (`413`).
- A connection-count refresh on every wake-up of an open stream, and integration tests of every Valkey adapter against a real Valkey.
- A `PrometheusRule` in the chart (availability, errors, panics, Valkey outage, ingest errors, cap rejections), the `OTEL_*` settings, `helm-lint`, `lint-workflows` and a Dockerfile digest pin check.
- A release workflow (changelog gate, image build, Cosign signature, GitHub Release), a changelog check, CODEOWNERS, issue and pull request templates, `.editorconfig`, a pre-commit hook, ARCHITECTURE and VERSIONING.

### Fixed

- `workflow_stream_gateway_internal_events_ingest_total` labels an event type the service does not handle `unknown`; the raw type is request-controlled text and let a caller create a series per value.
- The router matches the raw request path, as the mesh policy does, and answers `404` for a path with an encoded slash. Before, `/api/v1/internal%2Fevents` was routed as the internal route while the policy saw a path outside its internal rule.
- The stream route's policy renders whenever the routes are exposed, with CORS only when `ingress.securityPolicy.cors.enabled`; it rendered only with CORS, so a same-origin deployment left the stream route behind the gateway's JWT and every `EventSource` got a 401. The stream route also sets `timeouts.request: 0s`, since the gateway's default 15 s request timeout ends a stream.
- `docs/swagger/openapi.yaml` documents `GET /healthz` and `GET /readyz`, as Definition's and Execution's specs do, and the parity test compares them with the router instead of skipping them.
- The Dockerfile left `~/.git-credentials`, with `GO_PRIVATE_TOKEN`, in a builder layer, and the release build exported that layer to a registry cache. The credential is written, used by `go mod download` and removed in one `RUN`, the release build no longer reads or exports a registry cache, and `make docker-lint` and the CI image job run `scripts/dockerfile-credentials-check.sh`. Builder caches of earlier releases held the token, so `GO_PRIVATE_TOKEN` needs rotating.
- `docs/swagger/openapi.yaml` documents the `401` the ticket mint answers when the gateway identity headers are missing; a test holds the documented statuses to the router's answer.
- The chart's one SecurityPolicy covered both routes and set no merge type, so enabling it replaced the Gateway's JWT validation and authorisation filter on the ticket route as well. The ticket and stream paths are now separate HTTPRoutes: the ticket policy merges with the Gateway's, the stream policy replaces it (the ticket is that route's only credential). `ingress.hosts[].paths` is replaced by `ingress.paths.tickets` and `ingress.paths.stream`; `make helm-policy-check`, part of `helm-lint`, holds both properties.

### Changed

- Docs only: the LLD (1.17) states that the reassigned event reaches the new assignee alone when it names no old assignee.
- `api/asyncapi.yaml`: `old_user_id` is optional on the reassigned event, as the Execution Service omits it when nobody held the task; the gateway already skips the missing recipient and still delivers to the new assignee and the department.
- Docs only: the in-repo LLD, the AsyncAPI and the OpenAPI match the design repository again. No code changed.
- Chart: per-route caller rules (`authorizationPolicy.internalRoutes` replaces `internalCallers`; the `events` group names the exact path `/api/v1/internal/events`), the render refuses a disabled policy in staging and prod unless `authorizationPolicy.allowDisabled`, `NOTES.txt` states the sidecar and mutual TLS requirement, `appProtocol: http` on the Service ports, and `make helm-lint` runs chart tests that decode the rendered policy, check the ServiceAccount name for any release name and walk the chart for the retired token.
- The internal route admits the system caller identity (`x-tenant-roles` holds `iam-system` and `x-user-id` is set) instead of the shared `x-internal-token`: `WORKFLOW_STREAM_GATEWAY_TOKEN` is removed (setting, startup requirement, chart secret key, compose, smoke test), the chart ships an Istio `AuthorizationPolicy` (`authorizationPolicy.*`, the consumer's service account is a placeholder to confirm with Platform), and the OpenAPI and LLD copies follow the design repository (LLD rev 1.15). Status codes are unchanged; the `401` detail is `missing or invalid internal caller identity`.
- `platform-pgcommon/v2` moves from v2.0.0 to v2.0.2 (a patch release; an indirect module here).
- CI: the coverage step runs `make cover-check-pkg`, so each package is held to its floor (it only printed the total before). The PR summary comment shows the total without a made-up limit.
- The `PR summary` job posts the sticky pull request comment with the job results and the coverage figure (`.github/scripts/pr-summary.js`, as the other workflow repositories do); it only printed a line before. The test job uploads the merged coverage profile for it.
- The LLD (revision 1.14) matches its own revision history in the header and names Execution's dedup table as the `platform-events` inbox table `processed_events`.
- `make lint` forbids `database/sql`, `log`, `log/slog`, `zap`, the OpenTelemetry SDK and exporters and the Prometheus client outside `internal/observability`, plus direct pool and connection construction.
- The internal-token refusal's `code` is `unauthorized`, lowercase like every other refusal; it was `UNAUTHORIZED`.
- The NetworkPolicy selects the platform namespaces `gateway` (Envoy Gateway data plane) and `observability` (Prometheus), the names IAM's charts use, in place of `envoy-gateway-system` and `monitoring`; `make helm-namespace-check` holds it.
- `platform-events/v2` is `v2.2.1` (consumer-side dead-letter fixes, Go 1.26.10; no API change).
- CI runs the three checks the organisation requires and this repository lacked: `Build image (cache)` (Dockerfile lint and image build), `Trivy CVE scan` and `Smoke tests` (`make smoke-test`: the image against a real Valkey, a ticket minted, a stream opened and an ingested event received on it).
- The module requires Go 1.26.10: `govulncheck` reports GO-2026-6809 (`crypto/x509`) on 1.26.9; the base image digest follows.
- `validate-test.yml` parses: a step name with an unquoted colon broke the workflow and the release workflow that calls it.
- **Platform libraries** `platform-events/v2` v2.1.0 and `platform-gincommon` v1.6.0; Go 1.26.9. Service metrics are prefixed `workflow_stream_gateway_`; the former `sse_*` and `internal_events_ingest_total` names are replaced.
- `APP_ENV` must be one of `local`, `dev`, `test`, `staging`, `prod`; a malformed numeric or duration value fails startup instead of falling back to its default; the internal token is required outside dev and local, not only in prod.
- The connection counter is released through a script that never leaves it negative, so a stray release cannot raise the per-user cap.
- Servers set read-header and idle timeouts; the stream route has no write timeout.
- Non-test code carries no comments.
