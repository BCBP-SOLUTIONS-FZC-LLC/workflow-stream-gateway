# Versioning and releases

`workflow-stream-gateway` is a deployable service, not a library. A release is a Git tag `vMAJOR.MINOR.PATCH` (pre-releases `-rc.N`) that triggers the `Release` workflow, which builds, scans and signs the container image. Each release is described in [CHANGELOG.md](./CHANGELOG.md).

## Semantic versioning

| Bump | When |
| --- | --- |
| MAJOR | A breaking change to a public contract: `docs/swagger/openapi.yaml` (the ticket, stream and internal ingest endpoints), the SSE frame format, or the consumed event types in `api/asyncapi.yaml` |
| MINOR | A backward-compatible capability: a new endpoint, an optional field, a new event type |
| PATCH | A backward-compatible fix, a dependency bump, or a docs-only correction |

While the major version is `0`, [SemVer §4](https://semver.org/#spec-item-4) allows any change at any time. This repository still publishes a breaking change as a visible bump: it ships in a MINOR (`0.x.0`) release with a **Migration** bullet in its CHANGELOG section, never in a PATCH. `v0.2.0` is such a release: the move to the shared RFC 9457 problem.

## What is public

| In scope | Out of scope |
| --- | --- |
| Request and response bodies, status codes and `errorCode` values of the HTTP APIs (the problem body itself is `platform-gincommon`'s) | Anything under `internal/` |
| The SSE frame and resume-cursor format | Valkey key layout, which is internal |
| The consumed event types | Prometheus metric names beyond the platform standard |

## Cutting a release

1. Move `[Unreleased]` in `CHANGELOG.md` to a `## [X.Y.Z] - YYYY-MM-DD` heading and merge to `main`.
2. Tag the merged commit: `git tag vX.Y.Z && git push origin vX.Y.Z`.
3. The `Release` workflow refuses a tag that has no CHANGELOG entry.

Tags are never cut inside a pull request.

## Compatibility matrix

| Release | Go | `platform-gincommon` | `platform-events` | Valkey |
| --- | --- | --- | --- | --- |
| Unreleased | 1.27.5 | v2.12.0 | v2.5.0 | 9.2 |
| `v0.2.0` | 1.27.5 | v2.10.2 | v2.5.0 | 9.2 |
| `v0.1.1` | 1.26.11 | v1.6.0 | v2.2.1 | 8 |
