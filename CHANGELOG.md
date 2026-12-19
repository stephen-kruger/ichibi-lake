# Changelog

Notable changes to ichibi-lake, taken from the git tags through `v1.7.1.5`. The project uses a four-part version (`1.7.1.5`), not SemVer. Dates are the tag dates.

## [Unreleased]

### Changed

- `graphql-http` bumped from 1.23.1 to 1.23.3.
- Compose curl image bumped from `curlimages/curl:8.23.0` to `curlimages/curl:8.24.0`.
- Bundled Grafana image bumped from `grafana/grafana:12.2.0` to `grafana/grafana:13.4.0`. The provisioned datasource YAML (`apiVersion: 1`, UID-based) remains valid on Grafana 13.
- GitHub Actions: `actions/checkout` and `actions/setup-node` to v7; CI Node.js from 22 to 26 to match `node:lts-trixie-slim`. Docker publish actions updated (`setup-qemu`/`setup-buildx`/`login` to v4, `metadata` to v6, `build-push` to v7).
- Non-superuser reads of a table the caller cannot access now return 404 (`Table "<name>" not found`), matching a missing table, so guessed names cannot be probed. Write denials stay 403 when the caller can already read the table.
- Kafka SSE requires read access to the mapped table, dumps historic rows before live messages, and auto-creates topics only for superusers.
- GraphQL `{ tables }` returns only tables the caller can read. `GET /graphs` redacts definitions for non-superusers.
- The gateway warns at startup when the published development API key or a remote default Postgres password is still in use. Set `ICHIBI_STRICT_CREDENTIALS=1` to refuse those defaults. The bundled loopback Postgres password is not treated as a credential problem.
- Kafka consumer offsets commit only after a successful ingest. Failed or unparsable batches are retried, or sent to `KAFKA_DLQ_TOPIC` when that is set.

### Fixed

- The published image no longer exits on startup when the bundled or existing Postgres password is the default `postgres` and `ICHIBI_ALLOW_DEV_DEFAULTS` is unset. That check put `docker run` and older Compose files into a restart loop.
- `GET /tables/:tableName/acl` no longer double-parses ACL key lists.
- RBAC per-table permission cache entries are evicted immediately when a user's grants change.
- Filesystem blob upload, download and delete stay inside `BLOBS_PATH`.
- `PATCH /records` no longer requires an `updated` column, and PATCH/DELETE return 404 when no row matches.
- Deactivated RBAC users are rejected even if the same key is still listed in `API_KEYS`.
- Ingest responses report columns skipped by schema evolution.

- Examples, the PM2 config, and stress-test defaults no longer point at private hosts or private API keys.
- `package.json` name is `ichibi-lake`, the license field is MIT, and a description and keywords are set.
- README opens with a short overview for first-time readers, and the DuckDB pin is documented as 2.0.1.
- Unit tests run in GitHub Actions.

### Added

- `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, this changelog, and GitHub issue and pull request templates.

## [1.7.1.5] - 2026-12-11

### Added

- Grafana connector (`/grafana`) for the JSON datasource plugin, including a bundled Compose profile.

### Changed

- DuckDB / `@duckdb/node-api` upgraded from 2.0.0-r.1 to 2.0.1-r.1, after confirming DuckPGQ and DuckLake install from the community repository on 2.0.1.
- Compose examples follow the `latest` image tag.

## [1.7.1.4] - 2026-11-15

### Added

- Multi-table ZIP import.

## [1.7.1.3] - 2026-11-15

### Changed

- Ask AI prompt, default model, and DDL support in the console.

## [1.7.1.2] - 2026-11-14

### Fixed

- The gateway can connect to a Postgres cluster that was upgraded in place.

## [1.7.1.1] - 2026-11-14

### Added

- Automatic upgrade of an existing Postgres 17 catalog to Postgres 18 on first start.
- Docker Compose uses the published GHCR image by default, and the docs and console point at that image.

### Fixed

- Postgres 17 upgrades work with the locale of the official Postgres image.

## [1.7.0.0] - 2026-11-14

First tagged release. The commits it contains introduce:

- DuckDB 2.0.0 with per-connection SQL/PGQ grammar, and a self-contained image (gateway, Postgres, Kafka) published to GHCR.
- Runtime dependencies at tag time: Postgres 18, Kafka 4.4.0, and a Node.js image on Debian trixie.
- Admin console (data browser, retention and pruning, storage settings, Ask AI), with the unauthenticated DuckDB UI removed.
- Object storage (S3 / MinIO), scheduled lake maintenance, and startup retries on DuckLake transaction conflicts.
- RBAC, table-scoped read-only SQL, and key-based upsert / dedupe ingestion.
- Bulk import (files and object storage), idempotency keys, streaming queries, table export, health checks, and Prometheus metrics.

[Unreleased]: https://github.com/stephen-kruger/ichibi-lake/compare/v1.7.1.5...HEAD
[1.7.1.5]: https://github.com/stephen-kruger/ichibi-lake/compare/v1.7.1.4...v1.7.1.5
[1.7.1.4]: https://github.com/stephen-kruger/ichibi-lake/compare/v1.7.1.3...v1.7.1.4
[1.7.1.3]: https://github.com/stephen-kruger/ichibi-lake/compare/v1.7.1.2...v1.7.1.3
[1.7.1.2]: https://github.com/stephen-kruger/ichibi-lake/compare/v1.7.1.1...v1.7.1.2
[1.7.1.1]: https://github.com/stephen-kruger/ichibi-lake/compare/v1.7.0.0...v1.7.1.1
[1.7.0.0]: https://github.com/stephen-kruger/ichibi-lake/releases/tag/v1.7.0.0
