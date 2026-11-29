# agent-harness-server

Multi-tenant/multi-user durable PostgreSQL session storage, S3/workspace/PG blob stores, worker cluster, and HTTP/SSE API

## Included Packages (disjoint ownership slice)

- `packages/session`
- `packages/postgres`
- `packages/blob-s3`
- `packages/cluster`
- `packages/server`

## Auxiliary Assets & Scripts

- `scripts/check-layering.mjs`
- `docs/sql/001_durable_core.sql`
- `docs/sql/002_optional_pg_blobs.sql`

---

> Generated automatically by `scripts/split-repos.mjs` from `agent-runtime-ts`.
> Compose multiple delivery repositories cleanly with `create-agent-harness` before running intranet security scans.
