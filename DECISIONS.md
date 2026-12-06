# DECISIONS

Log of design decisions. Format: decision, options considered, what was chosen, why.

## D1: Git workflow (pre-M1)

- **Options:** (a) rename branch to `main`, keep `master`; (b) one commit per milestone, or finer-grained commits.
- **Chosen:** keep `master`; one commit per milestone.
- **Why:** user's call. Each commit is a green gate, so history reads as the milestone sequence.

## D2: Topic auto-creation (M1)

- **Options:** off (strict) / on (permissive).
- **Chosen:** off (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`).
- **Why:** a typo in a topic name should fail loudly, not silently create a 1-partition topic. `kafka-init` is the single source of truth for topics.

## D3: DLQ retention (M1)

- **Options:** broker default (7d) / infinite / bounded longer (e.g. 30d).
- **Chosen:** 30 days (`retention.ms=2592000000`).
- **Why:** enough time to investigate failures without unbounded growth.
- **Assumption (not asked, change if you disagree):** DLQ has 1 partition. Nothing needs ordering or parallelism there.

## D4: Kafka data persistence (M1)

- **Options:** named volume / ephemeral.
- **Chosen:** named volume `kafka-data`.
- **Why:** topics and committed offsets survive restarts, so consumer-resume behavior can be demonstrated. `docker compose down -v` gives a clean slate.
- **Consequence:** `kafka-init` uses `--if-not-exists`, which does not update configs of an existing topic. Changing partitions or retention in compose later requires `down -v`.

## Forced by the setup (not a choice)

- Replication factor 1 and `min.insync.replicas` 1 for topics and internal topics, because there is a single broker. Listed as a next step in the README (RF=3).

---

# Architecture round (pre-M2)

Decisions made together before any code beyond M1. Chosen options are the user's. "Why" is the trade-off that was presented, not post-hoc justification. Items that are still undecided live in `ARCHITECTURE.md` under "Open items".

## Contract and producer

| ID | Decision | Options | Chosen | Why / consequence |
|----|----------|---------|--------|-------------------|
| D5 | Serialization | JSON / Avro / Protobuf | JSON | Debuggable with console tools. No registry (registry is a README next step). |
| D6 | `event_id` | UUIDv4 / UUIDv7 / ULID | UUIDv7 | Time-ordered. Python 3.12 stdlib has no uuid7, so a small dependency is needed (pick at M2). |
| D7 | `schema_version` | int / semver / constant | semver string | Carried as the CloudEvents extension attribute `schemaversion`. |
| D8 | Unknown fields | `extra=forbid` / `ignore` | `forbid` | Fails loudly on drift. **Consequence:** any added field makes old consumers dead-letter the event, so even a minor bump means consumers deploy before the producer. |
| D9 | Event envelope | body field / header / both / CloudEvents (structured+headers / binary / structured only) | CloudEvents **structured body** plus mirrored `ce_*` headers | Self-contained body for DLQ and replay, headers for cheap routing. Body is the source of truth and one builder writes both. Mapping: `event_id`→`id`, `occurred_at`→`time`, `schema_version`→`schemaversion`, `task_id`→`subject` and `data.task_id`, `user_id`/`title`→`data`, `type`=`task.completed`. |
| D10 | Source of `user_id`/`title` | request body / in-memory store / header / real DB | **Postgres** seeded with Faker (`make seed`) | Reverses the plan's "no real DB for tasks" out-of-scope line. Deliberate scope addition. |
| D11 | What `complete` does | read-only + publish / update + publish (dual write) / update + **outbox** + relay | update + outbox + relay | One transaction updates the task and inserts an outbox row. A separate relay publishes. Fixes the dual-write gap and moves "outbox pattern" from README next-step to implemented. **Consequences:** the API can no longer return partition/offset synchronously, and a publish failure no longer surfaces as 503 (see open items). The relay is at-least-once, so natural duplicates exist on top of `?duplicate=true`. |
| D12 | Partition key | `user_id` / `task_id` / `event_id` | `task_id` | Per-task ordering. Per-user ordering is not guaranteed, so the feed sorts by `occurred_at`. |
| D13 | Publish failure → HTTP | 503 / 500 | 503 | Now applies to DB write failure in `task-api`. Broker failures are absorbed by the outbox. |
| D14 | `?duplicate=true` | two sends same `event_id`+key / resend bytes | two sends, same `event_id` and key | Idempotent producer does not dedupe them (separate sequence numbers). Mechanism under the outbox is open. |

## Consumers

| ID | Decision | Options | Chosen | Why / consequence |
|----|----------|---------|--------|-------------------|
| D15 | Commit strategy | per message / batched / per partition | per message | Smallest replay window. |
| D16 | Retry mechanism | blocking sleep / pause partition and keep polling / retry topics | pause partition, keep polling | Avoids missing the poll deadline and a rebalance during backoff. No extra topics. |
| D17 | Error classes | all retry / split | validation and domain errors go straight to the DLQ. Infra errors retry, then DLQ. | Retrying cannot fix a bad message. |
| D18 | DLQ record shape | original bytes + headers / wrapper envelope | wrapper envelope | Self-contained (error, attempts, source topic/partition/offset, group, original payload). Needs unwrapping to replay. |
| D19 | DLQ publish fails | stop without commit / log and skip | stop without committing | Nothing is lost, the consumer stalls visibly. |
| D20 | `auto.offset.reset` | earliest / latest | `latest` | Live-ticker semantics, old data is irrelevant. **Consequence:** an event published before a group joins is never seen, so the demo must wait for partition assignment. |
| D21 | Group IDs and scaling | n/a | `<service-name>.<purpose>`. Scale at least one group to 2 replicas. | Which service and the exact names are open. |
| D22 | Dedupe key | `event_id` / business key | `event_id` | A legitimate second completion of the same task is a new event. |
| D23 | Consumer store, dedupe and atomicity | Redis (MULTI/EXEC) / Postgres per consumer | **Postgres per consumer (own database each)**, dedupe in the consumer base class, dedupe mark and read-model writes in one DB transaction | Supersedes the earlier Redis answers. Redis is dropped from the design. Gives a real ACID transaction and `ORDER BY occurred_at DESC` for the feed. A crash after the DB commit but before the offset commit replays, then is skipped by the dedupe mark. |
| D24 | Feed shape | n/a | per-user, newest first (`occurred_at DESC`), capped at 50, `GET /users/{user_id}/feed` | |
| D25 | Analytics shape | all-time / daily / both | both: all-time per user and daily buckets `YYYY-MM-DD` | Day is taken in UTC from `occurred_at` (default, confirm). |

## Structure and tooling

| ID | Decision | Chosen | Note |
|----|----------|--------|------|
| D26 | Repo layout | monorepo, uv workspace, shared installable `common/` package | |
| D27 | Dockerfile | one parametrized multi-stage Dockerfile (`ARG SERVICE_NAME`) | |
| D28 | Process model | HTTP APIs and Kafka workers are separate processes and separate compose services | **Deliberate change** from the brief's "three FastAPI consumers": consumers are asyncio workers, FastAPI serves read APIs. Notification has a worker only. |
| D29 | Handler abstraction | plain `handle(event) -> None` callable/Protocol with injected repositories | Keeps business logic free of Kafka and DB types. |
| D30 | Tests | unit and integration | Integration infrastructure is open. |
| D31 | Config and logging | pydantic-settings, structlog JSON with `event_id`, `partition`, `instance_id` bound | |
| D32 | Demo | Makefile wrapping `scripts/demo.sh` (bash, curl, jq) | |

---

# Architecture round, part 2: open items resolved (pre-M2)

| ID | Was | Decision | Why / consequence |
|----|-----|----------|-------------------|
| D33 | O1 retry parameters | Code defaults: 5 retries, 1 s base, factor 2, 30 s cap, full jitter (about 31 s window). `.env.demo` overrides to 3 retries, 0.5 s base, 10 s cap (about 3.5 s), loaded by compose and `make demo`. | Production-like default survives a short Postgres restart. Demo reaches the DLQ in seconds. Settings come from pydantic-settings, so no code differs between modes. |
| D34 | O2 202 body | `202 {"event_id": "...", "status": "accepted"}` immediately. `GET /events/{event_id}` returns status plus `partition`, `offset`, `published_at` once the relay has written them back to the `outbox_events` row. | Honest about async publish. Replaces the brief's "returns partition and offset" on the POST. With `force_duplicate`, the first publish's coordinates are stored. |
| D35 | O3 already-completed task | `409 Conflict`, `{"detail": "Task is already completed; reopen before completing again"}`. | The message implies a reopen path. Whether a reopen endpoint exists is open (see `ARCHITECTURE.md`). Unknown task stays 404. |
| D36 | O4 `?duplicate=true` | `force_duplicate boolean` column on `outbox_events`. The relay publishes the exact same record (same `event_id`, same key) twice. | Simulates a relay crash after publish. Idempotent producer will not dedupe (separate sequence numbers). |
| D37 | O5 relay trigger | Polling with `FOR UPDATE SKIP LOCKED`, about every 200 ms. | No extra moving parts. `SKIP LOCKED` allows more than one relay instance safely. |
| D38 | O6 Postgres topology | One container, four isolated databases: `tasks_db`, `notification_db`, `feed_db`, `analytics_db`, created by `/docker-entrypoint-initdb.d/init-dbs.sql`. | Light compose. Isolation is per database. Per-database roles are to be settled in the Postgres milestone. |
| D39 | O7 group names, scaling | `notification-service.push`, `activity-feed-service.projection`, `analytics-service.counters`. At least one group runs 2 replicas. | Which group is open. |
| D40 | O8 integration tests | testcontainers, session-scoped Kafka (KRaft) and Postgres containers. | Self-contained tests, independent of the compose stack. Slower startup, paid once per session. |
| D41 | O9 DB access | psycopg 3 (async) with raw SQL and numbered `.sql` migration files. | No ORM and no Alembic. A small migration runner lives in `common/`. |
| D42 | O10 defaults | `processed_events` kept forever (pruning is a README next step). Daily buckets in UTC by `occurred_at`. DLQ has 1 partition. | Confirmed. |

## Note on D33: how config layering works

Defaults live in the settings class. Compose passes `env_file: .env.demo` to the workers. Nothing in the code reads "demo mode".

## D43: Replica scaling (O11)

- **Options:** scale `analytics-service.counters` / scale `activity-feed-service.projection`.
- **Chosen:** `analytics-service.counters` runs 2 replicas. `notification-service.push` and `activity-feed-service.projection` run 1 each.
- **Why:** user's call. 3 partitions split 2/1 across the two analytics replicas, and the daily and all-time counters must stay correct under that split, which the transactional dedupe (D23) is there to guarantee.

## D44: Reopen endpoint (O12)

- **Options:** add `POST /tasks/{id}/reopen` / reword the 409 message and reseed between runs.
- **Chosen:** add `POST /tasks/{id}/reopen`. It resets the task status and emits no event.
- **Why:** the 409 message ("reopen before completing again") then points at a real action, and the demo can re-complete the same task without reseeding.
- **Left for M4:** what reopening an already-open task returns (404 for unknown is given).

---

# M2: event contract

## D45: UUIDv7 implementation

- **Options:** `uuid-utils` / `uuid6` / hand-rolled.
- **Chosen:** `uuid-utils` (via `uuid_utils.compat`, which returns stdlib `uuid.UUID`).
- **Why:** maintained, fast, and pydantic's `UUID` type works unchanged. Cost: a compiled dependency in every image.

## D46: Import name of the shared package

- **Options:** `fanout_common` (src layout) / `common`.
- **Chosen:** `fanout_common`. Directory stays `common/` (D26), package at `common/src/fanout_common/`.
- **Why:** `common` is generic enough to collide with other top-level modules.

## D47: Header/body disagreement

- **Options:** reject as a validation error → DLQ / body wins with a warning / parser never compares.
- **Chosen:** reject. A missing `ce_*` header counts as a disagreement.
- **Why:** consistent with `extra=forbid` (D8). A mismatch means a producer bug or a rewritten message, and it should surface immediately.

## M2 derived rules (from D5 to D9, no separate choice)

- `specversion` is `"1.0"`, `type` is `"task.completed"`, `source` defaults to `/task-api`.
- `time` must be timezone-aware and is normalised to UTC. `schemaversion` is strict `MAJOR.MINOR.PATCH`.
- `id` must be a UUID version 7. `subject` must equal `data.task_id`.
- `user_id` and `task_id` are non-empty strings for now. Their real type is settled when the tasks schema exists (M3).
- Header values are copied from the serialised JSON body, so they cannot differ in formatting by construction.
- All contract failures raise one exception, `ContractError`, which consumers classify as non-retryable (D17).

---

# M3: Postgres, migrations, seed

## D48: Id types in tasks_db

- **Options:** UUID (v7, generated by the app) / bigint identity / text slugs.
- **Chosen:** UUID v7 generated by the app, for users and tasks.
- **Why:** same style as `event_id`, safe in URLs. They serialize as strings in the event, which the M2 contract already accepts. Seeded rows get ids from `uuid_utils` like everything else.

## D49: Outbox payload storage

- **Options:** `text` / `jsonb` / `bytea`.
- **Chosen:** `text` (exact bytes).
- **Why:** the relay publishes exactly what `task-api` serialized, so `force_duplicate` copies and the `ce_*` headers are byte-identical to what was built. Cost: not queryable with JSON operators. Headers are stored separately as `jsonb`.

## D50: Task status model

- **Options:** `status` text + `completed_at` / `completed_at` only / Postgres enum.
- **Chosen:** `status` text (`'open'` or `'completed'`, CHECK) plus nullable `completed_at`, with a CHECK that the two agree.
- **Why:** explicit to read and filter, and a new state is a CHECK change, not an enum alteration. The consistency CHECK removes the usual downside of two columns.

## D51: Database roles

- **Options:** one role per database / single shared superuser.
- **Chosen:** one role per database (`tasks_svc`, `notification_svc`, `feed_svc`, `analytics_svc`), each owning only its database, with `PUBLIC` connect revoked.
- **Why:** makes "database per service" real. **Demo-only passwords** (equal to the role name) are committed in `infra/postgres/init-dbs.sql`. They are never for real use.
- **Consequence:** `init-dbs.sql` runs only when the data volume is created. Changing it needs `docker compose down -v`.

## M3 derived rules (no separate choice)

- Image `postgres:17-alpine`. Host port 5432 is published for `make migrate` and `make seed`.
- Migration runner in `common/` (psycopg 3, synchronous, since it is a CLI): numbered `NNNN_name.sql`, forward-only, one transaction per file, `schema_migrations` table, session advisory lock. Each service owns its `migrations/` directory.
- Extra table beyond the brief: `users` (id, name, email), so the seeder has an owner for tasks.
- `make seed` is destructive by design (like Laravel's `migrate:fresh --seed`): it truncates `outbox_events`, `tasks` and `users` first. Faker is seeded (`--seed`, default 42), so names and titles repeat across runs. Ids are fresh UUIDv7s each time. About 20% of tasks are seeded as already completed (history, no outbox rows), so the 409 path can be demoed.
- Integration tests are marked `integration` and use session-scoped testcontainers Postgres with one fresh database per test (D40). `make test` runs unit tests only. `make test-integration` runs the rest.
