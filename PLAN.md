# PLAN: kafka-event-fanout

Event-driven fan-out demo for a task-management domain. `task-api` publishes ONE `task.completed` event; three independent consumers (own consumer groups) react.

See `ARCHITECTURE.md` for the current diagram and component list.

**Stack:** Python 3.12, FastAPI, aiokafka, pydantic v2, pytest + pytest-asyncio, apache/kafka:3.8.0 (KRaft, single broker), Docker Compose, Postgres, uv workspace, structlog, CloudEvents envelope.

## Working rules
1. One milestone at a time, small diffs.
2. Before coding: 3–5 line concept explainer (framed against RabbitMQ/Celery).
3. Every milestone ends at a gate (test or command). No "next" until it is green and you say so.
4. Design decisions are yours. I present 2–3 options with trade-offs, you choose. Each is logged in `DECISIONS.md`.
5. No gold-plating. Stop when M10 is done.

## Milestones

Re-cut after the architecture round (D5 to D42). The original brief had 7 milestones. The outbox, Postgres and API/worker split make it 10. M1 is done.

| # | Milestone | Kafka / pattern concept | Gate |
|---|-----------|-------------------------|------|
| M1 ✅ | `docker-compose.yml`: Kafka KRaft, two listeners, `kafka-init` creating `task-events` (3 partitions) and `task-events.dlq` | Advertised listeners, KRaft, explicit topics | `kafka-topics.sh --describe` shows 3 partitions |
| M2 | uv workspace + `common/` with the CloudEvents contract (pydantic v2, `extra=forbid`, UUIDv7, semver `schemaversion`) and one builder producing body + `ce_*` headers | Event as a versioned contract | Unit tests: valid, invalid, unknown field rejected, UUIDv7, body/headers agree, round-trip |
| M3 | Postgres container with 4 databases (`init-dbs.sql`), small migration runner (numbered `.sql`, psycopg 3), `tasks` and `outbox_events` tables, Faker seeder (`make seed`) | n/a | `make migrate seed` then row counts in `tasks_db`; migration test with testcontainers |
| M4 | `task-api`: `POST /tasks/{id}/complete` (404 / 409 / 202 `{event_id, status}`), `POST /tasks/{id}/reopen` (resets status, no event, D44), one transaction updating the task and inserting the outbox row, 503 on DB failure, `GET /events/{event_id}` (still `accepted`) | Transactional outbox, the dual-write problem | Integration test (testcontainers Postgres): task updated and exactly one outbox row, 409 on repeat, rollback leaves neither. Plus `curl`. |
| M5 | `outbox-relay`: poll with `SKIP LOCKED`, `acks=all` + idempotent producer, key `task_id`, write back partition/offset/`published_at`, `?duplicate=true` sets `force_duplicate` so the relay sends the same record twice | Producer acks, idempotence vs duplicates, partition key | `curl` + console consumer shows the event (twice with the flag); `GET /events/{id}` returns partition and offset |
| M6 | Consumer core, no Kafka types: error classification (domain vs infra), backoff with jitter, retry loop, DLQ wrapper-envelope builder, `handle(event)` Protocol | At-least-once reasoning, DLQ design | `pytest`, no Kafka and no DB |
| M7 | Kafka runtime for the consumer base: manual commit per message, pause partition while polling, DLQ publish (stop uncommitted if it fails), "assigned" readiness, plus the transactional dedupe in the base class (`processed_events` in the same tx as the handler) | Offsets, commit-after-process, rebalance, idempotent consumer | Testcontainers: infra failure retries then lands in DLQ with envelope; validation error goes straight to DLQ; DLQ failure stops uncommitted; same event twice gives one effect |
| M8 | Three workers, each its own group (D39 names), DB, migrations and repositories: notification (sent rows), activity-feed (feed rows), analytics (all-time + daily counts) | Consumer groups as fan-out (vs RabbitMQ exchange + queues) | One POST appears in all three databases |
| M9 | Read APIs (`GET /users/{id}/feed`, counts), `analytics-service.counters` scaled to 2 replicas (D43), end-to-end duplicates | Partition assignment across replicas | Analytics counts the `?duplicate=true` event once. The two replicas split the 3 partitions (2/1). |
| M10 | `Makefile` + `scripts/demo.sh` (bash, curl, jq) using `.env.demo`; README with diagram and "trade-offs / next steps" (schema registry, replication factor 3, consumer-lag alerts, pruning `processed_events`, CDC instead of polling) | n/a | `make demo` runs end to end from a clean checkout |

## Decisions

All design decisions live in `DECISIONS.md`. None are open right now.

## Out of scope (unless you say otherwise)
Auth, schema registry, multi-broker, CDC (Debezium), real push delivery, a frontend, CI.

## Files this plan creates over time
See the repo layout in `ARCHITECTURE.md`.

---
**Next:** approve the milestone list, then M1 is committed with these docs and M2 begins.
