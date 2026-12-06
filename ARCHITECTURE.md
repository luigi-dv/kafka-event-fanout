# ARCHITECTURE

Decisions behind this are in `DECISIONS.md` (D5 to D44). This file is the shape of the system.

## Overview

### System

```mermaid
flowchart LR
    client(["Client / demo.sh"])
    seed(["make seed<br/>Faker"])

    subgraph producer["Producer side"]
        api["task-api<br/>FastAPI"]
        relay["outbox-relay<br/>polls ~200 ms"]
    end

    subgraph kafka["Kafka (KRaft, 1 broker)"]
        events[["task-events<br/>3 partitions, key = task_id<br/>CloudEvents + ce_* headers"]]
        dlq[["task-events.dlq<br/>1 partition, 30 d<br/>wrapper envelope"]]
    end

    subgraph workers["Workers (one consumer group each)"]
        notif["notification-worker<br/>notification-service.push<br/>x1"]
        feed["activity-feed-worker<br/>activity-feed-service.projection<br/>x1"]
        ana["analytics-worker<br/>analytics-service.counters<br/>x2"]
    end

    subgraph readapis["Read APIs"]
        feedapi["activity-feed-api<br/>GET /users/{id}/feed"]
        anaapi["analytics-api<br/>all-time + daily counts"]
    end

    subgraph pg["Postgres (one container, four databases)"]
        tasksdb[("tasks_db<br/>tasks, outbox_events")]
        notifdb[("notification_db<br/>processed_events, sent")]
        feeddb[("feed_db<br/>processed_events, feed_items")]
        anadb[("analytics_db<br/>processed_events, counts")]
    end

    seed --> tasksdb
    client -->|"POST /tasks/{id}/complete"| api
    api -->|"one tx: UPDATE task + INSERT outbox"| tasksdb
    api -.->|"202 accepted"| client
    relay -->|"SELECT ... FOR UPDATE SKIP LOCKED<br/>write back partition, offset"| tasksdb
    relay -->|"acks=all, idempotent"| events

    events --> notif
    events --> feed
    events --> ana

    notif -->|"dedupe + write, one tx"| notifdb
    feed -->|"dedupe + write, one tx"| feeddb
    ana -->|"dedupe + write, one tx"| anadb

    notif -.->|"domain error, or retries exhausted"| dlq
    feed -.-> dlq
    ana -.-> dlq

    feedapi --> feeddb
    anaapi --> anadb

    classDef svc fill:#e8f1ff,stroke:#3b6fd4,color:#111
    classDef topic fill:#fff3d6,stroke:#c98a00,color:#111
    classDef dead fill:#ffe3e3,stroke:#c0392b,color:#111
    classDef store fill:#e6f6ea,stroke:#2e8b57,color:#111
    class api,relay,notif,feed,ana,feedapi,anaapi svc
    class events topic
    class dlq dead
    class tasksdb,notifdb,feeddb,anadb store
```

### One completion, end to end

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as task-api
    participant T as tasks_db
    participant R as outbox-relay
    participant K as Kafka task-events
    participant W as worker (any group)
    participant D as worker DB
    participant Q as task-events.dlq

    C->>A: POST /tasks/{id}/complete
    A->>T: BEGIN, UPDATE task, INSERT outbox_events, COMMIT
    A-->>C: 202 {event_id, status: accepted}

    loop every ~200 ms
        R->>T: SELECT unpublished FOR UPDATE SKIP LOCKED
    end
    R->>K: produce (acks=all, key = task_id)
    K-->>R: ack (partition, offset)
    R->>T: UPDATE partition, offset, published_at

    K->>W: poll
    W->>D: BEGIN, INSERT processed_events ON CONFLICT DO NOTHING
    alt event_id already seen
        W->>K: commit offset (duplicate dropped)
    else new event
        W->>D: handler writes, COMMIT
        W->>K: commit offset
    end

    opt failure
        Note over W,Q: domain or validation error: straight to DLQ.<br/>infra error: pause partition, backoff, retry, then DLQ.<br/>DLQ publish fails: stop without committing.
        W->>Q: wrapper envelope
        W->>K: commit offset
    end
```


## Processes (compose services)

| Service | Kind | Owns | Notes |
|---------|------|------|-------|
| `kafka`, `kafka-init` | infra | topics | Done (M1). |
| `postgres` | infra | one container, four databases: `tasks_db`, `notification_db`, `feed_db`, `analytics_db` | Created by `/docker-entrypoint-initdb.d/init-dbs.sql` (D38). |
| `task-api` | FastAPI | `tasks_db` | `POST /tasks/{id}/complete`, `GET /events/{event_id}`. Writes `outbox_events`. No Kafka client. |
| `outbox-relay` | worker | `outbox_events` in `tasks_db` | Only component that produces to `task-events`. |
| `notification-worker` | worker | `notification_db` | Mock push = log line plus a stored "sent" row. No API. |
| `activity-feed-worker` / `-api` | worker / FastAPI | `feed_db` | |
| `analytics-worker` / `-api` | worker / FastAPI | `analytics_db` | `analytics-service.counters` runs 2 replicas (D43). |

One parametrized Dockerfile builds all of them. The compose `command` selects the process.

## Event contract

CloudEvents 1.0, structured mode, JSON body. Headers repeat the attributes for routing. The body is the source of truth.

```json
{
  "specversion": "1.0",
  "id": "<uuid7>",
  "type": "task.completed",
  "source": "/task-api",
  "subject": "<task_id>",
  "time": "2026-12-06T10:00:00Z",
  "schemaversion": "1.0.0",
  "datacontenttype": "application/json",
  "data": { "user_id": "...", "task_id": "...", "title": "..." }
}
```

Headers: `content-type: application/cloudevents+json`, plus `ce_id`, `ce_type`, `ce_source`, `ce_subject`, `ce_time`, `ce_specversion`, `ce_schemaversion`. Record key: `task_id`. The pydantic models use `extra=forbid` (D8).

## Producer side (task-api and relay)

1. `POST /tasks/{id}/complete[?duplicate=true]`: unknown task → 404, already completed → 409 (D35). Otherwise, in one DB transaction, set the task to completed and insert an `outbox_events` row (`event_id`, key, CloudEvents body, headers, `force_duplicate`, `partition`/`offset`/`published_at` all NULL). Return `202 {"event_id", "status": "accepted"}`. DB failure → 503.
2. `outbox-relay` polls about every 200 ms: `SELECT ... WHERE published_at IS NULL ORDER BY id FOR UPDATE SKIP LOCKED`, publishes with `acks=all` and the idempotent producer, waits for the ack, then writes `partition`, `offset`, `published_at` back to the row. If `force_duplicate` is set it publishes the same record twice.
3. `GET /events/{event_id}` reads that row: `accepted` until the relay writes back, then `published` with partition and offset.
4. The relay can crash between the ack and the write-back, so it is at-least-once. That duplicate has the same `event_id`, so consumers drop it.

Retry and backoff settings: code defaults are Option B (5 retries, 1 s base, 30 s cap, full jitter). `.env.demo` overrides them to 3 retries, 0.5 s, 10 s (D33).

## Consumer side (shared base class in `common/`)

```
poll message
  parse + validate CloudEvents          fail ──► DLQ immediately, commit offset
  BEGIN tx
    INSERT processed_events(event_id) ON CONFLICT DO NOTHING
    already present ──► ROLLBACK/no-op, commit offset          (duplicate dropped)
    handler(event, repositories in this tx)
  COMMIT tx
  commit offset (per message)

domain/validation error   ──► ROLLBACK, DLQ immediately, commit offset
infra error (DB, network) ──► ROLLBACK, pause partition, keep polling,
                              backoff, retry up to N, then DLQ, commit offset
DLQ publish fails         ──► stop the consumer, do not commit
crash after COMMIT tx, before offset commit ──► replay, dedupe hit, skip
```

`handle(event)` knows nothing about Kafka. The base class owns polling, the transaction, retry, DLQ and commit.

## DLQ record (wrapper envelope)

Fields: original payload and headers, error class and message, attempt count, source topic/partition/offset, consumer group, failed-at timestamp.

## Repo layout (uv workspace)

```
common/                  contract models, consumer base, DLQ, logging, settings
services/task-api/
services/outbox-relay/
services/notification/   worker
services/activity-feed/  worker + api
services/analytics/      worker + api
scripts/demo.sh
Makefile
docker-compose.yml
Dockerfile               ARG SERVICE_NAME
```

## Open items

None. All items resolved (D33 to D44). Small behaviours are decided in the milestone where they are built.
