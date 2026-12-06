-- tasks_db: users, tasks, and the transactional outbox (D10, D11, D48 to D50).

CREATE TABLE users (
    id         uuid PRIMARY KEY,
    name       text NOT NULL,
    email      text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE tasks (
    id           uuid PRIMARY KEY,
    user_id      uuid NOT NULL REFERENCES users (id),
    title        text NOT NULL CHECK (length(title) > 0),
    status       text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'completed')),
    completed_at timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    -- status and completed_at must agree
    CONSTRAINT tasks_status_matches_completed_at
        CHECK ((status = 'completed') = (completed_at IS NOT NULL))
);

CREATE INDEX tasks_user_id_idx ON tasks (user_id);

-- One row per event to publish. Written in the same transaction as the task update.
-- The relay (M5) publishes it and writes partition, kafka_offset and published_at back.
CREATE TABLE outbox_events (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id        uuid NOT NULL UNIQUE,
    key             text NOT NULL,                -- Kafka record key (task_id)
    payload         text NOT NULL,                -- exact CloudEvents body bytes (D49)
    headers         jsonb NOT NULL,               -- {"ce_id": "...", ...}
    force_duplicate boolean NOT NULL DEFAULT false, -- relay publishes the record twice (D36)
    partition       integer,
    kafka_offset    bigint,                       -- "offset" is a reserved word
    published_at    timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- published_at, partition and kafka_offset are all set or all null
    CONSTRAINT outbox_published_all_or_nothing
        CHECK ((published_at IS NULL) = (partition IS NULL)
           AND (published_at IS NULL) = (kafka_offset IS NULL))
);

-- The relay's query: oldest unpublished first. Partial, so it stays small.
CREATE INDEX outbox_events_unpublished_idx ON outbox_events (id) WHERE published_at IS NULL;
