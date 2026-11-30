-- GenAI Tech Copilot: история диалогов и память пользователя (PostgreSQL 15+)
-- Принцип: append-only журнал сообщений; checkpoint графа не храним.
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE chat_thread (
    thread_id     uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id     text NOT NULL,
    user_id       text NOT NULL,
    status        text NOT NULL DEFAULT 'active' CHECK (status IN ('active','closed')),
    created_at    timestamptz NOT NULL DEFAULT now(),
    last_seen_at  timestamptz NOT NULL DEFAULT now(),
    closed_at     timestamptz
) WITH (fillfactor = 70);
CREATE INDEX chat_thread_user_seen_idx ON chat_thread (user_id, last_seen_at DESC);

CREATE TABLE chat_message (
    id                bigint GENERATED ALWAYS AS IDENTITY,
    thread_id         uuid NOT NULL REFERENCES chat_thread(thread_id) ON DELETE CASCADE,
    created_at        timestamptz NOT NULL DEFAULT now(),
    role              text NOT NULL CHECK (role IN ('user','assistant','system','tool')),
    content           jsonb NOT NULL,
    model             text,
    prompt_tokens     int,
    completion_tokens int,
    answerability     text,
    policy_version    text,
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
CREATE INDEX chat_message_thread_idx ON chat_message (thread_id, created_at DESC);
CREATE TABLE chat_message_2026_12 PARTITION OF chat_message
    FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');

CREATE TABLE chat_message_evidence (
    message_id         bigint NOT NULL,
    message_created_at timestamptz NOT NULL,
    evidence_id        text NOT NULL,
    resource_id        text NOT NULL,
    chunk_id           text,
    source             text NOT NULL,
    policy_version     text,
    snippet_sha256     bytea,
    PRIMARY KEY (message_id, evidence_id),
    FOREIGN KEY (message_id, message_created_at)
        REFERENCES chat_message(id, created_at) ON DELETE CASCADE
);

CREATE TABLE chat_feedback (
    feedback_id        uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    message_id         bigint NOT NULL,
    message_created_at timestamptz NOT NULL,
    user_id            text NOT NULL,
    rating             smallint NOT NULL CHECK (rating BETWEEN 1 AND 5),
    reason             text,
    idempotency_key    text NOT NULL UNIQUE,
    created_at         timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (message_id, message_created_at)
        REFERENCES chat_message(id, created_at) ON DELETE CASCADE
);

CREATE TABLE thread_summary (
    thread_id                 uuid PRIMARY KEY REFERENCES chat_thread(thread_id) ON DELETE CASCADE,
    covered_until_message_id  bigint,
    summary                   text NOT NULL,
    tokens                    int,
    updated_at                timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE memory_store (
    prefix       text NOT NULL,
    key          text NOT NULL,
    value        jsonb NOT NULL,
    expires_at   timestamptz,
    ttl_minutes  int,
    PRIMARY KEY (prefix, key)
);

CREATE TABLE memory_vectors (
    prefix      text NOT NULL,
    key         text NOT NULL,
    field_name  text NOT NULL,
    embedding   vector(1536),
    PRIMARY KEY (prefix, key, field_name),
    FOREIGN KEY (prefix, key) REFERENCES memory_store(prefix, key) ON DELETE CASCADE
);
CREATE INDEX memory_vectors_hnsw_idx ON memory_vectors
    USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64);

CREATE TABLE agent_task (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    thread_id    uuid REFERENCES chat_thread(thread_id) ON DELETE CASCADE,
    kind         text NOT NULL,
    payload      jsonb NOT NULL,
    status       text NOT NULL DEFAULT 'ready' CHECK (status IN ('ready','running','done','retry','failed')),
    run_at       timestamptz NOT NULL DEFAULT now(),
    attempts     int NOT NULL DEFAULT 0,
    locked_until timestamptz,
    last_error   text
) WITH (fillfactor = 70);
CREATE INDEX agent_task_run_idx ON agent_task (status, run_at)
    WHERE status IN ('ready','retry');
