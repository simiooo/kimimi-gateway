CREATE TABLE IF NOT EXISTS draft_session_bindings (
    user_id TEXT NOT NULL,
    draft_ulid TEXT NOT NULL,
    idempotency_key TEXT,
    request_hash TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL,
    session_id TEXT,
    workspace_id TEXT,
    job_id TEXT NOT NULL,
    response_json TEXT,
    error_code INTEGER,
    error_msg TEXT,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (user_id, draft_ulid)
);
--bun:split
CREATE UNIQUE INDEX IF NOT EXISTS idx_draft_session_bindings_idem
    ON draft_session_bindings (user_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
--bun:split
CREATE INDEX IF NOT EXISTS idx_draft_session_bindings_state
    ON draft_session_bindings (state);
--bun:split
CREATE TABLE IF NOT EXISTS session_read_states (
    user_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    last_read_seq BIGINT NOT NULL DEFAULT 0,
    last_read_at_ms BIGINT NOT NULL,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (user_id, session_id)
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_session_read_states_session
    ON session_read_states (session_id);
--bun:split
CREATE TABLE IF NOT EXISTS fork_operations (
    user_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL DEFAULT '',
    source_session_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    turn_id TEXT,
    turn_index BIGINT,
    title TEXT,
    workspace_id TEXT,
    new_session_id TEXT,
    step TEXT NOT NULL,
    state TEXT NOT NULL,
    trimmed BOOLEAN NOT NULL DEFAULT false,
    seed_text TEXT,
    seed_applied BOOLEAN NOT NULL DEFAULT false,
    response_json TEXT,
    job_id TEXT NOT NULL,
    forked_from_turn_id TEXT,
    new_turn_id TEXT,
    driver_token TEXT,
    driver_until_ms BIGINT,
    error_code INTEGER,
    error_msg TEXT,
    last_error TEXT,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (user_id, idempotency_key)
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_fork_operations_state
    ON fork_operations (state);
--bun:split
CREATE INDEX IF NOT EXISTS idx_fork_operations_source
    ON fork_operations (source_session_id);
--bun:split
CREATE TABLE IF NOT EXISTS session_action_idempotency (
    user_id TEXT NOT NULL,
    idem_key TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    state TEXT NOT NULL,
    owner_token TEXT,
    response_json TEXT,
    error_code INTEGER,
    error_msg TEXT,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (user_id, idem_key)
);
--bun:split
CREATE TABLE IF NOT EXISTS side_chat_bindings (
    user_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    client_request_id TEXT NOT NULL,
    state TEXT NOT NULL,
    agent_id TEXT NOT NULL DEFAULT '',
    title TEXT,
    response_json TEXT,
    error_code INTEGER,
    error_msg TEXT,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (user_id, session_id, client_request_id)
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_side_chat_bindings_session
    ON side_chat_bindings (session_id);
--bun:split
CREATE TABLE IF NOT EXISTS session_gateway_flags (
    session_id TEXT PRIMARY KEY,
    archived_by_gateway BOOLEAN NOT NULL DEFAULT false,
    upstream_archived BOOLEAN NOT NULL DEFAULT false,
    preparing_fork BOOLEAN NOT NULL DEFAULT false,
    preparing_until_ms BIGINT NOT NULL DEFAULT 0,
    metadata_rev BIGINT NOT NULL DEFAULT 0,
    updated_at_ms BIGINT NOT NULL
);
