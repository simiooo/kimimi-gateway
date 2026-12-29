CREATE TABLE IF NOT EXISTS users (
    user_id TEXT PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    system_role TEXT NOT NULL,
    disabled BOOLEAN NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE TABLE IF NOT EXISTS refresh_tokens (
    token_hash TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    device_name TEXT,
    expires_at_ms INTEGER NOT NULL,
    revoked_at_ms INTEGER,
    replaced_by_hash TEXT,
    created_at_ms INTEGER NOT NULL
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_refresh_tokens_user_id ON refresh_tokens (user_id);
--bun:split
CREATE TABLE IF NOT EXISTS invite_codes (
    id TEXT PRIMARY KEY,
    code_hash TEXT NOT NULL UNIQUE,
    system_role TEXT NOT NULL,
    project_grants_json TEXT NOT NULL,
    max_uses INTEGER NOT NULL,
    used_count INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    created_by TEXT NOT NULL,
    revoked_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL
);
--bun:split
CREATE TABLE IF NOT EXISTS project_members (
    workspace_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    role TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (workspace_id, user_id)
);
--bun:split
CREATE TABLE IF NOT EXISTS session_acl (
    session_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE TABLE IF NOT EXISTS session_members (
    session_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    role TEXT NOT NULL,
    PRIMARY KEY (session_id, user_id)
);
--bun:split
CREATE TABLE IF NOT EXISTS draft_docs (
    room_key TEXT PRIMARY KEY,
    snapshot_blob BLOB NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE TABLE IF NOT EXISTS draft_updates (
    room_key TEXT NOT NULL,
    seq INTEGER NOT NULL,
    update_data BLOB NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (room_key, seq)
);
--bun:split
CREATE TABLE IF NOT EXISTS outbox_prompts (
    prompt_id TEXT PRIMARY KEY,
    upstream_prompt_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    draft_id TEXT,
    delivery_seq INTEGER NOT NULL,
    delivery_state TEXT NOT NULL,
    attachments_ready BOOLEAN NOT NULL,
    body_json TEXT NOT NULL,
    body_rev INTEGER NOT NULL,
    attempt_count INTEGER NOT NULL,
    intent_ttl_ms INTEGER NOT NULL,
    first_attempt_upstream_server_id TEXT,
    accepted_as TEXT,
    last_error_code INTEGER,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_outbox_prompts_lane ON outbox_prompts (session_id, agent_id, delivery_state, delivery_seq);
--bun:split
CREATE TABLE IF NOT EXISTS delivery_lanes (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    active_prompt_id TEXT,
    active_river_job_id INTEGER,
    PRIMARY KEY (session_id, agent_id)
);
--bun:split
CREATE TABLE IF NOT EXISTS idempotency_records (
    user_id TEXT NOT NULL,
    idem_key TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    owner_token TEXT,
    http_status INTEGER,
    response_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (user_id, idem_key)
);
--bun:split
CREATE TABLE IF NOT EXISTS project_meta (
    workspace_id TEXT PRIMARY KEY,
    archived BOOLEAN NOT NULL DEFAULT 0,
    custom_name TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE TABLE IF NOT EXISTS session_meta_ext (
    session_id TEXT PRIMARY KEY,
    parent_session_id TEXT,
    forked_from_turn_id TEXT,
    preparing_fork BOOLEAN NOT NULL DEFAULT 0,
    custom_json TEXT,
    updated_at_ms INTEGER NOT NULL
);
