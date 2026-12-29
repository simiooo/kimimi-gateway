CREATE TABLE IF NOT EXISTS recovery_records (
    recovery_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL DEFAULT 'main',
    failed_turn_id TEXT,
    signature TEXT NOT NULL,
    channel TEXT NOT NULL,
    state TEXT NOT NULL,
    upstream_prompt_id TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_recovery_records_session_created ON recovery_records (session_id, created_at_ms);
--bun:split
CREATE TABLE IF NOT EXISTS context_notes (
    note_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL DEFAULT '*',
    body TEXT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    delivery_count INTEGER NOT NULL DEFAULT 0,
    max_deliveries INTEGER NOT NULL DEFAULT 2,
    delivered_at_ms INTEGER,
    last_claim_token TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_context_notes_session_status ON context_notes (session_id, agent_id, status, created_at_ms);
--bun:split
CREATE INDEX IF NOT EXISTS idx_context_notes_status_delivered ON context_notes (status, delivered_at_ms);
