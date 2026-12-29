CREATE TABLE IF NOT EXISTS sync_channels (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    epoch TEXT NOT NULL,
    current_seq INTEGER NOT NULL DEFAULT 0,
    last_turn_id TEXT NOT NULL DEFAULT '',
    min_retained_seq INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (session_id, agent_id)
);
--bun:split
CREATE TABLE IF NOT EXISTS event_journal (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    epoch TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (session_id, agent_id, seq)
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_event_journal_created
    ON event_journal (session_id, agent_id, created_at_ms);
--bun:split
CREATE TABLE IF NOT EXISTS list_changes (
    rev INTEGER PRIMARY KEY,
    entity TEXT NOT NULL,
    op TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL DEFAULT '',
    data_json TEXT NOT NULL DEFAULT '{}',
    tombstone BOOLEAN NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_list_changes_entity
    ON list_changes (entity, entity_id);
--bun:split
CREATE INDEX IF NOT EXISTS idx_list_changes_workspace
    ON list_changes (workspace_id);
--bun:split
CREATE TABLE IF NOT EXISTS list_rev_state (
    id INTEGER PRIMARY KEY,
    current_rev INTEGER NOT NULL DEFAULT 0
);
--bun:split
INSERT INTO list_rev_state (id, current_rev) VALUES (1, 0)
    ON CONFLICT (id) DO NOTHING;
