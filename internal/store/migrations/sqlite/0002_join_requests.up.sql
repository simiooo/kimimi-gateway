CREATE TABLE IF NOT EXISTS join_requests (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    requester_user_id TEXT NOT NULL,
    requested_role TEXT NOT NULL DEFAULT 'viewer',
    message TEXT,
    status TEXT NOT NULL,
    decided_by_user_id TEXT,
    decided_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_join_requests_workspace_status ON join_requests (workspace_id, status);
--bun:split
CREATE UNIQUE INDEX IF NOT EXISTS idx_join_requests_pending_unique ON join_requests (workspace_id, requester_user_id) WHERE status = 'pending';
