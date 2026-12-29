CREATE TABLE IF NOT EXISTS gateway_attachments (
    client_file_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    session_id TEXT,
    scope_key TEXT,
    file_name TEXT NOT NULL,
    custom_name TEXT,
    mime_type TEXT NOT NULL,
    kind TEXT NOT NULL,
    size INTEGER NOT NULL DEFAULT 0,
    expected_size INTEGER,
    sha256 TEXT,
    upload_state TEXT NOT NULL,
    upload_epoch INTEGER NOT NULL DEFAULT 1,
    upstream_file_id TEXT,
    upstream_url TEXT,
    expires_at_ms INTEGER,
    thumb_path TEXT,
    original_path TEXT NOT NULL,
    error_code INTEGER,
    error_msg TEXT,
    last_access_at_ms INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_attachments_user_state ON gateway_attachments (user_id, upload_state);
--bun:split
CREATE INDEX IF NOT EXISTS idx_attachments_expires_at ON gateway_attachments (expires_at_ms);
--bun:split
CREATE INDEX IF NOT EXISTS idx_attachments_state_updated ON gateway_attachments (upload_state, updated_at_ms);
--bun:split
CREATE INDEX IF NOT EXISTS idx_attachments_upstream_file_id ON gateway_attachments (upstream_file_id);
--bun:split
CREATE TABLE IF NOT EXISTS attachment_file_aliases (
    file_id TEXT PRIMARY KEY,
    client_file_id TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
--bun:split
CREATE INDEX IF NOT EXISTS idx_attachment_file_aliases_client ON attachment_file_aliases (client_file_id);
