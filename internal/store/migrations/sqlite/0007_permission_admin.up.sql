CREATE TABLE IF NOT EXISTS user_groups (
    group_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
)
--bun:split
CREATE UNIQUE INDEX IF NOT EXISTS idx_user_groups_name ON user_groups (name)
--bun:split
CREATE TABLE IF NOT EXISTS user_group_members (
    group_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (group_id, user_id)
)
--bun:split
CREATE INDEX IF NOT EXISTS idx_user_group_members_user ON user_group_members (user_id)
--bun:split
CREATE TABLE IF NOT EXISTS project_group_acl (
    workspace_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    role TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (workspace_id, group_id)
)
--bun:split
CREATE TABLE IF NOT EXISTS session_group_acl (
    session_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    role TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (session_id, group_id)
)
--bun:split
CREATE TABLE IF NOT EXISTS user_access_policies (
    user_id TEXT PRIMARY KEY,
    access_mode TEXT NOT NULL DEFAULT 'inherit',
    unclaimed_policy TEXT NOT NULL DEFAULT '',
    updated_at_ms INTEGER NOT NULL
)
--bun:split
CREATE TABLE IF NOT EXISTS instance_policy_kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
)
