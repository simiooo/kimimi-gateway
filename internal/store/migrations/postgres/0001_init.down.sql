DROP TABLE IF EXISTS session_meta_ext;
--bun:split
DROP TABLE IF EXISTS project_meta;
--bun:split
DROP TABLE IF EXISTS idempotency_records;
--bun:split
DROP TABLE IF EXISTS delivery_lanes;
--bun:split
DROP INDEX IF EXISTS idx_outbox_prompts_lane;
--bun:split
DROP TABLE IF EXISTS outbox_prompts;
--bun:split
DROP TABLE IF EXISTS draft_updates;
--bun:split
DROP TABLE IF EXISTS draft_docs;
--bun:split
DROP TABLE IF EXISTS session_members;
--bun:split
DROP TABLE IF EXISTS session_acl;
--bun:split
DROP TABLE IF EXISTS project_members;
--bun:split
DROP TABLE IF EXISTS invite_codes;
--bun:split
DROP INDEX IF EXISTS idx_refresh_tokens_user_id;
--bun:split
DROP TABLE IF EXISTS refresh_tokens;
--bun:split
DROP TABLE IF EXISTS users;
