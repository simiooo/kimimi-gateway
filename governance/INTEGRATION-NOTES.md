# 跨工单集成接线备忘（仅 CTO 维护）

## 1. `session_acl` 与会话工作区映射
`GW-S1` 的 `SQLACLStore.ResolveSessionWorkspace` 从 `session_acl.workspace_id` 读取映射；`tenancy.Resolver` 在只传 `SessionID` 时依赖它。
- 接线规则：Gateway 从上游同步到会话列表或收到 `session_event` 创建事件时，必须写入 `session_acl (session_id, workspace_id, mode='inherited', ...)`（`ON CONFLICT (session_id) DO NOTHING`），保证未单独设 ACL 的会话也能被正确解析所属项目。
- 上游会话索引缓存表（后续 `list_projection` 建表）若作为 `ResolveSessionWorkspace` 的首选来源，可在 `SQLACLStore` 增加 fallback 查询，但**找不到 workspace 时非 admin 一律 fail-closed**（绝不放行）。

## 2. `ACLStore.ProjectMembership` 的 `found` 语义
- `found=false` 仅当 `project_members` 中该 `workspace_id` 行数为 0（项目未被 Gateway 认领）；
- `found=true, role=RoleNone` 表示项目已认领但该用户不是成员（拒绝，不走 `unclaimed_policy`）。
后续成员删除/移除导致项目 0 成员的情况由 last-owner 保护禁止发生。

## 3. `internal/auth` 与 `store` 表结构联合验收
- `GW-S1` 拥有 SQL 迁移（`0001_init.up.sql`）：`users`、`refresh_tokens`、`invite_codes`、`project_members` 等；
- `GW-A1` 的 `BunAuthRepository`（若命名为其他名称以实际导出为准）自带测试用 DDL 测试过，**合并 `GW-A1` 后 CTO 必须补一条跨包集成测试**：用 `store.Open` + `store.RunMigrations` 真迁移建表后构造 `auth` 的 SQL Repository 跑一轮注册/登录/refresh 轮换/邀请核销，验证双方列名与类型（尤其 `project_grants_json`、`replaced_by_hash`、`disabled` 的 BOOLEAN 扫描）完全一致。
- `cmd/kimi-gateway/main.go` 的 `serve` 必须由 CTO 统一接线：`flock` `AcquireDataDirLock` → `store.Open` → `store.RunMigrations` → `EnsureBootstrap` → `NewRiverClient` + Worker + `Start` → `RecoverAllLanes` → chi 路由挂载 → 收到信号时按「先停 HTTP/WS 新流量 → 停 River 并 `<-Stopped()` → 停 supervisor 与上游 WS → 关 DB」优雅退出。

## 4. `GW-T1` 模块路径与旧分支合并
Gateway module path 已从 `github.com/simiooo/kimi-gateway` 改为 `github.com/simiooo/kimimi-gateway`；合并任何较早 worktree 分支后，若其代码含旧路径 import 统一 sed 替换为 `github.com/simiooo/kimimi-gateway`。

## 5. delivery 投递编排已合入后的接线与 Sweeper 补充
- `delivery.NewOrchestrator(s.Bun(), delivery.NewUpstreamAdapter(upstreamClient), cfg, opts...)` 实现 `jobs.PromptDeliverer`（传给 `jobs.PromptDeliveryWorker` 的 `Deliverer`）；`collab` 补偿器实现 `delivery.DraftCompensator`（按 reason 追加 CRDT 文本到个人/共享草稿末尾，绝不覆盖），`attachments` 实现 `delivery.AttachmentRefresher`/`AttachmentReuploader`。
- **20s Staleness Sweeper 兜底项**：① 对长期停留在 `withdraw_requested` 的 outbox 行调用 `Orchestrator.RequestCancel` 重试收敛；② `jobs.PromptDeliveryWorker.NextRetry` 或投递前检查若上游处于 `42901` 冷却（`BanGuard`）则把重试时间延到冷却结束（≥65s）而非 30s 内盲重撞封禁。

## 6. 真实 kap-server 2.11.0 实测协议事实（`KIMI_E2E=1` 已验证）
- 上游 WebSocket（`/api/v1/ws`）业务帧是**扁平 JSON**：顶层直接是 `type`（如 `item.started` / `item.delta` / `item.ended` / `turn.started` / `agent` / `context` / `queue` / `task.list` / `session`），字段平铺在顶层并附带 `session_id`、`agent_id`、`event_created_at`；`item.delta` 用 `{"type":"item.delta","turn_id":"...","item_id":"...","field":"text","delta":"<文本分片>"}`，**不是**嵌套在 `payload` 里，且单个 `delta` 是字符串分片（判定完整回复需跨帧拼接或看 `item.ended.item`）。
- 订阅后上游立刻推送全量初始状态帧（`task.list`、`agent`、`context`、`goal`、`todo`、`queue`、`turns` 等）。
- 上游 `POST /sessions/{sid}:fork` body schema 只有 `{title?, metadata?, turn_index?}`（`session.ts:106`），**无 `mode`/`turn_id`**；Gateway `fork_after`/`fork_to_edit` 必须先查 turns 把 `turn_id` 映射为 `turn_index`（`turn.started.turn` 里含 `turn_number` 字段），并剥离 `mode`/`turn_id`。
- 上游 `:undo` body 为 `{turn_id: string, agent_id?: string}`，响应 `{removed_turn_ids: []}`（`rest-session.ts:471`）；`:compact` body `{instruction?, prompt_id?}`（`prompt_id` 须匹配 `^[A-Za-z0-9_-]+$` 且 ≤128）；`:cancel` body `{agent_id?, include_background?}`；`:delete` body `{remove_worktree?, delete_branch?}`；`:takeover` body `{mode, request_id}`。
- 上游队列 `:move` 的 `queueMoveRequestSchema` 为 `before_prompt_id: z.string().min(1).optional()`：**移到队尾必须省略 `before_prompt_id` 字段，传 `""` 会被上游 400 校验拒绝**。
- 上游 `PUT /sessions/{session_id}/prompts/{prompt_id}` body `content` 是内容块数组 `[{"type":"text","text":"..."}]`，可选 `delivery: "queue"|"steer"`、`skills: [{name,path?,args?}]`。
- `kimi web` 启动时 stdout 会打印 `Kimi server: http://.../#token=<token>`，`kapharness.Logs()` 已对该片段脱敏；测试拉起 `kimi web` 必须同时设独立 `KIMI_CODE_HOME` 和独立 `HOME`（`internal/testutil/kapharness` 已封装，默认跳过 CI，本地用 `KIMI_E2E=1` 开启）。
