# Gateway 包所有权与目录规划（仅 CTO 修改/分配）

子代理工单只允许在自己分配到的目录写代码；未分配的新目录在开工前由 CTO 在此登记。公共装配（`cmd/kimi-gateway/**`、跨包 `internal/server/**` 或 `internal/gateway/**` 集成层）由 CTO 或指定装配工单负责。

| 目录 | 职责 | 当前/最近工单状态 |
| --- | --- | --- |
| `protocol/` | OpenAPI/WS schema 与生成模型、错误码常量 | 已冻结合入 main（修改需 CTO 契约工单） |
| `internal/config` | 配置加载/校验/默认值 | 已在 main |
| `internal/version` | 版本与协议版本常量 | 已在 main |
| `internal/tenancy` | L0-L3 三级 ACL 判定、目录路径白名单（纯领域） | 已在 main（GW-T1） |
| `internal/store` | Bun Store、SQL 迁移、ACL SQL、幂等表、outbox 表 | 已在 main（GW-S1） |
| `internal/jobs` | River client、ActiveUniqueStates、delivery_lanes 链式投递 | 已在 main（GW-S1）；Worker 完整投递逻辑在后续投递工单扩展至 `internal/delivery/` |
| `internal/auth` | JWT/Argon2id、邀请/bootstrap/配对/refresh、auth handlers | 已在 main（GW-A1） |
| `internal/upstream` | 上游 HTTP 客户端、分片 WS 池、下游订阅集合复用 | 已在 main（GW-U1） |
| `internal/collab` | Yjs DraftRoom 原子消费、草稿 CRDT 持久化、空闲卸载压缩、awareness/房间管理 | GW-C1 在途（`internal/collab`） |
| `internal/supervisor` | `kimi web` 进程托管、进程组启停/僵尸回收、探针、熔断、sd_notify | GW-P1 在途（`internal/supervisor`） |
| `internal/locks` | L1–L5 租约锁、字段乐观锁、队列软锁/rev、审批 L5 原子消费 | GW-L1 在途（`internal/locks`） |
| `internal/delivery` | Prompt 投递编排器：实现 `jobs.PromptDeliverer`，封装 outbox 三检查点、`upstream_prompt_id` 轮换、固定 body 重试、超时对账、41003 预入队重传、草稿失败/撤回/过期 CRDT 补偿与投递通知 | 待分配（目录 `internal/delivery`） |
| `internal/projects` | 项目列表投影/详情、多文件夹新建/加入/编辑/归档/恢复/注销/认领、成员 ACL、目录浏览代理与 `fs::suggest` 白名单代理、`fs::home` 过滤 | 待分配（`internal/projects`） |
| `internal/sessions` | 会话全生命周期/Profile/ACL/Fork/Undo/Queue/上下文导出等 | 已在 main（GW-SS1 已合入） |
| `internal/prompting` | `prompts:commit` 双 payload_source 编排、`prompts` 全范围停止 `:stop`、outbox 批量撤回、草稿箱列表 `/drafts`、CRDT 草稿补偿器、20s Staleness Sweeper | 已在 main（CTO 实现） |
| `internal/interactions` | 审批/问答列表与回复（L5 锁+上游代理+幂等收敛）与广播 | 已在 main（CTO 实现，`NewService` + `NewHandler`，广播统一接 `locks.Manager.OnInteractionDecided`） |
| `internal/attachments` | Gateway 附件流式上传/断点 `Upload-Offset`/sha256/单飞合并、River 转存上游 `/files`、过期重传、缩略图 `imaging`、配额与 TTL 清理 | 待分配（`internal/attachments`） |
| `internal/preview` | 预览路径黑名单（`.env`/私钥/密钥文件等）与路径白名单、PreviewManifest 签发（Office/CAD/PDF 预留返回不支持占位）、HMAC 短期 ticket（5min，绑定 realpath+GET scope）、Range/ETag/304 流式读取与大小/分块限制 | 待分配（`internal/preview`） |
| `internal/locks` 见上 |  |  |
| `internal/autorecover` | autoHealer 六道闸、`recovery_records` PK 抢占（可新增 DAO 表见迁移规则）、B-1 `:continue` 与 B-2 结构化 prompt 恢复、上下文超限 compact→continue 编排、`pending_context_notes` 原子领取与重投上限、`hook-relay` 客户端与受管 `config.toml` 标记块安装/卸载 | 待分配（`internal/autorecover`，也可含 `internal/hooks` 子目录） |
| `internal/sync` | 会话通道 `event_journal`（局部 `seq`+`epoch`+不透明游标+head_marker）、`sub.sync`/catchup/snapshot/digest、列表 `list_rev` 增量与 `/api/v1/sync/list`、`session_summary.updated` 投影（活动/审批/未读/子 agent 图标计数） | GW-SY1 在途（分支 `feat/sync`，迁移 `0006_sync`） |
| `internal/ws` 或 `internal/gatewayws` | 对手机端 WSS `/api/v1/ws` 服务 | 已在 main（CTO 实现，`NewHub`/`NewHTTPHandler`/`TaskForwardFromPool`；`SyncBridge` 适配 `internal/sync` 后在总装接线） |
| `internal/adminapi` | `/admin/*` 全接口 + `/jobs:query`/`jobs/{id}:cancel`/`:retry` + `/outbox/{prompt_id}` | 已在 main（CTO 实现；`Jobs()` 与 `Events()` 供 WS/其他异步任务共享上报 `job.updated` 与治理事件） |
| `internal/httpapi` 或 `cmd/kimi-gateway` | 根装配与代理白名单兜底：flock→Open→Migrate→River→handlers 挂载→优雅停机、`42212` 默认拒绝代理、`POST /sessions` 与 `:fork`/`:compact` 等 Gateway 接管路由优先级测试 | CTO 装配工单专用 |

## SQL 迁移编号规则（防并行分支迁移冲突）
- 并行工单**不要直接改 `internal/store/migrations/sqlite/0001_init.*` 和 `postgres/0001_init.*`**。
- 若工单确实需要新增业务表，在自己的包内通过 Bun 查询或自有的轻量建表 SQL 资源初始化（或由 CTO 统一追加编号迁移 `0002_*.sql`、`0003_*.sql`——编号由 CTO 在派单时指定）。为避免运行期裸 `CREATE TABLE` 违反 §19.2 生产显式迁移纪律，**推荐新表需求一律提给 CTO 统一加编号迁移文件**，或派单时给专属迁移号。本包最小依赖现有已建表 + 明确已获分配的迁移号。

### 已分配迁移编号（并行安全）
- `0002_join_requests` → `internal/projects`（GW-PJ1）
- `0003_autorecover` → `internal/autorecover`（GW-AR1）
- `0004_attachments` → `internal/attachments`（GW-AT1）
- `0005_sessions` → `internal/sessions`（GW-SS1，`fork_operations` / `draft_session_bindings` 等）
- `0006_sync` → `internal/sync`（GW-SY1，`event_journal` / `list_rev` / 已读游标服务端投影等）
规则：只允许新增指定编号的 `.up.sql`/`.down.sql` 新文件（成对 `sqlite/` 与 `postgres/`），严禁改 `0001_init.*` 或 `internal/store` 的 Go 代码；迁移测试须验证 `store.RunMigrations` 按编号顺序执行。

## CTO 保留目录（测试与装配）
- `internal/testutil/fauxllm`、`internal/testutil/kapharness`、`internal/e2e`：CTO/集成工单专用（真实 `kap-server` + 本地 faux LLM 隔离 E2E，严禁写真实用户配置或发外部付费调用）。
