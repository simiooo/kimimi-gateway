# Kimi Code 移动端 / 平板端远程协同客户端 — 总体方案

> 版本：v1.5（2026-12-29，已完成五轮审计：第五轮引入 React StrictMode「双渲染/双副作用、挂载→卸载→重挂载、外部资源析构」审计模型，并实机跑通 `yjs_dart@1.1.15` ↔ `reearth/ygo@v1.67.0` 的 V1 Update、SyncStep1/2 与 Awareness 双向互通测试，以及 LCS 最少移动算法的 2 万组随机排列验证；修正了 `yjs_dart` 包名/入口与 4 参数 update 监听器静默吞错、未预建根类型导致 YMap 类型崩溃、River `JobSnooze(100ms)` 立即置回 available 造成热旋与 `UniqueOpts` 默认含 completed 吞重投、上游 `promptAttempts` 内存易失与 `aborted:true` 结果缓存、PUT `intake.signal` 不监听 HTTP 断连、`:undo` 删除目标轮及之后所有轮次、快照压缩删除水位竞态、`fork_to_edit`/compact 非幂等重放等高危问题，详见 §22.17）
> 协议依据：`MoonshotAI/kimi-code` 源码（本地已拉取到 `reference/kimi-code`，commit `5f67e3f3ba5a73cbdce719a3a2c26456d4b48a00`，2026-12-29；与本机已安装 `@moonshot-ai/kimi-code` 2.11.0 对齐调研）；交互与架构理念参考 `reference/pi`（`earendil-works/pi`）。

## 文档导航与单一事实来源约定

本文已做全量一致性修订。若不同章节的描述粒度不同，以以下**各专题的权威定义章节**为准（其余章节只做引用）：

- 阅读顺序建议：先读 **§1（上游协议事实）→ §2（总体架构）→ §3（自研边界）**，再按功能查 §4–§8，工程与排期查 §9–§12，扩展专题查 §15–§22。
- 跨章专题速查表：

| 专题 | 权威定义章节 | 速查要点 |
| --- | --- | --- |
| 多 Host 与三级租户 | §2.3、§8.1、§15 | 用户/项目/会话三级 ACL；客户端持久 `host_id` 隔离（不用上游 `server_id`） |
| 增量同步与断线恢复 | §4.1、§20.2 | 线上只传不透明 `cursor` + `head_marker`；内部按通道局部 `seq` + `epoch` |
| 弱网重试与常态化同步 | §4.4 | 幂等分级矩阵、42901 冷却 65s、30s `sync.digest` 对账 |
| 细粒度锁 | §5、§21.1 | L0–L5 锁体系；队列批量重排走 `queue:order`（§21.1，最少 move 算法已修正为 LCS 最优解） |
| StrictMode 双执行/竞态/资源析构与 CRDT 互通 | **§22.17**（第五轮） | 幂等键生命周期、句柄级幂等 dispose、上游订阅集合复用、River 链式投递与去重状态、`yjs_dart` 五条实测铁律 |
| 输入框草稿与协同 | **§6.4、§6.5**（结构）、§6.3/§6.2 | 本地三元组主键 `(host_id, owner_user_key, scope_key)`；统一 `Y.Doc` 五共享类型 |
| 会话详情 UI、状态、折叠 | §7.1–§7.5 | 官方 KimiTokens、Thinking/Tool/ActivityRun/TurnFold 折叠 |
| 顶栏权限按钮、Options、上下文 | §7.3 | 权限 `full-access` 图标含义、Options 六项、上下文 Ring 与 BottomSheet |
| 引用资料侧边栏与未来扩展 | §7.6 | MD/图片/源码首版；Office/CAD 接口预留不开发 |
| 里程碑与测试 | §11、§12 | M0–M4 排期与验收；§15–§21 各章附专项测试 |

全文章节目录：**§1** 协议调研｜**§2** 总体架构｜**§3** 自研边界｜**§4** 同步与弱网｜**§5** 细粒度锁｜**§6** 输入框协同与持久化｜**§7** 会话详情交互｜**§8** 权限管理｜**§9** Flutter 工程｜**§10** 协议模型生成｜**§11** 测试｜**§12** 里程碑｜**§13** 开放决策｜**§14** 源码索引｜**§15** 多 Host 管理｜**§16** Gateway Go 选型/托管/自愈/诊断｜**§17** 列表图标、多会话并发与 River 异步库｜**§18** 永不崩溃与错误回喂 LLM｜**§19** Bun ORM 与换库｜**§20** Pi 架构借鉴｜**§21** 队列排序与过期消息治理｜**§22** 系统级契约与工程基座补充（目录结构、路由与透传白名单、协议总索引与错误码、管理员初始化、本地 DB 升级保护、反代与容量配额、三方版本兼容、隐私与推送边界；**§22.17** 为 StrictMode 双执行/竞态/资源析构专项审计与跨语言 CRDT 实机验证结论）。

---

## 1. Kimi CLI 远程协议调研结论

### 1.1 官方三种远程/集成形态

| 形态 | 入口命令 / 包 | 通道与协议 | 鉴权 | 多用户/多租户适配结论 |
| --- | --- | --- | --- | --- |
| 本地 Web / 守护服务（`kap-server`） | `kimi web`（`packages/kap-server`） | HTTP REST `/api/v1/*` + WebSocket `/api/v1/ws`，协议版本常量 `KIMI_AGENT_PROTOCOL_VERSION = '1.0.0'` | Bearer Token（持久 token 或启动临时 token）；WS 用子协议 `kimi-code.bearer.<token>` | **作为核心底座直接复用**。功能最全、协议开放（源码 MIT），但本身只有单一 token，无用户身份/ACL/协同锁 |
| 官方远程控制（Remote Control） | `kimi rc` / `kimi web --remote-control`（`packages/remote-control`） | 本地 loopback `kap-server` + 出站 WSS 到官方私有中转 `code-rc.kimi.com`（管理通道 `/v1/remote/create`、HTTP 隧道 `/v1/remote/http`、WS 流桥 `/v1/remote/stream/:streamId`） | 浏览器端 Kimi OAuth Cookie，要求与宿主同一 Kimi 账号 | **不适合作为本产品主通道**：限同一账号、需付费会员、约 3 台设备上限、单机单实例、中转服务端闭源且面向浏览器网页。仅可作为后续可选的单人公网接入兼容项 |
| ACP / klient | `kimi acp`（`packages/acp-server`）/ `@moonshot-ai/klient` | ACP 为 stdio JSON-RPC，面向编辑器插件；`klient` 是进程内/IPC 的 TypeScript facade | 本地进程信任 | 不适合多客户端并发网络接入，不采用 |

旧仓库 `MoonshotAI/kimi-cli`（Python）已归档，不纳入调研。

### 1.2 `kap-server` REST 约定

- 响应包络：`{ code: number, msg: string, data: T, request_id: string }`。`code === 0` 表示成功；错误时 HTTP 状态码与 `code` 同时返回。
- 动作后缀解析（`action-suffix.ts`）：按最后一个 `:` 拆分 `<id>` 与 `<action>`，因此路径形如 `POST /api/v1/sessions/{id}:archive`、`POST /api/v1/sessions/{id}/prompts/{prompt_id}:abort`。客户端拼路径时保留字面量 `:`。
- 部分集合级 RPC 用双冒号路径（如 `/prompts::steer`、`/fs::browse`、`/workspace/fs::search`、`/sessions::import`）。
- 常用路由清单（均在 `/api/v1` 前缀下）：

| 领域 | 方法与路径 | 说明 |
| --- | --- | --- |
| 元信息/健康 | `GET /healthz`、`GET /meta` | `meta` 含 `server_version`、`serverId`、实验开关等；协议常量 `1.0.0` |
| 模型目录 | `GET /models`（列表；动作后缀如刷新走 `POST /models/{tail}`，非 GET） | 模型能力、`support_efforts`、`default_effort`、`off_effort`、`adaptive_thinking` |
| 配置 | `GET /config`（只读）、`POST /config`（修改，Gateway 不对普通客户端开放）、`GET /auth`、`GET /oauth/userinfo` | 宿主配置与账号摘要（上游修改配置是 **POST 不是 PUT**，源码路由表核实；写操作在 Gateway 代理层禁透传） |
| 工作区（项目） | `GET/POST /workspaces` | 创建支持 `root`、`name`、`additional_dirs`（≤64）、`idempotency_key` |
| 工作区编辑 | `PATCH /workspaces/{id}` | `{name?, additional_dirs?}`，`additional_dirs` 为**全量替换** |
| 主目录切换 | `POST /workspaces/{id}/primary` | body `{path}`；错误 `40941 WORKSPACE_PRIMARY_IMMUTABLE` |
| 工作区注销 | `DELETE /workspaces/{id}` | 仅取消登记，**不删除磁盘文件** |
| 信任管理 | `GET/POST /workspaces/{id}/trust`、`POST /workspaces/{id}/untrust` | 项目级 MCP/配置信任（未信任报 `40946 PROJECT_UNTRUSTED`） |
| 目录浏览 | `GET /fs::browse?path=`、`GET /fs::home`、`POST /fs::mkdir` | `browse` 返回 `path, parent, entries[{name,path,is_dir:true}]`；`home` 返回 `{home, recent_roots}` |
| 目录与文件补全搜索 | `POST /fs::suggest`（**mention 首选**，body `{roots: string[] (1–32 个绝对目录), query, limit (≤200 默认50), stream: false, ...}`）、`POST /workspace/fs::suggest`（body `{workspace: id或路径, query, stream: false}`）、`POST /workspace/fs::list`、`POST /workspace/fs::search`（body 带 `workspace`/`query`） | `fs:suggest` 系列是文件/目录**路径模糊补全**（返回 `score`/`match_positions`）；`POST /fs::suggest` 无需 workspace 注册或 session 存在、支持多 root（首 root 结果相对路径，其余绝对路径，自动去重），**特别适合未建会话的新建草稿 mention**；**必须传 `stream: false`** 走 JSON 包络（传 true 上游走 hijack 流式输出）！注意内容全文检索是 `fs:grep`（不是 `fs:search`） |
| 会话列表 | `GET /sessions` | 过滤：`workspace_id`、`archived`/`archived_only`/`include_archive`、`has_prompt`、`busy`、`activity`、`updated_after`、`updated_before`、`query`、`sort`、`view=by_workspace`；分页：`page_token` / `before_id` / `after_id`；错误 `40922 PAGE_TOKEN_MISMATCH` |
| 会话创建 | `POST /sessions` | `{workspace_id | workspace_root, title?, metadata?, agent_config?{model,thinking,profile,...}, worktree?, hidden?}`（**无 idempotency_key**） |
| 会话详情/编辑 | `GET /sessions/{session_id}`、`POST /sessions/{session_id}/profile`（**上游没有 `GET /sessions/{id}/profile` 路由**，已用脚本全量提取上游路由表核实） | **`GET` 返回的 `data` 是 session 字段平铺**（含 `session_access`），不是 `{session: ...}` 包装；`POST /profile` body `{title?, metadata?, agent_config?}` 返回 `{session, agent}`；`agent_config` 含 `model, thinking, permission_mode, plan_mode, swarm_mode, tower_mode, goal_objective, goal_control` |
| 会话导出与批量归档 | `POST /sessions/{session_id}/export`（**是 POST 不是 GET**；body `{}` 或 `{web_log?: string (≤256KiB), desktop?: bool}`，返回 `Content-Type: application/zip` 二进制流）；`POST /sessions::archive` 与 `POST /sessions::restore`（**上游原生批量动作仅有这两种**，body `{ids: [...]}` ≤5000 唯一 id，逐项结果） | 导出 zip 与原生批量归档/恢复（删除会话无原生批量接口，批量删除由 Gateway Job 逐个执行并汇总结果） |
| 会话动作 | `POST /sessions/{id}:<action>` | `fork`（body `{title?, metadata?, turn_index?}`，返回新 `sessionSchema`）、`compact, undo, cancel, wait, continue, btw`（返回 `{agent_id}`，创建侧聊 agent）、`predict-prompt, restore, archive, delete, reload, takeover` |
| 会话警告 | `GET /sessions/{session_id}/warnings` | 会话环境/目录告警（`sessionWarningsResponseSchema`） |
| 界面偏好（置顶） | `GET/PATCH /ui-preferences`、`POST /ui-preferences:action` | `:action` 当前仅支持动作 `import`（`store.import` 批量导入偏好，body `{values, client_id?}`）。PATCH body `{ops: [{op: set|unset|add|remove|set_field|unset_field, key, value?, field?}], client_id?}`；返回 `{revision, changed}`；键常量 `UI_PREFERENCE_KEYS`：`sidebar.pinned_sessions`（merge `'set'`）、`sidebar.pinned_workspaces`、`sidebar.pinned_order` 等；上游通过 WS 全局 `type:'ui_preferences'` 帧（`{changed}`）实时广播给其他连接 |
| 上下文占用摘要 | `GET /sessions/{sid}/context/summary?agent_id=` | `agent_id` 可选（缺省 `main`）；返回 `{session_id, agent_id, captured_at, model?, tokens:{used, max?}, groups:[{role, count, tokens}]}` |
| 上下文条目列表 | `GET /sessions/{sid}/context/items?agent_id=&role=&offset=&limit=` | `limit` 1–500；返回 `{summary, tools:[ContextItemSummary], items:[ContextItemSummary], total, has_more}`；每项含 `id, role, segment?('thinking'|'reply'|'tool_call'), name?, sequence?, preview, tokens, has_media` |
| 上下文条目详情 | `GET /sessions/{sid}/context/items/{item_id}?agent_id=` | 返回 `{id, role, segment?, name?, sequence?, tokens, has_media, parts:[{kind:'text'|'think'|'definition'|'function'|'media', text?, name?, tokens?, data?}], raw}` |
| Prompt 提交 | `PUT /sessions/{id}/prompts/{prompt_id}` | body `{content, delivery?: 'queue'|'steer', skills?, metadata?, disabled_tools?}`；**客户端生成 `prompt_id`（ULID）天然幂等**，服务端有 `promptAttempts` 去重 |
| Prompt 列表 | `GET /sessions/{id}/prompts` | 返回 `{active, queued}` |
| 插队 / 中止 | `POST /sessions/{id}/steer`（`delivery: steer`）、`POST /sessions/{id}/prompts::steer`、`POST /sessions/{id}/prompts/{prompt_id}:abort` | `prompts::steer` body `{prompt_ids}` 可把已排队 prompt 插入当前 turn |
| 队列排序/删除 | `POST /sessions/{id}/agents/{agent_id}/queue/{prompt_id}:move`（`before_prompt_id`）、`:abort` | 队列项移动与撤销 |
| 子 agent 对话分页 | `GET /sessions/{sid}/agents/{agent_id}/turns?before_ordinal=&page_size=` | 一页 oldest-first，≤1MiB 或 `page_size`；用于历史/已结束子 agent 分页加载 |
| 子 agent 关闭（btw） | `POST /sessions/{sid}/agents/{agent_id}:close` | 关闭侧聊 agent，错误 `40939 AGENT_NOT_CLOSABLE` |
| 审批与问答 | `GET /sessions/{id}/interactions`、`POST /sessions/{id}/interactions/{interaction_id}` | approval body `{kind:'approval', decision:'approved'|'rejected'|'cancelled', scope?:'session', feedback?, selected_label?}`；question body `{kind:'question', answers}` 或 `{dismissed:true}` |
| 文件上传/下载/删除 | `POST /files`（multipart `file` 字段，可选 `name`、`expires_in_sec`）、`GET /files/{file_id}`（支持 Range/ETag）、`DELETE /files/{file_id}` | 元数据含 `expires_at`，过期错误 `41003 FILE_EXPIRED` |
| 会话媒体读取 | `GET /sessions/{sid}/media/{file_id}` | 历史消息内图片/媒体展示 |
| 会话文件系统 | `POST /sessions/{sid}/fs:<action>`（注意 `FS_TAIL_PREFIX = 'fs:'` **单冒号**，如 `/fs:read`、`/fs:stat`、**`/fs:stat_many`（一次批量查最多 1000 路径，用于恢复草稿时批量体检 mention 路径，见 §6.5(G)）**、`/fs:diff`）、`GET /sessions/{sid}/fs/{relPath}:download` | `fs:read` body `{path, offset=0, length=1048576 (≤10485760 即10MiB), encoding: 'auto'|'utf-8'|'base64', allow_external_symlinks?}`，返回 `{path, content, encoding:'utf-8'|'base64', size, truncated, etag, mime, language_id?, line_count?, is_binary}`；下载支持 Range/ETag(304)/MIME |
| 宿主绝对路径读文件 | `GET /fs::content?path=<绝对路径>`（PUT 写文件需 `revision` sha256 CAS） | 返回原始字节流（`guessMime` 类型），支持 `Range`(206) 与 `If-None-Match`(304)；**Gateway 代理时必须做白名单收敛**（见 §7.6 安全边界） |
| 会话文件历史（轮次快照） | `GET /sessions/{sid}/file-history/changes?turn_number=`、`GET /sessions/{sid}/file-history/content?turn_number=&path=&phase=start\|end` | `changes` 返回 `{path, status: 'added'|'modified'|'deleted', additions, deletions, binary?, oversize?}`；`content` 返回 `{content: {version, content?, binary?} | null}`，可用于查看某轮修改前/后版本 |
| 技能 | `GET /sessions/{sid}/skills`、`GET /workspaces/{wid}/skills`、`GET /skills` | slash skill 列表（`name, path, description` 等） |

### 1.3 `kap-server` WebSocket 协议（`/api/v1/ws`）

**上行控制帧（仅订阅与任务控制，业务写操作走 REST）：**
- `subscribe` / `unsubscribe`：`{type, request_id, session_id, agent_ids?}`。`agent_ids` 缺省为 `['main']`。
- `task.watch` / `task.unwatch` / `task.stop` / `task.background`：`task.watch` 支持 `since_offset` 与 `tail_bytes`（默认尾 32KB，最大 1MB）增量拉子任务输出。
- `pong`：回复服务端 `ping`。服务端每 10s 发 `ping`，约 20s 无任何入站消息关闭连接（1001）；官方 Web 客户端 25s 无活动主动判 stale 重连。

**下行帧与同步语义：**
- `response`：`{type:'response', request_id, code, msg?}`，`code===0` 成功（如 `40401` 会话不存在、`40930` 版本过低）。
- `session_event`：全局广播事件（所有连接可收），带 `event_created_at`，如 `event.session.created`、会话元信息更新、`SessionAccessChanged`、模型目录刷新等 —— **多会话列表实时刷新靠它 + REST 定期对账**。
- `interaction`：`kind: 'approval' | 'question'`，`status: 'pending' | 'ended'`，`outcome`（`approved/rejected/cancelled/answered/dismissed`）。无序号，每次成功 `subscribe` 后重发 pending 快照。
- 每个已订阅 agent 的全量状态帧（收到即整体替换本地副本）：
  - `agent`：`status('idle'|'running'|'ended')`、`compacting`、`compacting_started_at`、`pending_compaction{prompt_id,instruction}`、`model`、`thinking`、`permission_mode`、`plan_mode`、`swarm_mode`、`tower_mode`、`profile_revision`。
  - `context`：`context_tokens` / `max_context_tokens`（250ms 节流）。
  - `goal`：`goal?: {objective, status: active|paused|blocked|complete, completion_criterion?, turns_used, tokens_used, wall_clock_ms}`。
  - `todo`：`items[{title,status}]`。
  - `queue`：`inputs[queuedInput]` + `canceled_prompt_ids`（`queuedInput` 含 `prompt_id, content, skills, steer?: 'checking'|'refused', created_at, client_metadata`）。
  - `task.list`（开始接收某 agent 时下发该 agent 当前任务列表）与 `task`（单任务全量：`kind: 'shell'|'subagent'|'other'`、`status: running|ended`、`outcome: completed|failed|timed_out|killed|lost`、`phase: working|suspended`、`detached`、`description`、`child_agent_id`、`swarm_index`、`result_summary`、`error`、`model`、`thinking`、`started_at/ended_at`）。
- 对话增量/页帧：
  - `turns`：订阅或重连后下发最近 10 轮一页（`CONVERSATION_PAGE_TURNS = 10`）+ `has_more`。
  - `turn`（header 替换，`turn_id`/`ordinal` 定位，保留已有 `items`）、`turn.updated`（按 `step` 更新或改 `retry`）。
  - `item`（`item.started` / `item.ended` 全量 upsert）、`item.updated`（`set` 浅合并）、`item.delta`（向 `field` 追加字符串，`field` 枚举精确为 `'text' | 'input_text' | 'output'`：`assistant_message` 与 `reasoning` 都追加到 `text` 字段，工具参数流追加 `input_text`，工具输出流追加 `output`，见 `conversation.ts` `itemDeltaFieldSchema` 与 `appendDelta`）、`item.removed`（请求重试重启 step 时移除未完成 item）、`turns.removed`（undo 后移除）。

**WS 三个关键坑（直接决定我们的同步层设计）：**
1. **没有事件 seq 或游标重放**：但服务端订阅同步时会先把后续事件放进 `attachment.pending` 缓冲，发完 `turns` 页后再按序转发（见 `sessionEventBroadcaster.ts` `sendPage`），所以「订阅 → 等 `turns` 页 → 消费后续帧」天然有序。手机端若自己直连断线重连，只能整页重置，无法只补增量。
2. **非 main 的 agent 帧只发给订阅了该 `agent_id` 的连接**（`sendAgentFrame` 检查 `agents.get(agentId)`）。**子 agent 状态判定的重要源码事实（第四轮审计核实 `agentState.ts:67`、`sessionAgentFeed.ts:244`、`getOrRestoreAgent.ts`）**：`readAgentState` 按 loop 是否在跑只返回 `'running'` 或 `'idle'`（平时不返回 `'ended'`；`status:'ended'` 仅在 agent 真正关闭注销 `close(unloaded=false)` 时发出；仍在元数据注册的非 main agent 卸载时发的是 **`'idle'`**）。且对已结束/卸载的子 agent 重新 `subscribe` 时，上游 `getOrRestoreAgent` 会从元数据**重新拉起该 agent 句柄并下发历史 `turns` 页**，此时 `agent` 状态帧也是 `'idle'` 而非 `'ended'`！因此**子任务的运行/完成状态必须以 `task` 帧（`status`/`phase`/`outcome`）和对应派发 `tool_call` item 是否结束为权威**，绝不能拿 `agent.status == 'idle'` 当「已完成」或隐藏停止按钮（详见 §7.4 与 §22.16(C)）。另外子 agent 列表的 `task.list` 只发 `tasks.list(true)`（运行任务集），历史已结束子 agent 还需从主对话 `Agent`/`Task` 工具调用 item（含 `agent_refs`、`task_id`）与结果合并补全。
3. **服务端有背压与 16ms/64 帧微批发送**：手机端本地 reducer 也应做 30–50ms 节流合并后再触发 UI 更新（参考官方 `useConversations.ts` 的 `markDirty` 50ms flush）。

### 1.4 官方锁、并发与草稿边界

- **跨进程会话锁（`ISessionLockService`）**：基于磁盘的进程级排他锁，防 TUI 与 `kap-server` 同时写同一 session 目录。线上体现为 `session.session_access = {writable, holder:{pid,hostname,client_identity,client_display_name,started_at}}`、WS `SessionAccessChanged` 事件、占用错误 `40931 SESSION_OCCUPIED`。接管接口 `POST /sessions/{id}:takeover`（返回 `taken_over` 与 `status: accepted|already_writable|declined|...`，拒绝时可能带 `background_tasks` 和 `holder`）。
- **进程内并发**：同一 `kap-server` 内多个客户端可同时订阅同一会话并收到广播；并发 prompt 由 `IAgentLoopService` 排队/合并执行。**没有用户身份、没有用户级操作锁、没有版本号 CAS**（除 prompt 幂等、interaction 原子消费、文件 ETag/哈希 `41201 FS_CONTENT_CHANGED`）。
- **审批并发**：上游保证首个有效响应生效，后到者收到 `40902 INTERACTION_ENDED` 或 `41001 APPROVAL_EXPIRED` / `41002 QUESTION_EXPIRED`。
- **草稿**：官方明确只存在浏览器本地（文档与源码均未提供服务端草稿同步 API），多人共享草稿、跨设备草稿、在线 presence 均需自建。
- **项目归档**：官方 `Workspace` schema 无 `archived` 字段（只有 Session 有 `archive`/`restore`），项目归档需在我们的协同层实现软归档。
- **Mention / 附件 wire 编码（`apps/desktop/src/renderer/editor/model/wireCodec.ts` 与 `attachmentsToContent.ts` / `mappers.ts`）**：
  - 文件/文件夹 mention：`[label](path)`（folder 末尾补 `/`，可带 `:行号`，空格路径用 `<...>` 包裹），最终文本里就是这段 Markdown 链接，agent 能识别路径。
  - 技能 mention：`[name](kimi-code://skill/<urlencoded name>?path=<...>)`；显式激活技能用 prompt body 的 `skills: [{name, path?, args?}]`。
  - 图片 content 块：`{type:'image', source:{kind:'file', file_id}}`；文件块：`{type:'file', file_id, name, media_type, size}`（`file_id` 与 `path` 二选一）。编辑器内的附件占位链接形如 `[name](kimi-code-composer://attachments/<attId>)`，提交时替换/剥离并组装 content 数组 —— Flutter 直接以结构化列表维护附件，提交时按上述 wire schema 组装即可。

---

## 2. 总体架构：三层协同架构

```
                       ┌────────── 双向多对多拓扑（详见 §15） ──────────┐

 方向 A：多个客户端连同一个远程 CLI（多人协同）          方向 B：一个客户端管理多个远程 CLI（多 Host）
  手机 A / 平板 B / 同事手机 ──► Gateway 1                  同一台手机/平板 ──┬──► Host 1: Gateway1 + kap-server1（家里电脑）
  （各自登录自己的 user_id，共享会话/锁/草稿）               （客户端持久保存并切换） ├──► Host 2: Gateway2 + kap-server2（公司工作站）
                                                         │               └──► Host 3: 直连裸 kap-server3（无 Gateway，局域网直连降级模式）

 单组连接的内部结构：

┌─────────────────────────────┐   WSS + HTTPS (TLS, JWT)   ┌────────────────────────────────────┐
│ Flutter App (iOS / Android) │ ◄────────────────────────► │ 协同网关 Gateway（自研，部署在宿主侧） │
│ 手机单栏 / 平板双栏          │   REST 命令 + WS 事件/协同  │  (Go 静态单二进制 / systemd 托管)      │
│ HostClientScope(host_id)    │                            └─────────────────┬──────────────────┘
└─────────────────────────────┘                                                 │ loopback HTTP/WS
                                                                                │ Bearer token 保密
                                                                                ▼
                                                           ┌────────────────────────────────────┐
                                                           │ 官方 kimi web (kap-server, 127.0.0.1)│
                                                           │ agent loop / 模型 / 工具 / 会话持久化 │
                                                           └────────────────────────────────────┘
```

### 2.1 为什么必须自建协同网关（Sidecar），而不是 Flutter 直连 kap-server

1. 多用户诉求：官方 kap-server 是单 token 信任域，知道 token 的人就能执行任意 shell 和读所有文件，无法满足用户/项目/会话三级租户隔离。
2. 公网连接：官方 `kimi rc` 中转限同账号、付费、~3 设备；直连 `kimi web --host 0.0.0.0` 无公网穿透、无 TLS、无细粒度限流与用户审计。Gateway 统一对外提供 WSS + HTTPS。
3. 移动端增量同步与弱网恢复：上游 WS 无游标，手机每次断线重连整页拉取浪费流量且闪动；Gateway 常驻连接上游，缓存事件日志并提供 `seq` 增量补发。
4. 协同能力缺失项：细粒度操作锁、字段级版本乐观锁、审批并发协调、共享草稿 CRDT、在线 presence、草稿跨设备同步、项目软归档、附件防过期重传，全部集中在 Gateway 实现。
5. 零侵入官方 CLI：不 fork、不改 `kap-server` 代码，宿主升级 CLI 只需跑契约测试验证 schema 兼容（自建协议用 OpenAPI 契约校验；上游帧在 Gateway 内按需解析关键字段，其余 `json.RawMessage` 透传）。

### 2.2 Gateway 技术选型与模块（Golang）

- 语言与产物：**Go 1.24+**（满足 `reearth/ygo` ≥1.23 的要求），`CGO_ENABLED=0` 编译出**纯静态单二进制**（无 glibc 依赖，Linux amd64/arm64 直接交叉编译分发，scp 上传即可运行）。完整选型与理由见 §16.1。
- 核心库组合：路由 `go-chi/chi/v5`（或标准库 `net/http` 方法路由）；WebSocket `coder/websocket`（支持子协议 `kimi-code.bearer.` 与上下文取消）；数据库访问 **Bun ORM（`uptrace/bun`）+ `modernc.org/sqlite`（经 `sqliteshim` 纯 Go 无 CGO 驱动，WAL）+ Store Repository 接口隔离**，默认 SQLite，预留切换 **PostgreSQL**（`pgdialect`）能力（见 §19）；CRDT **`reearth/ygo`**（纯 Go 的 Yjs 实现，V1/V2 与 Awareness 和 Flutter `yjs_dart` 二进制互通）；JWT `golang-jwt/jwt/v5` + Argon2id；并发合并 `golang.org/x/sync/singleflight`；日志标准库 `log/slog` + `lumberjack`；指标 `prometheus/client_golang`；自研 Gateway↔App 协议以 **OpenAPI 3.1** 为单一事实来源，`oapi-codegen` 生成 Go 服务端骨架。
- 存储：默认 SQLite（WAL 模式，写连接池单写者模型），文件在 Gateway 数据目录（默认 `~/.kimi-gateway/gateway.db`）；配置切到 PostgreSQL 时使用多连接池（见 §19）。业务表（迁移 DDL 在 `migrations/sqlite` 与 `migrations/postgres` 按方言分开维护），含表：`users`、`devices`、`sessions_auth`、`project_acl`、`session_acl`、`project_meta`（含 `archived` 软归档标记）、`event_journal`、`sync_state`、`draft_docs`（Yjs 二进制状态 + 增量 update 日志）、`outbox_prompts`（幂等发送记录）、`side_chats`、`user_preferences`、`audit_logs`、`supervisor_state`（子进程 pid/端口/重启计数/退避状态持久化）、`governance_events`（治理事件时间线）。
- Go 包结构与模块划分（放在 `gateway/` Go module 内）：
  - `internal/auth/`：用户注册（管理员邀请制）/登录、JWT access(15min) + refresh(30d, 轮换)、设备绑定与扫码配对。
  - `internal/tenancy/`：用户/项目/会话三级 ACL 解析与中间件（见 §3）。
  - `internal/upstream/`：到本地 kap-server 的 REST client（`net/http.Client` 自定义 `Transport` 连接池）与常驻 WS 连接（带自动重连、`pong` 回复、指数退避）。
  - `internal/hub/`：会话订阅复用中心。一个上游 WS 连接订阅活跃 session 的 `main` + 已知子 agent_ids；子 agent 发现后动态补发 `subscribe`；按引用计数空闲退订；**每下游连接独立有界出站队列做舱壁隔离**（见 §16.2）。
  - `internal/sync/`：事件规范化、`epoch`/`seq` 分配、journal 落盘、快照构建与增量追赶（见 §4）。
  - `internal/locks/`：租约锁 + 字段版本表 + `singleflight` 单飞互斥（见 §5）。
  - `internal/collab/`：基于 `ygo` 的 Yjs 房间管理、Sync/Awareness 消息处理、viewer 只读写光标权限控制、草稿原子消费事务（见 §6.2 与 §16.1 的 ygo 并发规则）。
  - `internal/media/`：附件暂存与持久化、缩略图生成（纯 Go `disintegration/imaging`，无需 CGO/libvips；视频抽帧可选调外部 `ffmpeg`）、上游 file_id 生命周期管理与临期重传。
  - `internal/supervisor/`：**`kimi web` 子进程托管与进程自愈**（spawn/adopt、进程组信号、三探针、退避熔断、stdout/stderr 管道读取，见 §16.4/§16.5）。
  - `internal/admin/`：**管理诊断平面**（连接台账、按需诊断流、Prometheus 指标、健康探针、诊断包导出、`sd_notify` 看门狗，见 §16.2/§16.3）。
  - `internal/proxy/`：REST 命令路由（校验 ACL + 加锁后转 kap-server REST 调用）与鉴权媒体流代理（支持 Range/ETag）。

### 2.3 三级「租户」落地模型

用户说的「用户租户、项目租户、会话租户」在本方案中落地为三级资源隔离与权限作用域：

| 层级 | 标识与归属 | 角色 / 权限模型 | 数据隔离体现 |
| --- | --- | --- | --- |
| 用户租户（User Scope） | `user_id`（系统内账号；关联宿主名/头像/主题色） | 系统角色：`admin`（可管用户、宿主、全局策略）、`member`（普通用户）。每个用户有独立设备列表、个人偏好、个人草稿命名空间 | 用户只能看到自己有权限的项目/会话；个人草稿、个人收藏夹互不可见；操作审计记录到具体 `user_id` |
| 项目租户（Project Scope） | 映射上游 `workspace_id` + Gateway `project_id`（1:1 对应宿主 workspace） | 项目成员角色：`owner`（改 ACL、归档、注销项目、改设置）、`editor`（新建/编辑会话、发消息、改模式、处理审批、编辑项目目录）、`viewer`（查看会话流与文件预览，默认不可发消息/审批，可被单独授权某会话 editor）。未加入项目的用户在列表中不可见该项目（公开项目可配 `discoverable` 供搜索申请加入） | Gateway 拦截一切携带 `workspace_id` 或 `session_id` 的请求与 WS 推送，按 ACL 过滤；上游返回的全局 `session_event` 也按项目 ACL 裁剪后再下发 |
| 会话租户（Session Scope） | `session_id`（上游会话 ID）；新建草稿期用 `draft_id`（ULID）先行隔离 | 继承所属项目 ACL 为默认；支持会话级覆盖：`visibility: inherited | members`（仅会话成员可见），`session_members[{user_id, role: viewer|editor}]`（例如项目 viewer 可在某会话被提升为 editor） | 会话级成员表、会话级共享草稿房间权限、会话级操作锁持有者身份均按 `user_id` 判定 |

---

## 3. 哪些复用官方、哪些必须自己实现（边界总表）

| 能力域 | 直接复用 kap-server（不重写） | 我们需要自己实现（Gateway / Flutter） |
| --- | --- | --- |
| 用户与三级租户 | 无（上游只有单 token） | **全部自研**：用户账号体系、JWT、项目/会话 ACL、成员邀请与角色管理、权限拦截与事件过滤 |
| 项目新建 / 加入 | `POST /workspaces`（含 `idempotency_key`） | 「新建」与「加入已有目录」在产品上都是注册/关联 workspace：新建可调 `/fs::mkdir` 先建空目录再注册；「加入」分为①关联宿主已有文件夹 ②申请加入别人 ACL 中的项目（Gateway 发加入申请给 owner 审批） |
| 项目查看 / 编辑 | `GET /workspaces`、`PATCH /workspaces/{id}`（`name` + `additional_dirs`）、`POST /workspaces/{id}/primary`、`/trust` | 项目聚合详情（成员数、活跃会话数、分支信息聚合）；变更 `root` 的交互（见下方注意点） |
| 项目多文件夹选择 | `GET /fs::browse`、`GET /fs::home`、`POST /fs::mkdir`；`additional_dirs`（≤64） | Flutter 目标宿主目录选择器 UI（面包屑、搜索过滤、最近使用 `recent_roots`、多选列表、路径合法性错误展示）；本地草稿态多选编辑后一次性 `PATCH` 保存 |
| 项目归档 | 无官方字段 | **自研软归档**：Gateway `project_meta.archived` + `archived_at`；归档项目默认隐藏、禁止新建会话与发送消息（或仅 owner 可操作恢复），不删上游文件；同时提供「移除登记」调官方 `DELETE /workspaces/{id}`（危险二次确认，文案明确不删磁盘文件） |
| 项目主目录 `root` 编辑 | `/primary` 切换主路径（受 `40941` 约束） | 联调验证 `/primary` 是否允许切到 `additional_dirs` 之外的新路径；若不允许，对「修改主目录到全新路径」提供「以新目录创建/关联 workspace 并迁移会话归属指引」的明确交互，不静默失败 |
| 会话列表 / 新建 / 编辑 / 删除 / 归档 / 置顶 / 分叉 / 侧聊 / **活动状态图标** | `GET /sessions`（分页/搜索/`updated_after` 增量）、`POST /sessions`、`POST /sessions/{id}/profile`（title/metadata）、`:archive`、`:restore`、`:delete`、`:fork`、`:btw`（创建侧聊 agent 返回 `{agent_id}`）、`/agents/{aid}:close`（关闭侧聊）、`/ui-preferences`（`sidebar.pinned_sessions` 置顶，WS `ui_preferences` 广播） | Options BottomSheet 与顶栏权限按钮 UI 严格对齐官方移动端（§7.3）；置顶列表的 Gateway ACL 过滤；侧聊只读定位提示、多侧聊标签管理、Gateway `side_chats` 表跨设备/多人发现侧聊、关闭前 `:cancel` 清理；**列表活动图标与项目聚合角标**（Gateway `list_projection` 摘要订阅，未打开会话也实时更新 running/待授权状态，见 §17.1）；多会话并发与异步任务模型见 §17.2–§17.4 | Options BottomSheet 与顶栏权限按钮 UI 严格对齐官方移动端（§7.3）；置顶列表的 Gateway ACL 过滤（防共享 `ui-preferences.json` 泄露他人私有会话 id）；侧聊只读定位提示、多侧聊标签管理、Gateway `side_chats` 表跨设备/多人发现侧聊、关闭前 `:cancel` 清理 |
| 会话流式对话渲染与状态处理 | `turns` / `turn` / `turn.updated`(含 `retry`) / `item` / `item.updated` / `item.delta`(`text`/`input_text`/`output`) / `item.removed` / `notice` + REST `turns` 分页 | 严格对齐官方 `core/conversation/reducer.ts` 的 Dart reducer；思考块/工具卡/ActivityRun/TurnFold 全部具备不展开折叠模式；对话状态（思考中/工具阶段/审批等待/重试倒计时/压缩中/失败/中断/后台运行）全流式处理与官方一致 UI（见 §7.2） |
| 图片与附件 | `POST /files`、`GET /files/{id}`、`DELETE /files/{id}`、content 块 schema | 上传队列与断点/失败重传、编辑裁剪涂鸦、缩略图网格、大图缩放预览；**Gateway 持久原件 + 临期自动重传**防 `41003`；Gateway 鉴权代理缓存 |
| Mention / Commands | `/workspace/fs::search`、`/fs::suggest`、`/skills` 系列接口、`wireCodec` 字符串协议 | `@` 触发面板（文件/文件夹/技能/会话四类 mention）、输入框高亮区间映射、内置 slash 命令路由（映射到 profile/action API，而不是把 `/compact` 当普通文本发出去）、技能模糊/拼音匹配与 `skills` 字段组装 |
| 压缩 compact 与上下文占用查看 | `POST /sessions/{id}:compact`、WS `agent.compacting` / `pending_compaction`、WS `context` 帧（`context_tokens`/`max_context_tokens`）、`GET /context/summary`、`GET /context/items`、`GET /context/items/{id}`、`GET /config`（`loopControl`） | Composer 工具栏右侧常驻 ContextRing 圆环（16–20dp，`r=7, stroke=2.5`，-90° 起顺时针圆头弧）+ 百分比；上下文 BottomSheet（分段色条 + Free 空间 + 45° 斜纹自动压缩缓冲带、8 类角色构成列表与色板、条目明细分页与单条 `parts` 详情下钻、底部「压缩上下文 / 已预约压缩可取消(走 `:abort` pending.prompt_id) / 正在压缩」三态按钮）；预约压缩取消幂等处理 `40402` |
| Goal / Plan | `goal_objective` / `goal_control`（profile）、WS `goal` 帧、`plan_mode`、Plan 审批 interaction | Goal 卡片（目标、完成判据、轮数/token/耗时、active/paused/blocked/complete 状态）+ 暂停/恢复/取消/编辑按钮；Plan 模式开关 + Plan 审批卡（渲染 plan markdown、批准/拒绝/修改意见） |
| 会话停止 | `:cancel`（`agent_id`、`include_background`）、`:abort` prompt | 运行中发送键变停止键；长按/菜单可选「停止全部含后台任务」；乐观停止态与权威 `agent`/`turn` 帧收敛 |
| Swarm 管理 | `swarm_mode`、`task` / `task.list` 帧（含 `child_agent_id`、`swarm_index`）、`task.watch`（`since_offset` 增量输出）、`task.stop`、`:cancel`（带 `agent_id`）、WS 按 `agent_ids` 订阅 | 子 agent 清单合并器（`task` + 历史 Agent/Task 工具 item）、Swarm 卡片 UI（借鉴 Claude Code/Codex 的任务卡：名称、状态点、`phase`/`outcome`、当前活动单行摘要、耗时、模型标签）、详情页（订阅 `child_agent_id` 展示完整对话 + 只读横幅 + 底部停止按钮）、停止编排（先 `task.stop` 再兜底 `:cancel {agent_id, include_background:true}`，对 `40904`/`40406` 幂等成功处理） |
| 模型 / 思考等级 | `GET /models`（`support_efforts` 等）、`POST /profile` `agent_config.model/thinking` | 底部选择器 Sheet（按 provider 分组、当前模型高亮、effort 档位动态生成）、字段级乐观锁、运行中切换确认提示与 `40113/40413/40901` 处理 |
| 权限管理 | 审批 `interactions` API、会话 `permission_mode`（`manual`/`yolo`/`auto`） | 审批卡片（参数/diff 预览、风险级别、批准/会话内放行/拒绝带反馈/过期倒计时）、并发审批原子收敛（见 §5）、权限模式切换 UI（文案对齐：manual=每次询问、yolo=常规自动但风险仍问、auto=全自动仅 Plan 审阅）+ 模式提升二次确认 |
| 消息排队与插队 | `delivery: queue/steer`、`prompts::steer`、queue `:move`/`:abort`、WS `queue` 帧 | 队列面板 UI（active 卡 + 拖拽 `ReorderableListView` + 插队按钮 + 删除）、拖拽软锁 + `queueRev` 乐观并发、发送时选「排队/插队」分段按钮 |
| 在线状态与共享输入框 | 无 | **全部自研**（Yjs CRDT + Awareness，见 §6） |
| 细粒度锁 | 跨进程文件锁 `session_access` + `takeover`（直接透传） | 会话 mutation 租约锁、队列软锁与版本 CAS、profile 字段级乐观锁、审批单飞锁（见 §5） |
| 增量同步与离线缓存 | `updated_after`/`page_token`、`GET .../turns` 分页 | `epoch`+`seq` journal 追赶协议、列表 `rev` 增量 + tombstone、本地 `drift` 缓存与离线只读、本地 outbox 待发队列（见 §4） |

---

## 4. 数据同步与弱网连接恢复方案

### 4.1 增量同步模型：Revision Cursor + Delta Journal + Snapshot（Linear / Replicache 风格）

不选 PowerSync / ElectricSQL / WatermelonDB 同步引擎的原因：它们都要求 Postgres 逻辑复制或特定后端表结构，而这里的核心数据是 `kap-server` 进程内的 turn/item 事件流与 agent 状态机。采用移动端验证成熟的 **「游标 + 增量日志 + 快照回退」自研同步协议**，本地存储统一用 `drift`（SQLite，支持 Stream 响应式查询）。

#### （A）会话内对话与状态同步

- Gateway 为每个 `(session_id, agent_id)` 维护同步通道：
  - `epoch`（ULID/随机串）：上游 WS 发生重连、会话触发 `:reload`、或 Gateway 重启时递增/更换（因为上游无游标，重连期间上游内部发生了什么无法逐条证明，必须换 epoch 触发客户端校验式刷新）。
  - `seq`（单调递增整数）：Gateway 从上游收到任何属于该 `(session, agent)` 的帧（以及 Gateway 本地衍生的 presence 之外的可持久事件）时分配。
- 处理流水线：上游帧 → Gateway 规范化（保留原始 `type` 与 `payload`）→ 分配 `seq` → 写入 `event_journal`（每通道保留最近如 5000 条或 2 小时，超窗修剪）→ 推送给已订阅的在线客户端。
- 客户端请求订阅：`sub.sync {session_id, agent_id, cursor?}`（协议对外升级为**不透明游标 `cursor` 字符串 + `head_marker` 头校验**，内部仍由 `epoch` 与通道局部 `seq` 编码，客户端只原样存储回传不解析；规则与 `head_marker` 语义见 §20.2(B)，与下述机制完全兼容）。
  - （说明：线上协议里客户端只传不透明 `cursor` 字符串（见 §20.2(B)），Gateway 收到后内部将其解码为 `epoch` 与该通道局部 `seq`，下面 `known_epoch`/`last_seq` 均指 `cursor` 解码后的内部值，不作为独立 JSON 字段出现在报文里。）
  - 情况 1（可增量）：`cursor` 解码出的 `epoch == 当前 epoch` 且其 `seq >= journal_oldest_seq - 1` → Gateway 回 `sync.ready{mode:'delta'}` 并补发 `(seq, current_seq]` 事件及最新 `head_marker`。客户端按 `seq` 严格连续应用（发现跳号立即触发情况 2 快照），幂等 upsert 本地库并保存最新 `cursor` 与 `head_marker`。
  - 情况 2（需快照）：首次订阅、epoch 不一致、游标过旧或检测到跳号 → Gateway 回 `sync.ready{mode:'snapshot'}` 并开始推送原子快照包：
    1. Gateway 记录当前 `watermark_seq`（此刻起新到事件继续发，客户端先缓存于 `pendingQueue`）。
    2. 拉取/复用上游最新 `turns` 页（必要时向 REST `GET .../turns` 拉最近 20–30 轮保证体验）+ 该 agent 最新 `agent/context/goal/todo/queue` 快照 + `task.list`。
    3. 下发 `sync.snapshot{epoch, base_seq: watermark_seq, turns, has_more, states}`。
    4. 客户端在单个 SQLite 事务内「替换最近 N 轮区间 + 写入各状态表」，然后丢弃 `seq <= base_seq` 的事件，按序应用缓存中 `seq > base_seq` 的事件，最后进入 `live`。
  - 客户端上翻历史：直接调 Gateway 代理的 `GET /sessions/{sid}/agents/{aid}/turns?before_ordinal=...` 向前 prepend，带 `has_more` 控制加载更多；`turns.removed`（undo）按 `turn_id` 删除本地记录。
- 子 agent 订阅策略：主会话页默认订阅 `main`；Swarm 面板开启时追加订阅活跃子 agent 的 `task`/`agent` 摘要（或在主 agent 连接里通过 Gateway 聚合下发子 agent 轻量卡片状态，减少手机端订阅数 —— **推荐 Gateway 直接给手机下发聚合好的 `swarm.summary` 投影**，手机点进某子 agent 详情时再单独 `sub.sync` 该 `child_agent_id`，退出详情即退订，极大节省弱网流量）。

#### （B）项目列表 / 会话列表 / 成员列表同步

- Gateway 维护全局单调 `list_rev`（或按用户视图版本）与投影表 `project_view`、`session_view`（合并上游 session 元数据 + `session_access` + `pending_interaction` + Gateway 软归档/ACL/草稿标识）。
- 更新来源：
  1. 实时：上游 WS 全局 `session_event`（创建、元信息变更、归档/删除、锁变化等）。
  2. 兜底对账：Gateway 每 15–30s（有活跃客户端时）调用 `GET /sessions?updated_after=<last_poll_iso>&page_size=100` 与 `GET /workspaces` 对账一次，弥补上游偶发未广播的事件；对账发现消失项标记 tombstone。
  3. 活跃会话详情轮询兜底：对 `busy` 会话或 `takeover` 状态低频校验。
- 客户端增量拉取：`GET /sync/list?since_rev=<rev>` 返回 `{changes: [{entity, op: upsert|delete, rev}], next_rev, reset_required}`。`since_rev` 过旧（超出 journal 窗口）返回 `reset_required: true`，客户端清空本地对应投影表后分页全量拉取。

### 4.2 弱网与连接恢复

- 双 WebSocket 职责拆分（手机端只需维护**一条**到 Gateway 的 WSS）：
  1. 业务事件流（同步通知、快照/增量帧、`session_event` 投影、interaction、swarm 摘要）。
  2. 协同流（Yjs Sync 二进制消息、Awareness、锁心跳、编辑状态）。可以在同一 WSS 上分逻辑通道（`channel: 'sync' | 'collab'` 信封或二进制帧首字节区分），避免多 socket 耗电。
- 心跳与超时：手机↔Gateway 应用层 `ping` 每 15s，25s 未收到任何帧判定 stale 主动断开重连；同时监听系统网络切换（`connectivity_plus`）与 App 生命周期（`AppLifecycleState.resumed`）：回前台立即发 ping 探测，2s 未响应或 socket closed 立即重连并重放 `sub.sync` 并携带本地已保存的不透明 `cursor`（§20.2）。
- 退避策略：初始 500ms，指数翻倍上限 30s，加 ±20% 随机抖动；连续失败 10 次后降为 60s 慢速重试并展示「点击立即重连」按钮。 Gateway 与上游 kap-server 之间同样自动重连，上游断开期间向手机下发 `upstream_status: degraded`，提示「宿主 CLI 连接中断，正在恢复，任务可能仍在后台执行」。
- 离线体验：
  - 本地 `drift` 已有数据（项目列表、会话列表、已加载对话、子 agent 详情、草稿与附件）全部可离线查看，顶部黄色细条「离线模式 · 内容可能不是最新」。
  - 离线时写的草稿正常保存在本地 Yjs Doc；恢复网络后走 Yjs Sync Step1/2 自动合并，**不会整段覆盖别人写的内容**。
  - 离线点发送：默认进入本地待发队列（气泡显示「待发送 · 等待网络」，右侧有取消按钮），恢复网络后按序提交；用户也可设置离线禁止排队避免误发。

### 4.3 幂等与错误/重试矩阵

- 消息发送幂等：`prompt_id` 由客户端生成 ULID（业务主键，永不因重试改变），走 `PUT /sessions/{sid}/prompts/{upstream_prompt_id}`；Gateway 维护持久 `outbox_prompts(prompt_id PRIMARY KEY, upstream_prompt_id, draft_id, session_id, body_json, body_rev, delivery_seq, delivery_state, ...)`。超时/502/网络断开重试**必须复用同一 `upstream_prompt_id` 与同一 `body_json` 固定字节**。注意（第五轮源码核实）：上游 `promptAttempts` 只是 kap-server 进程内存 Map（每会话 settled 超过 256 条驱逐最旧 settled、进程重启即清空），只能作防重加速层；真正防重权威是 Gateway 持久 `outbox_prompts` + 不确定结果重试前查询 `GET /prompts` 与最新 turns 对账（见 §22.17(D)）。
- 新建会话幂等：上游 `POST /sessions` **没有** `idempotency_key`。Gateway 侧以 `draft_id` 建唯一约束：首次创建在事务中写入 `draft_id → session_id` 占位行（状态 `creating`），并发/重试请求若发现同 `draft_id` 记录则等待首个请求结果或直接返回已创建的 `session_id`，杜绝新建会话重试产生双胞胎会话。
- 文件上传幂等与过期：Gateway 以客户端生成的 `client_file_id`（ULID）去重上传记录；**同一 `client_file_id` 的并发上传请求在 Gateway 用单飞锁串行合并**（第二个并发 `PUT` 等待首个结果或返回当前 `upload_state`，绝不同时写同一临时文件），`Upload-Offset` 断点写入用数据库乐观 CAS 校验当前偏移。`file_id` 过期处理严格分两个阶段（消除「重传换新 `file_id`」与「重试固定 body 字节否则 40927」的冲突）：① **首次 PUT 之前（预检阶段）**：检查 `expires_at`（≤5 分钟视为临期）或已知失效则先用 Gateway 本地原件重传换新 `file_id`，**全部附件解析完毕后一次性序列化生成固定 `body_json` 存入 outbox**；② **首次 PUT 已发出之后**：若上游明确同步返回 `41003`/`40407`（源码确认文件物化 `materializeToSession` 在 `enqueued()` 之前，此阶段失败上游会删除 `promptAttempts` 记录），可在投递单飞锁内重传原件、原子更新该 outbox 行的 `body_json`（`body_rev+1`）后重投，**仅限这一情形允许改 body**；若是超时、连接重置、502/503/504 等**结果未知**错误，**绝对禁止改 body 或换 `file_id`**，只能用固定 `body_json` 字节重试并对账（见 §22.17(D)）。
- 统一错误处理（Gateway 保留上游 `code` 与 `request_id`，映射为 `GatewayError {code, message, retryable, details}`）：

| 错误码 / 场景 | 含义 | 客户端与 Gateway 处理策略 |
| --- | --- | --- |
| 网络超时 / 断连 / 502 / 503 / 504 | 传输层或宿主不可达 | GET 请求自动重试 3 次（0.5s/1.5s/4s + jitter）；PUT prompt 用同 `prompt_id` 重试；其他写请求先进 outbox 或提示重试 |
| Gateway `401` token 失效 | access token 过期 | 单飞刷新 refresh token（并发请求共享同一个刷新 Future），成功后自动重放原请求一次；失败跳登录 |
| `40001 VALIDATION_FAILED` | 参数不合法 | 不重试，展示字段级错误（表单红字 / 输入框提示） |
| `40110–40113` | 认证或模型未配置 | 引导到宿主账号/模型配置说明页；会话提示模型不可用并提供一键切换模型入口 |
| `40401` / `40402` / `40404` | 会话/prompt/interaction 不存在 | **特殊分支（源码核实）**：`GET /sessions/{id}` 返回 `40401` 且 `msg` 含 `recoverable cwd`（`session ... has no recoverable cwd`）时，表示会话仍在索引里但工作目录暂不可达（如外接盘未挂载/目录被改名）——**绝不从列表删除会话**，改走 §20.6 的目录失效处理（可只读查看历史/修复目录）；真正的不存在 `40401` 才从本地列表移除并 toast「内容已不存在（可能已被他人删除）」；`HOST_UNAVAILABLE 50005` 子机暂不可达同样保留列表项仅提示离线 |
| `40407 FILE_NOT_FOUND` / `41003 FILE_EXPIRED` | 文件丢失或过期（上游明确 4xx 拒绝） | 仅在确认非超时、属于 `enqueued` 前明确拒绝时：Gateway 用本地原件重传、锁内更新 `body_json`（`body_rev+1`）后重试（最多 2 次）；本地也无原件则提示重新选择附件 |
| `40901 SESSION_BUSY` | 会话正忙 | 引导使用「排队发送」或「插队」选项，不作为红色错误弹窗 |
| `40902 INTERACTION_ENDED` / `41001` / `41002` | 审批/问题已被处理或过期 | 幂等收敛：刷新该 interaction 状态，卡片显示「已由 XXX 处理」或「已过期」，不弹错误 toast 惊吓用户 |
| `40910 COMPACTION_UNABLE` / `40911 SESSION_UNDO_UNAVAILABLE` | 当前无法压缩/撤销 | 展示上游原因（如正在压缩、无可撤销 turn），按钮恢复可用 |
| `40913–40920` | Goal 冲突（已存在/不存在/状态非法/不可恢复/超长等） | 映射为友好文案；`GOAL_ALREADY_EXISTS` 时自动刷新 `goal` 卡片引导先取消旧目标 |
| `40922 PAGE_TOKEN_MISMATCH` | 列表分页游标失效 | 清空分页游标重新拉第一页，不报错给用户 |
| `40930 WIRE_VERSION_TOO_LOW` | 上游 wire 版本过低 | 提示升级 CLI 或触发 `:reload`；Gateway 启动时校验 `GET /meta` |
| `40931 SESSION_OCCUPIED` / `session_access.writable=false` | 跨进程锁被 TUI 或其他实例持有 | 顶部横幅展示 `holder.client_display_name` / `pid`；提供「只读围观」与「请求接管」（`:takeover` 确认框展示后台任务风险） |
| `40932 SESSION_STALE` | 会话句柄陈旧 | Gateway 自动执行 `:reload`（或恢复会话）后重试原请求一次（参考源码 `reloadOnStale` 模式） |
| `40911 SESSION_UNDO_UNAVAILABLE` | 无法撤销（`details.reason`: `empty`/`compaction_boundary`/`insufficient`） | 提示「无可撤销内容」或「紧邻压缩边界不可跨越撤销」；在 §20.4 `fork_to_edit` 流程中作为预期降级处理（`trimmed: false` 并保留原文草稿），不中断分叉 |
| `40941 WORKSPACE_PRIMARY_IMMUTABLE` / `40946 PROJECT_UNTRUSTED` | 主目录不可改 / 项目未信任 | 主目录编辑给出替代流程；未信任弹出「信任此项目以加载项目级配置/MCP」确认调 `/trust` |
| `41201 FS_CONTENT_CHANGED` | 文件被外部修改（乐观并发） | 文件查看/编辑器场景提示重新加载，不盲目覆盖 |
| `429` / 审批 `expires_at` 超时 | 限流或超时 | 审批按钮禁用倒计时结束态；其他限流指数退避 |

---

### 4.4 弱网常态化重试与持续数据同步策略（把重试做成有边界的底层能力）

用户提问「移动端经常处于弱网环境，数据同步与网络请求的重试是否应该常态化？」。**结论：应该常态化 —— 重试与恢复必须是系统内建、默认开启、后台自动完成的基础能力，而不是靠用户手动刷新才能用的补丁。但「常态化」绝不等于「无差别自动重试」，必须是「按幂等性分级 + 有总时间预算 + 指数退避加 Full Jitter + 自适应网络质量 + 静默恢复不轰炸 UI」的常态化。**

#### （A）为什么弱网下「无脑自动重试」反而危险（源码依据）

上游 `kap-server` 的 `packages/kap-server/src/middleware/rateLimit.ts` 实现了一个硬性的鉴权失败封禁器（`createAuthFailureLimiter`）：
- 默认参数：`maxFailures = 10`、窗口 `windowMs = 60_000`（60 秒）、封禁 `banMs = 60_000`（60 秒）。
- 触发后返回 HTTP **429** 且包络 `code = 42901`（`AUTH_RATE_LIMIT_CODE`），把来源 IP 封禁 60 秒（`isBanned` 在 `bannedUntil` 前一律拒绝）。

**在弱网多客户端场景下的连锁灾难**：如果某台手机的 token 失效了还在后台每 1–2 秒自动重试，或者同一个家庭/公司 WiFi（NAT 后共享同一出口 IP）下几台手机同时重试失败请求，不到 10 次就会触发封禁，导致**该 IP 下所有设备 60 秒内全部不可用**；如果重试循环还在继续，封禁期一结束又立刻触发新一轮封禁。因此：
1. **401 类鉴权失败永不自动重试原凭据**（只允许 Gateway refresh token 单飞成功后重放 1 次）。
2. **触发 `42901` 立即按封禁窗口冷却**：客户端与 Gateway 一旦收到 `429` 且 `code == 42901`，对该 host 的所有请求**立即停止发送至少 65 秒**（65–70s 带随机抖动，确保跨过 60s 封禁期），期间 UI 显示「宿主认证保护中，约 X 秒恢复」倒计时，不继续向封禁端口发包。
3. Gateway 自身对外的登录接口做限流时，**优先按「用户名/账号维度」做渐进退避**，而不是简单封共享 IP，防止一个用户输错密码连累同 WiFi 其他人。

#### （B）请求分级重试矩阵（常态化的精确边界）

判断一个请求能否自动重试，只看三点：**是否有幂等保证**、**错误是否属于瞬时错误**、**超时后能否先读状态核对结果**。

| 请求类别 | 典型接口 | 自动重试策略（常态化开启） | 超过重试预算后的行为 |
| --- | --- | --- | --- |
| **纯幂等读**（GET/只读 RPC） | `GET /sessions`、`GET /workspaces`、`GET .../turns` 分页、`context/summary`、`fs:read`、`fs:stat`、`POST /workspace/fs::search`（只读搜索，无写副作用） | 遇到「网络连接失败/超时/502/503/504/408」自动重试：在 **总预算 15s** 内最多 3 次尝试（Full Jitter 退避见下） | 用户在等当前屏数据 → 显示局部内联「加载失败 · 点击重试」（已有缓存则保留缓存+顶部黄条）；后台预取/非可见页请求 → **直接静默放弃**，不弹任何提示 |
| **有强幂等键保护的写** | `PUT /sessions/{sid}/prompts/{prompt_id}`（同 `prompt_id` + 固定 body 字节）、`POST /workspaces`（带 `idempotency_key`）、Gateway 封装带 `draft_ulid`/`Idempotency-Key` 的创建与发送、带固定 `client_file_id` 的附件上传 | **客户端↔Gateway 段**：若失败在连接建立/发送前或超时未知，带同一 `Idempotency-Key` / `prompt_id` 自动重试最多 3 次（短退避 0.5s/1.5s/3s + jitter）。**Gateway↔上游段及长耗时投递**：统一交给 Gateway **River 持久队列**按退避策略长期重试（不占手机 HTTP 连接，手机断网也能继续投） | 手机 HTTP 层 3 次未拿到回执 ≠ 发送失败：若已拿到 `202` 说明 Gateway 已受理；若 3 次都没连上 Gateway → 消息留在客户端本地 outbox（气泡显示「等待网络发送」），等 WS/网络恢复后由客户端自动重投，不报错打断用户 |
| **带版本/冲突语义的写（结果未知时禁止盲发）** | `POST /profile`（改名/模型/thinking/权限模式）、`PATCH /workspaces/{id}`（改 `additional_dirs`）、队列 `:move` | **超时后「先读后写核对」（Read-before-Write Reconcile）**：发生超时/断网时不直接重发旧 body，先 `GET` 拉取最新状态 —— 若最新状态已等于目标值则视为成功收敛；若未变则基于最新版本号（L3/L4 乐观锁字段）重新构造请求重发 **1 次**；若已被他人改成别的值 → 停止重试按冲突提示用户 | 冲突时 UI 内联提示「已被他人修改/顺序已更新」，刷新最新状态，不自动反复覆盖 |
| **绝不盲目自动重试的写** | `:undo`（撤销）、`:delete`（删会话）、`takeover`（接管）、审批不同决定的回复 | 不做定时器自动重试。仅做「结果核实」：例如删除会话超时 → `GET /sessions/{id}` 若 404 则视为删除成功收敛；审批回复超时 → `GET /interactions` 查该 interaction 是否已被同一 outcome 处理 | 未能确认终态时给局部状态标与「手动重试/刷新查看」按钮，由人点击触发 |

**错误码与 HTTP 状态统一判定表（客户端与 Gateway 共用这套语义）**：
- 可自动重试：连接异常（`SocketException`、连接被重置 `connection reset`、临时 DNS 失败）、`sendTimeout/receiveTimeout/connectionTimeout`、HTTP `502/503/504`、`408`、HTTP `429`（非 `42901` 时读取 `Retry-After` 响应头，有则按该秒数退避，无则按 5s/10s/20s 拉长退避）。
- 特殊自愈重试（只允许执行 1 次特定修复后重试）：`40922 PAGE_TOKEN_MISMATCH`（丢弃旧 `page_token` 重新拉第 1 页）、`40932 SESSION_STALE`（Gateway 先调恢复/`:reload` 再重发一次）、上游 `401` 但 Gateway 本地 token 文件刚轮换（Gateway 重读 `server.token` 后重试一次，见 §16.4）。
- 绝不自动重试：`40001` 参数校验错、`40006` 目录重复、`403` 权限/ACL 拒绝、`40401/40402/40404` 资源不存在、`40902` 交互已结束、`41001/41002` 审批/问题过期、`40927` prompt ID 冲突、`41307` 请求体过大。

#### （C）网络质量自适应（弱网不只是「通/断」，更是「慢、抖、高丢包」）

1. 链路质量评估器（客户端按 `host_id` 维护 `LinkQualityMonitor`）：
   - 基于最近 60s 或 50 次请求的 RTT 滑动中位数、EWMA 平均 RTT、请求超时率、WS 重连频次，自动把当前链路分为三档（不只信 `connectivity_plus` 的 `wifi` 枚举 —— **连着 WiFi 但断外网/路由器假死的「假 WiFi」很常见**，一切以实测请求和心跳往返为准）：
     - `good`：RTT 中位数 < 200ms 且超时率 < 2%
     - `degraded`：RTT 中位数 200–600ms 或超时率 2%–10%
     - `poor`：RTT 中位数 > 600ms 或超时率 > 10%
2. 随档位动态调整的参数：
   - 超时时间（避免超时设太短在弱网反复自找重试）：HTTP 连接超时 `good` 5s / `degraded` 8s / `poor` 12s；首块数据接收超时相应放宽到 15s/20s/25s。
   - `item.delta` 合并窗口与首字优先（兼顾弱网吞吐和即时体感）：
     - 合并窗口随档位调整：`good` 24ms / `degraded` 60ms / `poor` 120ms（弱网下把 token 合成更少的大包，减少 TCP 小包数量与重传放大）。
     - **首 token 立即 flush 规则**：当某个 `item` 开始产生文本（`item.started` 后的第一个非空 `item.delta`，或间隔 >150ms 后的新一段开头）**立即绕过合并窗口直接发送**，保证打字机「秒出第一个字」的体感；只有紧跟其后的连续密集 delta 才进合并窗口攒批。
   - 媒体与预取限流：
     - `good`：正常加载缩略图与图片预览，可预取相邻 Tab 数据。
     - `degraded`：只自动加载缩略图（长边 512px），侧边栏原图和大文件改为用户点击后才加载；暂停非当前可见会话的后台预取。
     - `poor`：默认只加载文字与状态信息（Markdown 外链大图显示占位图，点击才加载），并发下载数限制为 1–2。
3. 移动端 NAT 保活与半开连接检测（弱网核心痛点）：
   - 蜂窝网络运营商的 NAT 映射表常在几十秒到几分钟无流量后老化，导致旧 TCP socket 变成「半开连接（half-open）」—— 客户端以为自己在线（绿灯），实际服务端发的数据全丢在黑洞里。
   - 手机↔Gateway WSS 保持 **15s 应用层 ping、25s 无任何入站帧判 stale 主动重连**（25s 既短于常见 NAT 老化期，又能较快发现问题）。

#### （D）数据同步常态化：「Push 实时流 + 断线游标追赶 + 定期 Digest 对账」三层闭环

只靠 WS 推送在弱网下一定会漏，必须三层闭环：

1. 第 1 层 · 实时推送（Push）：连接健康时按 §4.1 推送带 `seq` 的事件流与列表摘要。
2. 第 2 层 · 事件驱动增量追赶（Catch-up）：WS 断开、网络类型切换（WiFi↔蜂窝，`connectivity_plus` 触发）、App 回前台（`resumed`）时，客户端立即重连并带已保存的不透明 `cursor`（内含 `epoch` 与局部 `seq`）做增量补齐；`epoch` 变化或游标过旧（Gateway 返回 `sync.reset_required`）时拉快照对齐（断线期间用户在本地写的草稿与 outbox 消息不丢，恢复后自动合并/续发）。
3. 第 3 层 · 定期 Digest 对账（专门治「假在线」半开连接）：
   - 只要 App 处于前台活跃状态，客户端每 **30 秒**（`poor` 网络下缩短到 20 秒）向 Gateway 发一个轻量 `sync.digest` 帧，内容仅为当前订阅的会话通道 `{session_id, agent_id, cursor}`（`cursor` 为不透明字符串）列表与列表同步游标 `list_rev`（通常一两百字节）。
   - Gateway 收到后立即核对本地权威 `(epoch, current_seq, list_rev)`：一致就回 `{type:'digest_ack', ok:true}`（几十字节）；不一致（客户端漏帧落后了）直接回增量补齐包 `sync.catchup` 或要求快照重同步。
   - 若客户端发出 `sync.digest` 后 **5 秒内**连 `digest_ack` 都没收到 → 判定当前 WSS 为半开假死连接 → **立即主动断开并走重连流程**（不必干等 25s 被动超时）。这样即使 NAT 悄悄老化断了流，最多 25–35 秒内客户端也会自愈回实时同步。

#### （E）减少无效流量的四大并发保护（弱网下少发请求就是最快的重试）

1. 相同读请求合并（In-flight Deduplication）：同一 `host_id` 下相同 URL+参数的并发 GET 请求在客户端网络层合并成一个共享 Future（如切 Tab 时项目列表和会话列表同时触发拉取，或用户连点两次刷新），只发一次网络请求。
2. 全链路取消传播（Cancellation）：页面销毁、搜索框输入词变化、用户主动下拉刷新覆盖旧请求时，客户端用 Dio `CancelToken` 取消请求；Gateway 检测到客户端连接关闭（`r.Context().Done()`）立即 cancel 掉自己发往上游 `kap-server` 的 HTTP 请求 context（上游 `fs.ts` 的 grep 监听了 close 会自动中止；但源码核实 `prompts.ts` 非 directSteer 的 `intake.signal` **不监听 HTTP 断连**（仅由 `:abort` 路由调 `promptIntake.stopPrompt` 中止；HTTP close 只影响 legacy POST 的状态等待 Promise），因此取消投递必须显式调 `POST .../prompts/{pid}:abort`，只 cancel HTTP context 拦不住上游继续入队（见 §22.17(D)）），避免弱网堆积一堆废弃的后台查询拖慢宿主。
3. 短 TTL 内存缓存 + 事件失效：`/models`（模型与思考等级目录）、`/skills`、`/workspaces` 列表在客户端内存做 30s–120s 短 TTL 缓存，收到上游 `session_event` 的模型目录刷新或工作区变更事件时主动失效 —— 在弱网下反复进出会话页面无需每次都重新拉模型列表干等。
4. 全抖动退避（Full Jitter）防惊群：所有客户端重连与自动重试统一采用 AWS 推荐的 **Full Jitter 公式**：`sleep = random_uniform(0, min(cap, base * 2^attempt))`（重连建议 `base = 1s, cap = 30s`；普通 GET 重试 `base = 0.5s, cap = 6s`）。相比「固定 2 秒 + 一点点抖动」，Full Jitter 能把成百上千个客户端断网恢复后的重连时间均匀打散在整个窗口内，防止服务端刚好转就瞬间被打回 503。若响应带 `Retry-After` 头，优先使用服务端指定时间再加少量正随机偏移。

#### （F）UI 反馈常态化规范（重试自动发生，但绝不弹窗轰炸用户）

弱网环境下一趟电梯如果弹 5 个「网络错误，请重试」Toast 或弹窗，体验会非常糟。统一按持续时长四级静默/显式过渡：

| 异常持续时长 / 性质 | UI 表现（不打扰用户操作） |
| --- | --- |
| `0–2s` 内的瞬时抖动 | **完全静默自动重试**。只保留组件原本的加载态（如按钮 spinner、下拉刷新指示器），不弹 toast、不变灰锁屏 |
| `2–8s` 持续重试中 | **轻量局部提示**：列表顶部显示 2dp 细 `LinearProgressIndicator` 或连接小圆点变黄（hover/点击可看「正在自动恢复连接…」）；正文已缓存内容照常可滚动、可阅读、草稿照常可输入 |
| `>8s` 仍未恢复 | 顶部固定一条非模态细横幅：「网络不稳定，正在自动恢复（最近同步 HH:mm:ss）」+ 右侧「立即重试」文字按钮（点了立即重置退避计时器并发起一次新尝试，带同一个幂等键） |
| 超过重试预算仍失败 / 明确不可自动重试 | **局部内联错误态**（只锁出问题的那一小块，不锁整页）：某条消息气泡下方红字「发送失败 · 重试」、某张缩略图格子内显示重试图标、某个分页底部显示「加载失败 · 点击重试」。用户点哪里修哪里，其他内容完全正常可用 |
| 恢复成功 | 自动无缝把最新数据更新到界面，顶部横幅自动消失（可短暂显示 1s 绿色「已同步」小标给用户确定感），不打断滚动位置与正在输入的草稿光标 |

#### （G）工程落地选型（不盲目挂第三方全局重试包）

- 社区包 `retry`（`package:retry/retry.dart`）：用它的退避与重试工具函数辅助局部逻辑。
- Dio 网络层：基于 `dio` `InterceptorsWrapper` **自写薄重试拦截器**（约 80–100 行 Dart），内部用 `retry` 的退避计算 + `Retry-After` 解析 + 本节的「幂等分类与错误码白名单谓词」+ 单请求 `Stopwatch` 总预算检查 + `CancelToken.isCancelled` 检查。
  - **不建议直接全局使用 `dio_smart_retry` 之类默认全请求重试的包**：这类包默认配置容易把非幂等 `POST`（如新建会话、删除）在超时时盲目重发，和我们的多用户安全要求冲突。自写薄拦截器可以把规则收得很严、可控可测。
- Gateway 侧到上游 `kap-server` 的回环请求也复用同一套分类器：GET 请求上游短超时 + 最多 2 次自动重试；带幂等 `PUT` 的请求超过前台预算后移交 River outbox 后台续投（§17.4）。

---

## 5. 细粒度锁机制设计（多人访问同一 CLI 实例）

设计原则：
1. **对话发送不加全局排他锁**：上游 agent loop 本身就是串行队列执行器，多人同时发消息天然变成 `queue` 队列并行排列，不要因为「锁」把并发聊天退化成串行抢麦。
2. **只锁非幂等、改顺序、改结构的操作**；优先乐观并发（版本号/CAS），必须互斥时用**带 TTL 的短租约 + 心跳续租 + 持有者可见**。
3. 所有锁状态通过 Gateway WS 实时广播给会话内成员，界面上能看到「谁锁住了什么」，绝不让用户对着无响应按钮干等。

### 5.1 锁分层明细

| 层级 | 锁名称与粒度 | 保护的操作 | 类型与 TTL | 冲突表现与 UI |
| --- | --- | --- | --- | --- |
| L0 | 上游跨进程会话锁（官方自带） | 整个 session 写权（TUI vs kap-server） | 上游文件锁（长期） | 透传 `session_access`；UI 黄条提示持有者实例，按钮「只读模式」或「申请接管 takeover」。takeover body 为 `{mode?: 'graceful'|'kill_background'|'cancel', request_id?: string}`（默认 `graceful` 协商交接，`kill_background` 接管同时停止占用方后台任务），响应 `status` 精确枚举为 `accepted | already_writable | declined | timeout | cancelled`（源码 `takeoverSessionBodySchema`/`takeoverSessionResponseSchema`）；Gateway 对 `takeover` 本身加单飞锁防两人同时接管 |
| L1 | `mutate:{session_id}` 会话结构租约锁（细分子类型：`compact` / `history` / `lifecycle`） | - `compact` 子锁：`compact`<br>- `history` 子锁：`undo`、`reload`、`:compact`（若需要独占 turn 边界）<br>- `lifecycle` 子锁：`delete`、`archive`、`restore`、`takeover` | 服务端互斥租约：TTL 15s，执行期间每 5s 心跳续租，请求超时强制释放 | 请求互斥组冲突时返回 `409 LOCKED` + `{holder_name, action, expires_at}`；UI 按钮短暂禁用并提示「张三 正在压缩上下文」。不同子组之间按上游兼容性尽量并行（`delete`/`archive` 与所有操作互斥） |
| L2 | `queue` 队列并发控制（**不做全队列大锁**） | - 拖拽排序 `queue/:move` 与批量 `queue:order`<br>- 插队 `prompts::steer` / `delivery:steer`<br>- 删除队列项 `queue/:abort`、单条撤回 `prompts/:abort` | - 拖拽软锁：`lock:queue:{prompt_id}`，TTL 8s + 客户端拖拽心跳续期，松手即释放<br>- `queueRev` 乐观版本号（每次上游 `queue` 帧递增）<br>- `queue:order` 批量重排在 per-session 短串行锁内计算最少 move 序列并在锁内合并上游 `queue` 帧只在结束时广播一次（见 §21.1）<br>- steer/abort 单飞执行锁：`prompt_id` 粒度，TTL 5s | - 拖拽中：被拖项显示「李四 正在调整顺序」徽标，他人同项禁止拖动（不同项仍可拖）；`steer:'checking'` 评估中的项禁止拖拽<br>- 提交 move/reorder 带 `baseQueueRev`：若已过期但锚点仍在则按锚点意图自动 rebase，被移动项已不在队列则返回最新快照提示<br>- 上游 `40402` 无法区分「移动项没了」还是「锚点没了」（§21.1 源码考证），统一重拉队列快照收敛；steer 被拒 `'refused'` 上游会移到队首而非删除（§21.2 类型 3） |
| L3 | `agent_config` 字段级乐观版本锁（不整锁会话配置） | 切换模型 `model`、思考等级 `thinking`、权限模式 `permission_mode`、`plan_mode`、`swarm_mode` | 字段级版本号：`fieldRevs[field]`（Gateway 维护，上游 `agent` 帧 `profile_revision` 变化时同步校准）；Gateway 内 per-session 串行写队列 | 请求 `{agent_config: {model: X}, expected_field_rev: {model: 7}}`：版本匹配→串行执行 `POST /profile`；版本不匹配→若当前值已等于 X 则幂等成功，否则回 `409 FIELD_CONFLICT` 附最新 `agent` 状态，UI toast「模型刚被 王五 切换为 Y」并刷新选择器。甲改模型、乙改思考等级互不冲突 |
| L4 | 会话元数据乐观锁 | 编辑标题 `title`、自定义 `metadata` | `metadata_rev`（基于 `updated_at` + 版本计数） | 冲突时提示「标题已被他人修改」并展示对方版本与自己的版本，支持一键保留我的或刷新（不静默覆盖） |
| L5 | 审批/问题原子消费锁 + 结果广播 | `POST /interactions/{id}` 回复 approval / question | `interaction_id` 单飞锁（TTL 15s）+ 上游权威终态缓存（保留 10min） | 1. 第一人提交：执行并记录 `{outcome, decided_by, decided_at}`；<br>2. 后续相同 decision：直接返回成功（幂等，防网络重试双击报错）；<br>3. 后续不同 decision：返回 `409 INTERACTION_ALREADY_DECIDED`（或复用 `40902` 附带 `decided_by`）；<br>4. 立即向全房间广播 `interaction_decided{interaction_id, outcome, decided_by}`，其他手机上的审批弹窗/卡片 0.1s 内变成「已由 张三 批准」并收起。另配 Presence 软提示「李四 正在查看此审批」降低撞车 |

---

## 6. 输入框协同、在线状态与草稿原子性设计

### 6.1 双层草稿模型（兼顾个人习惯与团队协作）

- 草稿作用域键 `scope_key` 与房间键统一抽象（**本地持久化行主键为 `(host_id, owner_user_key, scope_key)`，完整租户键规则见 §6.4(A)**；跨主机或跨用户绝不共用同一个 `Y.Doc`）：
  - `scope_key` 已有会话：`s:{session_id}:a:{agent_id}`（主输入框 `agent_id=main`，侧聊为 `btwAgentId`）
  - `scope_key` 新建会话草稿：`n:{workspace_id}:{draft_ulid}`。点击「新建会话」**不立即调用上游 `POST /sessions`**，而是先在本地生成 `draft_ulid` 并进入完整功能的草稿详情页（可打字、传图、选模型/thinking/plan/goal/permission、选工作目录子集）。这样「新建会话打字没发，切到别的会话再切回来，字还在」与已有会话完全同一套机制，且不会在服务器制造一堆空会话垃圾。首次发送成功后 Gateway 记录 `draft_ulid → session_id` 绑定，后续该草稿历史无缝归并到新会话。
- 两种协同模式（会话级开关，默认个人草稿）：
  1. 个人草稿模式（默认）：每个 `user_id` 拥有自己的输入内容，**跨设备同步**（手机写到一半，切到平板接着写）。底层也用 Yjs Doc 存 Gateway `draft_docs`，天然支持离线编辑合并与多设备不丢字，不使用粗暴的字符串 LWW 覆盖。
  2. 多人共享输入框模式（会话内手动开启或项目默认开启）：所有协作者共用同一 `Y.Text`，实时看到彼此输入和彩色光标。

### 6.2 技术实现：Yjs CRDT（不自研 OT/合并算法）

- Flutter 端：`yjs_dart`（pub 包名固定为 **`yjs_dart`**——pub.dev 上不存在 `yjs` 包，当前实测版本 **1.1.15**，为 Yjs `v14.0.0-22` 纯 Dart 1:1 移植；import 固定写 **`package:yjs_dart/yjs_dart.dart`**，不是 `package:yjs/yjs.dart`）。支持 `Doc`、`YText`、`YMap`、`YArray`、V1/V2 二进制 update、y-protocols Sync 与 Awareness，零原生依赖。与 `ygo v1.67.0` 的 V1 update、SyncStep1/2、Awareness 双向互通已在本机 Dart 3.14.5 实机测试收敛通过；五条 API 使用铁律（预建顶层类型、4 参数 update 回调、delete+insert 事务、`destroy()` 生命周期、sync 异常被吞后的校验）见 §22.17(B)。
- Gateway 端（Golang）：**`github.com/reearth/ygo`**（纯 Go、零 CGO 的 Yjs 实现，包 `ygo/crdt` 与 `ygo/awareness`，支持 V1/V2 二进制 update、SyncStep1/2 握手和 Awareness，CI 中与 `yjs@13.6.30` 做字节级对拍验证）。
  - 二者通过标准 **Yjs Sync 消息（SyncStep1 / SyncStep2 / Update）与 Awareness 消息二进制编码**直接互通，不自定义文本合并协议。Go 侧嵌库使用的并发注意事项（死锁/UTF-16 索引/事务不回滚等）严格遵循 §16.1 的约束，并在 M0/M3 做 `yjs_dart` ↔ `ygo` 交叉互通测试。
  - 持久化：每次收到 update 先广播，异步合并写入 SQLite `draft_updates`；每积累 200 条或 5 分钟执行一次 `Y.mergeUpdates` 压缩为单个 state update 覆盖 `draft_docs` 快照。新成员进房间走标准 SyncStep1/2 握手秒级拿到全量草稿。
- `TextEditingController` 桥接（关键工程细节，直接影响手机打字体验）：
  - 不用 `yjs_dart` 尚在完善的 `toDelta`；对远端事务（`transaction.origin !== localOrigin`）计算新旧字符串的公共前缀/后缀 diff（可用社区包或 30 行纯函数），生成最小 replace 区间更新 `TextEditingValue`，保持本地 selection 与 composing 区间偏移正确平移。
  - 本地 `onChanged` → 计算显示层 diff 并经 `ComposerSourceMap.displayToWire` 换算回 wire 区间（§6.5(E)）→ 在单个事务内先删后插：`ydoc.transact((tr) { ytext.delete(start, len); if (insert.isNotEmpty) ytext.insert(start, insert); }, localOrigin)`（注意 `yjs_dart` 的 `YText` **只有 `insert`/`delete`、没有 `replace` 方法**；`transact` 回调签名是 `(tr)` 一个 `Transaction` 参数，`origin` 为第 2 个位置参数而非命名参数）。
  - **中文输入法 IME composing 保护**（必须写专项真机测试）：当 `value.composing` 有效且未折叠（拼音字母还在候选阶段）时，远端更新若落在 composing 区间之外则平移区间安全应用；若与 composing 区间重叠，则放入 `deferredRemoteOps` 队列，等 `onChanged` 检测到 composing 结束立即合并应用，避免拼音候选被远端字节打断闪烁。
- 多人光标与在线人员 UI 展示（Awareness 驱动）：
  - Awareness 广播字段：`{user: {id, name, color, avatar_url}, cursor: {anchor, head}, typing: bool, focus: 'composer' | 'queue' | 'interaction:<id>' | 'agent:<id>', device, ts}`。
  - Gateway 不持久化 Awareness，仅在同房间转发；15s 无心跳或 WS 断开自动清除该 clientID 并广播移除。
  - UI 落点：
    - 输入框上方右侧：在线头像叠层（最多 5 个 + `+N` 角标），点击展开「当前在线」面板，列出每人状态（`正在输入…`、`正在浏览子Agent xxx`、`空闲`、设备类型与最后活跃秒数）。
    - 输入框内：用自定义 `TextEditingController.buildTextSpan` 给远端选区/光标位置渲染彩色半透明背景 span 与顶部昵称小标签（只读视觉标记，不干扰系统选区手柄）。
    - 底部工具条上方：「张三、李四 正在输入…」轻提示（2.5s 无输入自动消失）。

### 6.3 发送原子性与失败回滚（多人共享草稿下最重要）

风险场景：两人同时点发送；A 点发送的同时 B 正在打字；请求发出后网络超时，恢复后自动重发导致模型收到两遍；发送失败后粗暴把旧文本写回输入框把别人刚写的新字覆盖掉。

方案（Gateway 串行临界区 + Outbox 模式）：

1. 客户端点击发送：**先在本地收集尚未确认同步到 Gateway 的最新 CRDT 更新**（`client_yjs_update`：用本地 `Y.Doc` 相对「最后一次从 Gateway 确认的 state vector」编码出的 diff update 字节，base64 编码；若本地无已确认的 state vector 则带当前 `Y.encodeStateAsUpdate(doc)` 全量更新 —— CRDT `ApplyUpdate` 幂等，重复合并无副作用），同时生成 `prompt_id`（ULID）与 `Idempotency-Key`，连同 `{prompt_id, client_yjs_update, attachments_snapshot?, config_intent?}` 调 Gateway `commit_send`（REST `/prompts:commit` 或 WS `composer.commit_send`）发给 Gateway。**这一步杜绝了弱网/离线时本地刚打的字还没同步到 Gateway 就被旧草稿覆盖漏发的问题（第三轮审计修正，详见 §22.15(A)）**。
2. Gateway 在**草稿房间的 Go 互斥临界区（`room.mu` 锁）**内原子执行：
   - 查 `outbox_prompts`：若 `prompt_id` 已存在（`pending` 或 `submitted`），直接返回已有的任务/结果（幂等去重，不重复消费草稿）。
   - **先合并客户端增量（关键前置步骤）**：若请求带 `client_yjs_update`，先将其合并进房间权威 `Y.Doc`（CRDT 合并，其他协作者尚未发送的内容也会被保留合并），并生成相应广播消息；**随后**再基于合并后的最新完整文档状态确定本次要消费的文本、附件与技能列表。
   - 对整个输入框文档 `Y.Doc`（结构见 §6.5：包含 `text` 文本与行内 token、附件有序列表与实体 Map、命令/技能状态 Map）做**完整快照读取**，并在**同一个 Yjs transaction** 中**原子消费本次发走的部分**：删除 `text` 已消费区间、移除本次发出的 `attachment_order` 项及对应附件实体 Map 键、清空已随本次发送消费掉的命令/技能选中项（会话级模型与模式偏好按其语义保留或按已提交 profile 对齐）。该事务产生的 CRDT 删除 update 广播给所有协作者 —— 所有端（包括正在打字的 B）都会一致地把「被发走的那段话、那些图片附件、那条命令 chip」从输入框移除，而 B 在此事务之后新敲的字和刚加的新附件保留在输入框里。**绝不会出现「文字发出去了但附件和技能 chip 还残留在输入框」或反过来残留孤儿 Map 数据的情况**（详见 §6.5(F)）。
   - 同事务/同临界区写入 `outbox_prompts`（`status='pending'`，存 `consumedText`、附件引用、目标 session 或 `draft_ulid`、`prompt_id`、发起人 `user_id`）。
   - 立即向发起人返回 `accepted`（UI 把该条消息以「发送中…」乐观气泡插入本地对话顶部，输入框已清空）。
3. 异步提交上游（不阻塞输入框继续打字）：
   - 若为新建会话草稿：先按 `draft_ulid` 唯一约束调 `POST /sessions` 建会话（带上预选的 `agent_config`），拿到真实 `session_id` 并广播 `draft.bound {draft_ulid, session_id}`，客户端无感路由切换到正式会话 ID（保留页面滚动与草稿绑定）。
   - 检查附件 `file_id` 有效性（必要时重传），如有草稿级未应用的 `model/thinking/permission/plan` 变更先调 `/profile`（走字段级版本检查）。
   - 调 `PUT /api/v1/sessions/{sid}/prompts/{prompt_id}`（`delivery` 按用户选择的 `queue` 或 `steer`）。
4. 成功：outbox 标记 `submitted`；上游 `turn.started` / `user_message` item 到达后，客户端 reducer 用 `prompt_ids` 匹配把乐观气泡原位替换为正式气泡（不重复、不跳动）。
5. 失败与补偿：
   - 网络类错误 / 5xx / 超时：交由 River `PromptDeliveryWorker` 以**同一 `prompt_id` + 固定 `body_json` 字节**自动重试（`MaxAttempts = 5`，即首次尝试 + 最多 4 次自动重试；Worker 级 `NextRetry(job)` 覆写实现 `2s/5s/15s/30s` 退避并加抖动（只作用于 prompt 队列），重试途中受 §21.2 三道取消检查点与 `intent_ttl_ms` 约束 —— 若用户撤回或超过意图 TTL 则立即终止重试转对应状态，不盲目死重试）。重试期间消息卡保持「重试中 (第 n/4 次)」；用户也可手动点重试或取消。**例外仅限确定性 `enqueued` 前拒绝**（上游同步返回 `41003`/`40407` 且非超时）：上游此时已删除该 attempt 的 `promptAttempts` 记录，Gateway 在投递单飞锁内重传附件并原子更新该 outbox 行的 `body_json`（`body_rev+1`）后再投；若上游返回 `submitted:false`/`aborted:true`（例如 `:abort` 中止 intake 后上游把该响应缓存进 `promptAttempts`）或用户手动重发已撤回项，必须轮换 `upstream_prompt_id`（业务 `prompt_id` 不变，见 §22.17(D)）。
   - 终态失败（如 40113 模型未配置、40001 参数错误、被权限拒绝）或用户取消：outbox 标记 `failed`。
     - 个人草稿：自动把 `consumedText` 与附件**作为新的段落块插入回草稿末尾**（不是整段覆盖当前输入框，防止覆盖用户等待期间新打的字），弹出可撤销 Snackbar。
     - 多人共享草稿：默认不强行塞回公共输入框打扰别人，而是给发起人推一条「消息发送失败」系统通知卡，附「恢复到共享输入框 / 恢复到我的草稿 / 复制原文」三个按钮；发起人一键恢复时以追加段落方式写回（CRDT insert 保证不覆盖他人内容）。

### 6.4 租户级输入框状态本地持久化与跨进程恢复（杀掉 App / 重启 Gateway / 重启 CLI 都不丢）

用户要求「带租户的输入框状态持久化到本地，关掉任意进程再重新打开时恢复」。这里**「带租户」指输入框的所有权与作用域必须严格绑定完整租户路径**，而持久化不能只靠云端或只存字符串 —— 必须做到**客户端本机落盘为第一权威副本（离线可用）+ Gateway 云端为跨设备与共享协作副本（CRDT 合并）**。

#### （A）输入框状态的作用域键（租户路径完整编码，防串租户）

一个输入框实例在本地数据库中的唯一键是三元组 **`(host_id, owner_user_key, scope_key)`**：

| 键组成 | 对应「租户」 | 取值规则 |
| --- | --- | --- |
| `host_id` | 多远程 CLI 实例隔离（§15） | 客户端为该远程主机生成的持久 UUID（不是上游重启即变的 `server_id`） |
| `owner_user_key` | **用户租户**（谁的草稿，防同一台手机换账号互相看到未发送内容） | - `gateway` 模式：当前登录用户的 `user_id`（如 `u_alice`）。退出登录时**不删除**本机其他用户的草稿，重新登录该账号时完整恢复；用户可在登出时手动选择「清除本机草稿」。<br>- `direct` 直连模式（上游无用户概念）：按本地凭据档案区分 `direct:<profile_id>`（用户为同一个直连地址配不同 profile 名则各自独立草稿；同一 token 自动匹配默认档案 `direct:default`），绝不混用。 |
| `scope_key` | **项目租户 + 会话租户 + Agent 维度** | 统一规范格式：<br>- 正式会话主输入框：`s:{session_id}:a:main`（或 `a:{agent_id}`）<br>- Side Chat 侧聊输入框：`s:{session_id}:a:{btwAgentId}`（侧聊输入框也是独立草稿键，切主聊不丢侧聊草稿）<br>- 新建会话草稿输入框：`n:{workspace_id}:{draft_ulid}`（`workspace_id` 明确锚定项目租户；`draft_ulid` 让同一项目下多个未发送新会话草稿各自独立保留）<br>- 预留项目级通用输入框格式：`p:{workspace_id}`（首版 UI 不单独暴露，枚举格式兼容） |

Gateway 侧 CRDT 房间键 `room_key` 与本地键一一对应，但个人模式必须带 `user_id` 命名空间：**个人草稿房间 `personal:{user_id}:{scope_key}`、共享草稿房间 `shared:{scope_key}`** —— 这样 Gateway 里的两个不同用户写同一会话的个人草稿时，两个 Y.Doc 房间天然隔离，绝不会互相合并。

#### （B）「输入框状态」持久化的完整内容（不只是文字）

需要持久化并恢复的字段包括 **5 大类状态**：

1. 文本与富引用状态：正文文字（含已插入的 `[label](path)` mention 文本 —— 因为 mention 底层就是纯文本 Markdown 链接区间，随文本恢复后自动重跑区间样式高亮即可，不会丢 mention 关联）。用 Yjs `YText` 存于本地 `Y.Doc`。
2. 光标与选区位置：`selection_base`、`selection_extent`（恢复后光标落在用户上次停下的位置，方便接着打字；合并新内容导致偏移超界时 `clamp(0, text.length)` 保护）。**注意：不恢复输入法未上屏的拼音 `composing` 区间**（恢复时强制 `composing: TextRange.empty`，避免一进来键盘卡在半个拼音候选状态）。
3. 附件横滑条完整状态（最容易丢的部分）：`staged_attachments` 列表，每项包含：
   - `local_id`（客户端 ULID）、`kind`（`image` / `video` / `file`）、`name`、`size`、`mime_type`、`width`/`height`（图片宽高用于占位比例）
   - **`local_cache_path`（应用私有持久目录中的副本文件名）** 与 **`thumb_cache_path`（缩略图缓存文件名）**
   - 编辑信息（可选 `edit_spec` 或已保存的编辑后副本路径 —— 在 `pro_image_editor` 里裁剪/涂鸦后的结果**另存为新文件**而不覆盖原副本，方便重新编辑或还原）
   - 上传状态快照（`upload_state`: `local_only`（还没开始传）/ `uploading`（上次关闭时传了一半）/ `ready_upstream`（已转存上游拿到 `file_id`）/ `failed`）、`client_file_id`、`upstream_file_id?`、`expires_at?`
4. 草稿级预选的配置与模式状态（对应官方 `useSessionModes` 的 `draftModes` / `*BySession` 状态）：`staged_config` 持久化：
   - 预选的 `model`、`thinking`（思考等级）
   - 会话内已 armed（预开启但尚未随消息提交生效）的 `plan_mode_armed`、`swarm_mode_armed`、`goal_mode_armed` 与 `goal_objective_draft`（目标草稿文本）
   - 草稿级权限模式选择（若有覆盖会话默认的预选 `permission_mode`）
   - 发送方式偏好 `delivery_mode`（`queue` 排队 / `steer` 插队）
   - 恢复后 Composer 底部的 Plan/Goal/Swarm 高亮 chip、模型 chip 与占位提示立即还原。首次发送该草稿时，Gateway 按 §6.3 顺序在发送前把这些草稿级配置通过 `POST /profile`（带 L3 字段级乐观锁）应用到会话，再提交 prompt。
5. 协同模式与未同步状态：`mode`（`personal` / `shared`）、本地未同步 Yjs update 列表（通过追加日志表记录，恢复后自动同步给 Gateway）。

#### （C）本地存储结构：Yjs 状态快照 + 增量追加日志（`drift`）

采用和 Gateway 端一致的「快照 + 增量日志」结构，既快又能防止多实例并发覆盖丢字：

表 1：`composer_states`（草稿元数据与压缩快照）
- 主键：`(host_id, owner_user_key, scope_key)`
- 列：
  - `room_key`（对应的 Gateway 房间键，标识个人/共享模式与归属）
  - `snapshot_blob`（BLOB，`Y.encodeStateAsUpdate(doc)` 导出的完整 Yjs 状态二进制，供秒级恢复全文）
  - `plain_text_preview`（纯文本前 200 字，列表页 `[草稿]` 预览与草稿搜索直接读它，不用为渲染列表解码几百个 Y.Doc）
  - `selection_base` / `selection_extent`（INTEGER 可空）
  - `staged_attachments_json`（TEXT JSON 数组）
  - `staged_config_json`（TEXT JSON 对象）
  - `pending_remote`（BOOL，是否有未确认上传到 Gateway 的本地 update）
  - `created_at` / `updated_at` / `local_rev`（每次写入递增的整数版本号）

表 2：`composer_local_updates`（本地增量 Yjs update 追加日志）
- 列：`seq`（本地自增主键）、`host_id`、`owner_user_key`、`scope_key`、`update_blob`（BLOB，该次事务产生的 Yjs update 字节）、`created_at`。
- **为什么用「追加 update 日志」而不是每次覆盖单行 `snapshot_blob`**：
  1. 防止极短的并发写（如 App 快速切换会话、多窗口/极端情况下旧进程退出前最后一次写与新进程第一次写交错）互相覆盖整段快照导致丢字 —— 每条 update 都是独立行追加，恢复时按顺序全部 `applyUpdate` 到 `Y.Doc`，Yjs CRDT 保证所有追加操作都收敛不丢字。
  2. 每次本地输入只写几十字节的新增 delta，写入极快；后台在每次积累 ≥100 条 update 或空闲 5s 时做一次 compact（**水位保护铁律，第五轮修正**）：压缩器以单飞互斥锁串行执行，先在串行写通道/事务内读出当前最大日志号 `maxSeq`，紧接着在**中间无任何 `await` 交错的同步段**调用 `encodeStateAsUpdate(doc)` 导出快照字节，然后在**同一个 drift 写事务**里写入 `snapshot_blob`、`plain_text_preview` 并执行 `DELETE FROM composer_local_updates WHERE host_id=? AND owner_user_key=? AND scope_key=? AND seq <= maxSeq` —— **严禁不带 `seq <= maxSeq` 条件清空日志行**（否则快照导出后新追加的增量会被误删丢字）；`DraftSession` 引用计数所有权见 §22.17(F)。

#### （D）附件副本持久化（手机系统临时文件清理与路径失效的坑）

用户在手机端选完图片/文件后，**必须立即做「落盘副本」**，不能只存 `image_picker` 返回的临时路径：
- 系统坑 1：iOS/Android 的相册/文件选择器返回的缓存路径位于临时目录，App 被系统回收杀死后，操作系统或系统在低存储时可能清掉这些临时文件；Android SAF 的 `content://` URI 权限重启后也可能失效。
  - 对策：选择文件成功后**第一时间异步复制到应用私有持久目录**（`path_provider` 的 `getApplicationSupportDirectory()` 下的 `draft_attachments/<hash(host_id+owner_user_key+scope_key)>/<local_id>.<ext>`），附件条先显示原路径预览，复制完成后切换为持久副本路径。图片编辑后的成品同样另存到该私有目录。
- 系统坑 2（iOS 特有高发）：**iOS 升级系统或重装 App 后，App 沙盒的 UUID 目录前缀会变**（例如 `/var/mobile/Containers/Data/Application/<旧UUID>/...` 会变成 `<新UUID>`）！如果把绝对路径存进 JSON，App 更新后草稿里的所有图片附件路径全部失效打不开。
  - 对策：`staged_attachments_json` 里**只存相对于 `ApplicationSupportDirectory` 的相对路径**（如 `draft_attachments/ab12.../ulid.jpg`），每次读取时用当前 `getApplicationSupportDirectory()` 拼接出实时绝对路径。Android 与 iOS 统一用相对路径处理，跨系统安全。
- 文件存在性自检与优雅降级：每次冷启动恢复草稿时检查每个附件副本文件是否真实存在（`File.exists()`）。若极个别文件仍被外部清理掉 → 将该附件标记为 `missing_local` 状态，附件条显示灰底占位与「本地原文件已清理，点按移除或重新选择」提示，**绝不因此崩溃或卡住整条消息的发送**（发送前校验把缺失附件标红让用户移除或跳过）。
- 上传中断恢复：上次关闭 App 时 `upload_state` 为 `uploading` 的附件，冷启动恢复后自动将状态重置为待上传并**复用同一个 `client_file_id` 自动重新开始上传**（Gateway 端按 `client_file_id` 幂等去重，§4.3 已定）；`ready_upstream` 但 `expires_at` 临近或过期的附件在恢复显示时就后台预刷新，或在发送前由 Gateway 自动重传。
- 垃圾回收（GC）：草稿成功发送后，对应的本地草稿私有附件目录删除（已发出的消息走服务端 `file_id`/media 展示）；超过 90 天未编辑且从未发送的草稿不自动静默删除，但可在设置里「清理过期草稿缓存」按提示批量清理。

#### （E）写入落盘时机（保证「划掉 App / 杀进程」不丢字）

不能只靠 `debounce 2s` 写库（用户打完字 0.5 秒就划掉后台，最后几个字就丢了）。采用 **「三路触发 + 生命周期强制同步 flush」**：
1. 输入时轻节流：文字/光标变化标脏 `dirty=true`，起一个 **200ms** 的短节流计时器，每次最多每 200ms 把增量 Yjs update 追加写入 `composer_local_updates` 并更新 `composer_states` 的 `plain_text_preview`/`updated_at`/`local_rev`（本地 SQLite 单行写只需 1–3ms，200ms 一次完全无性能负担）。附件变化、模式 chip 切换、光标失焦（`FocusNode` unfocus，用户点别的地方/切会话/弹面板）**立即触发一次写库不等节流**。
2. 切会话立即 flush：切换 `scope_key`（从会话 A 切到会话 B、或进入新建会话草稿）前，同步完成旧 scope 的脏数据落盘事务后再挂载新 scope 的草稿状态 —— **保证「切走再切回来字还在」是 100% 内存+本地双写同步，不依赖任何时序运气**。
3. App 生命周期钩子强制落盘：在根 Widget 注册 `WidgetsBindingObserver` 监听 `didChangeAppLifecycleState`，收到 **`inactive`、`hidden`、`paused`**（iOS/Android 用户上滑进多任务、按 Home、切到其他 App、划掉卡片前的必经阶段）时立即执行同步刷脏（取消 timer 把当前 buffer 写进 SQLite 并触发 `Y.encodeStateAsUpdate` 更新快照）。收到 `resumed` 后恢复正常节流并触发与 Gateway 的后台同步。
4. 现实边界说明：通过上述机制，**正常划掉最近任务卡片、强杀 App 后台、手机重启、App 崩溃前已暂停、切换账号、切换主机**，输入框状态都是**零丢失**恢复；只有在设备瞬间断电/内核强制 `SIGKILL` 且恰好在 200ms 节流窗口内的极端情况下，理论最多丢失最后不到 200ms 的击键（本地 WAL 模式下已提交事务不丢）。

#### （F）「关掉任意进程再打开」三种进程关闭场景的恢复表现

| 被关闭的进程 | 重开后的恢复路径与结果 |
| --- | --- |
| **客户端 App 进程被关闭**（划掉后台 / 强杀 / 手机重启） | 重开 App 后**完全不需要等网络**：从本地 `drift` 读取 `(host_id, 当前 user_id, scope_key)` 的 `snapshot_blob` 加载进本地 `Y.Doc` → 按序应用 `composer_local_updates` 中未压入快照的增量 → 立即填充 `TextEditingController`、恢复光标位置、还原模式 chip 与附件缩略图条（毫秒级本地恢复，断网状态打开也能看到并继续打字！）。连上 Gateway 后再走标准 Yjs Sync Step1/2 把本机离线期间写的字与云端房间合并 |
| **Gateway 进程被关闭/重启** | 客户端本地草稿照常编辑落盘（离线可用）。Gateway 端自身的 `draft_docs` 快照与 `draft_updates` 增量也持久化在 SQLite（WAL）里：Gateway 重启后从磁盘恢复所有草稿房间的 `Y.Doc` 并回放缓存增量，恢复共享房间和个人草稿云端状态；客户端重连后经 Yjs Sync 两端收敛，**任何一方离线期间写的内容都不会被覆盖** |
| **上游 Kimi CLI（`kimi web`）进程被关闭/重启** | 输入框状态根本不依赖上游进程内存（官方本来就不存服务端草稿），它同时安全地存在**客户端本地 SQLite + Gateway SQLite** 两处。即使上游 CLI 完全起不来，用户照样能打开输入框看草稿、改草稿。等 `kap-server` 恢复（Gateway adopt 或重新拉起）后，草稿依然绑定原 `session_id`（或新建草稿 `draft_ulid`）正常发送。会话自身的标题/元数据由上游落盘恢复不受影响 |

#### （G）跨设备并发编辑与本机恢复的协同规则（防「恢复时把别人写的覆盖了」）

1. 本地恢复只作用于本地 `Y.Doc`：App 冷启动把 `snapshot_blob` 和本地未同步 update 加载进本地 `Y.Doc` 后，**绝不把整个字符串 `ytext.delete(0, len); ytext.insert(0, fullText)` 覆盖式写进云端**（覆盖式写是同步草稿最大忌，会把别的设备刚写的字全删掉）。
2. 恢复后连接 Gateway 房间时只走标准 Yjs 同步握手（交换 `EncodeStateVector` → 互发 `EncodeDiff` 差异 update）：本机离线新增的字以新 item 形式插入合并进云端 `Y.Text`，其他设备在 App 关闭期间写的内容也以增量形式下发到本机，两端文本自动收敛为并集/CRDT 顺序序列。
3. 共享输入框模式下「私人状态」与「公共文本」分离：
   - `YText` 文本属于 `shared:{scope_key}` 公共房间（所有协作者共享）；
   - 光标 `selection_base/extent`、附件本地暂存副本与 `staged_config` 中属于本用户尚未广播的部分属于本地行 `(host_id, owner_user_key, scope_key)` —— 恢复时不会把 A 用户的光标位置套到正在共享输入框里打字的 B 用户身上。
4. `draft_ulid` 新建会话草稿在异地已被发送的归并：若本机离线期间，`draft_ulid` 对应的草稿在另一台平板或另一台手机上被发送并绑定到了正式 `session_id`，重连后 Gateway 下发 `draft.bound {draft_id, session_id}`。客户端本地将该 `draft_ulid` 行的键迁移映射到正式会话 `s:{session_id}:a:main`（执行键合并：同一 `owner_user_key` 下两个 scope 的本地 `Y.Doc` 通过 Yjs `applyUpdate` 合并，并将迁移后的草稿关联到新 `session_id`，原 `n:...` 行标记 `archived_bound_session_id` 不再单独在草稿列表重复出现），用户看到的就是「未发出去的文字稳稳落进了刚建好的那个会话输入框里」，不会出现两个重复草稿入口。

#### （H）草稿列表与多草稿管理 UI（配合持久化）

- 由于新建会话草稿用 `draft_ulid` 独立保存，用户可能在不同项目下攒了多条未发草稿。在会话列表/项目页提供统一可见性：
  - 有草稿的会话行在标题/副行按 §17.1 显示橙色 `[草稿]` 前缀与 `plain_text_preview` 前 40 字摘要。
  - 「新建会话草稿」在项目会话列表里以**置顶虚拟草稿行**显示（标题「未命名会话（草稿）」+ `[草稿]` 预览 + 附件数量小图标，带最后编辑时间），用户点一下即可回到那个还没发出的新会话输入框（模型预选、Plan/Goal 预选、附件、文字原样都在），也可以左滑删除该草稿（二次确认）。
  - 所有草稿元数据在冷启动时从本地 `drift` 直接查询渲染（不依赖网络），联网后与 Gateway 的个人草稿摘要同步（Gateway 按 `owner_user_id` 汇总各 `personal` 房间和共享房间的「本人参与的草稿」，跨设备在另一台手机也能看到草稿列表并打开）。

### 6.5 输入框全要素持久化与统一文档模型（文件、图片、命令、提及、引用等）

用户强调：「输入框的持久化还有文件、图片、命令、提及等」。为此我们把输入框底层从「一个纯文本 `Y.Text` + 外面一堆松散 JSON」升级为**单一 `Y.Doc` 多共享类型文档（Composer Document）**：文字、提及、图片、文件、命令/技能选择全部在同一个 `Y.Doc` 的共享类型里表达。这样做有三个直接好处：
1. **一次持久化全部带走**：本地 `drift` 的 `snapshot_blob`（`Y.encodeStateAsUpdate(doc)` 对整个文档编码）和 `composer_local_updates` 增量日志天然包含所有共享类型，不用维护多份容易互相不同步的 JSON 表。
2. **CRDT 事务原子修改，永不脱节**：插入一个图片时「往正文 `text` 写入附件占位 token + 往附件 Map 写元数据 + 往有序列表追加 id」在同一个 `doc.Transact` 里完成；多人多端并发编辑或合并时也按 CRDT 事务边界一致生效。
3. **本地快照恢复 = 完整输入框原样还原**：杀进程重开后，所有结构化元素连同相对位置、顺序、参数原样回来。

#### （A）统一的 `ComposerDoc` 结构（`Y.Doc` 内部包含的共享类型）

| 共享类型键（在 `Y.Doc` 中的名字） | 类型 | 存什么内容 | 说明 |
| --- | --- | --- | --- |
| `text` | `Y.Text` | 正文的**规范 wire 字符串**：纯文本 + 各内联元素的文本链接编码（提及、行内附件引用、引用块/粘贴文本块等） | 与官方 `wireCodec.ts` 序列化格式一致（可直接发模型），里面不放任何私有控制字符 |
| `attachment_order` | `Y.Array<string>` | 附件 `attId` 的**有序 ID 列表**（横滑附件条的排列顺序） | 保证多图/多文件在杀进程恢复后顺序不变，且多人重排附件顺序合并安全 |
| `attachments` | `Y.Map<string, string(JSON)>` | `attId` → 附件完整元数据 JSON（见下方 (B) 的完整字段） | 按 `attId` 存取，与 `text` 中的行内 token 或 `attachment_order` 中的 id 对应；同事务写入/删除防孤儿 |
| `command_state` | `Y.Map<string, string(JSON)>` | 当前输入框已选中的**结构化命令与技能状态**（见下方 (C)） | 保存 slash 命令选择、技能 chip、多技能激活列表与参数草稿，避免技能退化成一段普通文本 |
| `meta` | `Y.Map<string, string(JSON)>` | 文档元信息：`schema_version`（输入框文档结构版本，首版 `1`）、`created_at_ms`、`updated_at_ms`、附件预发送设置（如 `send_original_images` 是否发原图） | 版本号字段方便未来结构升级时做无损迁移 |

（光标 `selection`、远端协作者光标 Awareness 不进共享 `Y.Doc` 文档状态，仍按 §6.4(B) 单独存在本地 `composer_states` 表列里，避免共享文档被个人光标状态污染。）

#### （B）图片与文件（Images & Files）的持久化与双形态位置支持

一张图片或文件在输入框里可能以两种形态出现，**两种都支持并且共用同一份 `attachments` 元数据（不重复上传）**：
1. 横滑附件条附件（默认）：只在 `attachment_order` 里有一个 `attId` 和 `attachments` 里的元数据，正文 `text` 里不必有对应 token（发送时统一按序附在消息 content 里）。
2. 行内附件引用（Inline Attachment Token）：用户在句子中间插入引用某个附件（如「看这张图，把 [截图](kimi-code-composer://attachments/att_01) 里的按钮往右移」），则 `text` 里对应位置有 `[显示名](kimi-code-composer://attachments/<attId>)` 链接 token，而 `attId` 同样在 `attachments` Map 里。提交时按 token 出现顺序与位置解析（对齐官方 `attachmentsToContent`/`useComposerAttachments` 的 `parseAttachmentLinks` 语义），同一个 `attId` 无论引用几次也只上传一次。

`attachments` Map 中每个附件 JSON 持久化的**完整字段清单**：
- 基础标识与类型：`attId`（ULID，跨设备稳定不变）、`kind`（`'image' | 'video' | 'file'`，对齐上游 `attachmentSchema.kind`）、`mime_type`、`size`（字节数）、`width` / `height`（图片/视频宽高，恢复时占位不跳动）。
- 展示名称：`name`（文件原始或默认名）与可选 `custom_name`（用户在输入框里给附件改过的显示名 —— **重命名附件显示名也能持久化恢复**，提交时 wire 块里的 `name` 用 `custom_name ?? name`）。
- **共享元数据与设备私有字段严格分离（第五轮并发/协同修正，消除多设备整 JSON 互相覆盖与进度刷屏）**：因为 `attachments` 是 `Y.Map<string, string(JSON)>`，同一 `attId` 的值是整段 JSON 做 last-write-wins 覆盖 —— 若把上传进度或本机路径放进该 JSON，设备 A 更新 `upload_progress` 或上传完成回写 `upload_state`，就会把设备 B 刚改过的 `custom_name` **一起整值冲掉**；且本机沙盒路径对其他设备毫无意义。因此拆成两层：
  - **留在共享 `attachments` Map JSON 里的跨设备字段（仅这些）**：`attId`、`kind`、`mime_type`、`size`、`width`/`height`、`name`、`custom_name`（重命名显示名，提交 wire 块 `name` 用 `custom_name ?? name`）、`is_text_file`（可选）、`source_path_on_host?`（若该附件是对宿主工作区已有文件的引用而非手机上传文件，记服务器路径，content 可直接用 `path` 引用而不必传 `/files`）。修改共享字段时必须在 `doc.transact` 内**先 `map.get(attId)` 读当前最新值再改单字段后 `map.set`**（禁止拿进入函数前的旧 JSON 快照覆盖写回）。
  - **存本地 drift 表 `draft_attachment_files`（主键 `(host_id, owner_user_key, scope_key, attId)`，永不写进共享 `Y.Doc`）的本机私有字段**：
    - 本地持久副本相对路径（只存相对 `ApplicationSupportDirectory` 的相对路径，防 iOS UUID 变化，见 §6.4(D)）：`original_local_path`（原始母本相对路径）、`edited_local_path?`（`pro_image_editor` 裁剪/涂鸦/加字成品相对路径，**发送默认用 `edited_local_path ?? original_local_path`**，保留母本供杀进程后「继续编辑/还原原图」）、`thumb_local_path`（重开立即显示缩略图）、`exif_oriented`/`compressed`（避免重复压缩降质）。
    - 本机上传与远端映射状态：`client_file_id`（上传幂等键，杀进程重传保持不变）、`upload_state`（`local_only`/`uploading`/`ready_upstream`/`failed`/`missing_local`）、`upload_progress`（0–1，仅内存进度 Stream 驱动 UI，**不进 CRDT 也不频繁写库**，重启后重传自然重置）、`upstream_file_id`（已上传到 Gateway/上游的 `file_id`）、`expires_at?`（上游有效期，临期/过期在**发送预检**或恢复时后台重传换新 `file_id`，但只更新本地表与未投递预检快照，遵守 §4.3 的 body 冻结规则）。
    - 恢复拼装：冷启动读取 `Y.Doc` 的 `attachment_order` 有序 `attId` 列表，LEFT JOIN 本机 `draft_attachment_files` 还原横滑条全部本地状态（100% 本机恢复）；若某附件是本机没见过的他人共享附件（本机无 `draft_attachment_files` 行），显示远端 `name` 缩略信息卡，原件获取/发送依赖其有效 `upstream_file_id`（从 Gateway 附件状态接口按 `attId`/`client_file_id` 查询），本机无原件时不误标 `missing_local` 损坏。
- 文件专属附加字段：`is_text_file`（bool，用于预览或未来插入引用）、`source_path_on_host?`（如上，存共享 `attachments` JSON，提交时 content 块可直接用 `{type:'file', path: ...}` 引用而**不需要上传到 `/files`**，对齐上游 `fileContentSchema` 的 `file_id` 与 `path` 二选一语义）。

#### （C）命令（Commands / Skills）的持久化：文本态与结构化技能态分开又合并

输入框里的「命令」有 3 种存在形式，全部覆盖持久化：
1. 手打的斜杠文本前缀（如 `/compact 重点保留数据库迁移部分`）：本身就是普通字符串，直接存在 `text` 里自然恢复。恢复后 Composer 检测到文本以 `/` 开头会自动重新显示对应的命令提示高亮（不弹打扰面板，只高亮 `/compact` 段）。
2. 从命令面板选中的技能（Skill Command / 技能 chip）：用户从 `/` 菜单选了一个技能（如 `review` 或 `skill:security-check`）后输入参数（如 `src/auth/ 重点看鉴权`）。若只把技能名混在普通文本里，杀进程重开后无法区分用户是「真想调用这个技能」还是「随手打了一串字符」，也无法准确组装上游 `skills` 字段。
   - 我们在 `command_state` Map 中持久化以下结构化字段：
     - `mode`：`'normal' | 'skill' | 'builtin_action'`（当前输入框命令模式）
     - `selected_skills`（JSON 数组，支持官方 `multi-skill-activation` 多技能同时激活）：每项为 `{name: string, path?: string, sourceKind?: string, args?: string, skill_path_ref?: string}`（`name`、`path` 严格按 `GET .../skills` 目录中的真实标识保存，`path` 用于定位同名不同来源技能，避免恢复后同名技能绑错！）
     - `command_display_label`：UI 展示的标签（如 `/skill:security-check` 或 `/compact`），恢复后直接在输入框上方/内部渲染为**可点 `×` 移除的命令 chip**。
     - `active_builtin_action`（可选 JSON）：如果是选中了一个映射到 GUI 动作的内置命令草稿（如 `/compact` 等待填指令、`/goal` 等待填目标），保存 `{action: 'compact'|'goal'|'plan', draft_arg: string}`（`plan`/`swarm` 开关类状态也在 `staged_config` 里对齐保留）。
3. Mention 形式的技能引用（用户用 `@` 在正文中间提到了一个技能）：按 `wireCodec.ts` 编码存为 `text` 里的 `[技能名](kimi-code://skill/<encodeURIComponent(name)>?path=<可选路径>)` 链接（自带 `name` 和可选 `path`），随 `Y.Text` 持久化并在恢复时自动解析还原为技能胶囊 chip。

**发送时的组装规则（Gateway 或客户端 `PromptAssembler` 统一执行）**：
- 如果 `command_state.mode == 'skill'` 或 `selected_skills` 非空：把 `selected_skills` 组装进 prompt body 的 **`skills: [{name, path?, args?}]`** 数组（`args` 取该项 `args` 或当前正文剥离命令头后的参数文本，对齐官方 `useComposerSubmit.ts` 的 `skillCommandArgs` 与 `multi-skill-activation` 分支逻辑），其余正文作为 `text` content 块一并提交。
- 如果 `mode == 'builtin_action'`（例如选中了 `/compact`）：不把它当普通 prompt 发给模型，而是执行对应的动作 API（如调 `:compact {instruction: draft_arg}`），执行成功后按消费规则清空该命令状态（详见 (F)）。

#### （D）提及（Mentions）的持久化与实体绑定恢复

四类 mention 全部以官方 `wireCodec.ts` 兼容的链接字符串存放在 `Y.Text` 中，**链接 href 自带完整实体目标路径/ID，显示 label 与目标地址天然分离持久化**：

| 提及类型（`MentionKind`） | `Y.Text` 中持久化的字符串形态（对齐官方 `wireCodec.ts`） | 恢复后如何还原与点击 |
| --- | --- | --- |
| 文件（`file`）/ 文件夹（`folder`） | `[显示名](src/auth/login.ts)` 或 `[auth 模块](src/auth/)`（文件夹末尾带 `/`），支持行号后缀 `[login.ts](src/auth/login.ts:12)` 或 `#L12` | 用 `wireCodec` Dart 解析器（移植 `classifyMentionHref`、`mentionActionPath`、`mentionActionLine`）识别区间并渲染蓝色文件 chip；点击调 §7.6 侧边栏预览并跳到对应行；按 Backspace 整体删除区间 |
| 技能（`skill`） | `[技能名](kimi-code://skill/<urlencoded name>?path=<可选 encodeURIComponent(path)>)` | 解析 query `name` 和 `path` 还原技能胶囊 chip（紫色/品牌色区分于文件），发送时可保留链接文本或按官方技能激活规则处理 |
| 会话（`session`） | `[会话标题](kimi-code://sessions/<sessionId>)`（`SESSION_LINK_PREFIX = 'kimi-code://sessions/'`） | 还原会话引用 chip（显示目标会话标题快照；点击可跳转目标会话详情 —— 跳转前校验当前用户对该会话的 ACL 权限，无权访问时提示「无权查看该会话」但草稿引用本身不删） |
| 插件（`plugin`） | `[插件名](<PLUGIN_LINK_PREFIX + path>)`（`wireCodec.ts` `PLUGIN_LINK_PREFIX` 前缀格式） | 按 `decodePluginMention` 规则识别为插件 chip；若目标插件已卸载显示降级弱化样式（见下方 (G) 失效处理） |

- 为什么把 mention 存成链接文本放在 `Y.Text` 里对 CRDT 最稳：链接字符串是连续的一段纯字符，Yjs（YATA 序列 CRDT）在合并两端并发编辑时，除非有人精准地把光标插进链接字符串正中间改字符，否则整段链接字符作为连续区间保持相邻；即便不同设备在 mention 前后插入了别的字，也不会破坏链接内部的连续性。恢复时只要重新扫描一遍链接区间即可还原所有 chip 样式与原子删除边界，不需要额外的坐标表。

#### （E）显示层与底层 `Y.Text` 的映射（`ComposerSourceMap`，手机 `TextField` 体验不翻车）

底层 `Y.Text` 存的是 `[login.ts](src/auth/login.ts)` 这样的完整链接字符串，但用户不能在手机上看到一串难看的括号和路径、光标乱跑进括号里。Flutter 显示层维护一个纯函数 **`ComposerSourceMap`**（设计思路对齐官方 `sourceMappedText.ts`）：
1. 解析当前 `Y.Text` 字符串，产出 `segments` 列表：普通文本段 `{displayText, wireStart, wireEnd, displayStart}` 与 token 段（mention / 行内附件）`{displayLabel: '@login.ts' 或 '🖼 截图.png', iconKind, wireStart, wireEnd, displayStart, displayEnd}`。
2. 输出两个字符串/区间映射：`displayText`（送入 `TextEditingController` 显示的干净字符串）与 `wireText`（底层 `Y.Text`），以及双向偏移函数 `wireToDisplay(offset)` / `displayToWire(offset)`。
3. 用户在 `TextField` 里输入/删除文字时：用最小 diff 找出显示层变化区间，通过 `displayToWire` 换算回 `wire` 区间（若删除区间碰到了某个 token 段的一部分，**自动扩展到该 token 的完整 `wireStart..wireEnd`** 实现整颗 chip 原子删除！），再应用到 `Y.Text` 的本地 `Transact`。
4. 渲染 `TextSpan` 时：在 token 段对应的 `displayText` 上套用圆角 chip 背景色、前置小图标字符、主题色文字（视觉接近官方 `mention-pill` 胶囊）。光标位置落在 token 内部时吸附到 token 的左边界或右边界（绝不落在 chip 显示文字中间切一半）。
5. 输入法 composing 保护仍然按 §6.2 规则执行：普通文本段的拼音 composing 不受 token 映射影响；远端 CRDT 更新合并后重算 `ComposerSourceMap` 并同步平移 `selection` 偏移，保证光标位置稳定。

#### （F）发送消费原子性扩展：发消息时「文字 + 附件 + 命令」一起干净清走

升级 §6.3 的发送临界区，Gateway/客户端消费草稿时必须在**同一个 `Y.Doc` 事务**里同时处理以下三类共享状态（以「本次实际发出的清单」为准）：
1. 消费文本区间：记录本次发出的 `consumedWireText` 快照，删除 `text` 对应区间（行内 attachment token 随文本一并移除）。
2. 消费附件：本次被提交进 prompt `content` 的 `attId` 集合（包括横滑条随发的所有附件和正文行内引用到的附件）→ 从事务里移除 `attachment_order` 中对应的 id 项，并删除 `attachments` Map 中对应 key。**未被本次发送引用的其他附件仍留在横滑条上，不会误删！**
3. 消费命令状态：若本次消息消费了 `command_state` 里的技能命令（`selected_skills` 已随该消息作为 `skills` 参数提交）或执行了 `active_builtin_action`（如 `/compact`）→ 清空已消费的 `selected_skills`/`active_builtin_action`，把 `mode` 重置为 `'normal'`（**避免用户发完一条技能命令后，下一条普通消息还自动带着上次的技能或自动重复压缩！**）。
   - 而模型、思考等级、权限模式等会话级运行配置若已在发送前通过 `POST /profile` 应用到会话，本地 `staged_config` 同步标记为「已与 profile 对齐」，下次输入框恢复时从会话 `agent` 帧读取当前真实值显示，不会拿旧草稿配置去覆盖刚同步的状态。

#### （G）本地持久化与恢复流程（包含 `Y.Doc` 全类型快照）及失效降级

1. 本地持久化写入：`composer_states` 的 `snapshot_blob` 直接存整个 `Y.Doc` 的二进制状态（`Y.encodeStateAsUpdate(doc)`，包含 `text`、`attachments`、`attachment_order`、`command_state`、`meta` 全部五个共享类型），`composer_local_updates` 记录 `doc` 上每次 `observe` 回调捕获的全部增量 update 字节（订阅**整个 `Y.Doc` 文档级别的 update 事件** —— 用 `yjs_dart` 在 `Doc` 上暴露的文档更新回调/流，M0 spike 锁定其精确方法签名如 `doc.on('update')`；**不能只监听 `text.observe`**，否则只改了附件 Map 或命令 Map 时不会进增量日志，附件和技能 chip 就会丢！这一点是实现铁律）。`staged_attachments_json` 列在表 1 里保留为**纯查询冗余缓存**（方便列表页快速显示附件数，真实数据以 `Y.Doc` 为准，每次 compact 快照时同步刷新该冗余字段）。
2. 冷启动恢复：
   - 读 `snapshot_blob` → 创建新 `Y.Doc` 并 `applyUpdate` → 按序应用 `composer_local_updates` 未压缩增量 → 一次性拿到完整 `text`、`attachments`、`attachment_order`、`command_state` → 构建 `ComposerSourceMap` 填进 `TextEditingController`、恢复光标（clamp 到 displayText 长度）、渲染附件横滑条与已选命令 chip → 触发一次全量状态扫描校验（见下）。
3. 恢复后的「实体有效性体检」（离线期间宿主或技能库可能已变，恢复后联网第一时间静默检查）：
   - 图片/文件：核对本地持久副本文件是否仍存在（不存在则标 `missing_local` 卡片，保留文字与其他附件）；若需要发上游而 `upstream_file_id` 过期/临期则后台自动续传（§21.2 类型 4）。
   - Mention（文件/文件夹路径）：后台用一次轻量批量 `POST .../fs:stat_many`（上游 `fsStatManyRequestSchema` 支持一次查最多 1000 个路径！源码已核实存在该接口）检查文本中所有 mention 路径是否仍存在。已不存在的路径对应 chip 加**浅橙虚线框弱化提示**，用户点击提示「目标文件当前不在原路径（可能已移动或删除）」，但**不自动删除草稿里的这段文字**，旁边提供一键「移除失效提及」或手动保留。
   - 命令/技能：对照当前会话可用技能目录（`GET /sessions/{sid}/skills` 或 `/skills`）校验 `selected_skills` 里的每个 `name`+`path` 是否仍然可激活：
     - 若某个技能已被禁用、卸载或改名 → 已选命令 chip 显示琥珀警告图标与「技能 `<name>` 当前不可用」提示，提供「重新选择技能」「移除该技能 chip（保留已输入的参数文字 `args` 到正文，不丢已敲的参数）」两个按钮。
     - 若 `command_state` 里记录的技能 `args` 参数文本存在但用户已切换模型导致部分工具不可用：不影响技能文本恢复，按上游正常提交时校验（若上游报 `40415 SKILL_NOT_FOUND` 或 `40912 SKILL_NOT_ACTIVATABLE` 则捕获该码，在 UI 高亮对应技能 chip 提示并允许一键移除后重发，§4.3 已列这两个错误码）。

---

## 7. 会话详情核心功能交互细化

### 7.1 页面布局（手机 / 平板）

- 顶部 AppBar（严格复刻官方 `MobileChatHeader.vue` 结构，详细像素规范见 §7.3）：
  - 单行双层标题导航栏：左侧返回 `<`；中间主标题（会话标题，15px 半粗单行省略）+ 副标题（当前所在项目名/短目录名，如截图的 `kimimi`，11px 弱色；点击标题或副标题弹项目目录信息面板，展示 `root` + `additional_dirs`、git 分支与缺失目录警告）。
  - 右侧依次是：**权限模式图标按钮**（截图红圈感叹号即 `auto` 模式的 `full-access` 图标，点击弹权限 BottomSheet）、**在线协作小头像/图标**（多人会话有他人加入时显示紧凑头像叠层，点击展开在线面板）、**`...` 更多按钮**（打开截图所示 Options BottomSheet：Pin / Rename / Fork session / Side Chat / Archive / Delete）。
  - 弱网状态提示：连接中断/重连时顶部下方出现细状态横幅（绿/黄/灰圆点），不挤占导航栏标题位置。
- 顶部导航栏与底部工具栏的分工（与官方一致）：权限模式开关放顶栏右侧；模型/思考等级 pill 与上下文占用圆环（ContextRing）放在 **Composer 底部工具栏右侧**（对齐官方 `ComposerToolbar.vue`：`ContextUsage` → `model-pill` 的排列）；其余协作功能（成员/ACL 管理、全部展开/折叠、导出 ZIP、Reload、复制 Session ID 等）放在 `...` Options 弹层底部「更多管理」折叠区或长按会话项菜单，不干扰官方六行主结构。
- 消息流区（详细规范见 §7.2，严格对齐 Kimi 官方 Web UI）：
  - 按 turn 分组渲染，支持 `TurnFold` 回合折叠、`ActivityRun` 连续工具汇总折叠、`ThinkingBlock` 思考折叠与每个 `ToolCall` 独立折叠（所有过程信息全部具备不展开模式）。
  - 内联卡片：`notice` 警告条、`todo` 任务清单、`goal` 目标卡、`plan_review` / Plan 审批卡、`approval/question` 审批问答卡、`compaction` 压缩卡、`fork_boundary` 分隔线、`notification` 通知卡、`swarm` 子 agent 汇总卡。
  - 分页：向上滚动接近顶部自动加载更早页（`before_ordinal`），加载失败顶部显示「加载失败，点击重试」。
  - 底部悬浮：官方同款「回到底部 ↓」胶囊 `JumpToBottomPill` + 未读新消息计数（用户上翻阅读超过阈值时不强拉到底部）。
- 底部 Composer：
  - 横滑附件预览条（图片显示圆角缩略图、上传进度环与失败重传角标、可单独删除或点编辑；文件显示类型图标+名称+大小，点击弹基本信息 Sheet 含 MIME/大小/预览/下载）。
  - 多行输入框（最大高度约 6 行，内部滚动；支持拼音 composing、Yjs 远端光标着色、mention 高亮）。`@` 或工具栏 `@` 按钮弹 mention 面板；行首 `/` 弹命令面板（不要拦截代码块中间的正常 `/` 路径输入，参考官方 `findLeadingCommand` 只对行首或开头匹配命令）。
  - 底部工具栏（对齐官方 `ComposerToolbar`）：左侧 `+`（图片/附件/文件）与模式小 chips（`Plan`、`Goal`、`Swarm`、队列计数 chip `排队 2` 点击展开队列面板），右侧依次是 **上下文占用圆环按钮（ContextRing + 百分比，点击弹上下文占用面板）**、**模型/思考等级 pill**（如 `K2.5 · High`）和发送/停止键。权限模式改由顶栏右侧权限图标按钮切换（见 §7.3），不再重复放在底部 chip。
  - 右侧发送/停止组合键（详细语义对齐 Pi `streamingBehavior` 与「先撤队列再停轮」经验，见 §20.3）：
    - `idle` 且无排队：主按钮发送（`delivery` 默认；也可在设置里改默认排队行为）。
    - `running`：发送键按用户偏好 `running_send_mode`（`queue` 排到最后 / `steer` 引导当前轮）发送，并提供分裂下拉可临时切换（文案明示「插队 = 当前工具批次跑完后在下一次模型调用前插入」，不是立即杀掉正在跑的命令）；旁边红色停止方块**默认执行「全部停止」（Gateway `:stop {scope:'all_pending'}`：先撤回剩余队列项再取消当前轮，防止停完当前轮下一条又自动跑起来）**，长按/菜单可选「仅停止当前轮（队列继续）」（`scope:'active'`）。
  - 队列展开面板（BottomSheet 半屏或拖拽展开）：顶部 active 正在执行卡；下方可拖拽 `queued` 列表（拖动手柄、当前拖动者标签、「插队」按钮调 `prompts::steer`、「删除」调 queue `:abort`）；乐观 UI 立即重排，若收到 `409` 队列版本冲突则回弹并提示「队列顺序已被他人更新」。

### 7.2 对话状态处理、全流式渲染、折叠（不展开）模式与官方一致 UI

以下规范逐项对照了官方 Web 前端源码（`apps/desktop/src/renderer/features/chat/` 与 `core/conversation/reducer.ts`、`ui/style.css`），Flutter 端按此实现，确保状态无遗漏、所有内容流式展示、所有过程块均支持不展开模式、视觉与官方一致。

#### （A）Reducer 与流式数据规则（精确对齐官方 `reducer.ts`）

- 对话数据结构：`Turn`（`turn_id`、`ordinal`、`kind`、`status`(`running`/`ended`)、`outcome`(`completed`/`interrupted`/`failed`)、`prompt_ids`、`retry`、`steps`）下挂有序 `items[]`。`itemFields` 通用含 `item_id` 等标识。
- 六类 `ConversationItem` 全覆盖：
  1. `user_message`：`text`、`attachments`、`skills`、`placement`（`opener` 轮首 / `steer` 插队消息 —— `steer` 渲染时加「插队引导」小标签，与轮首消息视觉区分）、`origin.kind`（`user`/`skill`/`plugin_command` 等：技能激活来源渲染技能胶囊卡片而非冗长原始指令文本，参考官方 `conversationToTurns`/`userMessageText`）。
  2. `assistant_message`：`text` 流式正文。
  3. `reasoning`：`text`（流式通过 `field:'text'` 的 `item.delta` 追加）、`started_at`、`duration_ms`。
  4. `tool_call`：`name`、`stage`（`input` / `awaiting_approval` / `executing`）、`input`（完整 JSON 参数）、`input_text`（流式参数原文）、`display`（结构化展示数据，如 `kind:'plan_review'` 计划审阅块）、`output`、`media`、`error`、`note`、`fields`、`task_id`、`interaction_id`、`agent_refs`（`[{agent_id, role: child|member, swarm_index?, task_id?}]`，是工具卡关联子 Agent 详情与 Swarm 成员状态的官方直连字段）、`started_at`、`ended_at`。
  5. `notification`：`title`、`body`、`severity`（`info|warning|error`）、`notification_type`、`source`、`task_id`/`agent_id`、可选 `output`（`file`/`preview`/`bytes`/`truncated`）与 `answer`（问答回执 `answers`/`note`）。
  6. `system`：`kind:'compaction'`（`trigger: manual|auto`、`instruction`、`tokens_before`/`tokens_after`、`compacted_count`、`summary`、`error`）或 `kind:'fork_boundary'`（`source: btw|fork`、`forked_from`）。
- 帧到 Store 的映射严格一致：
  - `turn`（started/ended/corrected）：替换 turn header，**保留本地已有的 `items`**；新 turn 按 `ordinal` 找插入位置，不盲目 append。
  - `turn.updated`：`step` 按 `index` upsert 进 `steps`；`retry` 直接替换（缺省即清除重试状态）。
  - `item`（started/ended）：按 `item_id` 全量 upsert（若同 id 已存在则原位替换，否则 append 到该 turn 尾部）。
  - `item.updated`：对 `set` 做浅合并到该 `item`（更新 `stage`、`fields`、`display`、`output` 等）。
  - `item.delta`：向 `item[field]`（`field ∈ {'text','input_text','output'}`）做字符串尾部拼接（`null`/不存在从 `''` 开始），若目标字段当前是非字符串则忽略防御。
  - `item.removed`：按 `item_id` 从 turn 移除（**必须实现**——官方注释明确请求重试重启 step 时未完成 item 会收到此帧，漏做会留下幽灵半截工具卡）。
  - `turns.removed`：按 `turn_ids` 集合移除（undo/清空上下文）；`turns`（页）：`mergeLatestPage` 语义——在本地 `turns` 中找到页首 `turn_id` 作为锚点，保留锚点之前的历史页、替换锚点及其之后为最新页；找不到锚点才整页替换。上翻历史用 `prependOlderPage` 前插。

#### （B）对话中状态机与 UI 呈现（全场景处理）

| 对话状态 | 权威数据源 | 界面表现（对齐官方组件） | 可执行操作 |
| --- | --- | --- | --- |
| 空闲 `idle` | `agent.status='idle'` 且 `activity='idle'` | 无工作状态指示，发送键正常可用 | 正常发送、编辑标题、模式切换 |
| 思考中 / 工具执行 / 生成正文 | `agent.status='running'` 或 turn `status='running'` | 底部 `WorkingIndicator`：官方吉祥物双眼圆脸图标 + **1.6s 呼吸动画文案**，文案随当前活动实时切换（`正在思考…` / `正在使用 <工具标签>…`（来自 `summarizeLive`）/ `正在整理回复…`） | 发送键变为停止方块（`:cancel`）；输入框始终可继续打字并选择排队/插队；子 agent 卡独立停止 |
| 等待审批 / 等待回答 | `interaction` 帧 `status='pending'` 或 session `pending_interaction != 'none'` | 状态行变为琥珀色静态「等待你的确认 / 等待你的回答」（**停止呼吸动画**，避免误导用户以为模型还在跑）；对应审批卡/问题卡自动滚动锚定并高亮边框；`stage='awaiting_approval'` 的工具行高亮琥珀色「待审批」状态并与审批卡双向联动 | 批准/本会话放行/拒绝/回答；处理人广播后状态即时收敛 |
| 模型请求自动重试中 | `turn.updated` 携带 `retry`（`nextAttempt/maxAttempts/delayMs/statusCode/errorMessage`） | 在运行 turn 底部显示重试行（对齐官方 `retryPresentation.ts`）：先清洗错误（剥离 `[provider.*]`、`APIStatusError:`、`HTTP <code>` 前缀，若是 JSON 则提取 `error.message`/`message`），展示「第 n/max 次尝试 · X 秒后重试」倒计时；点开展开看原始错误码与详情；`retry` 清除即自动隐藏 | 可随时点停止取消整个 turn |
| 上下文压缩中 / 预约压缩 | `agent.compacting` / `pending_compaction` / `system:compaction` item | 顶部或流底部显示 `LiveCompactionRow` 压缩行（`正在压缩上下文…` 带进度动画；预约态显示「已安排压缩，将在本轮结束后执行」）；历史位置渲染 `CompactionPanel`（手动/自动标签、`tokens_before → tokens_after` 变化与节省量、`compacted_count` 条数，展开看 `summary` 或 `error`） | 压缩期间消息可入队；`:compact` 互斥锁防重复点击 |
| 手动停止（中断） | turn `outcome='interrupted'`（注意上游 `:cancel` **只停当前轮，剩余队列项默认会继续执行** —— 若走默认「全部停止」由 Gateway 先撤回队列再 cancel，见 §20.3） | 轮尾显示灰色「已停止」小标签；若用户选的是「仅停止当前轮」则队列面板继续执行，若是「全部停止」则未执行的队列项已被撤回并显示「已撤回 N 条排队消息」操作条（支持一键恢复到发起人个人草稿） | 「继续」快捷按钮（调 `:continue`，从断点续做且提示模型不重复已完成步骤）+ 停止剩余后台任务 |
| 轮次失败 | turn `outcome='failed'` / `turns.failed` | `TurnFailedCard` 失败卡（对齐官方）：清洗后的错误标题与摘要 + 展开完整错误详情；订阅页加载失败显示 `turns.failed` 的重试占位页而非空白 | 「继续执行」（`:continue`）+「重发此轮」（取 opener 文本与附件一键重发，复用新 `prompt_id`） |
| 后台任务运行（主循环空闲） | session `activity='background'`（`agent.status='idle'`） | 底部浅色静态胶囊「后台任务运行中 · N 个」（**不显示主对话转圈**，允许用户正常发新消息），列表会话行同样显示后台任务标记 | 点击展开后台任务面板（`task` 帧中 `detached: true` 的任务），支持停止（`task.stop`）或唤醒 |
| 临时警告/提示 | WS `notice` 帧（`level`、`title`、`code`、`msg`） | 流内/底部黄色或红色细提示条（如 `model.not_configured`、压缩未完成告警）。官方 `notice` 不入 turns 且重订阅不重发，客户端缓存 `notice_id` 防网络抖动重复显示 | 提供「去配置模型」跳转或关闭按钮 |

#### （C）不展开（折叠）模式规范：所有过程信息均可不展开

用户补充要求「思考、工具调用信息全部具备不展开模式」，设计为**三层独立折叠 + 全局折叠策略**，既完全对齐官方默认行为，又提供一键全折叠开关：

1. 单个块自身折叠（每个块默认都能独立不展开）：
   - `ThinkingBlockWidget`（对齐 `ThinkingBlock.vue`）：默认 `open=false`。**折叠头** = 思考灯泡图标 + 「正在思考」/「思考过程」标题 + 耗时（流式每秒刷新已用时间，完成显示 `duration_ms` 格式化时长，如 `· 3.2s`）+ chevron。点击展开看流式思考正文（次要文本色 `text-muted`，限高滚动）。
     - 流式结束自动收起：默认与官方一致（`streaming` 从 true→false 自动 `open=false`）；同时提供个人设置「思考完成后保持展开」供想盯着看的用户切换。
     - 超长展开体瞬时渲染：官方在展开流式超高内容时用 `instantReveal` 跳过展开动画防卡顿，Flutter 对超过一屏高度的思考/输出同样直接显示不用 `AnimatedSize` 拉长动画。
   - `ToolCardWidget` + 通用 `ToolDisclosure`（对齐 `ToolDisclosure.vue`）：
     - **折叠态只渲染一行 `ToolLine`**（无边框、无卡片底色，这是官方视觉清爽的关键）：
       - 左侧 `20dp` 工具图标位 + `8dp` 间距；
       - 中间标题/摘要（`toolLabel` + `toolSummary` 规则，超长单行省略，命令与路径在中间省略）；
       - 可展开时紧跟一个小 chevron 箭头（`chevron-right`，展开后旋转为向下）；
       - 右侧状态指示：`ok`（不显示额外图标，保持干净）、`running`（运行圆点/细转环）、`suspended`（黄点）、`error`/`cancelled`（红叉图标，整行关键摘要可变危险色）、`awaiting_approval`（琥珀小胶囊「待审批」）。
     - 工具的三个流式阶段都有对应折叠态表现：
       - `stage='input'`（参数流式生成中）：`input_text` 实时增量累加，边接收边用**容错局部解析**提取 `path`/`file_path`/`command`/`pattern`/`query` 等已知字段立即刷新折叠行摘要；参数还没拼出时显示「<工具名> · 正在准备参数…」；JSON 未闭合绝不抛异常。
       - `stage='awaiting_approval'`：折叠行尾显示琥珀色待审批态，点击可直接定位/展开内联审批按钮。
       - `stage='executing'`：显示运行中圆点与已用时长；`field:'output'` 的增量输出**在折叠状态下也持续写入内存模型与本地缓存**（只是不渲染 body），因此用户中途点击展开时能看到完整的实时输出，无内容缺口。
     - 默认展开白名单（最小化）：只有需要用户立即决策的卡（内嵌审批的 `PlanTool`/问题工具，或上游 `defaultExpanded == true` 的工具）默认展开；**其余所有工具（包括 Bash/Read/Edit/Grep/Glob/MCP 等）默认全部处于不展开单行模式**。完成且无输出的工具折叠行不可展开（隐藏 chevron），有参数/输出/错误详情才可展开。
   - `ActivityRunWidget`（官方「工具调用汇总」行，对齐 `ActivityRun.vue`）：
     - 把两个 `assistant_message` 正文之间连续的思考与工具项聚合为一个过程组（对应官方 `chatTurnRendering` 分组逻辑）。
     - 由设置项 **「工具调用汇总」（`activityRunFolding`，与官方同名且官方默认开启）** 控制：开启时整组在不展开模式下只显示**一行摘要**——运行中用 `summarizeLive` 实时更新当前动作（例如「读取 `main.dart`、运行 `flutter test` · 12s」，带呼吸动画与运行状态点），结束后用 `summarizeActivity` 显示静态总结（例如「读取了 3 个文件、运行了 2 条命令 · 耗时 18s」）。对应 i18n 文案与官方一致：`工具调用汇总` / `回答过程中，连续的工具调用自动汇总为一行摘要`。
     - **双层折叠互不干扰**：点开 `ActivityRun` 后，里面的每个思考块、每个工具卡**仍然保持它们各自的不展开状态**（不会被连带全部摊开），用户想看哪一步再单独点哪一步。关闭「工具调用汇总」则退回逐项平铺（每项自身仍默认折叠）。
   - `TurnFoldWidget`（整轮过程折叠，对齐 `TurnFold.vue`）：
     - 对应官方设置「消息自动折叠 / 回合自动折叠」（`turnFolding`，提示文案「回合结束时自动折叠工作过程，仅展示总结」）。官方默认关（`turn-folding !== '1'`），但为满足本次「全部都具备不展开模式」，我们在设置中提供三档默认视图策略供用户选：**官方均衡模式（默认：思考折叠 + 工具汇总行折叠 + 工具单行折叠）**、**极简全折叠模式（额外默认开启回合折叠，一轮只留用户问题、一行过程摘要与最终回复正文）**、**全展开模式（所有块展开，仍可手动单个收起）**。
     - 开启回合折叠后：最终总结性正文之前的工作过程收进 `TurnFold` 头部（摘要行 + 步骤/工具计数 + 总耗时），回合流式进行中强制展开过程以便观察（官方 `effectiveOpen = streaming || open`），回合结束时自动收起；用户手动点击头部可随时展开/收起，状态持久化。
   - 全局快捷操作：会话更多菜单或过程区长按提供「全部展开 / 全部折叠过程」按钮；单块/组/轮的展开状态以 `(session_id, state_key)` 存入本地 `drift` 表（key 规则同官方：`thinking:<item_id>`、`tool:<item_id>`、`activity:<first_item_id>`、`turn-fold:<turn_id>`），切会话或重启 App 回来保持用户的展开选择（流式结束的自动收起规则除外）。

2. 专用工具卡片渲染映射（全部先有一行折叠摘要，展开后展示对应富内容）：

| 工具（`normalizeToolName` 归一后） | 折叠行摘要（参数/实时流式提取） | 展开体内容（对齐官方 `tool-calls/*.vue`） |
| --- | --- | --- |
| `Bash` / shell | `$ <command 首行摘要>` + 右侧运行/错误状态 | 等宽字体命令全文 + 终端风格 `output`（流式追加、最大高度内部滚动、保留滚动位置 `scrollTop/Left`、过长截断标记 `note`/`truncated`）、退出码与耗时、后台运行/转后台按钮（若 `task_id` 在） |
| `Read` | 文件路径（含 `:行范围`） | 代码预览（语法高亮、行号、过长分页/滚动） |
| `Edit` / `Write` / `MultiEdit` | 文件路径 + `+N / -M` 变更行数徽标 | 彩色 diff 视图（增行 `#DAFBE1`/深色 `rgba(46,160,67,0.15)`、删行 `#FFEBE9`/深色 `rgba(248,81,73,0.10)`、行号、上下文折叠）；`display` 或 `fields` 中的 diff 直接渲染，避免本地重算与真实结果不一致 |
| `Grep` / `Search` / `Glob` | 搜索模式或 glob 规则 + 命中数 | 结果列表（文件路径可点弹文件预览）或空结果文案 |
| `Agent` / `Task` / `Swarm` | 子任务描述或「派发 N 个子 Agent」+ 完成计数（利用 `agent_refs` 汇总 `role=child/member`） | 子 Agent 成员列表卡（名称、phase/outcome、当前活动行、停止按钮），点击直达 §7.4 子 Agent 详情；`swarm` 工具结果可用 `result_summary` 渲染各子项结论 |
| Plan 相关（`PlanTool` / ExitPlanMode 审批） | 「计划审阅」+ 审阅状态（待审阅/已批准/已拒绝） | 渲染完整 Plan Markdown；审阅状态优先用 `interaction` 实时状态，持久态同时兼容 `tool_call.display` 中 `kind:'plan_review'`（含 `plan`、`path`、`options[{label,description}]` 方案选项按钮与 `review.state`/`selected_option`/`feedback` 回执），支持多方案单选后再批准/拒绝 |
| `Todo` / 任务清单 | 「任务进度 done/total · 当前进行中项标题」 | 三态勾选清单（`pending` 空心圆 / `in_progress` 半满圆蓝点 / `done` 绿勾划线），与顶部/侧栏 `todo` 帧状态同步 |
| `Goal` | 目标标题与动作（创建/暂停/恢复/完成） | 目标详情与完成判据、统计信息（与 `goal` 帧联动） |
| `AskQuestion` / 问答工具 | 问题首题摘要 + 状态（待回答/已回答 N 题） | 内嵌问题表单或 `AskAnswerReceipt` 回执样式（`notification.answer` 或工具 `fields` 中的答案、备注） |
| `Skill` | 技能胶囊（名称 + `args` 参数预览） | 技能说明与调用详情 |
| 后台任务（`BackgroundTask` / `WaitFor` / `Cron`） | 任务描述或命令 + 后台运行/完成状态 | 输出预览（`task.watch` 拉增量）、detach/stop 操作、cron 周期信息 |
| MCP 工具（`mcp__*`）与插件工具 | `server · tool` 名称 + 主要参数值 | 格式化 JSON 参数与格式化输出（先尝试 JSON pretty-print，失败按纯文本显示） |
| `GenericTool`（未识别工具兜底） | 工具名 + 首个标量参数摘要 | 格式化参数区 + 输出文本区 + `media` 图片/视频缩略图（点击大图预览） |

#### （D）全流式渲染管线与滚动锚定（性能与体验保障）

- 所有文本类信息（`reasoning.text`、`assistant_message.text`、工具 `input_text`、工具 `output`）全部走 `item.delta` 流式追加，配合 `item` 全量校准；状态类（`agent`、`queue`、`goal`、`todo`、`task`、`interaction`）实时替换即时生效。
- 渲染节流：WS 帧到达立即更新内存 Store（保证模型顺序一致），但对 UI 的通知合并采用 **40–50ms 定时器 flush**（与官方 `useConversations` 的 50ms `markDirty` 节流一致）；`context` 帧本身上游已 250ms 节流。
- 列表性能与稳定性：使用懒加载 `ListView.builder` + 按 `item_id`/`turn_id` 的稳定 `ValueKey`；正文 `assistant_message` 与展开的代码/diff 块内部滚动位置在组件销毁重建时保存恢复（对齐官方 `ToolCall.vue` 的 `scrollSurfaces` 记忆逻辑）。
- 流式 Markdown 容错：要求渲染器能正确处理**未闭合代码围栏 ```**（把当前剩余内容包在代码块内渲染，下一段 delta 到达时平滑延续，不闪烁成普通段落）。`gpt_markdown` 若实测对半闭合表格/代码块跳动明显，则在上层加一个 30 行的「围栏计数补齐器」在送入渲染器前临时闭合未闭合代码块（仅影响当帧渲染，不修改存储原文），确保流式代码块高度稳定。
- 吸底与阅读不打架（对齐官方 `PinScroll` / `JumpToBottomPill`）：
  - 仅当用户当前贴底（距底部 ≤ 80dp）时，新流式内容到达才自动跟随滚到底部。
  - 用户向上滚动离开底部即锁定阅读位置（展开/收起任何工具卡也不把页面拽走），右下浮现「↓ 回到底部」胶囊（有新内容时带新消息计数），点击滚到底部并恢复自动跟随。
  - 展开/收起任意块后调用头部锚定逻辑：若点击的折叠头部原本在视口内，保持该头部屏幕位置不跳动（对齐官方 `pinScroll`）。
- 展开/收起动画：统一 180–220ms `easeOut` 高度淡入，但内容高度 > 1.2 倍屏高或当前处于流式快速追加时直接瞬时切换（对齐官方 `instantReveal`）；尊重系统 `MediaQuery.disableAnimations`（关闭时停用呼吸动画与过渡）。

#### （E）与 Kimi 官方一致的视觉规范（精确 Token，不写死杂色）

从 `apps/desktop/src/renderer/ui/style.css` 提取官方 CSS 变量，做成 Flutter `ThemeExtension<KimiTokens>`，支持浅色 / 深色 / 跟随系统三档（对齐官方 `data-color-scheme`）：

| Token | 浅色值 | 深色值 | 用途 |
| --- | --- | --- | --- |
| `--color-bg` | `#FFFFFF` | `#121212` | 聊天主背景 |
| `--color-surface` / `--color-well` | `#F5F5F5` | `#1F1F1F` | 次级面板、展开体底槽 |
| `--color-surface-raised` | `#FFFFFF` | `#292929` | 浮层、菜单、审批卡 |
| `--color-sidebar-bg` | `#F9FBFC` | `#0D0D0D` | 平板左侧栏 / 抽屉背景 |
| `--color-user-bubble-bg` | `#F5F5F5` | `#292929` | 用户消息气泡底色（官方浅灰泡，不是蓝泡） |
| `--color-text` / `strong` | `rgba(0,0,0,0.90)` / `#000` | `rgba(255,255,255,0.84)` / `#FFF` | 正文/强调文本 |
| `--color-text-muted` / `faint` | `rgba(0,0,0,0.60)` / `0.45` | `rgba(255,255,255,0.56)` / `0.42` | 工具折叠行标题、思考正文用 `muted`；占位说明用 `faint` |
| `--color-separator` / `line` | `#00000021` / `rgba(0,0,0,0.2)` | `#FFFFFF1F` / `rgba(255,255,255,0.18)` | 细分隔线与卡片边框 |
| `--color-accent` / `soft` | `#1783FF` / `#E8F3FF` | `#1A88FF` / `rgba(26,136,255,0.1)` | 主按钮、链接、激活态、发送键 |
| `--color-success` / `soft` | `#0E7A38` / `#E7F6EE` | `#3FB950` / `rgba(63,185,80,0.14)` | 完成/通过 |
| `--color-warning` / `soft` | `#96590A` / `#FBF1E0` | `#D29922` / `rgba(210,153,34,0.14)` | 审批待处理/警告 |
| `--color-danger` / `soft` | `#C0392B` / `#FBEAEA` | `#F85149` / `rgba(248,81,73,0.14)` | 错误/停止/删除 |
| `--color-diff-add-bg` / `del-bg` | `#DAFBE1` / `#FFEBE9` | `rgba(46,160,67,0.15)` / `rgba(248,81,73,0.10)` | diff 增删行背景 |

- 字体与字号梯度：UI 与正文默认用系统字体栈（iOS `-apple-system`/SF Pro、Android Roboto + 系统中文回退，与官方 `--font-ui`/`--font-transcript` 一致），代码与命令用等宽字体（iOS SF Mono / Android monospace，可通过设置换 `JetBrains Mono`）。字号对齐官方：`--ui-b1: 15`、`--ui-b2`/`--text-base`（工具行与折叠头）`14`、`--md-b1`（Markdown 正文）`14`（平板可随设置缩放 +1~2px）、代码块字号 = 正文 `-2`（约 12–13px）。
- 圆角与间距 token（直接复用官方数值）：`xs 4`、`sm 6`、`md 8`、`button 10`、`lg 12`、`xl 16`、`2xl 20`、**`composer 32`（官方输入框大圆角 32dp，内嵌附件圆角随之同心收缩）**、全圆 `999`。工具行 gutter `20dp` + gap `8dp`、过程组内子项间距 `4dp`、turn 之间留白 `20–24dp`。
- 输入区外观对齐官方 Composer：底部居中大圆角（32dp）容器，浅色白底+细边框、深色 `#1F1F1F`/`#292929` 抬升面，内部上方是自适应输入区，底部一行放左侧工具小圆钮（`+` 附件/图片、图片、 `@` mention、`/` 命令）与模式 chips，右侧品牌蓝圆形/圆角发送键（运行中变为圆角停止键，内嵌实心方块图标）。工具折叠行与思考折叠行**保持轻量单行无边框**，不要做成一堆厚重卡片，这是与官方观感一致的核心。
- 图标与状态点：采用与官方一致的简洁线性图标（`lucide_icons` 或 Material 线性图标，stroke 风格统一，工具图标 16–20dp、chevron/状态 14–16dp）；吉祥物 `WorkingIndicator` 的圆脸双眼用 `CustomPainter` 30 行绘制（官方 `.wi-face` 造型），呼吸文案用 1.6s `Curves.easeInOut` 透明度/轻微亮度动画。
- 视觉走查验收：M2 结束时跑自动化/半自动截图对比——在官方 `kimi web` 与 Flutter App（手机竖屏 + 平板横屏，浅色+深色）中打开**同一个真实会话**，针对「思考折叠/展开、ActivityRun 汇总折叠/展开、Bash/Edit/Read 折叠/展开/运行/失败、Plan 审阅、审批待处理、Goal、压缩卡、停止与失败态」逐项并排核对字号、间距、颜色、圆角和文案，列入验收清单。

### 7.3 会话顶栏权限按钮、Options 菜单（含 Side Chat）与上下文占用查看

以下细节直接对照官方 `MobileChatHeader.vue`、`mobile-shared.css`、`useSideChat.ts`、`btwService.ts`、`ComposerContextUsage.vue`、`ContextComposition.vue`、`ContextSummaryBody.vue` 核实编写（截图中的红色感叹号图标已确认是 `auto` 权限模式的 `full-access` 图标，而非报错警告）。

#### （A）移动端顶栏精确结构与像素规格（`MobileChatHeader`）

- 外框（`.m-nav-bar`）：总高度 `44dp + max(状态栏安全区 top, 6dp)`，左内边距 `8dp`、右内边距 `12dp`、底部 0；背景 `--color-bg`（浅色 `#FFF` / 深色 `#121212`），底边 `0.5dp`（hairline）细线 `--color-line`。
- 左区：返回按钮热区宽 `40dp`、高 `44dp`，图标 `chevron-left` 28dp、stroke `2.2`。
- 中区（`flex: 1`，左对齐两行，间距 `1dp`）：
  - 标题：字号 `15px`、字重 `600`（semibold）、颜色 `--color-text`、单行溢出省略。
  - 副标题：当前项目名（如截图 `kimimi`），字号 `11px`、颜色 `--color-text-faint`、单行省略。
- 右区（间距 `4dp`）：
  1. **权限模式按钮（`.mch-perm-btn`）**：热区 `40×44dp`。
     - 三档图标与颜色精确对齐官方：
       - `manual`「始终询问」：图标 `hand`（手掌），颜色 `--color-text-muted`（灰）。
       - `yolo`「必要时询问」：图标 `shield-question`（问号盾牌），颜色 `--color-warning`（琥珀黄 `#96590A` / `#D29922`）。
       - `auto`「完全自动」：图标 `full-access`（圆圈感叹号，`!`），颜色 `--color-danger`（红 `#C0392B` / `#F85149`）—— **就是截图里的红圈感叹号，表示当前会话处于「完全自动」权限模式**。多人协作时把「他人正在占用/审批」等提示放到会话内横幅，不占用这个权限图标以免歧义。
     - 点击弹出权限 BottomSheet（`BottomSheet`，标题 `权限`）：三行选项卡纵向排列，间距 `8dp`、内边距 `8–12dp`。每行：最小高 `64dp`、内边距 `12dp`、圆角 `12dp`（`--radius-xl`）、底色 `--color-surface-sunken`、左侧模式图标 + 标题与描述两行 + 当前选中项右侧蓝色对勾（`check`）。选中行样式：背景 `--color-accent-soft`、边框 `--color-accent-bd`。
       - 官方中文文案原样采用：
         - `始终询问` / `仅自动读取，其余操作逐一向你确认`（`manual`）
         - `必要时询问` / `自动完成常规修改和命令；高危操作、提问和计划仍会问你`（`yolo`）
         - `完全自动` / `所有操作和判断自动完成；只有计划模式下的计划仍会等你审阅`（`auto`）
     - 交互：点选立即调 `POST /sessions/{id}/profile {agent_config:{permission_mode: mode}}`（走 L3 字段级乐观锁，受 `permissionModeRev` 保护）并关闭弹层；WS `agent` 帧到达后校准选中态。权限控制：仅会话 `editor`/`owner` 可切换（viewer 提示无权限）；切到 `auto` 若项目策略要求确认则先弹风险确认。上游报错 `401/403/409xx` 时回滚选中态并显示具体原因。
  2. **`...` 更多按钮（`.mch-more-btn`）**：热区 `40×44dp`，图标 `dots-horizontal` 28dp，打开下方 Options BottomSheet。

#### （B）Options BottomSheet（截图菜单完整实现）

- 容器样式：底部圆角上沿弹层（`BottomSheet`），顶部居中短横条拖拽把手（宽 ~36dp、高 4dp、圆角全圆、灰色 `--color-fill-3`），标题 `Options`（中文默认「选项」，支持语言切换，英文与官方 1:1 用 `Options`），下方列表区垂直留白 `12–16dp`。
- 行样式（`.m-sheet-row`）：最小高度 `50dp`、水平内边距 `12dp`、左侧 `sm` 图标与文字间距 `12dp`（`--space-3`）、文字 `14px` `--color-text`、行圆角 `12dp`、点击态背景 `--color-hover`；Delete 行加 `is-danger`（图标与文字均为 `--color-danger`）。顺序与截图完全一致：

| 菜单项 | 图标（对齐官方） | 执行动作（官方 API + 我们的锁/权限） | 完成后的界面反馈与异常处理 |
| --- | --- | --- | --- |
| **Pin / Unpin**（置顶/取消置顶；英文文案官方 `pin` / `unpin`） | `pin`（图钉，置顶项已置顶时可显示实心高亮或在会话列表行显示置顶小标） | 上游持久化：`PATCH /api/v1/ui-preferences`，body `{ops: [{op: pinned ? 'remove' : 'add', key: 'sidebar.pinned_sessions', value: sessionId}]}`。置顶自定义排序可配 `sidebar.pinned_order`。**Gateway ACL 过滤注意**：上游 `ui-preferences.json` 是宿主级共享文件，Gateway 代理读取 `/ui-preferences` 后**必须按当前 `user_id` 的 ACL 过滤掉其无权查看的 `pinned_sessions`/`pinned_workspaces` id 再下发**；同时 Gateway 在 `user_preferences` 表记录每人自己的置顶视图（默认跟上游已授权项合并去重），防止 A 的置顶把 B 的私有会话 ID 暴露给 B。变更通过上游 WS 全局 `type: 'ui_preferences'` 事件实时同步到同宿主其他端（包括官方 Web） | 乐观更新置顶图标并立即把会话移入列表「置顶会话」（Pinned sessions）分组；失败回滚并 toast。`40401` 会话不存在则移除失效置顶 id |
| **Rename**（重命名） | `pencil` | 关闭 Options 后弹出第二个重命名 BottomSheet（标题「重命名」，输入框预填当前 `title` 并全选文本，主按钮 `保存`）。官方细节对齐：trim 后非空才能保存；**中文输入法拼音候选（IME composing）未结束时按回车不触发提交**（官方 `isImeKeyEvent` 判断，Flutter 通过 `onSubmitted` 检查 `controller.value.composing.isValid` 拦截）。调 `POST /sessions/{id}/profile {title}`（走 L4 `metadata_rev` 乐观锁） | 顶栏标题与列表标题乐观更新，上游 `session_event` 校准；`409` 冲突时提示「标题已被他人修改」并提供重载。`viewer` 角色隐藏此项（或在点击时提示权限不足） |
| **Fork session**（分叉会话，默认走「指定分叉点分叉并回填原文编辑」） | `git-fork` | 关闭菜单弹出分叉起点选择 Sheet（默认当前最后一轮，也可选更早的用户消息轮次；输入自定义标题）：调 Gateway 封装接口（见 §20.4），由 Gateway 把所选 `turn_id`/`ordinal` 解析为上游要求的 **`turn_number`（数值持久层 turnId，不是 `ordinal` 或数组下标！）** 作为 `turn_index` 传给 `POST /sessions/{id}:fork {title, turn_index}`。受 `lifecycle` 租约锁保护防双击；压缩中/历史锁占用时上游 `SESSION_FORK_ACTIVE_TURN` 映射为 **`40901 SESSION_BUSY`**（Gateway 监听压缩结束可在 30s 内自动重试一次），找不到轮报 `40001` | 创建成功跳转新分叉会话，并把**分叉起点那条用户消息的原文自动放入新会话的草稿输入框（不自动发送，等用户修改后手动发送）**（Pi `fork` 返回 `{text}` 到编辑器的思路，实现见 §20.4）；若用户选「仅克隆不修改」则输入框为空直接可用 |
| **Side Chat**（侧聊 / 只读旁路问答） | `side-chat`（官方吉祥物气泡图标） | 打开/唤起侧聊面板（若当前会话无活跃侧聊，询问或直接创建一个：`POST /sessions/{id}:btw` → 拿 `{agent_id}`）；若有多个活跃侧聊则列出侧聊标签页并允许新建/切换。详细协议与多人协同见下方（C）小节 | 侧聊面板独立关闭不影响主对话。注意：如果会话绑定了 worktree 尚未就绪，官方会拒绝并报 `sideChat.waitsForWorktree`，客户端提示「工作区准备完成后可用侧聊」 |
| **Archive / 取消归档（Unarchive / Restore）**（归档 / 恢复） | `archive`（归档态用 `restore` / 反转图标） | 根据会话当前 `archived` 状态调用 `POST /sessions/{id}:archive`（归档）或 `:restore`（恢复）。加 `lifecycle` 租约锁防并发 | 成功后 toast（归档时显示 Snackbar 带「撤销」按钮——撤销即调 `:restore`），关闭当前详情页返回会话列表，并将该会话在本地 `drift` 投影中更新 `archived` 状态（Open/Archived 分组立即正确移动）。若会话正在执行任务，归档前弹提示说明（上游归档语义：归档不停止后台任务本身，提示用户可选择先停止） |
| **Delete**（删除会话） | `trash`（红色） | 先弹危险二次确认对话框（标题「删除会话？」，正文说明「会话记录与上下文将被永久删除，此操作不可撤销」，显示会话标题；若会话关联 worktree，展示高级可选项 `remove_worktree`（同时删除 worktree）与 `delete_branch`（同时删除分支），默认关闭以免误删代码）。用户确认后**先退出当前会话详情路由**，再调 `POST /sessions/{id}:delete`（`lifecycle` 互斥锁串行化，防与 `archive`/`fork` 并发）。权限：项目 `owner` 或会话创建者（`editor` 可在项目策略允许时开启），`viewer` 无此入口 | 列表通过本地移除 + `session_event` 删除事件同步消失。若上游返回 `40401` 视为已删除直接成功返回；其他失败 toast 原因并重新拉取该会话确认是否仍存在 |

- Options 弹层底部可加一条分隔线 + 次级「更多」折叠区（默认收起，不占截图主视觉）：`复制 Session ID`、`复制会话链接`（带 deep link）、`导出会话 ZIP`（`POST /sessions/{id}/export`，非 GET）、`重载会话`（`:reload`）、`会话成员与权限`（多人租户 ACL 入口）、`查看上下文占用`（也可从这里进入上下文面板）。这些在官方桌面端 `header.ts` 里都有对应文案（`copySessionId`、`exportSession`、`reloadSession` 等），收在次级区域保持截图六行清爽样式。

#### （C）Side Chat（侧聊）深度实现机制

1. 协议本质（源码 `packages/agent-core-v2/src/features/btw/btw.ts` / `btwService.ts` 已核实）：
   - Side Chat **不是新建 session**，而是在当前 `session_id` 下通过 `IAgentLifecycleService.fork` 分叉出的一个**轻量子 agent**（fork 主 agent 当前上下文快照，元数据 `labels: {btw: 'true'}`），继承主 agent 当前模型与权限模式。
   - 只读沙箱（服务端强制）：侧聊 agent 的工具执行 hook 只允许 `Read`、`Grep`、`Glob`（`BTW_READONLY_TOOLS`）三个只读工具；其他一切工具调用直接被拒绝并返回提示「Only the read-only tools Read, Grep, and Glob are available for side questions...」。系统提醒词要求它「直接回答、主对话独立运行互不打断」。
   - 因此侧聊的产品定位文案与官方 `sideChat.ts` 保持一致：`基于当前会话上下文的只读问答。\n关闭后对话无法恢复。`、输入框占位 `问一个关于当前会话的问题…`、空态标题 `Side Chat`（中文「侧聊」）。
2. 完整接口链路：
   - 开启新侧聊：`POST /api/v1/sessions/{sid}:btw` → `{agent_id}`（耗时操作，期间按钮显示 loading 防连点；Gateway 侧对 `start` 加 5s 防连点互斥）。
   - 发送侧聊消息（第四轮审计统一，避免绕过统一幂等/草稿链路）：UI 统一调 `SessionCommandPort.send(agentId: btwAgentId, ...)`。在 Gateway 模式下走统一的 **`POST /api/v1/sessions/{sid}/prompts:commit`**（body 显式带 **`agent_id: btwAgentId`**，见 §22.5/§22.16(D)，由 Gateway 在生成上游 `PUT /sessions/{sid}/prompts/{prompt_id}` 请求时写入 `agent_id` 字段 —— 上游 `promptSubmissionSchema` 原生支持 `agent_id`），享有同样的草稿原子消费、outbox 重试与 `prompt_id` 幂等保障；在 Direct 裸连模式下才直接调上游 `PUT`，body 同样显式带 `agent_id: btwAgentId` + `content`（对齐官方 `useSideChat.ts`）。官方侧聊默认关闭 plan/swarm（只读问答不启用执行模式）。侧聊自身的排队状态通过订阅 `btwAgentId` 通道的 `queue` 帧获取（上游 `queue` 也是按 agent 分通道的）。
   - 实时流式订阅：Gateway 上游连接把该 `btwAgentId` 加入 `subscribe` 的 `agent_ids` 集合（或该面板打开时单独 `sub.sync(session_id, btwAgentId)`），即可拿到侧聊专属的 `turns` / `turn` / `item` / `item.delta` / `agent` / `context` 帧 —— **侧聊的主聊互不干扰，主 agent 运行中也能在侧聊里问答**（仍需注意跨进程文件锁：如果整个 session 被外部 TUI 占用 `session_access.writable=false`，侧聊提交也会被上游限制，按 L0 横幅提示处理）。
   - 关闭侧聊：先确认对话框（单个：`关闭侧聊？关闭将清空该侧聊对话且无法恢复。`；多个批量：`关闭 {count} 个侧聊标签页…`），调 **`POST /sessions/{sid}/agents/{agent_id}:close`**（上游 `agentActions.close` 内部带 `reloadOnStale`，错误 `40939 AGENT_NOT_CLOSABLE` 对 main 或不允关闭时报，侧聊可关）。Gateway 关闭侧聊前若该 agent 正在 `running` 先 `:cancel {agent_id}` 再 `:close`，确保干净释放；重复关闭遇到已关闭幂等成功。
3. UI 形态与多人协同增强：
   - 手机：以全屏 Sheet/侧聊页面打开（顶部标题 `Side Chat` + 侧聊标签切换横滑条（多个侧聊时显示 `侧聊 1`、`侧聊 2`…+ 新建 `+` + 当前侧聊关闭 `×`），主体复用 §7.2 全套流式对话渲染与思考/工具折叠组件 + 只读提示横幅，底部独立轻量 Composer（使用 §6.4 标准租户键：本地行键 `(host_id, owner_user_key, s:{sid}:a:{btwAgentId})`，`scope_key` 为 `s:{sid}:a:{btwAgentId}`，同样保留草稿切走不丢！支持文字、mention 文件、只读上下文提问；图片附件如上游侧聊支持则同样传 `content` 块））。
   - 平板：右侧并排面板（默认宽 `400dp`，可拖拽调宽），主对话保持可见；也支持点「展开全屏」。
   - 多人共享与跨设备同步（比官方单浏览器 tab 更进一步）：Gateway 维护 `side_chats(session_id, agent_id, created_by, title, created_at, closed_at)` 表。任何有该会话 `editor` 权限的用户创建的侧聊都会登记在 Gateway（`viewer` 默认只读旁观或禁止创建），同房间在线成员实时收到 `side_chat.added` 事件，顶栏/侧聊入口显示「侧聊 (N)」角标，点开即可看到并加入同事正在开的侧聊；某侧聊被关闭时所有端同步移除其标签（若正打开则弹出「该侧聊已被 <用户> 关闭」并退回主会话）。若宿主重启后上游不再恢复该 btw agent（收到 `agent.status='ended'` 且关闭，或 `turns.failed`），Gateway 将其标记失效并提示用户清理。

#### （D）上下文占用查看（Context Usage）完整方案

1. 三层数据接口与实时刷新：
   - 实时轻量指标：WS `context` 帧（订阅每个被订阅 agent 后立即下发一次，之后最多每 250ms 推一次）：`{context_tokens, max_context_tokens}`。Gateway 原样透传给订阅了该 agent 的所有手机端，驱动**常驻 ContextRing 圆环与百分比**实时无闪烁更新（本地只按最新值覆盖，不累积）。子 agent 详情页同样显示该子 agent 的上下文圆环（订阅 `child_agent_id` 后自然收到它的 `context` 帧）。
   - 占用构成摘要（打开面板时拉取）：`GET /api/v1/sessions/{sid}/context/summary?agent_id=<目标agent>` → `tokens{used, max?}`、`model`、`groups: [{role, count, tokens}]`、`captured_at`。
     - `role` 的 8 种精确取值与中文名称（官方 `inspector.role`）：
       - `system`：系统提示词
       - `definition`：工具定义（count = 工具个数）
       - `user`：用户消息
       - `reminder`：系统提醒（goal/cron/hook/注入提醒等）
       - `skill`：技能（技能指令）
       - `assistant`：模型回复（模型输出的回复与思考）
       - `tool`：工具结果
       - `compaction`：压缩摘要（被压缩历史生成的总结）
       - 未知 role 兜底显示 `其他`。
   - 条目明细与原文下钻（用于「精确查看是什么占了上下文」）：
     - 列表：`GET /api/v1/sessions/{sid}/context/items?agent_id=<id>&role=<可选过滤>&offset=0&limit=50` → 返回 `tools[]`（各工具定义的 token 占用项）、`items[]`（上下文消息块大纲：`id, role, segment?('thinking'|'reply'|'tool_call'), name?, sequence?, preview, tokens, has_media`）、`total`、`has_more`。Gateway 代理支持 `role` 多选或单值筛选与 `offset/limit` 分页缓存。
     - 详情：`GET /api/v1/sessions/{sid}/context/items/{item_id}?agent_id=<id>` → `parts: [{kind: 'text'|'think'|'definition'|'function'|'media', text?, name?, tokens?, data?}]` + `raw`（原始消息结构）与总 `tokens`。客户端按 `parts` 分段展示每段类型标签（文本/思考/定义/工具函数/媒体）和每段 token 数，媒体段显示缩略图与占位说明。
2. 上下文窗口容量、剩余空间与自动压缩缓冲算法（逐行移植官方 `resolveContextWindowCapacity`）：
   - `max = snapshot.tokens.max ?? ctxMax ?? 0`；`max <= 0` 时退化为仅显示 `已用 <formatTokens(used)>`（不显示百分比和分段条比例）。
   - 自动压缩触发阈值参数从 `GET /config` 返回的 `loopControl` 配置读取（Gateway 兼容驼峰/蛇形双键：`compaction_trigger_ratio` / `compactionTriggerRatio`（合法区间 0.5–0.99，默认 `0.85`）与 `reserved_context_size` / `reservedContextSize`（默认 `50_000`））：
     - `ratioThreshold = ceil(max * triggerRatio)`
     - `reservedThreshold = (reservedSize > 0 && reservedSize < max) ? max - reservedSize : max`
     - `autoCompactThreshold = min(ratioThreshold, reservedThreshold)`
     - `autoCompactBuffer = max(0, max - autoCompactThreshold)`（自动压缩缓冲区 token 数）
     - `freeSpace = max(0, autoCompactThreshold - used)`（真正触发自动压缩前还能用的空间）
     - `unallocated = max(0, max - max(used, groupSum))`（画条时未分配到具体 group 的空间）
     - 条上的 free 宽度对应 `max(0, unallocated - min(autoCompactBuffer, unallocated))`，buffer 宽度对应 `min(autoCompactBuffer, unallocated)`（保证各段加起来精确等于 `max` 不出现缝隙或溢出）。
   - 百分比计算（与官方 `pct` 一致）：`pct = min(100, max(0, ceil(used / max * 100)))`。文案对齐官方：
     - 圆环 Tooltip/标题：`已用 {used} · 剩余 {remaining} / 共 {max}（{pct}%）`（`formatTokens` 格式化：`12.3k`、`1.2M`；若未知 max 显示 `已用 {used}`）。
     - 若处于已预约压缩状态前面拼 `已预约压缩 · `，压缩中拼 `正在压缩上下文 · `。
3. 角色色板与堆叠条视觉（精确抄官方 `ui/style.css` 与 `ContextComposition.vue`）：
   - 8 类角色颜色：
     - `system`：浅色 `--color-text-muted` `rgba(0,0,0,0.6)` / 深色 `rgba(255,255,255,0.56)`
     - `definition`：`#84649A`（`--color-context-definition`）
     - `user`：链接蓝 `--color-link`（浅色 `#0A5AD0` / 深色 `#47A0FF`）
     - `reminder`：`#8A6D00`
     - `skill`：`#1A7F37`
     - `assistant`：`#087F8C`
     - `tool`：`--color-orange`（浅色 `#BC4C00` / 深色 `#F0883E`）
     - `compaction`：`#B3407A`
     - 未匹配 role 兜底：`--color-text-faint`。
   - Free space 色段背景：`--color-fill-2`（浅色 `rgba(0,0,0,0.05)` / 深色 `rgba(255,255,255,0.10)`）。
   - Autocompact buffer 色段样式：**45° 斜纹**（`repeating-linear-gradient` 效果，Flutter 用 `CustomPainter` 画 -45° 斜线条纹：`color-mix(text 16%, fill-2)` 0–2px、间隔 fill-2 到 4.5px），一眼和已占用的实色段区分开。
   - 堆叠条规格：展开面板态高度 `12dp`（`--space-3`），各段圆角 `2dp`（`--radius-context-segment`），最小段宽 `4dp` 防止小占比看不到；点击色段或下方角色行可以**筛选下方角色构成列表高亮对应项**。
4. 入口位置与 BottomSheet 面板 UI（对齐官方 `ComposerContextUsage` 与 `ContextSummaryBody`）：
   - 常驻入口：Composer 底部工具栏右侧、模型选择 pill 左边（官方 `toolbar-right` 里 `<ComposerContextUsage>` 紧挨在 `.model-pill` 之前），尺寸紧凑（16–20dp 环形图 `ContextRing`：`viewBox 20×20`、半径 `r=7`、线宽 `stroke=2.5`、圆头 `stroke-linecap: round`、从正上方 `-90°` 起顺时针填充；旁边小字 `34%`）。点击在手机上打开上下文 BottomSheet，平板上可弹浮层卡或居中对话框。
   - 上下文 BottomSheet 布局（自上而下）：
     1. 标题栏：`上下文占用`（或模型名 `model`）+ 右侧关闭 `×`。
     2. 摘要大字行：`已用 34%`（或 `已用 45.2k tokens`）+ 副行 `共 200.0k · 自动压缩前可用 78.0k`，右侧再放一个大号 `ContextRing` 直观展示。
     3. **分段堆叠色条**（8 角色色 + Free + 斜纹 Buffer）。下方若用户开启筛选，显示已选角色筛选 chips（可一键清除）。
     4. 两个 Tab 切换（让信息一目了然又不臃肿）：
        - Tab 1「构成」：角色构成列表（对齐 `.ctx-role-row`）：色点 + 角色中文名 + 数量说明（如 `3 条用户消息`、`12 个工具`、`2 段技能指令`，`compositionCount` 对应中文）+ 右侧对齐 token 数与占比（`18.4k · 9.2%`）。底部两行特殊行：`可用空间`（`freeSpace` + 说明「触发自动压缩前可用的空间」）与 `自动压缩缓冲`（`autoCompactBuffer` + 说明「上下文进入此缓冲区时将触发自动压缩」，仅 `autoCompactBuffer > 0` 显示）。
        - Tab 2「条目明细」：默认显示全部上下文条目（`items`）与工具定义占用（`tools` 可折叠子分组置顶显示 `工具定义 (N)`），支持按角色 chip 过滤和简单关键词过滤 preview。每行显示序号/segment 小标（`思考`/`回复`/`工具调用` 或工具名）+ `preview` 两行截断摘要 + 右侧 `tokens` 数 + 媒体小图标（若 `has_media`）。上拉分页加载（`has_more`）。
     5. 条目详情页（点击 Tab 2 任一条目 push 进入）：顶部显示角色、segment、token 数；主体按 `parts` 渲染各分段（每段标题栏写类型 + token 数，正文等宽/代码样式展示 `text` 或格式化 JSON `data`）；底部提供折叠的「查看原始 JSON」（`raw` 格式化展示，默认收起满足「不展开模式」习惯）。
     6. 底部固定操作栏（严格对齐官方 `ctx-summary-actions`）：
        - 主按钮（`variant: secondary, size: xs/md`）三态：
          - 正常（`compactPhase == 'idle'`）：文字「压缩上下文」。可用条件：非运行压缩、可压缩（`canCompact`：有内容且非空上下文），不可用时置灰；点击走与菜单/命令一致的 `:compact`（可弹一个轻量可选输入框填压缩指令 `instruction`，或直接确认弹窗），然后关闭面板回到会话流看压缩过程。
          - 已预约（`compactPhase == 'queued'`，即 `agent.pending_compaction != null`）：图标 `clock` + 文字「已预约压缩」+ 右侧小叉 `close`，提示可点击取消预约。**取消预约的精确 API**：调用 `POST /sessions/{sid}/prompts/{pending.prompt_id}:abort`（`promptId` 来自 `pending_compaction.prompt_id`）；若返回 `aborted == true` 或上游报 `40402 PROMPT_NOT_FOUND`，均视为预约已不存在并清除本地预约态（这是官方 `cancelScheduledCompaction` 的原样逻辑）。
          - 压缩中（`compactPhase == 'compacting'`，`agent.compacting == true`）：左侧小 spinner + 文字「正在压缩上下文」并禁用按钮。
     7. 加载与异常态：首次打开无缓存时显示骨架屏（6px 高的堆叠条骨架 + 4 行骨架行，对齐官方 `SKELETON_ROWS`）；拉取失败显示错误文案与「重试」按钮（已有旧 snapshot 时保留旧内容并只在顶部提示刷新失败，不清空闪烁）；空数据显示「暂无上下文内容」。
     8. 面板打开期间的自动刷新：监听 `context` 帧，若 `used` 相比上次拉取变化超过 `500` tokens 或距离上次拉取超过 `3s`（节流），后台静默重拉 `/context/summary`（不触发骨架屏闪烁，数据到了平滑更新占比条）；若用户停留在 Tab 2 明细页且有角色筛选，同样静默刷新第一页。关闭面板停止请求明细接口，只保留 WS `context` 帧驱动小圆环。

### 7.4 Swarm 子 Agent 管理（借鉴 Claude Code / Codex 交互）

- 入口：Composer 的 `Swarm` 模式开关（对应 `agent_config.swarm_mode`）；消息流中出现子 agent 派发工具时渲染 Swarm 汇总卡；AppBar/队列面板也可放「子 Agent (N)」入口打开 Swarm 面板（手机全屏页，平板右侧 480dp 面板或并排三栏）。
- 子 Agent 卡片（列表流式卡片，参考 Claude Code 的 subagent task card 与 Codex 的子代理行）：
  - 左侧：状态图标（`working` 旋转/呼吸蓝点、`suspended` 暂停黄点、`completed` 绿勾、`failed` 红叉、`killed/timed_out` 灰方块）。
  - 标题：子 agent 描述/任务名（`description` 或工具 `prompt`/`item` 摘要，过长两行省略）+ 类型标签（如 `explore` / `coder` / swarm `#index` `swarm_index`）。
  - 副标题（动态当前活动）：优先显示 `state_reason` / `suspendedReason`（挂起原因），否则取该子 agent 最新 assistant 文本的最后一行（订阅该子 agent 摘要或从聚合 `swarm.summary` 获取），再退回 `task` 的 `result_summary`。
  - 底部元信息行：`model` · `thinking`（若有）、运行时长（实时计时 `started_at` → `ended_at`）、token/上下文摘要（若可得）。
  - 右侧快捷按钮：**停止按钮**（仅 `status == running` 可点，点击弹确认「停止子 Agent <名称>？」）。
- 子 Agent 详情页：
  - 头部：名称、状态徽标、`model` / `thinking` / 耗时、所属主任务提示。
  - 主体：完整对话流（复用主会话 `TurnList` 组件，进入时 `sub.sync` 订阅 `child_agent_id` 获取 `turns` 页与后续 `item.delta`，并支持 `GET .../turns?before_ordinal` 上翻分页加载）。**源码行为（`getOrRestoreAgent`）**：即使子 agent 已结束/卸载，订阅时上游也会恢复它的 agent 句柄并正常下发历史 `turns`（此时 `agent` 帧常为 `status:'idle'`），因此历史对话通过订阅同样可看；但若收到 `agent.status:'ended'`（真正关闭注销）服务端会移除该订阅，客户端停止期待其实时帧、保留已加载历史即可。退出详情页时客户端主动释放该 `child_agent_id` 的订阅租约（经带延迟合并的引用计数租约管理器向 Gateway 发 `unsub`）；Gateway 再按「上游分片连接 × session × agent」维护**下游订阅者连接集合**决定是否向上游发 `subscribe`/`unsubscribe`（**上游按连接存 Map、本身没有引用计数**，直接转发单个客户端退订会误退订其他同看成员，见 §22.17(H)）。若进入的是 `task.status=='ended'` 或派发工具已 `item.ended` 的已终态子 agent，优先用一次性 `GET .../agents/{aid}/turns` 分页拉只读历史、不常驻 WS `sub.sync`，避免反复订阅拉起句柄与多余 `turns` 同步帧。
  - 工具输出流（可选标签页「执行输出」）：对 `detached` 或长耗时命令型子任务用 WS `task.watch {since_offset}` 流式查看任务日志，离开页面 `task.unwatch`。
  - 底部固定操作栏（仅 `running` 显示）：红色「停止此子 Agent」按钮。
  - 停止协议策略（顺序与幂等）：
    - **显示条件（第四轮修正）**：停止按钮仅当对应 **`task.status == 'running'`（或对应派发工具 `tool_call` item 尚未 `ended`）** 时显示可点击态 —— **不用 `agent.status == 'idle'` 当任务已结束**（跑完任务的 agent loop 也是 `idle`，且重新订阅历史子 agent 恢复的句柄也是 `idle`）。点击后按钮变「正在停止…」防连点。
    1. 若有 `task_id`：先通过 Gateway 转发 WS `task.stop`（与官方任务面板停止一致），等待 `response.code===0` 与 `task` 终态帧（`status:'ended'`）。
    2. 若 `task.stop` 后 3s 对应 **`task` 仍 `running`**（或找不到对应 task），则兜底调 `POST /sessions/{sid}:cancel {agent_id: child_agent_id, include_background: true}` 取消其 loop 及脱离任务；**`:cancel` 返回 `{cancelled: false}` 不是失败**（只表示 loop 当前没在跑），视为已无需取消并触发一次任务状态核对。
    3. 遇到 `40406 TASK_NOT_FOUND` / `40904 TASK_ALREADY_FINISHED` / 任务或工具 item 已进入终态：视为停止成功（幂等收敛 UI 并隐藏停止按钮）。若是 btw 侧聊 agent，关闭入口调 `POST /sessions/{sid}/agents/{agent_id}:close`（处理 `40939 AGENT_NOT_CLOSABLE`）。

### 7.5 Mention 与 Commands 细节

- Mention 面板（`@`）：
  - 四个 Tab/分类：文件、文件夹、技能（Skills）、会话（Sessions，跨会话引用上下文，格式 `[label](kimi-code://sessions/<sessionId>)`，常量 `SESSION_LINK_PREFIX = 'kimi-code://sessions/'`）。
  - 文件/文件夹数据源（第三轮审计按源码修正）：首选 **`POST /fs::suggest`**，body `{roots: [项目主目录绝对路径, ...additional_dirs], query: 输入词, limit: 50, stream: false}` —— 它不要求会话或 workspace 已注册，因此**新建会话草稿（还没 session_id）阶段也能正常搜索 mention**；返回 `items[{path,name,kind,score,match_positions}]`，其中首 root 候选为相对路径、附加 root 候选为绝对路径（直接按返回的 `path` 写入 mention 链接），`match_positions` 可用于候选文字命中高亮。已建会话时也可选 `POST /workspace/fs::suggest`（body `{workspace: workspace_id, query, stream: false}`）。输入防抖 150ms + 本地已返回结果即时过滤；支持直接输入相对/绝对路径回车创建路径 mention。
  - 编辑器内呈现与底层结构（已升级为统一 `Y.Doc` 模型，详见 §6.5）：底层 CRDT `Y.Text` 直接存与官方 `wireCodec.ts` 兼容的链接字符串（mention 存 `[label](path)`、技能 mention 存 `[name](kimi-code://skill/...)`、行内附件存 `[name](kimi-code-composer://attachments/<attId>)`），附件实体数据存在同一 `Y.Doc` 的 `Y.Map('attachments')` 与有序 `Y.Array('attachment_order')` 中，命令/技能选中状态存在 `Y.Map('command_state')` 中。Flutter 显示层通过 **`ComposerSourceMap`（区间双向映射器，参考官方 `sourceMappedText.ts` 思路）**把底层链接区间映射为干净的显示 chip 文本（如 `@auth.ts`、图片小图标+文件名），用户光标永远掉不进 `(path)` 括号里，按 Backspace 或方向键靠近时**整个 chip 作为原子单位跳过或删除**；横滑附件条则展示 `attachment_order` 中的所有附件卡（图片缩略图、文件图标）。提交时从 `Y.Doc` 统一解析组装 `content` 块与 `skills` 数组（对齐官方 `attachmentsToContent` 与 `useComposerSubmit`）。
- Commands 面板（`/` 开头）：
  - 内置命令清单对齐官方 `SLASH_COMMANDS`：`/new`、`/plan`、`/goal`、`/swarm`、`/tower`（可选，实验性，默认折叠）、`/btw`、`/compact`、`/undo`、`/fork`、`/reload`、`/export`。
  - 分发方式（关键：**能走 GUI/API 的不发文本命令**）：
    - `/new` → 新建草稿页；`/plan` → 切 `plan_mode`（可带参数作为消息后发送或直接切模式）；`/goal` → 弹 Goal 创建/编辑框或带 objective 设置 `goal_objective`；`/swarm` → 切 `swarm_mode`；`/compact [instruction]` → `:compact {instruction}`；`/undo` → `:undo`（默认取最新用户输入轮的 `turn_id`，走 §20.4 `history` 子锁与 `Idempotency-Key`；确认框明示「将移除该轮及之后共 N 轮」）；`/fork` → `:fork`；`/reload` → `:reload`；`/btw` → 侧聊（`:btw` / btw 会话视图）；`/export` → 调 `POST /sessions/{id}/export` 下载导出 ZIP（可带空 body `{}`）。
  - 技能命令：合并 `GET /sessions/{sid}/skills` 与 `/skills` 返回项（标注来源 `project` / `global` / `builtin` / `plugin`），支持模糊与拼音首字母过滤。选中带参数的 skill 后填入参数提示位；提交时组装 `skills: [{name, path?, args?}]`（支持一次激活多个 skill 时数组传多个，参考官方 `multi-skill-activation` 分支），文本正文与 `skills` 一并提交。

### 7.6 引用资料侧边栏预览（Markdown / 图片 / 源码）与面向未来 Office/CAD 的扩展接口

本节覆盖「引用资料预览」，交互参考 **Codex 的右侧预览/Review 侧边栏**，并要求做到「与对话同屏、边看边聊」。首版**只做 Markdown、图片、源码文件三类一等预览**；Office（docx/xlsx/pptx 等）和 CAD（dwg/dxf 等）**本期不开发功能**，但在接口、数据模型和渲染容器层预留可插拔扩展位，未来接入时客户端主框架零重写。

#### （A）Codex 风格侧边栏交互设计

1. 布局形态（按屏幕宽度自适应）：
   - 手机（宽 `<600dp`）：点击引用后弹出 **可拖拽高度的底部大弹层（`DraggableScrollableSheet`）**——初始高度占屏 **`92%`**（接近全屏看文件），顶部带拖拽把手，可在 `60%`（半屏，露出上半部分聊天上下文方便对照）/ `92%` / 关闭三档吸附；内部列表滚动到顶部后继续下拉才触发关闭 Sheet（`DraggableScrollableSheet` + 内层 `ScrollController` 原生联动处理手势，不自写手势竞争）。也支持点右上角「全屏」展开成固定全屏页面。
   - 小平板/竖屏（宽 `600–840dp`）：并排分栏或右侧覆盖抽屉（可用剩余宽度 `<560dp` 时用右侧覆盖抽屉 + 半透明遮罩，左滑关闭）。
   - 平板横屏/桌面宽度（宽 `>=840dp`）：**固定在会话右侧的常驻预览 Sidebar**（Codex 侧边栏体验核心：左边主对话流照常滚动、发消息、跑任务，右边看文件）。默认宽 `480dp`（或可用宽度的 38%），左缘提供拖拽把手 `ResizeHandle` 可在 `360dp ~ 56% 屏宽` 之间调整宽度（拖拽状态记忆）。
2. 侧边栏多标签页与导航栈（Codex 标签页心智）：
   - 顶部横向可滚动 **Tab 栏**：每个 Tab 显示文件类型小图标 + 文件名（如 `README.md`）+ 当前行号小角标（若定位了行，如 `:42`）+ 关闭 `×`。默认最多保留 **10 个打开的标签**，超出按 LRU 自动关闭最久未访问的标签；图片 Tab 图标用文件缩略小方图。
   - 点击同一个文件不同位置时：若规范化路径与行号匹配的 Tab 已存在 → **激活该 Tab 并跳到新指定行**（不重复堆叠同名 Tab）；长按聊天里的引用链接弹出菜单提供「在新标签打开 / 预览 / 复制路径」。
   - 导航栈后退/前进：侧边栏内部维护自己的访问历史栈（`historyStack` + `cursor`），在 Markdown 里点了内部链接跳到另一个文件后，工具条左上角的 `←`（后退）/`→`（前进）可用，**回退时恢复上一个文件当时的滚动位置与模式（预览/源码）**，和 IDE/Codex 文件跳转体验一致。
   - Tab 栏右键/长按菜单：「关闭其他标签」「关闭全部」「复制文件路径」「固定此标签（不被 LRU 自动关闭）」。
3. 工具栏与视图模式（对齐 Codex 预览面板 + 官方 `FilePreview.vue` 控制项）：
   - 主工具行：左侧 `←`/`→` 导航按钮 + 面包屑路径（如 `docs › design › plan.md`，只显示相对当前工作区根的短路径，过长中间省略，点击弹完整绝对路径信息）；右侧依次为「引用到对话」按钮、刷新按钮、文件信息（info）、下载/分享按钮、收起/关闭按钮。
   - 类型专属控制行：
     - **Markdown**：分段切换控件 `预览 | 源码`（对齐官方 `markdownMode: 'preview' | 'source'`）。切到 `源码` 时额外显示「自动换行」开关按钮。若打开时带了行号 `line`（如 `[foo](a.md#L32)`），自动进入 `源码` 定位到第 32 行居中并高亮该行；用户可手动切回 `预览`。顶部（或底部状态条）小字显示文件总行数与字节大小。
     - **图片**：分段切换 `适应`（fit，官方 `imageFit: 'fit'`）与 `原尺寸`（actual，100% 像素）+ 元信息文字（`宽×高 · 格式 · 大小`）。图片主体支持双指捏合缩放（1x–6x）、双击在适应与 2x 之间切换、单指拖动平移、单击图片切换沉浸模式（隐藏顶部工具栏，再点恢复）。从一组消息图片（用户多图附件或工具多图输出）点入时，支持**左右滑动浏览同组其他图片**（顶部显示 `2/5` 页码指示），左右滑不动页面其他部分。
     - **源码**：语言标签 chip（如 `Dart` / `TS` / `JSON`，来自 `language_id` 或扩展名映射）+ 「自动换行」开关（**对齐官方移动端默认 `codeWrap = true` 默认开启换行**，用户可关掉换横向滚动）+ **「跳转到行」**按钮（弹数字键盘输入框输入行号直接跳转居中）+ 「复制全部代码」按钮。
4. 从预览反向引用回对话（闭环交互）：
   - 工具行固定一个显眼的「**@ 引用此文件**」小按钮（或在源码模式选中行后弹出浮动小按钮「引用选中行」）：点击后自动往当前会话的草稿输入框插入该文件的 mention（`[相对路径](path)`，若指定了行号则生成 `path:line` 或 `#Lline` 格式），收起或保留半屏 Sheet，**自动聚焦输入框并弹出键盘**，用户直接接着写「这段逻辑解释一下」就能发出去。这让预览侧边栏不只是看，而是直接给 AI 喂上下文。
   - 若当前预览的是历史版本（`phase: start` 的修改前快照），插入 mention 时提示「引用的是第 N 轮修改前版本路径」。

#### （B）引用来源入口（聊天里哪些地方能点开侧边栏）

1. 显式链接与 mention pill：
   - 文本中的 `[label](path)`、`[label](file:///abs/path.md)`、mention 胶囊。识别规则对齐官方 `Markdown.vue` + `wireCodec.ts`：
     - `file://` URL：移植官方 `fileUrlPath.ts`（`file:///a%20b/c.md` 解码为 `/a b/c.md`；`file://localhost/a` 视为本地路径 `/a`；非法百分号编码捕获异常返回 null 不崩溃）。
     - 路径与行号拆分：直接移植 `mentionActionPath` / `mentionActionLine` / `mentionActionSuffix`（支持 `path:42` 与 `path#L42`/`#42`；**保留官方对 `.html/.htm` 不取 hash 当行号的特殊规则**，避免打开网页锚点 `#intro` 乱跳）。
     - **链接分类边界**：`http://`、`https://` 外部网页链接 → 默认不放进侧边栏，弹出轻量确认「在浏览器中打开外部链接？」（或直接调 `url_launcher` 外部浏览器）；`mailto:`/`tel:` 调系统对应应用；只有本地文件类路径才进入引用预览侧边栏（绝不用手机浏览器去打开 `file://`）。`kimi-code://skill/...` 走技能详情，`kimi-code://sessions/...` 走会话跳转，各有归属。
   - **流式期间的链接处理边界（对齐官方 `Markdown.vue` 的 `if (props.streaming) return`）**：流式输出进行中不跑全量链接正则重解析（省 CPU、防文字跳动），链接先以普通强调色文本渲染；待 `item.ended`（或流式暂停 >500ms 的节流时机）再构建可点击的文件引用 pill 区间。
2. 正文裸路径自动识别（增强引用发现率）：
   - 参考官方 `markdown/lib/filePathLinks.ts`：识别文本中形如 `lib/src/foo.dart`、`src/api/user.ts:128`、`README.md` 这类带扩展名或斜杠的候选路径。为避免误伤 `and/or`、`1/2` 等普通文本，移植 `isRelativeLinkCandidate` 规则 + 必须满足「含已知源码/文档扩展名或含目录分隔符且有文件后缀」，并可用 `POST /workspace/fs::search` 做存在性确认后才渲染成文件引用 pill（存在才亮，减少点了 404 的挫败感）。
3. 会话内其他文件载体（全部汇入同一个侧边栏容器）：
   - 消息气泡里用户上传的 `attachments`（`kind: 'image'` 进图片预览，`kind: 'file'` 按文件名/MIME 走 Markdown/源码或下载兜底；`file_id` 来源走 `/files/{id}` 或 `/sessions/{sid}/media/{file_id}`）。
   - 工具卡头部与展开体的路径（如 `Read`/`Edit`/`Write` 工具的文件路径标题点击 → 直接打开该文件源码或当前改后预览）。
   - 每轮结束后的「本轮变更文件」摘要卡（对齐官方 `TurnFilesSummary.vue` 概念，默认折叠满足「不展开模式」）：轮尾显示 `变更 3 个文件  +45 -12  ›`，点开列出本轮修改/新增/删除的文件清单（`GET /file-history/changes?turn_number=<n>`），点击某个变更文件打开侧边栏，顶部提供版本切换小分段（`当前磁盘版本 | 本轮结束时 | 本轮开始前`——后两者走 `/file-history/content?phase=end|start`）。首版边界：**历史版本以文本源码/图片查看与并排或前后切换对比为主，不提供在线编辑**，diff 高亮直接复用 §7.2 的轻量行 diff 组件做可选 Tab（如果 `phase` 数据不可得则隐藏该版本切换段并提示「该轮未记录文件快照」）。

#### （C）底层数据接口与路径解析（已对照源码核实）

1. 读取接口分工：
   - 会话/工作区相对文件优先用 **`POST /api/v1/sessions/{sid}/fs:read`**：
     - body：`{path, offset (字节偏移，默认0), length (字节长度，1..10485760，默认1048576即1MiB), encoding: 'auto'}`；`allow_external_symlinks` 首版不传（默认 false 防 symlink 逃逸）。
     - 返回字段（`fsReadResponseSchema` 已核实）：`{path, content, encoding: 'utf-8'|'base64', size (文件总字节数), truncated (是否未到末尾被截断), etag, mime, language_id?, line_count?, is_binary}`。
     - 先查元信息（`fs:stat` body `{path}` → `fsEntrySchema`：`{path, name, kind, size, modified_at, etag, mime, language_id?, is_binary?, is_directory?, is_symlink_to?, child_count?}`）或直接靠 `fs:read` 首块响应里的 `size`/`is_binary`/`mime` 判断，无需额外 stat 往返（**优化：直接发 `fs:read` 首块，省一次 RTT**；`is_directory` 报错 `40906 FS_IS_DIRECTORY` 时再走目录卡片分支）。
   - 图片与二进制文件流下载：`GET /api/v1/sessions/{sid}/fs/{relPath}:download`（返回原始字节流、正确的 `mime`、`etag`，支持 `If-None-Match` → 304 和 `Range` → 206。注意上游 Content-Disposition 是 `attachment`，Flutter/Dio 自己渲染完全不受影响）。绝对路径在会话根外但属于项目 `additional_dirs` 的文件，走 Gateway 代理 `/fs::content?path=<绝对路径>`（同样支持 Range/ETag）——**但必须经过下面的 Gateway 路径安全白名单**。
   - 文件上传类附件（`file_id`）：走 Gateway 鉴权代理 `GET /files/{file_id}` 或 `GET /sessions/{sid}/media/{file_id}`（支持 Range）。
2. 统一路径解析规则（Gateway 侧集中做，客户端不自己瞎拼）：
   - 绝对路径（以 `/` 或 Windows 盘符开头）：先 `filepath.Abs`/`realpath` 规范化，再进入白名单校验。
   - 相对路径：
     - 如果是从聊天正文/mention 点开的引用：相对于**会话主工作目录 `cwd`（或 `workspace_root`）**解析。
     - 如果是从已打开的 Markdown 文件内部点击的相对链接（如 `docs/guide.md` 里写了 `./img/arch.png` 或 `../api.md`）：**以该 Markdown 文件所在目录 `path.Dir(currentFilePath)` 为基准解析**（与官方 `FilePreview.vue` 的 `markdownBaseDir` 完全一致，保证文档之间的相对互链不断链）。
   - 路径找不到时的「智能候选兜底」（借鉴官方 `resolveMentionPath` 思路）：
     - 精确路径报 `40409 FS_PATH_NOT_FOUND` 时，Gateway/客户端提取文件名或末尾两段路径（如 `utils/helper.dart`），调上游 `POST /workspace/fs::search` 在项目目录内搜索：
       - 找到 **0** 个：显示「文件不存在或已移动」错误页（附原路径与「重新加载」按钮）。
       - 找到 **1** 个唯一匹配：自动打开该文件，并在顶部显示 3 秒可关闭的小提示「已为你定位到 `lib/utils/helper.dart`」。
       - 找到 **多个**候选：侧边栏显示候选文件列表（相对路径列表，按相关度排序），让用户点选，而不是直接报错或乱猜一个。
3. Gateway 安全与权限边界（防止借助 `/fs::content` 任意读宿主全磁盘）：
   - 上游 `GET /fs::content?path=` 官方支持读取本地文件系统任意绝对路径，这在多用户 Gateway 下绝不能原样放开给所有客户端！Gateway 代理所有文件预览请求必须执行统一校验：
     1. **ACL 校验**：用户必须有 `session_id` 对应会话或目标 `workspace_id` 的查看权限（`viewer` 及以上）。
     2. **路径白名单**：对 `realpath` 解析后的真实绝对路径做前缀检查，**必须位于该会话/项目所属的 `root` 或已声明的 `additional_dirs` 之内**；防止 `../../etc/passwd` 目录逃逸与指向外部目录的符号链接逃逸（`FS_PATH_ESCAPES_SESSION`）。
     3. **敏感文件黑名单（默认开启，可在 Gateway 配置调整）**：即使用户项目就在 home 目录下，也默认拦截 `**/.ssh/**`、`id_rsa*`、`id_ed25519*`、`*.pem`、`*.key`、`*.p12`、`**/.aws/credentials`、`**/.kube/config`、`.env`（默认拦截纯 `.env`，模板 `.env.example` 可放行；提供配置开关让管理员自行放宽）等私钥/凭据文件，拦截时返回专门的错误码 `PATH_FORBIDDEN_BY_POLICY`（HTTP 403），前端展示「该文件受安全策略保护，不支持远程预览」而非模糊的 500。

#### （D）首版三类预览器的详细规则与边界

| 类型 | 判定条件（按优先级） | 首版渲染方案与功能 | 专属降级边界 |
| --- | --- | --- | --- |
| **Markdown** | `mime == 'text/markdown'` 或扩展名 `.md`/`.markdown`/`.mdx` | 复用会话正文同一套 Markdown 渲染配置（表格、代码高亮、数学公式、任务列表勾选态只读）；顶部默认显示渲染视图，可切「源码」；**内嵌相对图片**（`![x](./assets/a.png)`）以当前 md 文件目录为基准拼出绝对路径，经 Gateway 签发的带 `ticket` 图片代理 URL 加载显示；点击图片放大进图片预览；文档内锚点/相对 md 链接点击在侧边栏内继续跳转（压入导航栈） | ① `.mdx` 只按普通 Markdown 文本渲染，**绝不执行 JSX/脚本**；② 渲染异常时提供「切换源码模式」兜底查看原文；③ 外链图片（`https://...`）默认加载但允许在设置关闭自动加载外部图片防隐私追踪 |
| **图片** | `mime` 以 `image/` 开头（非 svg 或 svg 走矢量组件）或扩展名在图片白名单（png/jpg/jpeg/gif/webp/bmp/avif/heic/ico） | `extended_image` 双指缩放/拖拽/双击/保存到相册或分享；`适应` / `原尺寸` 切换；从消息附件组进入时左右滑切换；显示尺寸格式大小 | ① **SVG** 用 `flutter_svg` 纯矢量解析绘制（**不执行内嵌 `<script>`、不加载外部实体**），渲染失败回退显示其 XML 源码（文本模式）；② 非标准编码图片解码失败（如 TIFF）→ 由 Gateway 尝试转 JPEG 预览，失败则走「下载后用系统看图应用打开」 |
| **源码文件** | `is_binary == false` 且（`mime` 为 `text/*`、`application/json`、`application/xml`、脚本类 MIME，或 `language_id` 非空，或扩展名在代码白名单内） | 按行虚拟滚动列表（`ListView.builder` + 左侧固定行号列）+ `re_highlight` 语法高亮（与深色/浅色主题联动）+ 行号点击可选复制该行文本 + 自动换行开关 + 跳转行对话框；`json` 额外提供「格式化 JSON」开关（格式化失败保留原文） | ① `is_binary == true` 或检测到 NUL 字节/非 UTF-8 二进制 → 判为 `binary`，不强行按文本展示（防止乱码和卡死），直接进不支持预览占位卡；② 超长行/超大文件按下方全局边界截断或限高亮 |

**所有其他类型（本期不开发）**：
- Office（`.doc/.docx/.xls/.xlsx/.ppt/.pptx`）、CAD（`.dwg/.dxf/.dwf`）、PDF（`.pdf`）、压缩包（`.zip/.tar.gz`）、音视频、未知二进制：**统一显示设计好的「暂不支持在线预览」占位卡片**（文件类型大图标、文件名、MIME/扩展名、格式化大小、修改时间、路径复制按钮、主按钮「下载到本机并用其他应用打开」——下载到临时目录后调 `open_filex` 交给手机上的 WPS/Office/CAD 查看器，体验依然顺畅可用）。

#### （E）大小、行宽与内存边界（防卡死防 OOM 的具体阈值）

| 边界项 | 默认阈值（可在 Gateway/客户端配置） | 超限后的表现与行为（不静默丢字） |
| --- | --- | --- |
| 首屏首块加载大小 | `512 KiB`（≤1MiB 的小文件一次拉完即完整） | 小文件直接一次拿全；大文件先用首块 512KiB 渲染出首屏，剩余分块在后台/滚动时继续加载 |
| 分块拉取步长（`fs:read` 的 `length`） | `1 MiB`（上游最大支持 10MiB） | 按 `offset += length` 连续拉取直到 `truncated == false` |
| UTF-8 跨块断字保护 | 块拼接在原始字节层，切行只切到最后一个 `\n` | 解码前检查末尾是否为完整 UTF-8 序列（不完整尾字节留待下一块拼接），**绝不输出 `` 乱码**；源码最后未换行尾行在确认 `truncated=false` 后再显示为完整行 |
| 内联全文预览软上限 | **`10 MiB`**（对齐官方 `FILE_PREVIEW_MAX_BYTES = 10_485_760`） | ≤10MiB：后台自动分块拉全（顶部进度条提示进度）。**>10MiB**：只加载前 `2 MiB`（可配置），正文底部常驻横幅「文件过大，仅预览前 2.0 MB（共 XX MB）」+「加载更多」按钮（每次追加 2MiB，硬上限 20MiB 防手滑拉爆）+「下载完整文件」 |
| 语法高亮字符上限 | **`256 KiB`（262,144 字符）**（对齐官方 `MAX_HIGHLIGHT_CHARS`） | 超过 256KiB 自动关闭语法高亮，仅渲染等宽纯文本（顶部提示「文件较大，已关闭语法高亮以保流畅」）；即使在 256KiB 以内，也只对**视口可见行 ±50 行缓冲**做高亮计算，不全量一次性跑万行 token 解析 |
| 单行最大字符数 | 软截断显示阈值 **10,000 字符**（该行显示前 2,000 字符 + `… 本行过长已折叠` 展开条） | 针对 minified JS / 压缩 JSON / 长 base64 单行，防止单个超长 `TextSpan` 卡死 Flutter Skia/Impeller 排版。点击「展开长行」也最多一次展开 50,000 字符分段 |
| 渲染行数与列表虚拟化 | 源码列表一律用 `ListView.builder` 按行懒构建 | 已加载多少行渲染多少行；横向滚动用联动 `ScrollController` 保证行号 gutter 与代码区纵向滚动严格同步不脱节 |
| 图片预览内存保护 | 默认加载 Gateway 生成的 **最长边 2048px 预览图**；原图仅在用户点击「查看原图」或放大倍率超过 2x 时按需加载 | 原图文件 >30MiB 或总像素 >8000 万（超大工程图纸截图）时，点击「原图」弹提示「原图体积较大，全尺寸解码可能较慢，建议查看高清预览图」并默认推荐高清预览图（长边 4096px），保护手机内存不闪退 |
| 单次预览请求超时 | 连接超时 5s，首块读取超时 15s，后续分块超时 20s | 超时进入可重试错误态或部分加载底部重试条，绝不无限转圈 |

#### （F）加载状态与错误状态设计（完整状态机，区分错误与边界）

定义统一 `PreviewState` 状态机（Riverpod 状态类，每个打开的标签各自独立维护，切 Tab 互不干扰）：

1. `resolving`（路径解析/候选搜索中）：
   - 骨架屏 + 顶部细文字「正在定位 `src/...`…」。若搜索候选耗时 >1s，骨架下方直接显示正在搜索的文件名，让用户知道在找哪个文件。
2. `loadingInitial`（首块加载中，无缓存）：
   - **Markdown / 源码**：渲染与官方 `SKELETON_ROWS` 同风格的**骨架屏**（1 条短粗标题骨架条 + 6–8 条不同宽度的灰色圆角行条，带轻微 shimmer 呼吸动画），不要只丢一个孤零零的转圈。
   - **图片**：居中固定比例占位框（按图片已知尺寸比例或 4:3 默认比例，避免加载完成后页面高度突变跳动），中间显示圆形进度环 + 已下载字节/总字节（若响应头有 `Content-Length` 则显示 `35%` 或 `1.2/3.4 MB`），右上角有取消/返回可用。
3. `partialReady`（大文件首块已可显示，后续分块仍在加载）：
   - 正文**立即可读、可滚动、可复制**；顶部边缘显示一条 2dp 高的细 `LinearProgressIndicator` 与右上角小胶囊文字（如 `已加载 1.0 / 4.2 MB`）。
   - 滚动接近底部 500px 内自动加载下一 chunk；某一块拉取失败时，**不清空已加载内容**，在正文底部显示内联错误条「后续内容加载失败（网络超时）· 点击重试」，只重拉失败的那个 `offset` 分块。
4. `ready`（完整就绪）：
   - 无任何干扰横幅。底部/顶部 info 处可见完整文件大小与行数。
5. `stale`（文件在宿主上已更新，但有内容正在展示）：
   - 触发时机：用户在预览文件期间收到上游同会话 `Edit`/`Write` 工具操作了该路径，或点了手动「刷新」。
   - 逻辑：先带 `If-None-Match: <当前etag>` 发轻量请求（`fs:download` 或 `/fs::content` 支持 ETag 304；`fs:read` 响应体含 `etag` 字段比对）：若未变（304）仅更新内部刷新时间戳，界面纹丝不动。若内容变了 → **默认不打断用户正在看的滚动位置**，在顶部显示细横幅「文件内容已更新 · 点击刷新」（对齐官方 `FilePreview.vue` 的 `stale` 提示机制）；用户点了刷新后重新拉取并保持当前可见的第一行行号位置。提供「实时自动刷新」开关（默认关）。
6. `error`（真正的失败，可重试）与 `unsupported`（明确不支持的边界）严格分开：
   - `unsupported`（走占位卡，**不用红色错误样式**，因为这是预期边界）：不支持格式（Office/PDF/CAD 等）、二进制文件、超过最大加载硬上限、路径受安全策略拦截（锁图标）、目标是目录（文件夹图标 + 子项列表浏览入口 `child_count` 个子项，点简单列表查看目录里有什么文件，不报错）。
   - `error`（按错误码精确映射文案和按钮，不乱报错也不无意义重试）：
     - `40409 FS_PATH_NOT_FOUND` → 先触发「智能候选兜底」搜索；搜不到再显示「未找到文件 `xxx`」+ 原路径复制 + 「重新加载」。
     - `FS_PERMISSION_DENIED` / 403 / `PATH_FORBIDDEN_BY_POLICY` → 锁图标「无权限或受安全策略保护，无法预览此路径」+「复制路径」（**隐藏重试按钮**，重试无意义）。
     - `41003 FILE_EXPIRED` / `40407 FILE_NOT_FOUND` → 「该附件已过期或被清理」+ 说明文字（如果是本地上传且 Gateway 存有原件则自动重传恢复；上游已清理的提示文件已不存在）。
     - 网络超时 / 断网 / 上游不可达 → 云断线图标「网络连接中断，预览加载失败」+「立即重试」主按钮；**若内存或磁盘缓存里有该文件旧版本内容，直接显示旧内容并叠加顶部黄色横幅「离线模式 · 显示缓存版本（点击重试最新）」，绝不白屏**。
     - Markdown 渲染内部异常 → 自动降级切到「源码」视图展示纯文本，并 toast「富文本渲染异常，已切换源码查看」。
7. 缓存与清理：
   - 文本缓存：内存 LRU 缓存 key 为 `(host_id, resolvedPath, etag, offset)`，最多缓存 20MB；磁盘缓存 `drift`/缓存目录只存非敏感且用户看过的最近文件（退出账号或删除主机时清理）。
   - 图片缓存：图片加载的缓存 key 必须包含 `etag`（例如 `cacheKey: '$hostId:$path:$etag'`），避免文件在宿主被修改后 URL 不变导致手机一直显示旧图。切换标签时释放不可见标签的大图原尺寸解码内存（保留小预览图）。

#### （G）面向未来 Office / CAD 的可插拔接口设计（本期只定接口和占位，不实现转换）

为了让未来接入 Word/Excel/PPT 和 DWG/DXF 时**不改客户端容器、不改同步协议、只新增 Provider 与对应渲染 Widget**，从首版就固定以下抽象：

1. 统一预览目标描述 `PreviewTarget`（Dart/Go 共享，OpenAPI 定义）：
   - `source` 判别联合（`kind` 区分）：
     - `{'kind': 'session_path', session_id, path}`（相对或会话内路径，首版主力）
     - `{'kind': 'workspace_abs_path', workspace_id, path}`（项目多目录内绝对路径，Gateway 白名单校验）
     - `{'kind': 'file_id', file_id, session_id?, name?, mime?}`（消息附件或上传文件）
     - `{'kind': 'file_history', session_id, turn_number, path, phase: 'start'|'end'}`（轮次修改前后快照）
     - `{'kind': 'external_url', url}`（外部链接，首版直接判 `supported=false, suggested_action='open_external'`，仅作类型占位）
   - 通用参数：`line?`（目标行号）、`url_suffix?`（原始后缀如 `#L12` 供未来 PDF 页码 `#page=3` 等语义复用！注意 URL 的 `#page=2` 或 query `page` 参数正好可作为未来 Office/PDF 跳页参数传递，首版只解析行号）、`client_caps?`（客户端声明支持的 kind 列表与屏幕像素比，服务端据此决定是否返回高清瓦片 URL）。
2. 统一预览清单 `PreviewManifest`（客户端拿到它就知道怎么渲染，**不关心后端是本地直读还是 LibreOffice/DWG 转换器转出来的**）：
   - 字段设计（**全部用字符串枚举 + 可空对象扩展，旧客户端遇到新 kind 走 unsupported 兜底而不崩溃**）：
     - `kind: string` —— 首版实际值：`markdown` | `image` | `code`；**预留未来值**：`pdf` | `office_doc` | `office_sheet` | `office_slide` | `cad` | `video` | `html`（客户端本地硬编码认识前三个，未来升级 App 后新增后四种的渲染 Widget）。
     - `renderer: string` —— 首版恒为 `'builtin'`；未来为插件标识（如 `'plugin:office'`、`'plugin:cad'`）。
     - `mime`、`size`、`etag`、`modified_at`、`encoding?`、`language_id?`、`is_binary`。
     - `supported: bool` + `unsupported?: {code: string, message: string, suggested_action: 'download'|'open_external'|'retry'}`（首版 Office/CAD 就返回 `supported: false, code: 'UNSUPPORTED_TYPE', suggested_action: 'download'`，客户端展示统一下载占位卡）。
     - `modes: string[]` —— 首版：Markdown 为 `['rendered', 'source']`，图片为 `['image']`（另带 `image_fit_modes` 或直接前端固定），源码为 `['source']`（含可选 `format_json` 参数）。**未来扩展示例**：Office 可返回 `['rendered_pages', 'source']`；CAD 可返回 `['raster_tiles', 'svg_vector']` 或 `'layers'` 开关列表 —— 旧版客户端若看到不认识的 mode 忽略，不认识的主 `kind` 直接进下载占位卡。
     - `limits: {loaded_bytes_cap, total_bytes, truncated_by_cap: bool, highlight_enabled: bool, max_line_chars}`。
     - `artifacts`（**核心扩展容器，替代单一文件思维**）：一个 map 或数组，描述渲染所需的资源 URL（统一走带 `ticket` 的 Gateway 鉴权代理 URL）：
       - 首版只用到：`text`（字节范围代理 URL 与 `chunk_size`）、`image_preview`（2048px 预览图 URL）与 `image_original`（原图 URL）、`download`（原文件下载 URL）。
       - **未来 Office/CAD 直接使用预留字段而无需改结构**：`pages: {count, items: [{page, width, height, thumb_url, image_url?, svg_url?}]}`（Office 转 PDF/PNG 分页、CAD 多布局分页直接填这里）、`tiles: {max_zoom, tile_size, url_template: 'https://gateway/.../tiles/{z}/{x}/{y}.png'}`（**CAD 超大图纸深缩放必须靠瓦片金字塔加载，不能整图塞给手机**——现在把 `url_template` 结构定义好，未来 CAD 渲染器只管吐瓦片）、`layers: [{id, name, visible, color?}]`（未来 CAD 图层开关面板数据直接挂这里）。
     - `conversion`（可空，**异步转换状态机，专为 Office/CAD 准备，首版恒为 null**）：
       `{state: 'queued'|'converting'|'ready'|'failed', progress: 0..100?, engine: string?, poll_after_ms: int?, error?: {code, message}}`
       - 客户端首版容器已经写好对 `conversion != null` 的通用处理逻辑：当 `state == 'queued' || state == 'converting'` 时显示「文档转换中…」进度占位并按 `poll_after_ms`（默认 2000ms）自动轮询 `POST /api/v1/preview/manifest` 直到 `ready` 后取 `artifacts.pages` 渲染；`failed` 显示转换失败原因与「下载原文件」按钮。未来上线 Office/CAD 时，这段轮询逻辑直接可用，只补新 `kind` 的 Viewer Widget。
3. Gateway 端 Go 插件接口（`internal/preview/`）：
   ```go
   // TargetRef 为已鉴权、完成路径安全校验后的统一目标
   type PreviewProvider interface {
       ID() string
       // Priority 返回匹配优先级（0=不支持；内置轻量预览优先级 100，Office/CAD 插件按扩展名+MIME匹配给 200）
       Match(ctx context.Context, t TargetRef) int
       // Manifest 返回当前预览清单；若需耗时转换，立即返回 conversion.state=queued 的 manifest 并后台转换，完成后把预览产物落缓存
       Manifest(ctx context.Context, t TargetRef) (*PreviewManifest, error)
   }
   ```
   - 对外统一接口：
     - `POST /api/v1/preview/manifest`：body `{target: PreviewTarget, ticket_for?: string[]}` → 返回 `PreviewManifest`（Gateway 自动在 `artifacts` 各 URL 上附好短期 `ticket` 参数，并附带 `expires_at`）。
     - `GET /api/v1/preview/file?ticket=<...>`（唯一统一路径，不再使用 `/preview/raw` 别名）：**带短期票据的资源流代理**。因为 Markdown 里的内嵌图片、以及未来的分页 PNG/SVG/瓦片 URL 都要直接交给 `extended_image` / `flutter_svg` 网络图片组件加载（不便逐个拼自定义鉴权 Header），Gateway 在 `manifest` 签发时生成**绑定单个目标路径 + 文件类型 + 5 分钟有效期 + 仅允许 GET** 的随机 `ticket`（存内存 map + 定期清理，或 JWT 签名无状态票据 `HS256` 签 `{path, exp, scope:'preview_read'}` 无需查库），客户端拼普通 HTTPS GET 请求即可拉取流（支持 Range/ETag/304）。
       - 安全细节：票据用 HMAC-SHA256 签名防伪造，payload 绑定具体 `realpath` 白名单校验结果，过期后客户端在 401 ticket_expired 时自动重新调一次 `manifest` 刷新 URL 重试一次（无感刷新）。
   - 未来 Office/CAD 后端落地路径（现在只写方案，**不在本期排期开发**）：
     - Office Provider：Gateway 调用宿主机 LibreOffice headless（`soffice --headless --convert-to pdf` 或 PNG，隔离临时目录执行、超时 60s、限制并发 2 个防 CPU 打满）→ 生成 PDF 再拆页为 WebP/PNG（或前端用 `pdfrx` 直接渲染转换出的 PDF，连分页图都不用拆！预留 `'pdf'` kind 或 `office_*` kind 内部用 `pdfrx` 展示 pages）→ 缓存到 Gateway 磁盘并受 LRU 配额管理。
     - CAD Provider：DWG/DXF 通过转换服务或命令行工具（如 ODA File Converter 转 DXF → Go/脚本 `ezdxf` 渲染分层 SVG/PNG 瓦片）→ 产出 `artifacts.tiles`（瓦片金字塔）+ `layers` 图层清单 → 客户端新增 `CadViewerWidget`（`InteractiveViewer` 或自定义 tile layer 手势缩放画布 + 右侧图层开关列表）。这一切都只新增一个 `Provider` 实现和一个 `Widget`，§7.6 的侧边栏容器、Tab 管理、加载状态机、下载兜底完全复用。

---

## 8. 权限管理方案

### 8.1 产品内三层权限（RBAC + 会话 ACL）

- 系统级：`admin`（管理 Gateway 用户、审批新用户注册、配置宿主连接、查看审计日志）、`member`。
- 项目级：`owner` / `editor` / `viewer` + 申请加入审批流。权限矩阵示例：
  - 项目归档/恢复/注销、修改项目成员：`owner`
  - 项目改名/增删 `additional_dirs`、新建会话、发消息/插队、修改模型与模式、处理审批、停止任务：`editor` 及以上（其中删除他人创建的会话、takeover 接管、切 `auto` 全自动权限模式可在项目策略里限定为 `owner` 或特定成员，防止普通成员误接管他人终端）
  - 查看项目详情、查看会话流与文件内容、查看子 agent：`viewer`
- 会话级：`inherited`（继承项目角色）或 `custom`（`viewer` / `editor` 成员列表，支持将某人临时提升为可协作编辑者）。Gateway 所有 REST 与 WS 事件推送均强制校验（WS 订阅请求按会话 ACL 校验，订阅后若被移出成员立即下发 `access.revoked` 并断开其会话订阅与协作房间连接）。

### 8.2 会话运行时权限（模型执行权限）复用 kap-server

- 权限模式（`permission_mode`）入口与文案与官方移动端一致（详见 §7.3(A)）：位于顶栏右侧 `...` 左边的图标按钮（`manual` 手掌 `hand` 灰色 / `yolo` 盾牌问号 `shield-question` 琥珀色 / `auto` 红圈感叹号 `full-access` 红色），点开权限 BottomSheet 三选一。官方中文文案：`始终询问`（仅自动读取，其余操作逐一向你确认）/ `必要时询问`（自动完成常规修改和命令；高危操作、提问和计划仍会问你）/ `完全自动`（所有操作和判断自动完成；只有计划模式下的计划仍会等你审阅）。
  - 切换走 `POST /profile` `agent_config.permission_mode`（受 L3 字段级版本锁保护）；从 `manual` 切到 `auto` 若项目策略要求确认则弹风险确认。`yolo`/`auto` 仅允许项目/会话 `editor`/`owner` 开启。
- 审批卡片（approval）：
  - 展示 `tool_name`、动作说明 `action`、风险标签 `approval_detail.risk` 与 `reason`、内容预览（命令全文、文件 diff 着色、编辑路径）。
  - 按钮：`批准`（`decision:'approved'`）、`本会话放行`（`scope:'session'`，同类操作本会话内不再问）、`拒绝`（`decision:'rejected'`，可选填 `feedback` 告诉模型换方案）、`取消`（`decision:'cancelled'`）。
  - 过期时间 `expires_at` 倒计时显示；收到 `interaction` ended 帧或 `interaction_decided` 广播立即置灰显示结果与处理人。
- 提问卡片（question）：支持 1–4 道题（`questions` 数组），单选/多选选项、自定义文本输入，提交 `{kind:'question', answers}`；或「忽略此问题」`{dismissed:true}`。

---

## 9. Flutter 客户端工程方案（尽量用社区成熟包）

### 9.1 状态管理与架构分层

- 架构：Feature-first Clean-ish 分层（`features/hosts`（多远程 CLI 实例管理）、`features/projects`、`features/sessions`、`features/chat`、`features/swarm`、`features/collab`、`features/settings`），下层 `core/api`（按 host 隔离的 REST/WS client 实例池）、`core/sync`（按 host 隔离的同步引擎）、`core/db`（`drift`，所有表以 `host_id` 复合主键/过滤键隔离）、`core/models`（生成模型）。
- 状态管理：`flutter_riverpod`（编译期安全、可测试、family provider 按 `hostId`、`sessionId`、`agentId` 组合隔离状态）+ `riverpod_annotation` 代码生成。每个已连接 host 拥有独立的 `HostClientScope`（独立 `Dio` 实例、`WebSocket`、重连退避、token 刷新单飞锁、同步游标），互不影响。
- 数据流铁律：**UI 只订阅 Riverpod 状态，而 Riverpod 数据流来自本地 `drift` SQLite Stream 或内存规范化 Store**；WS 帧与网络响应只写入 Store/SQLite（单写入者原则，避免事件与 REST 响应并发写乱序）。乐观气泡单独一张 `pending_messages` 表，与正式 `turns/items` 在 UI 层按 `prompt_id` 去重合并。

### 9.2 推荐社区包清单（不手写的部分）

| 需求 | 推荐包 | 用途与备注 |
| --- | --- | --- |
| 状态管理 / DI | `flutter_riverpod`、`riverpod_annotation` | 跨手机/平板响应式状态 |
| 路由 | `go_router` | 声明式路由、平板 ShellRoute 双栏切换、deep link（`kimiapp://session/<id>` 推送跳转） |
| REST 网络 | `dio` + `retry`（`package:retry`） | `dio` 拦截器解包 envelope、JWT 单飞刷新与错误码映射；基于 `retry` 退避计算**自写薄重试拦截器**（严格按幂等分级矩阵、总预算与 Full Jitter 过滤，不盲目全局重试非幂等写，见 §4.4） |
| WebSocket | `web_socket_channel`（移动端 IO 用 `IOWebSocketChannel`） | 支持自定义 `protocols` / headers，低层级可控 ping 计时 |
| 网络状态 | `connectivity_plus` | WiFi/蜂窝切换立即触发重连 |
| 本地数据库 | `drift`、`drift_flutter`、`sqlite3_flutter_libs` | SQLite 关系表 + Stream 查询，存列表投影、turn/item 缓存、outbox、**租户级输入框快照与本地增量 update 日志表（§6.4）** |
| 应用私有目录与文件落盘 | `path_provider`（`getApplicationSupportDirectory`）+ `dart:io` | 草稿图片/附件选择后立即复制到 App 私有持久目录（防系统清理临时文件与 `content://` 权限失效）；**DB 只存相对路径**防 iOS 沙盒 UUID 更新变化导致路径失效（§6.4(D)） |
| 模型与序列化生成 | `freezed`、`freezed_annotation`、`json_serializable`、`build_runner` | 不写手写 `fromJson/toJson` |
| 协议模型半自动生成 | 上游协议用 zod → JSON Schema 脚本导出 + `quicktype`（出 Dart 模型）；自研 Gateway↔App 协议用 **OpenAPI 3.1 YAML** → `oapi-codegen`（出 Go 类型/接口）+ OpenAPI Dart 生成器/`quicktype`（出 Dart 模型） | 上游模型从 `packages/agent-core-v2/src/kap/protocol/*.ts` 导出 schema 生成基础 DTO，再包一层 `freezed`；自研协同/锁/管理接口契约自动生成双端代码，跟版只跑生成脚本 diff |
| 共享 CRDT 与光标 | `yjs_dart: ^1.1.15`（**import `package:yjs_dart/yjs_dart.dart`**；pub.dev 无 `yjs` 包） | 纯 Dart Yjs（v14.0.0-22 移植）+ Awareness + Sync 协议；与 `reearth/ygo v1.67.0` 的 V1 update / Sync / Awareness 互通已实机对拍收敛通过（使用铁律见 §22.17(B)） |
| 代码高亮 / diff 着色 | `re_highlight`（或 `flutter_highlight`） | 代码块与工具 diff 高亮；diff 行背景与 +/- 行号自绘轻量组件（逻辑几十行） |
| Markdown 渲染 | 首选 `gpt_markdown`（备选对比 `flutter_markdown_plus`） | AI 对话场景流式友好、表格/公式/代码选择；实施首周用真实流式长代码回复对比两者未闭合代码块稳定性与滚动帧率后定版，绝不自研 Markdown parser |
| 图标 | `lucide_icons`（或 Material Symbols 线性图标） | 与官方线性图标风格一致的工具图标、chevron、状态图标；吉祥物双眼 `CustomPainter` 自绘 |
| SVG 与文件预览辅助 | `flutter_svg`（SVG 安全矢量渲染，不执行脚本）；Flutter 内置 `DraggableScrollableSheet` + `InteractiveViewer`；`open_filex`（下载后交系统应用打开 Office/CAD） | 引用资料侧边栏（§7.6）：MD/图片/源码首版内置；`pdfrx`（已在表中）未来可复用于 Office 转 PDF 分页预览，本期不实现 Office/CAD 转换 |
| 视觉 Token 管理 | Flutter 原生 `ThemeExtension<KimiTokens>` | 把官方 `ui/style.css` 的色板、圆角、字号、间距变量直接映射为 Dart 常量，杜绝散落的硬编码颜色导致与官方不一致 |
| 富文本区间映射工具 | `diff_match_patch`（或公共前后缀自写纯函数） | Yjs 远端事务 → TextEditingValue 最小 diff |
| 模糊搜索 | `fuzzy` / `fuse` 类 Dart 包 + 简单拼音映射 | 命令与 mention 候选过滤 |
| 图片选择 | `image_picker` | 相册多选、拍照 |
| 图片编辑（裁剪/涂鸦/文字） | `pro_image_editor` | 发送前图片标注与裁剪，编辑结果写回草稿附件副本，不破坏原图 |
| 图片缓存与大图预览 | `extended_image`（或 `photo_view`）+ `cached_network_image` | `extended_image` 自带手势缩放/双击/滑动关闭/缓存内存管理，大图预览体验成熟；自定义 `ImageProvider` 或缓存管理器带 Gateway `Authorization` 头 |
| 通用附件选择 | `file_picker` | 任意文件/多文件选择，获取名称大小路径 |
| 视频/PDF/文件预览与打开 | `pdfrx`（PDF 预览）、`video_player` + `chewie`（视频播放）、`open_filex`、`share_plus` | 附件基本信息查看外的扩展预览与导出 |
| 缩略图与图片压缩 | `flutter_image_compress`（客户端压图加速弱网上传，可选「原图」开关）、Gateway 侧 Go 纯 Go 库 `disintegration/imaging` 出缩略图 | 列表缩略图优先请求 Gateway `/thumb` 小图省流量，点开大图才拉原图 |
| 安全存储与生物识别 | `flutter_secure_storage`、可选 `local_auth` | refresh token、Gateway 地址凭据安全存储 |
| 扫码配对 | `mobile_scanner` | 扫 Gateway 桌面/终端二维码一键添加宿主与用户登录 |
| 文件大小与日期格式化 | `filesize`、`intl` | 附件信息展示 |
| 下拉刷新/列表工具 | Flutter 内置 `RefreshIndicator` / `ReorderableListView` + `flutter_slidable`（会话左滑归档/删除快捷操作） | 成熟手势交互不手写 |
| 本地通知（可选） | `flutter_local_notifications`（+ 二期 `firebase_messaging`） | 前台收到其他会话「待审批」「Goal 完成」事件弹横幅 |
| 测试 | `flutter_test`、`integration_test`、`mocktail`、`fake_async` | 单测/组件测试/真机集成测试 |

### 9.3 手机与平板自适应布局

- 断点：`width < 600` 紧凑布局（手机）；`600–840` 中等布局（小平板/折叠屏展开，可单栏带侧边抽屉或双栏）；`> 840` 展开布局（平板横屏双栏）。
- 平板双栏骨架（`Scaffold` + `Row`）：
  - 左栏固定宽 `320–360dp`：顶部项目切换器 + 项目内会话列表（可切「全部项目」视图）+ 底部用户/设置入口。
  - 右栏 `Expanded`：当前会话详情（完整顶部上下文条、消息流、Composer、协作头像）。未选会话时显示项目概览 Dashboard（最近会话、成员在线状态、待审批聚合）。
  - Swarm 详情：平板横屏支持在右栏内嵌套 `Row` 或 `showDialog` 全屏子 agent 详情（不挤压主聊天到不可读宽度，阈值 <560dp 时改全屏 push）。
- 键盘与手写笔：平板外接键盘快捷键支持（Enter 发送 / Shift+Enter 换行可配置，`Cmd/Ctrl+K` 快速切会话），Composer 支持拖拽图片到输入区（平板分屏拖拽）。

---

## 10. 协议模型生成与上游版本兼容策略

1. 上游协议为 zod 源码（`packages/agent-core-v2/src/kap/protocol/*.ts` 及 `packages/kap-server/src/protocol/*.ts`）。
2. 协议代码生成（Gateway 为 Go 的双语言生成流水线）：
   - 上游 kap-server 帧：用一次性 Node 脚本（仅离线代码生成/契约测试时使用，Gateway 运行期不需要 Node）调用上游 zod v4 的 `z.toJSONSchema()`，把 `messageContentSchema`、`sessionSchema`、`workspaceSchema`、`prompt*` schema、`ws-control.ts` 的 `wsOperations` 导出为 JSON Schema → 用 `quicktype` 生成 Dart `packages/kimi_protocol` 数据类；需要 Go 强类型的少量模型（`Session`、`Workspace`、`AgentState`、`ContextState`、`QueueFrame`、`TaskState`、`Interaction` 等）由 `quicktype` 一并生成 Go struct 或手写精简 struct（其余大量 item 类型在 Gateway 用 `json.RawMessage` 透传，**不为几百种 item 类型在 Go 里手写全套结构体**）。
   - 自研 Gateway↔App 协议（同步、锁、CRDT 外层控制帧、管理诊断接口）：在 `protocol/openapi.yaml` 维护一份 OpenAPI 3.1 单一事实来源 → Go 用 `oapi-codegen` 生成类型与 chi server interface，Dart 用 `openapi_generator` 或 `quicktype` 生成模型。跟版时重跑脚本看 CI diff 即可。
3. 连接握手协商：Gateway 启动时拉上游 `GET /meta` 校验 `server_version` 在支持矩阵内；Flutter 连接 Gateway 时交换 `app_version` 与 `sync_protocol_version`（自定义协议用 `1` 起步），不兼容时引导升级 App。
4. 锁定首版兼容基线：`@moonshot-ai/kimi-code` 2.11.0（及当时最新 stable）。不修改官方 CLI 二进制，宿主只需正常安装 `kimi` 并启动 `kimi web --port 58627 --no-open`（绑定 loopback 即可，公网流量由 Gateway 代理）+ 运行我们的 Gateway 进程。

---

## 11. 测试与验收方案

1. 真实 `kap-server` 契约集成测试（CI 与本地可跑）：
   - 用 `kimi web --json --no-open`（官方支持 `--json`：内存临时 token、stdout 输出一行就绪 JSON 含 url/token）拉起隔离临时实例（临时 `KIMI_CODE_HOME`/数据目录）。
   - 跑脚本校验本方案引用的每条路由、WS 帧类型、错误码字段与 `/primary` 行为、`queue` 排序/steer/abort 行为、子 agent `cancel`/`task.stop` 行为。测试环境可用本地 mock OpenAI-compatible provider 提供确定性流式响应（不消耗真实额度）。
2. Gateway 单测、race 与属性测试（Go `testing` + `testify/require` + 属性测试库 `pgregory.net/rapid` + `go.uber.org/goleak` 检查 goroutine 泄漏；CI 必须开 `go test -race ./...` 跑竞态检测）：
   - 锁测试：并发 50 个请求争抢同 `interaction_id` → 上游只收到 1 次有效非重复响应、其余正确幂等返回或带 decidedBy 冲突；`mutate` 锁超时自动释放；字段级乐观锁并发改不同字段全部成功、同字段冲突仅一方成功。
   - CRDT 属性测试：随机生成 N 个客户端离线/在线随机插入删除序列 + 随机「发送消费（原子清空事务）」+ 随机断线重连，最终断言所有副本 Y.Text 收敛一致，且所有未被发送消费的字符零丢失、被发送字符不重复提交。
3. 弱网与混沌测试：
   - 在 Gateway 前加 TCP 代理注入延迟（RTT 300–1500ms）、丢包（1%–5%）、抖动、瞬时带宽限制、30–120s 硬断网、WiFi↔移动数据切换、杀 Gateway 进程后重启（验证 `epoch` 变更触发干净快照恢复而非脏拼接）。
   - 验证「发送途中断网 → 客户端显示重试中 → 恢复网络 → 同一 `prompt_id` 收敛且对话中只出现一次该消息」。
   - 半开连接与 NAT 老化模拟测试：用代理只丢弃入站方向下行包但不上报 TCP RST/FIN（模拟手机半开假在线）→ 验证客户端 30s 定期 `sync.digest` 发出后 5s 无 `digest_ack` 能主动检出假死并断连重连，重连后通过 `last_seq` 补齐静默期漏掉的消息（无需用户手动刷新）。
   - 鉴权封禁保护测试（§4.4）：模拟客户端持过期 token 时发起请求 → 断言 401 绝不自动重试原 token（Gateway 模式只单飞 refresh 后重放 1 次，Direct 模式立即停发）；模拟收到 HTTP 429 `code=42901` → 断言客户端/Gateway 停止向该上游发送请求至少 65 秒并展示倒计时，解封后恢复，绝不陷入每分钟循环触发封禁。
4. 多人协同 E2E：3 个模拟客户端（不同 `user_id` 与角色）+ 1 个官方浏览器 Web 客户端同时在线同一会话，验证官方 Web 发的消息也正常实时出现在 Flutter 端（反之亦然，这也是架构红利：官方 `session_access` 未占用时 TUI/Web/我们的 App 可同时看同一会话）。
5. 多主机与多客户端拓扑测试（§15）：
   - 双 kap-server 隔离测试：本地起两个独立 `kimi web` 实例并在相同目录路径创建项目（`workspace_id` 完全相同），客户端同时添加两台主机，验证列表缓存、草稿、Y.Doc、同步游标与模型选择零串台；杀掉其中一台主机进程，另一台实时对话/审批不受任何影响（401/断线不串刷 token）。
   - 双地址 failover 测试：同一 Gateway 同时暴露局域网地址（用代理模拟 2s 后才通）与公网地址，验证客户端优先走 LAN；断开 LAN 后 10s 内自动切到公网继续实时流式；恢复 WiFi 后切回 LAN。
   - Token 轮换测试：直连模式执行 `kimi web rotate-token` 使旧 token 失效，验证该主机进入「凭证失效」提示且其余主机不掉线。
6. Flutter 端测试：
   - 单测：WS reducer（`mergeLatestPage`、`upsertItem`、`appendDelta`、`turns.removed`、跳号触发快照、乐观气泡去重替换）、IME composing 保护逻辑、多 `host_id` 缓存复合键隔离测试。
   - Widget/集成测试：项目多目录创建/编辑、会话草稿切换保留、图片上传失败重试、审批并发置灰、Swarm 卡片与子 agent 停止按钮、iOS/Android 真机中文拼音输入法协同打字回归、弱网面板手测。

---

## 12. 里程碑实施计划（建议按 1 名全栈 + 1 名 Flutter 或 2 名全栈配置估算，约 12 周）

| 里程碑 | 周期 | 交付内容 | 验收标准 |
| --- | --- | --- | --- |
| M0 基座与契约打通 | 第 1 周 | 安装 Flutter SDK；monorepo 初始化（`apps/mobile` Flutter + `packages/kimi_protocol` 等 + `gateway/` **Go**，完整结构见 §22.1）；**Store 抽象层与 Bun ORM 接入**（`sqliteshim` 纯 Go 驱动 + `bun/migrate` 迁移、`storetest` 契约测试骨架，`database.driver` 配置支持 `sqlite`/`postgres`）；**项目根 `AGENTS.md` 建立**（写入 §20.7 工程规范：tagged union、边界单次校验、禁序列化比较、禁固定 sleep 测试、离线 faux provider 隔离 HOME 不耗真实额度）；`kimi web --json` 集成测试环境；协议 JSON Schema → Dart 与 OpenAPI 生成流水线；**`yjs_dart` ↔ `ygo` 互通 spike 对拍**；Go Gateway 反向代理 REST + WS 与基础用户登录、`/healthz` `/readyz` `/metrics` 骨架 | Flutter Demo 页能通过 Go Gateway 连上真实 `kimi web`、收到 `ping`、订阅 `main` 并看到 `turns` 与 `item.delta`；`yjs_dart` 与 `ygo` 双向同步中文/emoji 文本字节级收敛 |
| M1 三级租户 + 项目/会话闭环 + 多主机基础 | 第 2–4 周 | **多主机基础（§15）**：HostProfile 本地存储与 `flutter_secure_storage` 分 host 凭据、手动/粘贴 `#token=` 链接添加 Gateway 与直连 kap-server、主机胶囊切换与多 Host 独立 `Dio`/WSS/`drift` 复合键隔离、双地址(LAN/公网)配置与基础切换；用户账号/JWT/refresh；项目与项目成员 ACL、三级权限过滤；项目新建/加入/编辑（宿主目录选择器 + 多 `additional_dirs`）/归档/注销；会话列表（分页/搜索/归档）/新建草稿实体/重命名/归档/删除/详情对话流渲染（官方 KimiTokens 主题 + Markdown/代码/thinking 流式与折叠 + 各工具单行折叠卡及展开详情 + ActivityRun 汇总折叠 + 对话状态机：思考/工具阶段/审批等待/重试倒计时/压缩/失败/中断/后台任务）；基础审批卡片回复；模型与 thinking 选择器；本地 `drift` 缓存与离线只读 | 两个不同账号手机同时在线：ACL 隔离生效；项目多文件夹创建编辑成功；切换会话与杀 App 重进草稿仍在；对话状态与工具/思考折叠行为和官方 Web 并排一致，简单对话与审批跑通 |
| M2 会话核心交互全量 | 第 5–7 周 | **Gateway 进程托管（§16.4）**：`supervisor` 托管模式（`managed`/`external`）、持久 `server.token` 自动读取与热更新、子进程进程组启停与僵尸回收、Adopt 接管存活 CLI、`/admin/process` 状态与启动/停止/重启 API（busy 会话确认保护）、systemd unit 与 `sd_notify` 看门狗；顶栏权限模式按钮与 BottomSheet、官方 Options BottomSheet 六项（Pin 含 ACL 过滤、Rename IME 保护、Fork session（含 §20.4 三模式 `clone`/`fork_after`/`fork_to_edit` 与 `turn_number` 解析、`40911` 降级与 ACL 继承溯源）、Side Chat 只读侧聊全链路（多标签/关闭确认/Gateway 跨设备发现）、Archive/Restore 带撤销、Delete 二次确认与 worktree 选项）；§20.3 停止按钮升级（Gateway `:stop` 默认 `all_pending` 先按 `prompt_id:abort` 撤队列再 `:cancel`，撤回消息恢复归属交互）与乐观气泡按 `accepted_as` 驱动状态机及 60s 对账兜底；上下文占用查看（ContextRing 圆环常驻、上下文 BottomSheet 分段条+Free+斜纹 Buffer、8 角色构成、条目明细与单条 parts 下钻、压缩与取消预约三态按钮）；图片与附件全链路 + Gateway 持久与过期重传；`@` mention（文件/文件夹/技能/会话）；`/commands` 与 skills 激活；compact（含 pending_compaction）；goal 卡片与控制；plan 模式与 Plan 审批；会话停止；模型/thinking 运行中切换与确认；queue 面板（排序/删除/插队 steer）；swarm 开关、子 agent 卡片、详情页订阅与分页、子 agent 停止；**列表活动图标与多会话并发基础（§17.1/§17.2）**：会话行官方状态映射（待授权/待回答 Badge、细弧 Spinner、失败角标、未读点）+ 项目行聚合状态图标计数与图标角标、Gateway `list_projection` 摘要订阅、客户端多 `SessionRuntime` 池与 River `riversqlite` 接入（outbox 事务性投递、per-session FIFO `JobSnooze`）；**引用资料预览侧边栏（§7.6）**：Codex 风格右侧栏（手机可拖高 BottomSheet / 平板分栏可拖宽）、多 Tab 与前进后退栈、Markdown(预览/源码+相对图片与互链)、图片(缩放/原尺寸/多图滑动/SVG安全)、源码(行号/高亮/换行/跳行)、「@ 引用此文件」回插输入框、安全路径白名单与敏感文件黑名单、大小/行宽/高亮阈值边界、完整加载骨架/分块进度/ETag 刷新与缓存离线状态，以及统一的 `PreviewManifest`/`PreviewTarget`/`conversion` 预留接口（Office/CAD 首版仅返回不支持下载占位，不开发转换）；完整错误码映射与自动重试矩阵 | 对照 §7（含 §7.3 顶栏/Options/Side Chat/上下文占用与 §7.6 引用预览）所有会话详情功能在真机逐项跑通并与官方 `kimi web` 手机视图截图核对一致；大文件/超长单行/超大图/越权路径边界测试通过不卡死不 OOM；断网恢复后消息不丢不重；子 agent 卡片状态与官方 Web 任务面板一致且可独立停止 |
| M3 多人协同与细粒度锁 | 第 8–10 周 | **租户级输入框全状态本地持久化强化（§6.4）**：**统一 `Y.Doc` 输入框文档模型（§6.5）**：`text`（wire 提及/行内附件链接）+ `attachments` Map + `attachment_order` 有序列表 + `command_state`（技能 chip/多技能/内置命令草稿）同事务 CRDT 写入，本地 `Y.Doc` 快照 + 全文档 `onUpdate` 增量追加日志表（非仅监听 text）、`ComposerSourceMap` 双向偏移映射原子 chip 删除与光标保护、发送原子消费同时清理已发文字/附件/已消费技能 chip 防残留与孤儿 Map、恢复后 `fs:stat_many` 批量校验提及路径与技能目录可用性降级、`(host_id, owner_user_key, scope_key)` 三键隔离、附件副本（原图/编辑后双路径 + 自定义显示名）存 App 私有目录且 DB 存相对路径、草稿级模型/Plan/Goal/Swarm/权限预选状态持久化、200ms 节流 + 切会话与生命周期 inactive/paused 强制 flush、三类进程关闭（App/Gateway/上游 CLI）恢复矩阵测试、异地 draft 已绑定归并、草稿箱列表；L1 mutation 租约锁（带持有者展示与 TTL）、L2 队列软锁 + `queueRev` 自动 rebase 与 **`queue:order` 批量重排（§21.1：最少 move 序列计算、锁内合并 `queue` 广播、`checking` 项禁拖、队首/上移/下移/队尾快捷操作）**、L3 profile 字段级乐观锁、L5 审批原子消费与「由谁处理」广播；Yjs 跨设备个人草稿同步 + 多人共享输入框模式；Awareness 在线头像叠层、远端彩色选区、「正在输入」、队列/审批软状态展示；发送原子消费事务 + outbox + 失败段落追加补偿；`draft_ulid` 首发原子建会话与绑定切换 | 3 人并发在共享输入框打字（含中文拼音）无丢字、光标互不错乱；两人同时点发送只产生一条 prompt；多人同时拖拽队列/审批按 §5 规则收敛且 UI 实时可见原因 |
| M4 增量同步强化、自愈与管理诊断打磨 | 第 11–12 周 | **弱网常态化重试与同步闭环（§4.4）及过期废弃消息治理（§21.2）**：outbox 意图 TTL 过期转草稿、三检查点协作式取消与在途补撤上游 `:abort`、迟到 `prompt_id` 事实收敛、`steer:'refused'` 队首语义、审批过期终态与禁止自动重放批准；幂等分级重试矩阵与 15s 总预算、Read-before-Write 超时核对、Full Jitter 退避与 42901 封禁冷却 65s 保护、`LinkQualityMonitor` 三档网络自适应超时/合并窗口/媒体限流（首 token 立即 flush 保证体感）、15s ping/25s stale + 30s `sync.digest` 对账与 5s ack 假死检测三层同步、请求合并与取消传播、四级静默 UI 反馈阈值；**多会话高并发与异步任务完善（§17）**：上游 WS 分片池与专用全局控制 WS、Gateway 分级通道执行（高优控制通道不堵普通消息队列）、`commit_send` 6s 同步快路径/202 慢路径自动异步回执、附件边传边等自动续投、`jobs` 查询与取消接口、跨设备按 `user_id` 已读未读同步、20+ 会话并发压力与隔离测试；**Gateway 自愈与管理诊断平面（§16.2/§16.5）**：L1/L2/L3 分级自愈、三探针（Startup/Liveness/Readiness）、退避与 10 分钟滑动窗口熔断、重启后 `outbox` 与上游 `prompt_id` 对账补偿、`item.delta` 合并与慢客户端舱壁隔离、App 网关管理/诊断页（按需诊断流、连接台账与踢下线、进程日志 tail、治理事件时间线、一键导出诊断 zip 包）；**「永不崩溃」与错误合成回喂 LLM（§18）**：Go `safeGo`/recover 兜底、`BridgeError` 归一化（含 `outcome_state` 副作用确定性）与路由表、受管 Hook 安装与 `hook-relay` fail-open 转发、`pending_context_notes` 经 `PostToolBatch`/`UserPromptSubmit`/`SessionStart` `additionalContext` 零额外调用原生注入、预算/去重/冷却/用户停止优先 6 道门禁、模板 1–3 与折叠系统恢复提示卡 UI、防死循环与无假气泡测试；多主机增强（§15）：扫码配对添加主机、多主机同时在线（可配上限）、「全部主机聚合收件箱」（跨主机待审批/运行中聚合与通知深链跳转切主机）、LAN/公网竞速优选与故障自动切换；`epoch`/`seq` journal 增量追赶与快照协议全面上线（替代初期整页重订）；列表 `list_rev` 增量与 tombstone 对账；Swarm 摘要聚合投影降流量；弱网混沌测试与修复；iOS 后台恢复专项；平板双栏/横屏分栏/外接键盘快捷键；前台本地通知（可选 APNs/FCM）；性能优化（列表 item 缓存、图片内存上限、长会话内存分页裁剪）与 TestFlight/APK 内测包 | 200ms RTT + 2% 丢包 + 频繁切网下 30 分钟压测消息零丢失；平板横竖屏切换布局正常；达到内测发布标准 |

---

## 13. 需要确认的部署决策与开放项（已给出默认推荐）

1. 公网可达与部署形态（影响 Gateway 暴露方式，不影响 App 代码架构）：
   - 默认推荐：Gateway 与 `kimi web` 同机运行（或同内网），宿主 `kap-server` 只绑 `127.0.0.1` 不直接暴露；Gateway 通过 HTTPS/WSS 暴露到公网（用现有域名反代或 frp），或团队用 Tailscale/WireGuard 组网直连。Gateway 默认端口建议 `18800`（避开 `58627`）。
2. 共享输入框默认值：默认「个人草稿（跨设备同步）」+ 会话内一键切换「共享输入框」；如果团队希望默认所有人共用一个输入框，只需改项目默认配置。
3. 本机实施环境前提：当前构建机 `flutter`/`dart` 尚未安装（PATH 中无），正式开始编码前需先安装 Flutter stable SDK 及 Android/iOS 构建链（iOS 真机打包还需 macOS 环境或 CI macOS runner）。

## 14. 关键源码索引（方便后续查实现）

- 协议常量与错误码：`reference/kimi-code/packages/agent-core-v2/src/kap/protocol/error-codes.ts`、`packages/kap-server/src/protocolVersion.ts`
- WS schema 与官方注释说明：`packages/agent-core-v2/src/kap/protocol/ws-control.ts`、`ws-agent.ts`、`ws-task.ts`
- WS 连接与订阅实现：`packages/kap-server/src/transport/ws/v1/wsConnectionV1.ts`、`sessionEventBroadcaster.ts`（`sendPage`/`forwardConversation` 缓冲保序、`sendAgentFrame` 按 agent 过滤）、`sessionAgentFeed.ts`、`sessionTaskFeed.ts`
- REST 路由实现：`packages/kap-server/src/routes/sessions.ts`（`sessionActions`、`:cancel` 带 `agent_id`、`takeover`）、`sessionList.ts`、`prompts.ts`（`promptAttempts` 幂等、`queueActions`）、`workspaces.ts`（`additional_dirs` 全量替换、`/primary`）、`interactions.ts`、`files.ts`、`workspaceFs.ts`、`fs.ts`
- 跨进程锁：`packages/agent-core-v2/src/persistence/interface/sessionLock.ts`（`sessionOccupiedError`）
- 官方前端参照（最值得对照抄交互逻辑的文件）：
  - 折叠与状态 UI 组件：`apps/desktop/src/renderer/features/chat/ThinkingBlock.vue`（默认折叠、流式结束自动收起、超长 instantReveal）、`ActivityRun.vue` 与 `client/composables/useActivityRunFolding.ts`（工具调用汇总，默认开启）、`TurnFold.vue` 与 `useTurnFolding.ts`（回合折叠，默认关闭）、`tool-calls/ToolDisclosure.vue`（单行折叠结构：20px 图标 gutter、8px gap、chevron、右侧 ok/running/suspended/error 状态点）、`tool-calls/useToolCard.ts` 与 `toolRegistry.ts`（摘要与渲染器分发、`defaultExpanded`）、`WorkingIndicator.vue`（吉祥物双眼与 1.6s 呼吸动画）、`retryPresentation.ts`（重试错误清洗与倒计时文案）
  - 官方主题色板/圆角/字号 token：`apps/desktop/src/renderer/ui/style.css`（`--color-*`、`--radius-*`（含 `--radius-composer: 32px`）、`--ui-b1/b2`、`--md-b1`）
  - 折叠态摘要文案规则：`apps/desktop/src/renderer/core/lib/activitySummary.ts`（`summarizeLive` / `summarizeActivity`）与 `core/lib/toolMeta.ts` / `toolText.ts`（`toolLabel` / `toolSummary` —— Dart 端直接移植这套纯函数，保证折叠行文字与官方一致）
  - WS 客户端与重连退避：`apps/desktop/src/renderer/core/api/daemon/ws.ts`（25s stale 判定、`1s→30s` 退避+250ms 抖动）
  - 对话流 reducer（turn/item 合并规则）：`apps/desktop/src/renderer/core/conversation/reducer.ts`（`mergeLatestPage` 以页首 turn 为锚点替换尾部）
  - 会话池与 50ms 节流：`apps/desktop/src/renderer/client/composables/useConversations.ts`
  - 富文本 wire 编码（mention/skill/附件链接格式）：`apps/desktop/src/renderer/editor/model/wireCodec.ts`
  - 内置斜杠命令表：`apps/desktop/src/renderer/core/lib/slashCommands.ts`
  - Swarm 卡片行与分组：`apps/desktop/src/renderer/core/client/swarmCardRows.ts`、`swarmGroups.ts`、`apps/desktop/src/renderer/core/lib/parseSwarmResult.ts`
  - 顶栏权限按钮与 Options 菜单、侧聊、上下文面板：
    - `apps/desktop/src/renderer/components/mobile/MobileChatHeader.vue` 与 `mobile-shared.css`（权限按钮三档图标 `hand`/`shield-question`/`full-access` 与颜色类 `perm-manual/yolo/auto`、Options 六行与重命名 Sheet、`m-sheet-row` 50px 行高；权限中文文案在 `i18n/locales/zh/status.ts`）
    - `apps/desktop/src/renderer/client/client/useSideChat.ts`、`packages/agent-core-v2/src/features/btw/btw.ts` 与 `btwService.ts`（`:btw` 创建返回 `agent_id`、fork 主上下文且 `labels.btw='true'`、`BTW_READONLY_TOOLS` 只允许 Read/Grep/Glob、发消息走 `submitPrompt` 带 `agent_id`、关闭走 `/agents/{aid}:close`）
    - 置顶偏好：`packages/product/src/ui-preferences/common/keys.ts`（`sidebar.pinned_sessions` 等键与 `merge:'set'` 定义）、`packages/agent-core-v2/src/kap/protocol/rest-ui-preferences.ts`（ops 与 `revision`）、`packages/kap-server/src/routes/uiPreferences.ts`（`GET/PATCH /ui-preferences`）与 `packages/agent-core-v2/src/kap/protocol/events-zod.ts`（WS `ui_preferences` 事件）
    - 上下文占用：`packages/kap-server/src/routes/context.ts`（`context/summary`、`context/items`（`offset`/`limit` ≤500/`role`）、`context/items/{item_id}`）、`packages/agent-core-v2/src/kap/protocol/rest-context.ts`（`groups`/`segment`/`parts` schema）、`apps/desktop/src/renderer/features/composer/ComposerContextUsage.vue`（圆环弹层与 `compactPhase` 三态）、`ContextComposition.vue`（`resolveContextWindowCapacity` 缓冲算法）、`ContextSummaryBody.vue`（骨架屏与按钮三态）、`ui/components/ui/ContextRing.vue`（`r=7, stroke=2.5` 几何参数）、`client/client/usePromptPipeline.ts`（`cancelScheduledCompaction` 走 `abortPrompt` 并容错 `40402`）、`i18n/locales/en/inspector.ts`（角色名称与数量文案）
- Remote Control 中继桥接实现（私有协议参考，不建议主用）：`packages/remote-control/src/remote-control.ts`（`serveCycle` 管理通道、`HttpTunnel` HTTP 隧道、`openStream` 桥接本地 WS）
- 引用资料预览（§7.6）：
  - `apps/desktop/src/renderer/features/FilePreview.vue`（`markdownMode` preview/source、`imageFit` fit/actual、移动端 `codeWrap` 默认 true、`stale` 刷新提示、`markdownBaseDir` 相对图片/链接解析、`contentKind` 类型判定）
  - `apps/desktop/src/renderer/markdown/Markdown.vue`（`processMarkdownLinks` 流式期跳过链接 pill 转换、`classifyMentionHref` 分类）与 `markdown/lib/filePathLinks.ts`（裸文件路径识别）与 `core/lib/fileUrlPath.ts`（`file://` 转路径）
  - `packages/agent-core-v2/src/kap/protocol/project-fs.ts`（`fsReadRequestSchema` offset/length ≤10MiB、`fsReadResponseSchema` truncated/etag/mime/language_id/is_binary、`fsEntrySchema` is_directory）与 `packages/kap-server/src/routes/fs.ts`（`FS_TAIL_PREFIX = 'fs:'` 单冒号、`GET /sessions/{sid}/fs/{relPath}:download` 支持 ETag/Range）、`routes/workspaceFs.ts`（`GET /fs::content`）、`routes/fileHistory.ts`（轮次 changes 与 start/end phase 快照）
- 多主机 Direct 直连与实例标识（§15）：
  - `packages/kap-server/src/instanceRegistry.ts` 与 `src/routes/meta.ts`（`meta.server_id` 来自进程实例注册，含 pid/startedAt，重启变化，客户端本地主键不能用它）
  - `packages/agent-core-v2/src/kap/protocol/rest-meta.ts`（`metaCapabilitiesSchema` 布尔能力位，用于直连模式能力探测降级）
  - `packages/kap-server/src/transport/ws/bearerProtocol.ts`（直连 WS 子协议前缀 `kimi-code.bearer.`）与 `apps/desktop/src/renderer/core/api/daemon/ws.ts`（Direct 模式下客户端直接移植的重连退避、25s stale、`subscribe` 重试与永久错误码逻辑）
- 「永不崩溃」与错误回喂 LLM（§18）：
  - Pi 原始实现：`earendil-works/pi` 的 `packages/agent/src/agent-loop.ts`（工具错误转 `isError` toolResult、`stopReason==='length'` 截断拒绝执行并提示重发、`signal.aborted` 补 `"Operation aborted"` 结果、`stopReason==='error'|'aborted'` 硬退出）、`packages/agent/README.md`（Error Handling）与官方 Extensions 文档（Extension errors logged & continue、`tool_call` fail-safe block）
  - Kimi 内部机制：`packages/agent-core-v2/src/features/reminder/systemReminder.ts`（`<system-reminder>\n...\n</system-reminder>` 包裹格式）与 `reminderService.ts`（`loop.remind` 注入 `origin: {kind:'injection'}`）、`packages/kap-server/src/services/conversation/conversationFold.ts:433`（`injection` 只进模型上下文 `recordModelContext` 不产 `user_message` 项）、`routes/sessions.ts`（`continueSessionAction` 的 `turn_continue` 注入与 `40901`/`40940` 条件）
  - Kimi Hooks：`docs/zh/customization/hooks.md`（fail-open、`[[hooks]]` 仅允许 4 键、热加载、`additionalContext` 模型可见界面不显示、`updatedToolOutput`/`appendToolOutput` 与 50k 上限、`Stop` 的 `stop_hook_active`、`PostToolBatch` 5s 有界等待）与 `packages/agent-core-v2/src/features/externalHooks/agent/agentExternalHooksService.ts`（`PostToolBatch` 注入实现 `origin:{kind:'injection', variant:'post_tool_batch_hook'}`、`notifyStopFailure` 负载 `{errorType, errorMessage}` 观察型 fire-and-forget）


---

## 15. 客户端多远程 Kimi CLI 实例管理（多 Host）与多客户端拓扑

用户补充的核心双向关系：
- **方向 A（多客户端 → 同一 CLI）**：多个用户/设备连接同一个远程 Kimi CLI 实例。由「每个远程 CLI 旁挂一个 Gateway」的架构支持，权限、细粒度锁、共享草稿与 presence 全部在 Gateway 层实现（前文 §2、§5、§6、§8）。即使直连裸 kap-server，上游本身也支持多 WS 连接同时订阅同一会话广播，只是没有多用户身份与 ACL。
- **方向 B（一个客户端 → 多个 CLI）**：同一台手机或平板保存、管理并连接多个独立部署的远程 Kimi CLI（例如家里电脑、公司工作站、云服务器各跑一套 `kimi`）。本节完整定义客户端的多主机模型、隔离键、网络切换和 UI。

### 15.1 每个 HostProfile 的两种接入模式

客户端可以把两类远端地址添加为一台「主机（Host）」：

| 模式 `mode` | 连接目标 | 凭据 | 解锁能力 | 明确降级或限制（UI 需明示） |
| --- | --- | --- | --- | --- |
| `gateway`（推荐默认） | 我们自研的协同 Gateway（`https://...` 或局域网 `http://192.168.x.x:18800`），Gateway 再代理本机 kap-server | 用户名/密码（或扫码配对码）换 Gateway 签发的 JWT + refresh token | 完整能力：多用户账号与 RBAC、细粒度锁、Yjs 共享草稿与跨设备草稿、在线 presence 与光标、项目软归档、Gateway 增量游标同步、附件持久防过期、会话级成员权限 | 无（全功能） |
| `direct`（直连裸 CLI） | 官方原生 `kimi web`（`kap-server`），如 `http://192.168.31.50:58627` | 官方 bearer token（或粘贴 `http://ip:58627/#token=...` 自动解析） | 官方协议内全部能力：项目与目录浏览、会话 CRUD/归档/Fork/Side Chat/Delete、实时对话流与工具/思考折叠、审批/问答、Swarm 与子 agent 停止、模型与 thinking 切换、compact/goal/plan/queue/steer、上下文占用查看、图片附件上传下载 | ① 无多用户身份，知道 token 的人权限相同；② **草稿只存本机**（切会话本机不丢，但不跨设备同步、不共享编辑）；③ **无 presence 在线人员与远端光标**；④ **无 Gateway 细粒度操作锁与审批 decidedBy**（审批靠上游原子状态 `40902/41001` 收敛；改模型/队列拖拽失败靠重拉快照恢复）；⑤ 重连退回上游原生「重订阅 → 最新 `turns` 页 + 状态快照」；⑥ 项目归档不可用（官方无 workspace 归档字段，仅可注销登记）；⑦ 置顶仅本机有效（不污染宿主共享 `ui-preferences`）；⑧ 附件依赖上游 `/files` 有效期（提交前本地提醒过期风险）。连接期间 AppBar 下方常显一个低调小标签「直连模式」，点它可看上述差异 |

（可选后续扩展：官方 `kimi rc` 公网链接兼容。因官方 RC 走闭源中转与 Cookie 鉴权、限同账号/3 设备，不纳入首版承诺，避免后续被上游变动卡住。）

### 15.2 HostProfile 存储模型与多主机数据隔离（防止串台的核心）

#### 客户端 `hosts` 本地表字段（存 `drift` + 敏感凭据存 `flutter_secure_storage`）

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | UUID 字符串（客户端创建时生成，**永不改变**） | 本地一切缓存、草稿、同步游标、锁/乐观气泡、Provider family 的 **`host_id` 作用域键** |
| `display_name` | String | 用户自定义名称（如「家里电脑」「公司工作站」「云端 GPU」），初始可用 Gateway 主机名或 URL host 自动填 |
| `color_tag` / `icon_emoji` | String | 每台主机的标识色/小图标，用于聚合列表里一眼区分会话属于哪台机器 |
| `mode` | `gateway` / `direct` | 接入模式 |
| `lan_url` | String? | 局域网地址（如 `http://192.168.31.50:18800` 或 `http://192.168.31.50:58627`） |
| `public_url` | String? | 公网/内网穿透地址（如 `https://home.example.com`）；`lan_url` 与 `public_url` 至少填一个，指向同一台物理主机 |
| `tls_mode` | `system` / `tofu_pinned` | 证书策略：系统 CA 校验，或首次信任并固定证书 SHA-256 指纹（自签场景） |
| `pinned_cert_sha256` | String? | TOFU 固定证书指纹 |
| `credential_ref` | String | 指向 `flutter_secure_storage` 的键名（如 `host.<uuid>.auth`），**明文 token/密码绝不写进普通 SQLite 或日志** |
| `last_username` | String? | 最近登录成功的用户名（Gateway 模式方便下次默认填或显示「已登录为 xxx」） |
| `pinned` / `sort_order` / `auto_connect` | 简单类型 | 在主机切换列表置顶、手动排序、启动/多主机在线时自动连接 |
| `created_at` / `last_connected_at` | DateTime | 管理信息 |

（易失运行状态只放内存 `HostRuntimeState`：`onlineStatus`、`latencyMs`、`serverVersion`、`capabilities`、`currentUser`、`activeEndpoint`（当前用的是 LAN 还是公网地址）、`needsReauth` 等，不写进 hosts 表当事实。）

#### 为什么必须用客户端生成的 `host_id` 而不是上游 `server_id`（源码依据）

1. `kap-server` 的 `/api/v1/meta` 返回 `server_id` 来自 `instanceRegistry`（注册项含 `pid, port, startedAt, heartbeatAt`），**它是进程实例级标识，`kimi web` 进程重启后会重新生成**。若用它做本地数据库键，上游一重启本地缓存全部失效变孤儿。
2. **跨主机 `workspace_id` 会真实碰撞**：官方 `workspaceIdSchema` 是 `wd_<slug>_<hash12>`，哈希来自 `root` 路径。若公司电脑和家里电脑都有目录 `/home/simooo/work/app`，两台机器的 `workspace_id` **字符串完全相同**！`session_id`（ULID）虽碰撞概率极低，但 `cwd`、`title` 等业务查询也不能跨库混算。

因此落地硬性约束：
- 所有本地 `drift` 表（`project_view`、`session_view`、`turns`、`items`、`tasks`、`drafts`、`outbox_prompts`、`fold_states`、`context_cache`、`list_sync_cursor`）主键或首列过滤键统一包含 `host_id`（复合主键 `(host_id, ...)`），所有 DAO 查询强制传 `host_id`。
- `Riverpod` provider family 的键一律使用结构化对象（含 `hostId`、`sessionId`、`agentId`），禁止只用裸 `sessionId`。
- 本地草稿统一使用 §6.4(A) 的三元组主键 `(host_id, owner_user_key, scope_key)`：`scope_key` 为 `s:{session_id}:a:{agent_id}`（主输入框 `main`、侧聊为 `btwAgentId`）或 `n:{workspace_id}:{draft_ulid}`（与 §6.4/§6.5 完全一致）；CRDT 的 `Y.Doc` 实例按 `(host_id, owner_user_key, scope_key)` 对应的唯一 `room_key` 维度隔离缓存，**一个 `Y.Doc` 绝不跨两个房间或两台主机复用**（否则不同文档的 state vector 同步会互相吞字/串稿）。
- Gateway 模式下网关自己也有一个存在配置文件里的持久 `gateway_instance_id`（非进程随机值），添加主机时客户端用它辅助提示「这台机器似乎已添加过，是否合并更新地址？」避免用户重复添加同一台服务器。

### 15.3 主机的添加、配对、编辑与删除

入口：未添加主机时的首次启动欢迎页；已添加时的**主机切换列表底部「管理主机 / + 添加主机」**；设置页「远程主机管理」。

支持四种添加方式：
1. 扫码配对（Gateway 模式，最推荐）：
   - Gateway 部署后在终端运行 `kimi-bridge pair`（或通过本地管理命令），终端打印二维码与配对链接。二维码内容为紧凑 JSON：
     `{"v":1,"type":"gateway","name":"fedora-desktop","lan":"http://192.168.31.47:18800","public":"https://...","code":"一次性配对码","fp":"sha256证书指纹(自签时)"}`。
   - Gateway 端配对码（`code`）**5 分钟有效、单次使用**，用后即焚；凭配对码可换取新用户首次登录凭证或绑定已有账号，避免把长期 token 印在二维码里被人拍照后永久使用。
   - 手机用 `mobile_scanner` 扫码 → 自动填充名称、LAN/公网地址、证书指纹 → 提示登录（或配对码直接授权当前手机为一台已信任设备）→ 测试连接通过 → 保存并切到该主机。
2. 手动添加 Gateway：
   - 表单：名称（可选自动获取）、局域网地址（选填）、公网地址（选填）、用户名、密码（首次登录校验后只把 refresh token 存安全存储，不保留密码）。
   - 「测试连接」按钮：对两个地址分别测延迟并调 `/meta`（Gateway 暴露 `/meta` 聚合上游 `server_version` 与自身 `gateway_version`），展示绿色「连接成功 · 延迟 18ms · CLI v2.11.0 · 网关 v1.0」或具体错误原因（域名解析失败/超时/证书不受信任/账号密码错误）。
3. 添加直连裸 `kimi web`（Direct 模式）：
   - 支持**整段粘贴官方启动横幅链接**：如 `http://192.168.1.20:58627/#token=s3cr3t...`，客户端自动用 `Uri` 解析 scheme/host/port 填地址，从 `fragment` 里提取 `token=` 填 token，不用用户手动抠 token。
   - 点击「测试连接」带 `Authorization: Bearer <token>`（或直接测试 `/meta` 看是否 401）验证，展示 `server_version` 与 `meta.capabilities`（上游 `metaCapabilitiesSchema` 明确的布尔能力位：`websocket`、`file_upload`、`fs_query`、`tasks`、`interactions_list`、`session_wait`、`agent_close`、`session_continue`、`prompt_submit_ack`），客户端据此关闭不受支持的功能按钮而不是点了报错。
   - 保存前弹一次能力说明（列出 §15.1 `direct` 模式没有的协同能力），用户确认后保存。
4. 导入/导出主机配置：
   - 「导出主机列表」生成 JSON 文件或二维码（**默认不含 token/密码**，到新手机后重新登录一次即可），方便多设备快速配置相同的 3–4 台服务器。若用户显式勾选「连同访问凭据一起导出」，必须用用户输入的口令做 AES-GCM/PBKDF2 加密导出并警告妥善保管。

编辑与删除主机：
- 编辑页可改：显示名称、标识色/图标、LAN/公网 URL（改 URL 后自动跑一次连接测试）、自动连接开关、TOFU 证书指纹（提供「清除已信任证书」）、当前账号（切换账号 / 退出登录 / 更新 Direct token）。
- Token 轮换与失效处理：官方提供 `kimi web rotate-token` 生成新持久 token 并让旧 token 立即失效。直连模式遇到 HTTP 401 或 `40111/40112` 时，**停止对该主机的自动重试风暴**，将该主机标记 `needsReauth = true`，在主机列表该条目标黄/红叹号，横幅提示「访问令牌已失效，请更新 Token」，点击直达编辑页更新。其余主机完全不受影响。
- 删除主机：二次确认弹窗，列出该主机名与本地缓存大小。如果存在**尚未同步到 Gateway/上游的本地草稿或 `outbox` 待发送消息**，弹窗额外用红字提示「有 N 条草稿/待发消息仅保存在本机」，提供「先导出草稿文本」和「确认一并清除」两个选择，绝不静默删用户未发出去的字。

### 15.4 主机切换与多主机在线聚合视图（手机 + 平板）

#### 1. 当前激活主机（Active Host）与一键切换

- 默认工作方式围绕「当前激活主机 `activeHostId`」展开（项目列表、会话列表都展示这台主机下的内容，语义清晰）。
- **主机切换入口**：
  - 手机端：项目/会话首页左上角放**主机胶囊**（标识色圆点/圆角图标 + 主机名 + 下拉小箭头），或底部 Tab 第一项「主机」（放主机列表 + 当前主机项目列表）。
  - 平板端：最左侧窄 `NavigationRail`（宽 64–72dp，在会话列表栏的更左边）显示各已保存主机的彩色圆形头像图标 + 顶部「全部主机聚合」图标 + 底部 `+` 添加按钮 —— 这和 Slack/Discord 左侧多工作区切换栏心智一致，切主机一键直达。单击图标切主机，长按或右键弹编辑菜单。
- 主机切换 BottomSheet（手机点主机胶囊弹出）：
  - 每行显示：彩色主机图标、主机别名、地址副标题（如 `192.168.31.47 · 局域网` 或 `home.example.com · 公网`）、当前登录账号名、实时状态（在线绿点+延迟 / 连接中 / 离线灰点 / 凭证失效黄叹号），当前激活行右侧打勾。
  - 如果该主机有未处理审批会话（在线 WS 实时统计或最近缓存），显示琥珀色数字角标。
  - 底部：「全部主机 · 聚合收件箱」入口（开启多主机在线后可用，未开启时提示是否开启）、「添加主机」、「管理主机列表」。

#### 2. 切换主机的流畅体验

- 点击目标主机 → 立即更新 `activeHostId` → 项目/会话页从本地 `drift` 按新 `host_id` 查询渲染**上次缓存的列表（秒开无白屏）** → 同时建立/复用该主机的 `HostClientScope` 连接并在后台增量同步 → 同步完成后新数据自然流入列表。
- 原主机的页面状态（展开的会话草稿、输入文字、滚动位置）已按 `host_id` 持久化/留在内存 cache，切回原主机瞬间恢复。
- 草稿里若选中了模型或工作目录，均只在各自 `host_id` 作用域内解析，切到另一台模型配置不同的主机不会拿 A 主机的模型 ID 去 B 主机报错（草稿恢复时校验该 host 的 `/models` 目录，模型不存在则提示「该主机未配置草稿中的模型 XXX，请重新选择」）。

#### 3. 多主机同时在线与「聚合收件箱」

设置项「多主机同时在线」（默认关闭=单活跃模式，最省电）：
- **单活跃模式（默认）**：仅 `activeHostId` 保持实时 WSS 连接；其他主机不挂长连接，只保留有效凭据。切换主机时关闭旧主机 WSS（本地状态与草稿已持久化，随时切回增量追平）。
- **多主机在线模式**：同时对已开启 `auto_connect` 的主机保持实时 WSS（**上限默认 5 台**，可在设置调，超出后按最近使用排序保持前 5 台在线，防移动端过多 socket 拖垮电量与内存）。在此模式下解锁一级视图切换「当前主机 | 全部主机」：
  - 全部主机视图（聚合收件箱）分三组展示：
    1. 待我处理（Approval / Question）：跨所有在线主机聚合 `pending_interaction != 'none'` 的会话卡，卡片左上角带该主机的**彩色主机标签**（如 `[家里电脑]`、`[公司工作站]`）。点击某张卡：自动把 `activeHostId` 切到该主机并直接打开这个会话（及定位到审批卡），不用用户手动先切主机再翻列表。
    2. 运行中任务：各主机 `activity` 为 `turn`/`background` 的会话横向或纵向列表，同样带主机标签。
    3. 最近更新：跨主机合并按 `updated_at` 排序的最近会话。
  - 跨主机本地通知：多主机在线模式下，非当前激活主机的会话出现新的 pending `interaction` 或 Goal 完成/失败通知时，弹 `flutter_local_notifications` 本地通知，标题带主机名（如 `[公司工作站] 审批请求 · 会话标题`）。点击通知携带 deep link `kimiapp://h/<host_id>/s/<session_id>` → App 收到路由后先切 `activeHostId = host_id`，加载该 host 会话并导航到详情页。

### 15.5 每主机独立连接状态机与局域网/公网双地址择优切换

同一台物理主机用户往往既在家里 WiFi 用局域网 IP（快、免公网流量），又在外面用公网域名/frp 地址。客户端对每个 `host_id` 提供独立、互不干扰的连接与网络管理：

1. 独立的 `HostClientScope`（每台主机一套）：
   - 独立 `Dio` 实例（绑定该 host 当前选中的 `baseUrl` 解析器；拦截器注入该 host 专属 token 并解包 envelope；错误码/401 处理只作用于该 host）。
   - 独立 `WebSocket` 连接：
     - `gateway` 模式：连 Gateway WSS，JWT/Bearer 鉴权（子协议或首帧 auth），跑我们的 `sync` + `collab` 双通道协议。
     - `direct` 模式：连 `${wsBaseUrl}/api/v1/ws`（路径 `/api/v1/ws` 源码 `WS_PATH` 核实）。上游 WS 升级鉴权（`start.ts:618-625` 源码核实）**同时支持两种凭据方式**：HTTP `Authorization: Bearer <token>` 请求头（非空时优先）或子协议 `Sec-WebSocket-Protocol: kimi-code.bearer.<token>`。**原生手机端推荐用 `IOWebSocketChannel` 传 `headers: {'Authorization': 'Bearer <token>'}`**（也可保留子协议方式兼容）；Origin 检查（`origin.ts:68` 核实）：**不带 `Origin` 头的原生客户端直接放行**（`origin === undefined → true`），因此 Dart 客户端**不要主动设置 `Origin` 头**以免触发非白名单 Origin 403。由客户端本地复刻官方 `DaemonEventSocket` 重连退避（1s→30s+250ms 抖动、25s stale 判定、10s ping 自动回 `pong`、`subscribe` 永久失败码 `40001/40401/40930` 区分）。
   - 独立重连计时器、独立 token 刷新单飞 Future 锁（按 `host_id` 隔离，A 主机刷新卡住绝不阻塞 B 主机发请求）、独立 `epoch/last_seq` 同步游标。
   - 每台主机独立的离线横幅与状态提示，某一台主机断网不影响用户操作其他在线主机。
2. LAN / 公网双地址自动优选（Happy-Eyeballs 简化版）：
   - **双地址同实例校验（防止配置串台，审查新增）**：用户在添加/编辑主机同时填写了 `lan_url` 与 `public_url` 时，保存前与每次发生线路切换时都要比对两个地址返回的 **`gateway_instance_id`**（从 Gateway 的 `GET /api/v1/meta` 扩展字段或 `/api/v1/gateway/info` 读取；Direct 裸 CLI 模式则用首次绑定的实例标识或 SSL 证书指纹辅助校验）。**若两个 URL 返回不同的 `gateway_instance_id`，立即拒绝保存/拒绝切换到另一地址并弹错误提示「这两个地址属于不同的服务器实例，不能设为同一主机的双线路」** —— 防止用户手滑把家里电脑的局域网 IP 和公司服务器的域名填进同一 HostProfile，切换线路时把两台机器的会话缓存混进一个 `host_id`！
- **局域网优先、短超时竞速**：如果同时配了 `lan_url` 和 `public_url`，连接或重连时并行发起轻量探测（带鉴权的 `GET /api/v1/meta` 或 Gateway `/healthz`）：LAN 探测超时设 **1.5s**，公网探测超时设 **4s**。LAN 在 1.5s 内先返回成功 → 立即选定 LAN 并取消公网探测；LAN 超时失败 → 若公网已通直接用公网，否则两者按公网再兜底一次。
   - 不要求获取 WiFi SSID：iOS/Android 读 SSID 需要定位权限且系统限制多，默认直接靠 TCP/HTTP 连通性实测判断，无需额外权限。
   - 运行中故障转移（failover）：当前使用的地址连续重连失败 ≥ 3 次（约 8–10 秒）且配置了另一个可用地址 → 自动切换 endpoint 重连，成功后顶部短暂 Snackbar「已切换至公网连接」；用户也可在主机编辑/详情里看到当前走的是 `局域网` 还是 `公网` 标签并手动点「切换线路」。
   - 回切优化：因 `connectivity_plus` 监听到网络环境恢复（如重新连上 WiFi）触发后台对 LAN 的单次轻量探测，LAN 恢复可达时如果当前在公网线路且 socket 正处于空闲状态，平滑切回 LAN；若正在流式输出大段文本，等本轮结束或下次重连再切，避免中途断流。
3. 移动端网络安全配置（真机直连局域网必踩坑，提前在工程里做好）：
   - Android 9+ 默认禁止明文 HTTP：在 `AndroidManifest.xml` 配置 `android:networkSecurityConfig="@xml/network_security_config"`，默认 `cleartextTrafficPermitted="false"`，仅对用户明确启用了局域网 HTTP 的私网 IP 段（`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`）与本地域名配置放行（或按 domain-config 白名单用户填写的具体私网 host 动态/静态配置）。公网 IP 或域名若用户填 `http://` 弹出安全警告要求改用 HTTPS，除非用户显式勾选风险确认。
   - iOS App Transport Security (ATS)：在 `Info.plist` 的 `NSAppTransportSecurity` 中设置 **`NSAllowsLocalNetworking = true`**（Apple 官方支持局域网私有地址与 `.local` 直连的键，比粗暴开 `NSAllowsArbitraryLoads` 更容易过 App Store 审核），公网地址仍强制 HTTPS/WSS。
   - 自签 HTTPS 证书（TOFU 信任固定）：若服务器使用自签证书（常见于内网 Gateway），首次连接检测到证书校验失败时，弹证书指纹确认框展示 `SHA256: xx:xx:...`，用户与服务器终端打印的指纹比对一致后点「信任并保存」→ 客户端保存指纹到 `pinned_cert_sha256`，此后通过自定义 `HttpClient`/`IOClient` 的证书回调**严格比对指纹 SHA-256**（匹配才放行，绝不写无条件 `badCertificateCallback => true`）。

### 15.6 与官方服务端 `/hosts`（SSH 子机）概念的关系

避免实现时混淆两个不同的「host」：
- 官方 `kap-server` 路由 `/api/v1/hosts` 指的是在**服务端 `config.toml`** 配置的 **SSH 远端机器**（`sshKapBridge` 把远端进程桥接进来，会话仍是同一套 `kap-server` 里的记录，session 上带 `host_id` 字段）。
- 本节实现的「多主机」是**客户端侧管理多个独立的 `kimi` 服务实例**（每个实例有自己独立的机器、文件系统、模型配置、会话索引和用户/Gateway 数据库）。
- 两者可以叠加：如果客户端添加的某一台 Gateway 上本身配置了 SSH 子机，那么通过这台 Gateway 拉到的 `GET /sessions?hosts=include` 里会带有上游 `host_id` 字段的远端会话。客户端对这类会话展示上游来源标签，所有本地主键仍然统一是 `(客户端 host_profile_id, upstream session_id)`，天然兼容不会冲突。

### 15.7 组合场景走查示例

- 场景 1（公司多人共享一台 GPU 机 + 每人还有自己的私人机器）：
  - 公司 GPU 工作站运行 `kimi web` + 我们的 Gateway（绑定 `127.0.0.1`），通过公司内网域名或 frp 暴露 Gateway 端口。
  - 同事 A、B、C 都在手机上扫码添加这台「公司 GPU 工作站」，各自登录自己的账号（`alice`/`bob`/`carol`），加入同一个项目 ACL。三人可以同时看同一个会话、在共享输入框协同打字、各自改不同模型字段，锁和审批按 §5 规则收敛。
  - 同事 A 还在自己手机里添加了家里的台式机（用 Direct 模式粘贴 `http://192.168.1.88:58627/#token=...`，或装 Gateway）。下班路上切到「家里台式机」发任务；在家连 WiFi 时走 LAN 地址，出门自动切公网地址。
  - 两台电脑里恰好都有目录 `/home/a/project`（`workspace_id` 一模一样），因为客户端所有缓存、草稿和 Y.Doc 都按 `host_profile_id` 隔离，A 在「公司电脑」和「家里电脑」各自写的草稿和聊天记录完全不会串在一起。


---

## 16. Gateway 的 Golang 落地、进程托管、自愈与管理诊断平面

本章回答四个问题：① Gateway 换用 Golang 后各模块用什么包；② 是否需要「更高频」的连接、管理与诊断功能（结论是：业务流不盲目追高频率、要做好 delta 合并与慢连接隔离；管理与诊断**很有必要做，但做成独立按需开启的管理平面**）；③ 是否直接实现 systemd / 云原生协议（结论是：借鉴它们的领域模型与状态机，**协议层面只实现 `sd_notify` 这一个 40 行的小协议 + 云原生标准的 `/healthz`、`/readyz`、`/metrics` 三个 HTTP 接口**，不去实现 systemd D-Bus 全量或 K8s API Server）；④ Gateway 如何协调 `kimi web` 进程生命周期并具备分级自愈能力。

### 16.1 Go 技术栈选型与 CRDT 落地方案

#### （A）依赖包选型表（坚持纯 Go 零 CGO 优先，保证单静态二进制交叉编译）

| 用途 | 推荐包 | 说明与理由 |
| --- | --- | --- |
| 语言与构建 | Go 1.24+，`CGO_ENABLED=0 go build` | 纯静态 ELF，交叉编译 `GOOS=linux GOARCH=amd64/arm64` 或 `darwin/arm64` 无系统库依赖。Go 文件名遵循规范：**不使用 `_windows.go` 等 GOOS 后缀命名文件**，跨平台差异用 `//go:build !windows` 构建标签配合 `_posix` 等中性命名文件（如 `proc_posix.go`）实现 |
| HTTP 路由与服务端 | `github.com/go-chi/chi/v5` + 标准库 `net/http` | 轻量中间件链（鉴权、ACL、限流、request_id 透传、panic recover 兜底）、路由组清晰；`http.Server.Shutdown(ctx)` 原生优雅停机；用泛型 `type Envelope[T any] struct{ Code int \`json:"code"\`; Msg string \`json:"msg"\`; Data T \`json:"data"\`; RequestID string \`json:"request_id"\` }` 统一包络 |
| WebSocket（服务端 & 上游客户端） | `github.com/coder/websocket` | 现代维护活跃的库（原 nhooyr/websocket），context 优先、`AcceptOptions{Subprotocols: []string{"kimi-code.bearer." + token}}` 直连上游鉴权 WS（对应 `bearerProtocol.ts`）、读写超时与压缩控制清晰。主选不用 Gorilla（维护历史曾有长期停滞） |
| 数据库 ORM 与存储层 | **`github.com/uptrace/bun`**（ORM）+ `dialect/sqlitedialect` + `driver/sqliteshim`（底层纯 Go `modernc.org/sqlite`，无 CGO）/ `dialect/pgdialect` + `driver/pgdriver`（PostgreSQL）+ `bun/migrate`（显式 SQL 迁移） | SQL-first ORM，方言层隔离占位符/UPSERT/分页语法，**一套 Go 代码切配置即可在 SQLite 与 PostgreSQL 间切换**（为预留换库需求从原 `sqlc` 方案升级，理由与对比见 §19）。`sqliteshim` 自动走纯 Go `modernc.org/sqlite`，保证 `CGO_ENABLED=0` 静态编译；所有业务库访问收敛在 `internal/store` 接口后 |
| CRDT（Yjs 兼容） | **`github.com/reearth/ygo`**（`ygo/crdt`、`ygo/awareness`） | 详见下方（B）小节。纯 Go、零 CGO，字节级兼容 Yjs V1/V2 与 y-protocols Sync/Awareness |
| 认证与加密 | `github.com/golang-jwt/jwt/v5` + `golang.org/x/crypto/argon2` | JWT access/refresh 签发校验；密码用 Argon2id（比 bcrypt 抗 GPU 暴力破解）；随机 token 用标准库 `crypto/rand`；token 文件比较用 `crypto/subtle` 常量时间比较 |
| 并发与单飞原语 | `golang.org/x/sync/singleflight` + `golang.org/x/sync/errgroup` + 标准库 `sync`/`sync/atomic` | `singleflight.Do` 直接实现审批提交单飞、token 刷新单飞、列表加载单飞（key 为 `interaction_id`/`host`/`list_rev`），结果共享且只执行一次上游调用；`errgroup` 管理每个 session 订阅循环、探针循环的生命周期与取消传播 |
| **持久化异步任务队列** | **`github.com/riverqueue/river`** + **`river/riverdriver/riversqlite`**（基于 `modernc.org/sqlite`） | 事务性 Outbox（`InsertTx` 与业务表同事务提交）、多队列并发配额隔离、唯一任务去重（`UniqueOpts`）、退避重试（Worker 级 `NextRetry` 覆写定制节奏）、链式 `InsertTx` 入队（per-session 单在途投递保序，不靠 `JobSnooze` 轮询）+ `JobSnooze`（延后且不消耗重试次数，但间隔 ≤ `SchedulerInterval`（默认 5s）时会立即置回 `available` 抢跑，只限 >5.5s 的就绪等待场景，见 §22.17(E)）、`JobCancel`（遇不可重试业务错误立即停止重试）、重启恢复未完成任务、按用户接口查询任务状态。**无需额外 Redis/Postgres 服务**，完整落地方式见 §17.4 |
| 临时内存任务并发池 | `github.com/alitto/pond` + `errgroup` | 无需持久化的短平快并发任务（缩略图预生成、并发 ping 测连、多路径 stat），带 Worker 数上限与 context 超时，避免裸起海量 goroutine |
| TTL 定时器调度（时间轮） | `github.com/RussellLuo/timingwheel` | 纯 Go 层级时间轮，用 1 个后台 goroutine 管理成千上万个细粒度租约锁/拖拽软锁/presence/票据的 TTL 到期回调（替代每个锁一个 `time.AfterFunc`/goroutine），锁释放或续期时 O(1) 取消定时器 |
| ID 生成 | `github.com/oklog/ulid/v2` | `prompt_id`、`draft_ulid`、`event_id` 使用 ULID，与上游 ID 风格一致且字典序可按时间排序（写入 SQLite `PRIMARY KEY` 局部性好） |
| 日志与滚动切割 | 标准库 `log/slog` + `gopkg.in/natefinch/lumberjack.v2` | `slog.NewJSONHandler` 结构化 JSON 日志（带 `request_id`、`user_id`、`session_id` 字段，方便诊断包按会话检索），输出到 `lumberjack.Logger`（按大小如 50MB 滚动，保留 5 个旧文件、7 天）+ 内存环形 handler（同时存最近 1000 条供 `/admin` 实时查看） |
| 指标与监控 | `github.com/prometheus/client_golang/prometheus`（含 `promhttp`） | 暴露 Prometheus `/metrics`，Counter/Histogram/Gauge 覆盖连接、同步、上游延迟、锁冲突、进程重启等 |
| 系统与子进程资源采集 | `github.com/shirou/gopsutil/v4` | 读取子进程 RSS 内存、CPU 使用率、文件描述符数（`process.Process`），系统磁盘剩余空间（`disk.Usage`），跨 Linux/macOS 兼容 |
| 图片缩略图 | `github.com/disintegration/imaging` | 纯 Go 图片解码、等比缩放与 JPEG/WebP（借助 `x/image`）编码，替代原先 Node 的 `sharp`，无需安装 libvips 原生库 |
| 自建协议代码生成 | `github.com/oapi-codegen/oapi-codegen/v2` + `protocol/openapi.yaml` | 自研管理/同步/锁控制 REST 接口用一份 OpenAPI 3.1 契约生成 Go 类型与 chi ServerInterface，前端生成对应 Dart 模型，接口契约永不漂移 |
| 二维码生成 | `github.com/skip2/go-qrcode` | `kimi-gateway pair` 命令在终端打印 UTF-8 半块字符二维码并保存 PNG（方便手机 `mobile_scanner` 扫码配对） |
| TOML 校验（Hooks 安装用） | `github.com/pelletier/go-toml/v2` | **只用于在原子写入前校验追加后的 `config.toml` 语法合法**，绝不整文件反序列化重排（保护用户原有注释与格式）；追加用文件末尾受管标记块写入（见 §18.4） |
| 单实例文件锁 | `github.com/gofrs/flock` | Gateway 启动第一步对数据目录锁文件 `TryLock()` 排他加锁，防手动与 systemd 双开两个 Gateway 进程同时写同一 SQLite 与 CRDT 房间（见 §22.16(B)） |
| 测试工具链 | `testify/require` + `pgregory.net/rapid` + `go.uber.org/goleak` + `-race` | 单元断言、属性测试（并发草稿合并/锁状态机）、goroutine 泄漏检查、竞态检测；集成测试用 `httptest.Server` + 真实 `kimi web` 子进程 |

#### （B）Go 版 CRDT（`reearth/ygo`）与 Flutter `yjs_dart` 互通的关键设计

1. 集成方式（嵌库优于直接挂整套第三方 Server）：
   - 直接使用 `ygo` 的 `crdt`（文档与 `YText` 操作）和 `awareness`（在线状态/光标状态）两个包作为库嵌入 `internal/collab/`，外层走我们自己的 Gateway WSS 双通道信封（`channel: 'collab'`），消息体直接封装标准 **y-protocols Sync 消息（`SyncStep1` / `SyncStep2` / `Update`）与 Awareness 消息二进制**。
   - 为什么不直接套用 `ygo` 自带的 Hocuspocus Server：自带 server 走 Hocuspocus 外层帧与 Redis 集群语义，我们多一层包装反而要把房间 key 与 Gateway 的三级 ACL、token 生命周期重新映射一遍；**嵌库集成**可以让我们在每个房间进消息前直接做 Go 原生 RBAC 校验，并能把「原子发送消费草稿」和 `outbox` 表写入放进同一个业务互斥临界区。`ygo` 官方自带的 server 设计（如 `ReadOnly` 与 `AwarenessWhileReadOnly` 语义）作为我们的权限模型参考。
2. 角色读写权限（复刻 ygo 的 ReadOnly + AwarenessWhileReadOnly 模型）：
   - `editor`/`owner`：允许发送 Sync Update（修改草稿文本）+ Awareness（光标/在线状态）。
   - `viewer`：允许接收文档同步与 Awareness，允许发送自己的 Awareness（**只读旁观的人也能让别人看到他的光标和「正在围观」，但不能改输入框文字**），其 Sync 写 update 一律丢弃并回协议 ack（不广播给其他人），防止只读用户误改共享草稿。
3. Go `ygo` 并发与事务铁律（README 明确警告的真实死锁/一致性坑，必须写成代码评审 checklist）：
   - **先 `GetText` 后 `Transact`**：`ygo` 的 `GetText` 和 `Transact` 都会获取文档内部互斥锁。`ytext := doc.GetText("text")`（顶层键名与 §6.5 的 `"text"` 一致，同理 `GetMap`/`GetArray` 一并预取缓存）必须在进入 `doc.Transact(...)` **之前**执行，在 `Transact` 回调内调用 `GetText` 或任何读方法/observer 注册会**直接死锁**。
   - **`Transact` 不因 panic 回滚**：`ygo` 明确说明 `Transact` 不是回滚型事务。因此所有可能失败的业务校验（权限检查、`prompt_id` 是否已在 `outbox`、参数合法性）必须在进入 `doc.Transact` **之前**完成；`Transact` 闭包内部只做纯粹的内存 CRDT `Insert`/`Delete` 写操作，保证零 panic、零 I/O（绝不在 `Transact` 回调里写 SQLite 或发网络请求！）。outbox 落盘放在 `doc.Transact` 返回之后、外层房间互斥锁之内执行。
   - 原子消费草稿临界区（Go 实现）：
     ```text
     room.mu.Lock()                       // 房间级业务互斥锁（sync.Mutex），覆盖下方全部步骤
     defer room.mu.Unlock()
     // 1. 幂等与权限校验（先查 outbox_prompts；prompt_id 已存在直接返回已知状态，不重复消费；空内容拒绝）
     if row, ok := s.outbox.find(promptID); ok { return s.respondExisting(row) }
     // 2. 所有共享类型引用在房间加载时已预取缓存（text / attachment_order / attachments / command_state / meta）
     // 3. 纯内存读取完整快照并组装 body_json 字节与 content/skills（纯函数，零网络/DB I/O，参数不合法在此直接报错退出）
     snapshot, bodyJSON := computeConsumeSnapshotAndBody(room)
     // 4. 在 room.mu 内执行纯内存 CRDT 消费事务；OnUpdate 产生的 update 字节先暂存到本操作私有 slice（暂不持久化、不广播）
     pendingUpdates := room.beginCollectUpdates(roomOpOrigin)
     doc.Transact(func(txn *crdt.Transaction) { applyConsumeDeletions(txn, room, snapshot) })
     // 5. 同一个 SQLite 写事务：写 outbox_prompts(pending, body_json, body_rev, delivery_seq) + 追加 draft_updates(pendingUpdates) + 驱动链式投递入队
     err := s.store.CommitDraftConsumeAndChain(ctx, room.roomKey, pendingUpdates, outboxRow)
     if err != nil {
         // DB 失败且 room.mu 未放：其他写入者从未看到这次内存修改，用内存 snapshot 做精确补偿写并丢弃 pendingUpdates，不广播
         doc.Transact(func(txn *crdt.Transaction) { restoreConsumedInMemory(txn, room, snapshot) })
         room.discardCollectedUpdates()
         return err
     }
     room.flushAndBroadcastUpdates()      // 6. DB 提交成功后才持久确认并向房间协作者广播消费 update
     return s.waitAckOr202(ctx, promptID)
     ```
     外层 `room.mu` 同时保护「并发用户同时点发送」「outbox 失败时的本地补偿」以及后续快照压缩水位一致性，确保跨协程不会有两个请求同时消费同一段草稿。**修复点（第五轮）**：旧写法先删草稿再写 outbox、DB 失败时把 `snapshotText` 重新 `Insert` 回 `YText`，在并发或新插入场景下会把文字恢复到错误位置甚至重复插入；新写法把**消费产生的 CRDT update 字节与 outbox 行放进同一个 SQLite 事务提交**、提交后才广播，DB 失败时仅在尚未对外可见的 `room.mu` 内按内存快照精确补偿。`ygo` 精确签名（已在 v1.67.0 实测编译）：`crdt.New()`、`doc.GetText(name)`/`GetMap(name)`/`GetArray(name)`（事务外调用）、`doc.Transact(func(txn *crdt.Transaction){...}, origin)`、`YText.Insert(txn, index, text, nil)`/`YText.Delete(txn, index, length)`/`YText.ToString()`、`YMap.Set/Delete/Get/Has`、`YArray.Push/Insert/Delete/ToSlice`、`doc.OnUpdate(func(u []byte, origin any)) func()`（返回退订函数）、`crdt.EncodeStateAsUpdateV1(doc, crdt.StateVector{})`、`crdt.ApplyUpdateV1(doc, bytes, origin)`、`doc.Destroy()`（卸载房间时调用一次，清空 observer 后该指针作废不可再用）。
   - UTF-16 索引一致性（跨语言 CRDT 最经典的坑）：
     - JS 和 Dart 的字符串长度与 `YText` 索引都是 **UTF-16 code unit**（一个 emoji 占 2 个单位），而 Go 的 `len(string)` 是 UTF-8 字节数、`[]rune` 是码点数。
     - 缓解方案：**所有草稿位置索引都在 Flutter 侧计算**（Dart 的 `String.length`、`substring`、`TextSelection.offset` 原生就是 UTF-16 code unit，与 `yjs_dart` 一致）；Go 侧处理 Yjs update 交给 `ygo` 库内部按规范解码索引（`ygo` 已字节级兼容 JS Yjs），**我们在 Go 业务代码里绝不拿 `utf8.RuneCountInString` 或 `[]rune` 下标去算 `YText` 的偏移**（Go 侧做发送消费时若需按 UTF-16 偏移截取，写一个 10 行的 `utf16OffsetToByteIndex` 辅助函数显式转换）。
4. 互通验证（M0 第一周必须通过的 Spike）：
   - 写跨进程集成测试：一侧用 Dart 跑 `yjs_dart`（`dart test` 即可无头运行，不需要 Flutter 模拟器），另一侧跑 Go 测试二进制（`ygo`），通过本地管道/WebSocket 互相发送 SyncStep1/Step2、并发插入/删除（含中文、emoji `👨‍👩‍👧` 复合 emoji、中英文混排）、Awareness 包，断言两端 `ToString()` 最终完全一致且 Awareness 光标位置一致。若发现细微 wire 差异（如 V2 编码压缩特性差异），两端统一固定使用 **V1 update 编码**（最基础兼容格式，dart 与 go 均完整支持）进行互通。

### 16.2 连接、管理与诊断：是否需要「更高频」？我们的取舍

**明确观点：**
- 对**普通业务连接**（聊天流、协同草稿）盲目追求更高频率推送没有收益（模型 token 产出本身有速率上限，上游 `kap-server` 已经做了 16ms/64 帧微批和 `context` 250ms 节流）。真正值得投入的是**低延迟扇出效率、弱网帧合并和慢连接隔离**，这些能显著提升高频 token 流在弱网下的稳定性。
- 对**管理与诊断功能**：**非常有必要做，尤其这是一个要托管他人 CLI 进程、多用户并发访问、长期无人值守的网关**。但正确姿势是做成**独立的管理平面（Admin Plane）+ 按需订阅（打开诊断页才推）**，绝不向所有手机全天候推送高频诊断指标。

#### （A）业务数据平面值得做的三项高并发优化（Go 实现非常轻量）

1. `item.delta` 智能合并（Coalescing）：
   - 在 `internal/hub/` 为每个下游连接维护一个 flush ticker（默认 **24ms**，可配置；移动端可根据链路 RTT 动态下发建议值，如 WiFi 16ms、4G 40ms）。
   - 窗口内收到连续多个满足「同一 `session_id` + `agent_id` + `turn_id` + `item_id` 且相同 `field` 且都是 `item.delta`」的帧时，把 `delta` 字符串拼成一个帧下发；遇到任何非 delta 帧（如 `item.ended`、`turn`、状态帧）**立即 flush 缓存再发送该帧**，严格保证因果顺序。
   - 效果：弱网环境下 token 帧数减少 50%–80%，手机端 JSON 反序列化与 UI 刷新开销同步下降；配合 §4 的 `seq` 游标机制（合并帧包含起止 `first_seq`/`last_seq` 或只代表 `last_seq` 且区间连续）保持增量可恢复。
2. 慢客户端舱壁隔离（Bulkhead）与背压自愈（防止一颗老鼠屎拖死全屋）：
   - 上游 reader goroutine 只做解析和写 journal，**绝不直接往客户端 socket 同步 `Write`**。
   - 每个下游客户端连接拥有独立的 outbound writer goroutine 与**有界环形/队列缓冲**（上限如 512 帧或 2MB，取先到者）。
   - 投递时非阻塞写 channel：`select { case outCh <- frame: default: markSlowClient(conn) }`。
   - 积压达到高水位（如 80%）时的自愈降级策略（分级，优先不丢内容）：
     1. 触发一次立即压缩合并队列内尚未发出的相邻 `item.delta`；
     2. 若仍超过高水位并持续 5s：标记该连接为 `stalled`，向它发送控制帧 `sync.resync_required {reason: 'slow_consumer', reset_epoch: true}` 并清空其待发的可重建流式 delta 队列（连接保留），客户端收到后走 §4 的快照恢复拉取最新状态（消息内容靠上游持久化 turns 页恢复，不会真的丢消息）；
     3. 若连 `sync.resync_required` 控制帧都发不出去（socket 卡死）：主动关闭该下游 WS 连接（close code `1013 Try Again Later`），让其客户端退避重连。**整个过程中上游 reader 和其他正常客户端零阻塞**。
3. Presence 事件驱动节流：光标/typing 只在本地用户输入时发，Flutter 端做 80ms 节流合并，Gateway 对 Awareness 原样组播不额外定时轮询；typing 状态由接收端按 2.5s TTL 本地过期熄灭（减少信令包）。

#### （B）管理与诊断平面（Admin Plane）：值得做的高价值功能

1. 按需订阅的实时诊断流（`admin.diag` 通道）：
   - 用户在 App「设置 → 网关状态与管理 → 实时诊断」页打开开关时才订阅（或独立连接 `WS /api/v1/admin/diag` 升级接口，管理员 JWT 鉴权）。
   - Gateway 以 **1s（或用户可选 2s/5s）频率**推送一帧汇总快照（不推全量原始 token 文本，只推聚合数字）：
     - 连接维度：当前在线客户端总数、本房间/各会话在线人数、各下游平均 RTT 与积压字节。
     - 上游维度：到 `kimi web` 的 WS 是否在线、最近 RTT、最近 1 分钟重连次数、REST 平均耗时 P50/P95。
     - 吞吐与同步维度：最近 1s 事件吞吐（帧/秒）、`item.delta` 合并率、每个活跃会话的 `last_seq` 与各客户端确认 `seq` 的最大差值（同步滞后 lag）。
     - 进程与资源维度：当前 `kimi` 子进程状态机状态、PID、运行时长、累计重启次数、下一次退避重试倒计时、CPU% 与 RSS 内存 MB、系统磁盘剩余空间、SQLite DB 文件大小、outbox 待处理/失败条数。
   - 页面关闭或切后台超过 30s，自动停止推送，零后台开销。
2. 连接台账与远程踢下线：
   - `GET /api/v1/admin/connections`（`admin`）：返回每个连接 `{conn_id, user_id, display_name, device_name, platform, remote_ip, connected_at, last_ping_rtt_ms, subscribed_sessions:[...], outbound_buffer_bytes, resync_count}`。
   - `POST /api/v1/admin/connections/{conn_id}:disconnect`（`admin`）：body `{reason?: string, revoke_refresh_tokens?: bool}`。踢下线同时可选吊销该用户在该设备上的 refresh token（用于「旧手机丢了/换手机后踢掉旧设备」的安全场景）。
3. 会话级在线抢救（不重启进程的精准修复）：
   - `POST /api/v1/admin/sessions/{session_id}:resubscribe`（会话 `owner` 或系统 `admin`）：强制 Gateway 对该会话执行上游 `unsubscribe` → `subscribe` → 拉最新 `turns` 页，向该会话所有订阅者广播新的 `epoch` 与快照。**当某个会话在多个手机上画面卡住、但别的会话正常时，点这个按钮 1 秒内原地恢复**，比重启整个 CLI 体验好得多。
4. 治理事件时间线与日志实时查看：
   - Gateway 在内存维护一个固定容量 **2000 条的事件环（ring buffer）**并同步异步落 SQLite `governance_events` 表（保留最近 7 天），记录所有治理类事件：用户登录/登出、新设备配对、上游 WS 断连与恢复、某 session 触发 resync、锁冲突与超时释放、outbox 自动重试与最终失败、子进程 spawn/adopt/退出/重启/熔断/手动操作（带操作人 `user_id`）。
   - `GET /api/v1/admin/events?before_id=&limit=100` 分页查询；WS `admin.events.subscribe` 实时推新事件。
   - `GET /api/v1/admin/process/logs?tail=200` 或 WS `admin.logs.subscribe`：实时 tail 查看 Gateway 自身 `slog` 日志与子进程 stderr 日志（支持按 `level`/`session_id` 关键字过滤）。注意日志展示做**敏感信息脱敏中间件**（正则过滤 `Authorization: Bearer xxx`、token 字段、cookie 值为 `***`）。
5. 一键诊断包导出（对无法 SSH 的用户极其有用）：
   - `POST /api/v1/admin/diagnostics:export`（`admin`）→ Gateway 异步打包一个 zip（普通请求 1–2 秒生成）存到临时目录并返回 `{download_url: "/api/v1/admin/diagnostics/<id>/download", expires_at}`（下载链接绑定管理员权限、有效期 10 分钟，过期后台定时清理文件；同时限制频率 5 分钟最多生成 2 次防滥用占满磁盘）。
   - zip 内容清单：
     - `summary.json`：生成时间、Gateway 版本与 git commit、Go runtime 版本、宿主 OS/架构、CLI `server_version` 与协议版本、运行时长。
     - `config_redacted.json`：脱敏后的 Gateway 配置（代码里遍历 map 把 key 名含 `token`/`secret`/`password`/`key`/`auth` 的值替换为 `"***"`）。
     - `process_state.json`：当前进程状态机快照、三探针历史最近 20 次结果、最近 10 次退出记录（退出码、signal、时间戳、stderr 末尾片段）。
     - `metrics.prom`：Prometheus 指标文本快照。
     - `connections.json`：当前连接台账（IP 可保留末段用于排查内网问题或默认脱敏）。
     - `governance_events.jsonl`：最近 2000 条治理事件。
     - `logs_tail.log`：最近 1000 行结构化日志（已脱敏）。
     - `kimi_stderr_tail.log`：子进程 stderr 内存环最近 500 行。
     - `goroutines.txt`：通过 Go 标准库 `runtime/pprof` 的 `Lookup("goroutine")` 抓取的当前所有 goroutine 调用栈（出现疑似死锁或卡住时，这一份文件就能定位到具体哪把锁）。
   - App 下载完成后调系统分享（`share_plus`）可直接发给维护者，或在 App 内先预览 `summary` 与最近错误摘要。

#### （C）诊断与管理功能的权限边界（安全红线）

- 系统 `admin`（在 Gateway 初始化配置或 `admin_users` 表中授予）：可看完整连接台账（含他人 IP/设备）、导出诊断包、查看/踢下线连接、查看进程日志、执行 `start/stop/restart/resubscribe` 进程管理。
- 普通项目 `owner`/`editor`：**不自动拥有重启 `kimi web` 进程的权力**（普通成员误点重启会中断全公司所有人正在跑的 turn）。他们可以看：Gateway 是否在线、上游 CLI 是否健康（`ready`/`starting`/`restarting` 状态徽章）、当前平均延迟、自己的连接 RTT、公开的「进程正在重启，预计 X 秒后恢复」广播提示；可以查看属于自己会话的同步状态并调用自己权限内的 `:resubscribe`（仅重订阅自己的会话视图）；可以一键提交「反馈问题」打包**客户端侧**的日志与截图（不含服务端隐私）供反馈。

### 16.3 systemd / 云原生协议：实现什么，不实现什么

**结论：借鉴 systemd 与 Kubernetes 的状态机和探针语义，但只实现极小标准协议接口，就能同时被 systemd、Kubernetes、Docker、Prometheus、Uptime Kuma 原生管理。**

| 协议/规范 | 是否实现 | 理由与做法 |
| --- | --- | --- |
| systemd D-Bus 控制协议（`org.freedesktop.systemd1`） | **不实现** | Linux 系统总线私有接口，涉及 socket 激活、polkit 授权、job 队列与上千个属性方法，跨平台（macOS/容器）无意义，手机 App 也无法直接消费 |
| Kubernetes API Server / PodSpec / CRD watch 协议 | **不实现** | 声明式调度控制面极其庞大；单宿主 1 个 `kimi` 子进程不需要 API Server。K8s 管理外部程序原生只需要 HTTP 探针接口（见下） |
| **systemd `sd_notify` 看门狗/就绪通知协议** | **实现（唯一实现的 systemd 小协议，约 40 行 Go）** | 读环境变量 `NOTIFY_SOCKET`，若存在：启动完成且 `/readyz` 自检通过时向该 Unix `SOCK_DGRAM` 地址（若以 `@` 开头转换为 `\x00` 抽象命名空间地址）`unix.Sendto` 发送 `READY=1\nMAINPID=<pid>\n`；若配了 `WATCHDOG_USEC`，则起一个后台 ticker 按 `WATCHDOG_USEC/2` 周期发送 `WATCHDOG=1\n`（**前提**：主调度循环健康检查通过且 DB 可写；若内部发生致命卡死则停止发送心跳，让 systemd 30s 超时强杀重启 Gateway 完成自愈）。用 `golang.org/x/sys/unix` 实现，无外部依赖 |
| **云原生标准健康探针 HTTP 接口** | **实现（K8s/Docker/反代/Uptime Kuma 原生通用协议）** | `GET /healthz`（**Liveness**：只检查 Gateway 进程自身事件循环和内部调度器活性，**不检查上游 `kimi`** —— 上游挂了重启 Gateway 没用反而添乱）；`GET /readyz`（**Readiness**：检查 Gateway DB 可写 + 上游 `kimi` `/healthz` 可达 + Gateway 到上游的 WS 已连接就绪；未就绪返回 HTTP 503 JSON 列出具体未就绪原因） |
| **Prometheus 指标协议 `GET /metrics`** | **实现** | 使用 `promhttp.Handler()` 输出标准 text exposition 格式。云原生监控的事实标准；K8s 注解 `prometheus.io/scrape: "true"` 即可自动采集；手机 App 不直接读这个文本，而是读 `/admin/overview` 聚合好的 JSON |

外层 systemd 托管的两种正确方式（**第二轮审计修正：严禁默认以 root 运行**——原模板不写 `User=` 会被 systemd 以 root 拉起，导致 `$HOME=/root` 读不到目标用户的 `~/.kimi-code` 登录态、`config.toml` 与 `server.token`，而且让 AI agent 的 shell 工具以 root 执行极其危险）：

1. **默认推荐：用户级 systemd（`systemd --user`）**：
   - `kimi-gateway install-service` 默认执行**用户级安装**：写入 `~/.config/systemd/user/kimi-gateway.service`，执行 `systemctl --user daemon-reload && systemctl --user enable --now kimi-gateway.service`，并提示执行 `loginctl enable-linger $USER`（使用户退出 SSH 后仍常驻、开机自启）。
   - 用户级 unit **不写 `User=`/`HOME=`**（systemd 自动以当前用户身份与 HOME 运行），天然共享当前用户的 `~/.kimi-code`、`config.toml` 和模型凭据：

```ini
[Unit]
Description=Kimi Collaboration Gateway (user)
After=network-online.target

[Service]
Type=notify
NotifyAccess=main
ExecStart=%h/.local/bin/kimi-gateway serve --config %h/.config/kimi-gateway/config.yaml
Restart=on-failure
RestartSec=3s
StartLimitIntervalSec=300
StartLimitBurst=10
WatchdogSec=30s
TimeoutStopSec=25s
LimitNOFILE=65536
Environment=PATH=%h/.local/node/bin:%h/.local/bin:/usr/local/bin:/usr/bin:/bin

[Install]
WantedBy=default.target
```

2. **系统级 `/etc/systemd/system/`（可选，运维显式要求时）**：`kimi-gateway install-service --system --user <目标用户名>` 必须在生成的 unit 中显式写入 **`User=<目标用户名>`、`Group=<目标用户组>`、`Environment=HOME=/home/<目标用户名>`**（并按需写 `Environment=KIMI_CODE_HOME=/home/<目标用户名>/.kimi-code`），`ExecStart` 指向该用户可读的绝对二进制与配置路径（如 `/etc/kimi-gateway/config.yaml` 权限须让该用户可读），`WantedBy=multi-user.target`。**禁止生成无 `User=` 的系统级 unit**。

部署分层职责（绝不双头管理同一进程）：
- 外层 systemd 只管 **Gateway 进程**（崩溃拉起 Gateway、假死看门狗拉起 Gateway、开机自启）。Gateway 死后它拉起的 `kimi` 子进程通过下面的 `adopt_existing` 机制被新 Gateway 无损接管。
- 内层 Gateway 只管 **自己负责托管的 `kimi web` 子进程**（当 `supervisor.mode = managed`）。
- macOS：提供 `launchd` plist 模板（`KeepAlive` + `RunAtLoad`）；Docker：容器内用 **`tini`**（或 `dumb-init`）作为 PID 1 转发信号并回收孙进程僵尸（因为 Linux 下 PID 1 默认不自动回收被 re-parent 的非直属孤儿进程，`tini` 十几 KB 完美解决）。

### 16.4 Gateway 协调 `kimi` CLI 进程生命周期管理（`internal/supervisor`）

#### （A）两种托管模式（防止「两个婆婆抢孩子」）

配置 `supervisor.mode`：
- `managed`（默认）：Gateway 是 `kimi web` 的进程管家，负责拉起、token 自动读取、健康检查、重启、停止与升级重启。
- `external`：用户已有独立的 `kimi web` 运行方式（如已有一个 `systemd --user` 服务、Docker 容器、或自己在终端跑的前台进程）。Gateway 配置 `supervisor.external_origin`（如 `http://127.0.0.1:58627`）与 token 来源。此模式下 Gateway **只监测不控制进程生死**：liveness/readiness 照常监测并在 App 展示状态，但进程退出时 Gateway 只做自动重连等待，绝不主动 spawn 或 kill 进程；App 上的「重启 CLI」按钮置灰并提示「当前 CLI 由外部托管，请通过对应的 systemd/Docker 重启」。防止外部 systemd 刚拉起进程、又被 Gateway 杀掉重启的循环冲突。

#### （B）managed 模式的 token 与端口策略：持久 token 优先（支持 Gateway 崩溃无损 Adopt）

源码已核实的关键事实：
- `kap-server` 持久 token 文件路径为 `<homeDir>/server.token`（`persistentToken.ts` 的 `serverTokenPath` 直接 `join(homeDir, 'server.token')`），其中 `homeDir` 解析顺序为 `opts.homeDir ?? process.env['KIMI_CODE_HOME'] ?? ~/.kimi-code`。
- `tokenStore.ts` 强制要求权限为 `0600`（非 Windows 下 `mode & 0o077 !== 0` 拒绝读取新值），并且**持续监视文件 `mtimeMs` 和 `ino`（inode）变化自动热加载新 token**（`rotate-token` 原子替换文件时 inode 改变会被识别），上游 HTTP 鉴权中间件每次校验都调 `currentToken()`。
- 另外 `kimi web --json` 模式输出一行 `{origin, ws_url, token, kimi_agent_protocol_version}` 到 stdout（其余日志走 stderr），但 token 是**内存临时 token**，进程退出即失效。

基于以上事实，managed 模式采用以下最优策略（`token_mode: 'persistent_file'` 默认）：
1. Gateway 启动时确定子进程的 `KIMI_CODE_HOME`（默认继承用户环境即 `~/.kimi-code`，确保和用户平时用的 TUI 共享登录态、配置与会话；也可在 Gateway 配置里指定专用目录）与固定基准端口（默认 `58627`，`--host 127.0.0.1 --no-open`，仅绑回环地址，公网流量只走 Gateway）。
2. Gateway 启动自检顺序（Adopt-First 接管优先）：
   - 先从持久化表 `supervisor_state` 读取上次记录的子进程 `origin`（因为 `kimi web` 端口被占会自动 +1 重试到 `58628` 等，把真实端口记下来下次才能精确找到它）。
   - 尝试读取 `<homeDir>/server.token`（启动时不存在可稍等，首次拉起后 `loadOrCreateServerToken` 会自动创建），然后用该 token 向上次记录的 `origin`（以及配置的基准端口）发 `GET /api/v1/meta` 探测。
   - **如果探测成功且 `/healthz` 正常**：说明上一次的 `kimi` 子进程还活着（例如刚才只是 Gateway 自己崩溃被 systemd 拉起）→ **直接 Adopt（收养接管）该进程**！Gateway 记下它的 `origin` 与 PID（可通过 `ps`/端口反查或锁文件关联确认），将进程状态置为 `active`，重连上游 WS 并恢复订阅，**完全不重启 `kimi web`，正在运行的所有 turn、后台任务、子 agent 一秒钟都不中断**。
   - **如果端口上没有健康的 `kap-server`（子进程确实死了）**：才执行 spawn 拉起新 `kimi web` 子进程。读取并校验 `<homeDir>/server.token`（若首次启动文件还没生成，每 200ms 轮询读取直到超时 30s），拿到 token 后验证 `/meta` 通过，把真实 `origin` 持久化到 `supervisor_state`。
   - 若发现配置端口上跑着一个**存活的 kap-server 但 token 不匹配**（比如别人手动启了另一个实例占了端口）：不杀不认识的进程（安全红线！），按上游行为换下一个空闲端口（`base_port + 1` 递增探测）启动新子进程并把新 `origin` 记入 `supervisor_state`。
3. `rotate-token` 兼容：管理员执行 `kimi web rotate-token` 后，上游服务端热加载新 token，Gateway 会收到上游 WS 重连或 REST 401。Gateway 捕获到上游 `401` 时**自动重读 `server.token` 文件**（`os.ReadFile` 对比 mtime/inode 或直接每次读，文件极小开销可忽略），拿到新 token 后静默重连上游 WS —— 用户执行轮换 token 也不会导致 App 断线！
4. 备选模式 `token_mode: 'json_ephemeral'`（主要用于测试或用户显式指定）：用 `kimi web --json` 拉起并解析 stdout 首行 `{origin, token, ...}`。优点是无需读文件 token；代价是 Gateway 重启后无法 attach 旧临时 token 子进程，启动时发现旧 `supervisor_state.pid` 若仍存活且是旧 `--json` 子进程则先优雅停掉再重新拉起（在文档和 UI 状态里注明此模式的差异）。

#### （C）`kimi` 二进制查找与启动环境（systemd 部署最容易踩的坑）

- `kimi` 是 Node 包（`bin/kimi` 指向 `dist/main.mjs`，需要 `node` 在 PATH 中）。systemd 默认 `PATH` 只有系统目录，用户的 `kimi` 通常在 `/home/<user>/.local/node/bin/kimi` 或 nvm 目录下。
- Gateway 按以下顺序解析 `kimi` 可执行路径：
  1. 配置文件显式 `supervisor.kimi_bin`（支持绝对路径，最推荐生产填写）；
  2. 在配置的 `supervisor.extra_path` 列表中查找；
  3. `exec.LookPath("kimi")`；
  4. 常见路径兜底扫描：`~/.local/node/bin/kimi`、`~/.local/bin/kimi`、`/usr/local/bin/kimi`。
- 解析不到时在启动阶段直接给出明确错误日志（并写进 `process` 状态 `last_error: "找不到 kimi 可执行文件，请在配置中设置 supervisor.kimi_bin 绝对路径"`），不盲目崩溃重启。
- 子进程环境变量 `cmd.Env`：继承当前环境，将 `filepath.Dir(kimiBin)`（node 与 kimi 常在同一 bin 目录）以及配置里的 `extra_path` 前置拼接到 `PATH`，并显式传递 `KIMI_CODE_HOME`（若配置了）。确保子进程内执行 shell 命令时也能找到 `node`、`npm`、`git`。

#### （D）进程组隔离、零孤儿与状态机

- 跨平台文件命名注意（遵守全局 AGENTS.md 约定）：**不创建 `_windows.go` 等 GOOS 后缀文件名**；使用带构建标签的中性文件名 `proc_posix.go`（首行 `//go:build !windows`）和 `proc_win.go`? 注意 `_win.go` 同样不是标准 GOOS（标准后缀是 `_windows.go`），但为彻底避开一切 GOOS 后缀识别风险，命名为 `sysproc_posix.go`（`//go:build !windows`）与 `sysproc_generic.go`（`//go:build windows`）—— `posix`、`generic` 都不是 GOOS，绝对安全。
- `sysproc_posix.go`：启动时 `cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}` 让子进程自成进程组（PGID = 子进程 PID）。
- 优雅停止流程（对齐 K8s `terminationGracePeriodSeconds` 语义）：
  1. 标记状态 `deactivating`，停止接受新的上游订阅与 prompt 转发（新发送请求在 Gateway outbox 短暂挂起）。
  2. 向整个进程组发 `SIGTERM`：`syscall.Kill(-pgid, syscall.SIGTERM)`。这样 `kimi` 派生出的子 shell、MCP server、LSP/git 等孙进程一并收到退出信号（只杀主进程留下孤儿占内存/端口是常见运维灾难）。
  3. 等待退出（超时 `grace_period_sec`，默认 10s）；超时后向整个进程组发 `SIGKILL`（`syscall.Kill(-pgid, syscall.SIGKILL)`）强杀。
  4. 子进程的 `cmd.Wait()` 只由一个专属 reaper goroutine 调用（`go func() { err := cmd.Wait(); ... }()`），结果通过 channel 通知状态机，杜绝多处重复调用 `Wait()` 竞争报错，并确保内核僵尸进程被回收。
  5. 若 Gateway 配置了 `leave_children_on_exit: false`（默认），Gateway 收到 systemd `SIGTERM` 关闭时，对由自己 spawn 的子进程执行上述优雅停止；若选择 `adopt_existing` 接管的进程，同样按配置决定是否随 Gateway 停止（默认对外部接管的进程**只断开连接不杀掉**，更安全）。
- 状态机定义（融合 systemd unit 状态与 K8s 容器状态，App 与 API 统一用这套字符串枚举）：
  - `inactive`：未运行（手动停止或初始未启动）。
  - `starting`：已发起 spawn 或正在 adopt，等待 `server.token`/`--json` 与 `/healthz` 就绪（Startup 探针阶段，超时 45s）。
  - `active`：进程存活且 Liveness 探针通过（若上游 WS 还在连接，Gateway `/readyz` 会如实返回未就绪并注明 `upstream_ws_connecting`）。
  - `stopping`：正在执行优雅停止（SIGTERM 等待中）。
  - `backoff`：异常退出或探针失败触发了自动重启，当前处于退避等待期（暴露 `next_restart_at` 秒级倒计时与 `restart_attempt` 第几次）。
  - `failed`：触发熔断冷却（连续崩溃超限，冷却 5 分钟）或手动启动硬失败（如二进制找不到、参数非法）。冷却期到自动转 `starting`；手动 `start`/`restart` 可随时立即从该状态重试并清零退避计数。
  - 每次状态变迁都写入 `supervisor_state` 持久表（`last_state`、`state_entered_at`、`last_exit_code`、`last_signal`、`last_error`、`origin`）并广播事件 `process.state_changed` 到在线客户端（普通用户也能在顶部看到黄色「CLI 重启中，约 5s 后自动恢复」横幅，不用瞎猜为什么发不出消息）。

### 16.5 三探针与三级自愈体系（Self-healing）

#### （A）子进程三探针模型（K8s 语义映射到 `kap-server`）

| 探针 | 频率与超时 | 检查内容 | 失败后的动作 |
| --- | --- | --- | --- |
| **Startup 启动探针** | 启动后每 1s 查一次，总预算 **45s** | ① 持久 token 文件已生成且可读（或 `--json` ready 行已解析）；② `GET {origin}/api/v1/healthz` 返回 200 且 `data.ok == true` | 预算内不做 Liveness 杀死判定（避免慢机器冷启动误杀）；超 45s 未完成则终止本次启动并进入 `backoff` 退避 |
| **Liveness 存活探针** | 每 **10s** 一次，单次 HTTP 超时 **4s** | ① 子进程未收到退出信号（`Wait` 未返回）；② `GET /healthz` 连续可达 | **连续 3 次失败**（约 30s 持续无响应）判定为假死/僵死 → 触发进程级自动重启（先 SIGTERM 优雅停，超时强杀进程组后拉起新实例）。注意：不因为模型响应慢、某个 turn 耗时长而判死（`/healthz` 是事件循环健康，只要事件循环活着就返回 ok） |
| **Readiness 就绪探针** | 每 **3s** 一次 | `/healthz` ok **且** Gateway 到上游 kap-server 的 WS 已建立并完成初始化（能正常 `subscribe` 会话，非鉴权失败状态） | 失败时 Gateway 对外 `GET /readyz` 返回 **503**（Gateway 自己的 `/healthz` 仍 200，不误杀 Gateway），App 顶部显示「CLI 正在初始化/恢复连接…」并允许消息先存入本地 outbox 排队；探针恢复后自动切 200 并唤醒 outbox 投递 |

#### （B）三级自愈策略（先局部修复，最后才动进程）

- L1 连接级自愈（无感、零进程影响、最高频发生）：
  - 上游 WS 断开（网络抖动、上游 20s 心跳超时）：Gateway 立即感知并进入自动重连（退避 0.5s → 1s → 2s → … 上限 30s + 抖动），自动回复 `pong` 保活；重连成功后重放当前仍被引用的全部 `(session_id, agent_ids)` `subscribe`。
  - 每次上游 WS 重连成功后，因上游无事件游标无法证明断线期发生了什么，Gateway 对相关 session 的 `agent` 订阅通道**递增 `epoch`**，让在线手机客户端通过快照无缝对齐（§4.1 机制）。
  - 上游 `401` 鉴权失效：自动重读 `server.token` 文件并立即重试一次连接（兼容 `rotate-token`）。
  - 下游手机 WS 断开：手机按自己的重连逻辑重连 Gateway，Gateway 从 `event_journal` 按 `last_seq` 补发增量；若期间发生了上游重连（epoch 变了）则走快照恢复。
- L2 会话级自愈（局部精准修复，不动其他会话和进程）：
  - 收到 `turns.failed`（非致命临时错误）或 REST 报 `40932 SESSION_STALE` / `40901` 异常卡死：针对单个 session 尝试恢复调用（先调 `GET /sessions/{id}` 触发状态刷新，必要时调 `:reload` 或重走 resume，注意 `:reload` 在压缩中会被拒 `409`，此时尊重上游延迟到非压缩态再试）。
  - 该会话仍被多个客户端正常使用时，限制自动 `:reload` 频率（同一会话 2 分钟内最多自动 reload 1 次，防循环重载打断任务）。
  - 提供手动抢救入口（§16.2 的 `:resubscribe`），只对该 session 递增 `epoch` 并推新快照。
- L3 进程级自愈（带退避与熔断的进程重启）：
  - 触发条件：子进程异常退出（非主动 `stop`）、或 Liveness 探针连续 3 次失败（假死）、或上游 WS 连续重连失败超过 **5 分钟**（进程可能网络栈卡死，重启进程尝试恢复，可在配置中关闭最后一项保守行为）。
  - 退避序列（指数退避 + 抖动）：`1s, 2s, 4s, 8s, 16s, 30s`（封顶 30s，±20% 随机抖动）。每次进程连续稳定运行 **≥ 2 分钟**，将退避步数重置为 0。
  - 熔断策略（对齐 systemd `StartLimitBurst` / K8s `CrashLoopBackOff`）：**滑动 10 分钟窗口内启动失败或崩溃退出累计 > 5 次** → 进入 `failed`（熔断冷却）状态，暂停拉起 **5 分钟**，向所有在线客户端推送告警事件（含最后退出码/signal 与 stderr 最后 20 行，例如「Error: listen EADDRINUSE」或磁盘权限错误 —— 把直接原因直接展示出来，90% 的配置错误不用 SSH 就能在手机上看到原因！）。冷却 5 分钟后自动做一次单发尝试；用户点 App「立即重启」可立刻打断冷却并清零计数重试。
- 重启边界的 outbox 对账（防丢消息、防重复发消息；持久任务调度由 River 队列承担，具体库落地见 §17.4）：
  - Gateway 重启后由 River 自动恢复未完成投递任务，Worker 执行开头先检查上游是否已有该 `prompt_id`（同时保留启动兜底扫描 `outbox_prompts` 中状态为 `pending` 且不在 River 活跃队列里的孤儿记录，确保零遗漏）。对账逻辑：
    1. 检查上游是否已收到该 `prompt_id`：调 `GET /sessions/{sid}/prompts`（查 `active` 与 `queued` 的 `prompt_id`）+ 拉该会话最新 turns 检查 `user_message.prompt_ids` 是否包含该 `prompt_id`。
    2. 若上游已存在 → 直接更新本地 outbox 为 `submitted`，补发客户端投递回执，**绝不重发**。
    3. 若上游不存在（说明还没发出去 CLI 就崩了）→ 用**同一个 `prompt_id`** 重新调用 `PUT /sessions/{sid}/prompts/{prompt_id}`（上游幂等键 + Gateway 对账双保险）。
  - 同样地，崩溃时正在执行的发送草稿消费若因 `outbox` 落盘失败而中断（SQLite WAL 保证事务原子，不会出现半截写库），恢复时以 `outbox_prompts` 记录是否存在为准判断草稿该保留还是已发出，状态确定不模糊。
- 重启后锁与资源自愈：
  - Gateway 重启后，所有基于内存的租约锁自然清空；DB 中持久化的软锁记录（`queue` 软锁等）启动时执行一次 `reapExpiredLocks()` 删除所有 `expires_at < now` 的记录，避免重启后残留死锁占用。
  - 磁盘与数据增长自愈：后台维护 goroutine 每 5 分钟检查：① `event_journal` 超出每会话条数上限或时间上限则批量 `DELETE` 旧记录（防止长期在线把 SQLite 撑到几十 GB）；② 附件/缩略图缓存目录超过配额（默认 5GB 可配）按最久未访问（LRU）删除纯缓存缩略图（**被草稿引用的原件绝不删**，只删可从上游重新拉取的派生缩略图与已发送完成且过期的临时缓存）；③ `diagnostics/` 临时 zip 超 10 分钟自动删除；④ `disk.Usage` 可用空间 < 500MB 时发送系统告警事件并暂停生成新诊断 zip。
  - 上游订阅引用计数清理：当某 session 没有任何下游客户端订阅且超过 `idle_unsubscribe_after`（默认 5 分钟，可由后台运行任务豁免）时，Gateway 向上游发 `unsubscribe` 并从 `SessionEventBroadcaster` 释放该 session 的 agent 订阅与内存状态，防长跑几个月后内存膨胀。

### 16.6 Gateway 管理控制面 API 清单（自研 JSON REST + WS，非 D-Bus/K8s 协议）

路径前缀与业务 API 共用 `/api/v1`，健康探针放根路径方便 K8s/systemd/反代直接探测：

| 端点 | 鉴权与角色 | 功能与返回要点 |
| --- | --- | --- |
| `GET /healthz` | 公开（或内网） | Liveness：Gateway 自身健康返回 `200 {"status":"ok"}` |
| `GET /readyz` | 公开（或内网） | Readiness：上游与 DB 就绪返回 `200 {"status":"ready"}`；未就绪返回 `503 {"status":"not_ready","reasons":["upstream_ws_connecting"]}` |
| `GET /metrics` | 内网或独立 token（可配） | Prometheus 标准指标文本 |
| `GET /api/v1/meta` | 登录用户 | **上游 `/meta` 透传兼容并追加扩展字段**：`data` 完整保留上游全部原生字段与类型（`server_version`、`server_id`、`capabilities`（上游 `metaCapabilitiesSchema` 布尔位对象）等），仅在 `data` 中**额外新增** `gateway_version`、`gateway_instance_id`（持久不变 UUID）字段，绝不覆盖上游 `capabilities` 字段，确保与 Direct 模式同一套客户端解析代码兼容（见 §22.2） |
| `GET /api/v1/gateway/info` | 登录用户 | 纯 Gateway 自描述信息：`gateway_version`、`gateway_instance_id`、`sync_protocol_version`、`min_app_version`、Gateway 支持特性列表（`features`） |
| `GET /api/v1/admin/overview` | 登录用户（按角色裁剪敏感字段） | 一页仪表盘聚合数据：Gateway 自身 CPU/RSS/Uptime、进程状态机状态与倒计时、三探针状态、上游连接状态与 RTT、在线客户端数、活跃会话订阅数、outbox 积压/失败数、DB 与缓存占用 MB、磁盘剩余 MB |
| `GET /api/v1/admin/process` | 登录用户（详情分级） | `{state, mode, pid, origin, started_at, uptime_sec, restart_total, backoff_next_at, probes:{startup, liveness, readiness}, upstream:{ws_connected, server_version, protocol_version}, resources:{cpu_percent, rss_bytes, fd_count}, last_exit:{code, signal, stderr_tail}, busy_sessions_count}` |
| `POST /api/v1/admin/process:start` | 系统 `admin` | 手动启动（幂等，已 `active` 直接返回当前状态） |
| `POST /api/v1/admin/process:stop` | 系统 `admin` | 手动优雅停止（body `{grace_period_sec?: 10}`），停止后进入 `inactive` 不会被 `restart_policy` 自动拉起 |
| `POST /api/v1/admin/process:restart` | 系统 `admin` | 优雅重启（body `{grace_period_sec?: 10, allow_interrupt_running?: false}`）。**保护机制**：Gateway 先查上游 `GET /sessions?busy=true` 若存在正在运行的 turn 且未传 `allow_interrupt_running: true`，返回 `409 PROCESS_BUSY {busy_sessions: [{id,title}]}`；App 弹确认框列出正在跑的任务名让用户确认后带 `allow_interrupt_running: true` 重发。重启期间新发送请求在 outbox 等待，恢复后自动续发 |
| `GET /api/v1/admin/process/logs` | 系统 `admin` | `?tail=200` 返回最近 N 行 Gateway/子进程日志（已脱敏）；另提供 WS 订阅 `admin.logs.subscribe` 实时流式 tail |
| `GET /api/v1/admin/connections` | 系统 `admin` | 连接台账列表（含订阅的 session_ids、lag、积压字节、RTT、设备信息） |
| `POST /api/v1/admin/connections/{conn_id}:disconnect` | 系统 `admin` | 主动断开某连接，可选 `{revoke_refresh_tokens: true}` |
| `POST /api/v1/admin/sessions/{session_id}:resubscribe` | 系统 `admin` 或该会话 `owner` | 强制上游重订阅该会话并向所有订阅者重发快照（会话卡顿原地抢救） |
| `GET /api/v1/admin/events` | 系统 `admin` | 治理事件时间线（分页 `limit`/`before_id`），另支持 WS `admin.events.subscribe` |
| `POST /api/v1/admin/diagnostics:export` | 系统 `admin` | 生成脱敏诊断 zip → 返回 `{download_url, expires_at}`（限流 5 分钟 2 次，10 分钟自动过期） |
| `GET /api/v1/admin/diagnostics/{id}/download` | 系统 `admin` | 下载诊断 zip 文件流 |

CLI 管理子命令（Go `flag`/`spf13/cobra` 实现，`cobra` 为 Go 标准 CLI 框架，成熟度高）：
- `kimi-gateway serve --config <path>`：前台运行主服务（默认子命令）。
- `kimi-gateway pair [--addr <局域网IP>]`：生成终端配对二维码与单次有效配对码（方便用户打开 App 扫码把这台主机加进去）。
- `kimi-gateway status [--url http://127.0.0.1:18800]`：本机终端打印仿 `systemctl status` 的彩色状态面板（进程状态、PID、运行时长、探针状态、上游版本、连接数、最近重启原因），方便 SSH 上去运维时一眼看清。
- `kimi-gateway doctor`：**部署自检命令**（无需运行服务即可在终端执行）：检查 `kimi` 二进制路径与 `node` 依赖是否找得到、`<KIMI_CODE_HOME>/server.token` 文件权限是否为 `0600`、数据目录磁盘是否可写且剩余空间充足、端口是否被占用、能否正常 spawn 并拉起一个测试 `kimi web` 后关停。**部署时跑一遍 `kimi-gateway doctor`，能把 95% 的环境问题在启动前就暴露出来**。

### 16.7 容器与镜像打包说明（结合 Go 静态二进制 + Node CLI 运行时）

- 纯 Gateway 镜像（`external` 模式连接外部已有的 `kimi web`）：用多阶段构建，构建阶段 `golang:1.24` 执行 `CGO_ENABLED=0 go build`，运行阶段用 `gcr.io/distroless/static-debian12`（或 `alpine` + `tini`），镜像只有 ~20MB。
- 一体化镜像（`managed` 模式，容器内同时跑 Gateway + `kimi` CLI）：因为 `kimi` 是 Node.js 程序，运行镜像必须包含 **Node.js 22+ 运行时**，所以基础镜像用 `node:22-bookworm-slim`（装 `tini`），把编译好的静态 `kimi-gateway` 拷进去，再 `npm install -g @moonshot-ai/kimi-code@<pin版本>` 安装指定版本 CLI（Dockerfile 里 pin 死已验证版本如 `2.11.0`，避免每次构建拉到未测试的新 CLI 破坏协议兼容）。`ENTRYPOINT ["tini", "--", "kimi-gateway", "serve"]`，`supervisor.mode=managed`。
- 提供 systemd 部署脚本与 docker-compose 示例两套交付物，用户二选一。

### 16.8 自愈与托管专项验收测试（写进 §11 测试体系）

1. 杀子进程恢复测试：在 managed 模式手动 `kill -9` `kimi` 子进程 PID（模拟 CLI 闪退）→ Gateway 1s 内检测到进程退出 → 按退避拉起新子进程 → 自动读取 token → 重连 WS → 恢复全部活跃会话订阅并递增 `epoch` → 手机端在几秒内显示「恢复中」后自动重新出完整对话，全程无需用户手动重启 App。
2. Gateway 自身崩溃无损接管测试：在 managed 持久 token 模式下，让子进程跑一个模拟长任务（mock provider 持续流式输出 60s），然后 `kill -9` **Gateway 进程**，由测试脚本（模拟 systemd）重新拉起 Gateway → 断言新 Gateway 探测到旧 `kimi` 子进程仍然存活并 **Adopt 接管成功**、没有重启子进程、旧长任务流式输出从断点后续持续推送到手机端、未被中断！（同时对比测试：如果 Gateway 超时期间 `kimi` 也死了，新 Gateway 自动 spawn 新实例并执行 outbox 对账。）
3. 孤儿进程组清理测试：让一个工具调用派生后台孙进程（如 sleep 300）→ 触发 `POST /admin/process:restart` → 验证 10s 内主进程与所有孙进程组全部退出（`ps` 检查无残留），无孤儿占用端口。
4. 熔断防风暴测试：把 `kimi_bin` 故意配置为一个立即 exit 1 的脚本 → 验证 Gateway 按 1/2/4/8/16/30s 退避拉起，10 分钟内超过 5 次后进入 `failed` 熔断状态停止狂拉 CPU，向 App 推送 `stderr_tail` 错误原因，冷却 5 分钟或手动点重试后恢复。
5. 慢客户端隔离测试：模拟一个只连 WS 但客户端 TCP 窗口设为极小/停止读取的慢手机（`slow_consumer`），同时另一个正常手机观看实时流 → 验证正常手机的流式输出延迟不受慢手机影响（<100ms），慢手机触发队列高水位后被自动下发 `sync.resync_required` 或断开并可通过快照追平，Gateway 内存平稳无 OOM。
6. `sd_notify` 看门狗测试：用 systemd 或测试脚本设置假 `NOTIFY_SOCKET` 路径并读取 Unix DGRAM → 验证启动后收到 `READY=1` 且周期收到 `WATCHDOG=1`；人为阻塞主调度器后停止发送 `WATCHDOG=1`（测试中缩短 WatchdogSec 到 3s）验证触发超时退出被外层重新拉起。


---

## 17. 列表活动指示、多会话并发交互与异步任务模型（含 Go 异步库选型）

本章回应四个补充要求：① 项目列表与会话列表用图标/徽标实时告知哪些正在发生事情；② 客户端会话交互并发化、Gateway 具备多会话并发管理能力；③ 哪些会话交互该异步化、哪些不该（结论：**分层异步，不一刀切**）；④ 直接采用成熟的 Go 异步任务库（结论：**持久任务用 River 的 SQLite 驱动 `riversqlite`，临时并发用 `pond` 池，海量 TTL 定时用 `timingwheel` 时间轮**，不需要外部 Redis）。

### 17.1 项目列表与会话列表的实时活动图标（Icon / Badge）指示

#### （A）会话行状态判定：直接移植官方优先级，再补充我们的细分维度

源码 `apps/desktop/src/renderer/core/lib/sessionDisplayStatus.ts` 定义了官方 `SessionDisplayStatus` 与严格优先级表 `STATUS_PRIORITY`，Dart 端直接 1:1 移植这套纯函数，保证和官方 Web 列表状态一致：

- 优先级从高到低（数值越大越优先）：`awaiting-approval (5)` > `awaiting-question (4)` > `running (3)` > `aborted (2)` > `unread (1)` > `idle (0)`。
- 输入到状态的精确判定顺序（`sessionDisplayStatus` 源码逻辑）：
  1. `approvalCount > 0`（或上游 `session.pending_interaction == 'approval'`）→ **`awaiting-approval`**
  2. `questionCount > 0`（或 `pending_interaction == 'question'`）→ **`awaiting-question`**
  3. `busy`（`session.activity == 'turn'` 或订阅到的主 agent `status == 'running'`）→ **`running`**（若同时 `agent.compacting == true` 显示为下方细分的「压缩中」视觉样式）
  4. `last_turn_outcome == 'failed'`（官方 `lastTurnReason == 'failed'`）→ **`aborted`**（注意官方把状态枚举名叫 `aborted` 但文案 `workspace.aborted` 是「失败」，我们区分：真失败 `outcome='failed'` 显示「失败」，用户手动停止 `outcome='interrupted'` 显示灰色「已停止」弱化标签，不混为一谈）
  5. `unread` → **`unread`**
  6. 其余 → `idle`
- 未读状态（`unread`）的多用户服务端化（比官方更进一步）：
  - 官方浏览器的未读存在单个浏览器本地（`unreadBySession`），换台手机就不准。我们在 Gateway 的会话成员偏好里维护按 `(user_id, session_id)` 的 **`last_read_seq`（或 `last_read_at`）游标**：
    - 当会话产生新的完成轮次（`turn.ended`）或**其他用户**发出的新消息（`user_message` 的 `origin` 不是本人），而当前用户的客户端未打开该会话或未滚到底 → Gateway 在该用户的会话投影里标 `unread: true` 并递增未读计数。
    - 用户在任一台设备打开会话并查看到底部 → 调 Gateway `POST /sessions/{id}:markRead`（Gateway 记录该用户游标并广播 `read_state` 给该用户的所有在线设备）→ 手机和平板上的未读蓝点**同步消除**（自己在平板上读过的会话，手机列表红点也立刻消失，这是多端用户非常在意的细节）。保留本地乐观立即清零不等网络。

#### （B）会话行的图标与徽标视觉（精确对齐官方 `SessionRow.vue` 的 `.act` 规则）

官方布局核心规则：行右侧平时显示相对时间 `session.time`（如 `18:42`）；**一旦有非 idle 状态，状态组件直接占据右侧时间戳的位置**（`v-if="!hasStatus" ... :ts` / `v-else ... :st`），列表保持单行紧凑不增加第二行高度。

| 状态（按优先级取最高一项展示在右侧主位） | 右侧主视觉元素（尺寸对齐官方） | 颜色 Token | 补充计数/说明 |
| --- | --- | --- | --- |
| 待授权 `awaiting-approval` | `Badge` 胶囊（tone `warning`）：文字「**待授权**」（官方原词） | 底 `--color-warning-soft`、字 `--color-warning`（琥珀） | 若该会话 pending 授权 >1 个，角标扩展为 `待授权 N`；若其他协作者正在处理该审批（L5 presence 软提示），下方副行加小字「张三正在处理」 |
| 待回答 `awaiting-question` | `Badge` 胶囊（tone `info`）：文字「**待回答**」（官方原词） | 底 `--color-accent-soft`、字 `--color-accent` | 多问题显示 `待回答 N` |
| 运行中 `running` | 细圆弧旋转器 `Spinner`（`size="sm"` 16dp，官方 `variant="arc"` 细弧转动样式） | `--color-accent` 品牌蓝 | 替代右侧时间；正在压缩上下文（`agent.compacting`）时改为**紫/品红小图标**（`--color-context-compaction` `#B3407A`）+ 可选「压缩中」小字，长按 tooltip「正在压缩上下文」 |
| 失败 / 已停止 | 失败时 `Badge`（tone `danger`）「**失败**」；手动中断时灰色小字「已停止」 | 失败：底 `--color-danger-soft` 字 `--color-danger`；已停止：`--color-text-faint` | 点击进会话查看 `TurnFailedCard` 后清除该失败提醒状态 |
| 未读 `unread` | `StatusDot`（10dp 实心圆点带一圈 surface 色 ring） | `--color-accent` | 替代时间位置；若有未读计数可显示 `● N` |

左侧、标题与副行补充的小图标（不挤占右侧主状态位，用来传达「正在发生什么」）：

| 场景 | 图标元素与位置 | 表现 |
| --- | --- | --- |
| 置顶会话 | 标题右侧紧贴一个 12dp 浅灰小图钉 `pin` | 常驻淡色小图钉（不只是置顶分组才能看出被置顶） |
| 有未发送草稿（个人） | 副行最前浅橙色小字 **`[草稿]`** | 如 `[草稿] 帮我把登录逻辑改成…`（对齐微信/Telegram 草稿习惯，一眼看出哪里打了字没发） |
| **他人正在输入共享草稿（多人协作）** | 副行小铅笔 `edit` 图标 + 省略文本，配该用户专属颜色文字 | 如「李四正在起草：把导出接口加上分页…」—— 当别人在共享输入框里打字还没发送时，会话列表就能看到「正在发生」！ |
| 后台任务运行（主 loop idle 但有 detached 任务） | 副行浅灰小闪电图标 + 「后台运行中」 | `session.activity == 'background'` 时展示，区别于主 turn 的蓝色转圈（用户知道发新消息不会排队） |
| Swarm 子 Agent 活动中 | 副行小分支图标 `git-fork`/`network` + 「子 Agent ×N 进行中」 | 统计 `task` 中 `kind=subagent` 且 `status=running` 的数量，点进会话直达 Swarm 面板 |
| 活跃 Side Chat 侧聊 | 标题旁 12dp 小号 `side-chat` 图标 | 有未关闭的 btw 侧聊时展示 |
| 被外部进程锁占用（只读围观） | 副行小锁图标（琥珀色）+ 「被占用」 | `session_access.writable == false` 时展示，点击可看 `holder.client_display_name` / `pid` |
| 有其他协作者在线正在看 | 标题最右侧迷你头像叠层（最多 2 个 + `+N`，12dp 圆头像） | 来自该会话 Presence 订阅汇总，一眼知道同事此刻就在这个会话里 |
| Worktree / Git / PR 标签 | 官方位置：右侧角标旁 `SessionWorktreeIcon`（设置中小图标/异常红斜杠）+ 副行分支名与 PR 编号小图标 | 工作区初始化中（`environment == 'settingUp'`）显示小 spinner 表示会话暂不能发消息；PR open 绿 / merged 紫 / closed 红着色 |

#### （C）项目列表行的聚合活动图标（哪个项目正在发生事情一目了然）

项目（Workspace）行不只显示 `session_count` 静态数字，而是把该项目下所有会话的状态向上聚合（思路对应官方 `summarizeSessionStatuses` 产出的 `counts: {approvals, questions, unread, running, aborted}`，我们用更直观的图标+数字呈现）：

1. 项目图标右下角状态角标（叠加 12dp 小圆点带 2px 背景色描边）：
   - 按该项目内最高优先级状态决定颜色：有待授权 → **橙色点**；有待回答 → **蓝点**；有失败未读 → **红点**；有会话正在运行 → 蓝色小圆点（或细蓝环微动）；仅未读 → 蓝点。项目折叠或屏幕很窄时也能一眼扫到有事的项目。
2. 项目行右侧「聚合状态条」（排列在该行右侧，替代静态会话数，无活动时回退显示 `N 个会话` 文字）：
   - 按以下固定顺序只渲染非零项，紧凑图标 + 数字（每个 chip 高约 20dp，间距 6dp）：
     - 琥珀小盾牌图标 + `3`（**3 个会话待授权**）
     - 蓝色小问号图标 + `1`（**1 个会话待回答**）
     - 蓝色细弧小 Spinner（或运行圆点）+ `5`（**5 个会话正在运行**）
     - 紫压缩小图标 + 数字（有会话在压缩上下文时）
     - 灰色小闪电图标 + 数字（后台任务运行会话数）
     - 最右未读圆点 + 数字（有未读会话数时）
   - 交互：**点「琥珀盾牌 +3」图标直接弹出一个底部小列表，列出该项目里这 3 个待授权会话（标题 + 具体工具名），点任意一条直达该会话的审批卡位置**！大幅减少在十几个项目几十个会话里翻找审批的时间（移动端体验的关键爽点）。
3. 项目副行文字动态摘要：无活动显示「`12 个会话 · +2 目录`」；有活动时显示「`5 个进行中 · 3 个待授权`」（优先说「正在发生什么」）。
4. 跨主机聚合（配合 §15 多 Host）：多主机同时在线时，左侧主机切换列表的**每台主机图标上也带同款状态角标点**（该主机下有待授权就亮橙点），一眼看出是哪台电脑上的 Kimi 在等审批。

#### （D）列表活动状态的数据来源：`list_projection` 摘要订阅与详情全量流分离

一个关键问题：**如果用户只停留在会话列表页、从没点进某个正在运行的会话，怎么保证它的转圈图标和「待授权」角标能实时更新？**
设计 Gateway 双层订阅机制解决：

1. `list_projection`（轻量列表状态订阅，常驻低流量）：
   - Gateway 为该用户有权限查看的项目/会话维护一组上游订阅：对 `busy` 或 `pending_interaction != 'none'` 或最近活跃的非归档会话，Gateway 上游 WS 保持对这些会话的订阅（引用计数标记为 `list`，无详情页打开也不退订）。
   - 上游推给 Gateway 的 `agent` / `interaction` / `queue` / `turn`（started/ended）/ `session_event` 帧 → Gateway 更新内存里的 **`SessionListProjection`**（只含：`id`、`title`、`workspace_id`、`activity`、`busy`、`compacting`、`pending_approval_count`、`pending_question_count`、`last_turn_outcome`、`updated_at`、`running_subagent_count` 等摘要字段，**不含逐 token 的 `item.delta` 文本**）。
   - 当投影的「状态字段」发生变化时（状态变了才推，不是每来一个 token 都推列表！），Gateway 向在线手机推送轻量事件 `session_summary.updated`（几十到几百字节）。同一状态连续抖动时做 200ms 节流合并。
   - 由此：后台 20 个会话同时流式输出，Gateway 只给手机列表推「状态翻转」事件（idle→running 推一次，running→awaiting-approval 推一次，→idle 推一次），**绝不把 20 个会话的 `item.delta` 往列表页狂灌**，手机省电省流量，但列表上的转圈与待授权角标永远实时准确！
2. `detail_stream`（详情全量流）：只有用户真正进入某个会话详情（或预取前 2 个置顶会话）时，才把该会话升级为全量 `sub.sync` 详情订阅，下发 `turns` 与 `item.delta` 并按 §4.1 journal 机制同步。离开详情页后释放详情订阅引用，降级回 `list_projection`（状态角标继续实时更新）。

### 17.2 客户端与 Gateway 的多会话并发交互能力

核心原则：**跨会话完全并行，单会话内部有序；绝不因为一个全局锁或单线程队列把多个会话堵成串行。**

#### （A）客户端（Flutter）多会话并发架构

1. 会话运行时池（`SessionRuntime` 池）：
   - 每个 `(host_id, session_id)` 对应一个独立的 `SessionRuntime`（Riverpod `Provider.family` 管理），内部持有：独立的对话 reducer、滚动位置、乐观消息队列、草稿绑定、加载状态、独立的 WS 逻辑订阅句柄与独立的网络请求 Future 集合。
   - LRU 池策略：客户端本地保留最近活跃 **10 个** `SessionRuntime` 内存状态；**正在 `running`、正在输入未发送草稿或有 pending 审批的卡所在会话永不因 LRU 被淘汰订阅**。被淘汰的只是纯阅读且无活动的旧会话内存对象（本地 `drift` 已持久化，重进秒开 + 增量补齐）。
   - 切换会话 A → B 时：A 的后台任务继续在上游跑，A 的状态在本地继续后台增量更新（只更新数据不构建 Widget），用户随时可以秒切回 A 接着看。
2. 客户端请求并发（不互相卡住）：
   - 会话 A 的发消息请求转圈，只影响 A 的发送按钮状态；用户在会话 B 发消息、审批、切换模型互不等待（每个请求的 `Future` 独立，不共享全局 `isSending` 布尔值）。
   - 网络层 `Dio` 连接池并发复用；WS 帧按 `(session_id, agent_id)` 分发到对应 `SessionRuntime` 串行队列处理（保证同一会话帧顺序）。
   - 本地 SQLite 写入按会话合并短事务：每个会话的 delta 每 40–50ms 攒一个批次，用独立短事务落 `drift`（事务内只写该会话的表记录，毫秒级提交），绝不跨会话攒一个大事务把所有会话的写都锁住。
3. 平板多会话并排交互（增强）：
   - 平板横屏（≥960dp 且开启「分栏对比会话」）：支持把两个不同会话并排放在左右两栏（如左栏主会话、右栏同事正在跑的会话），两路流同时渲染、两个输入框各自独立草稿（Awareness 的 `focus` 字段标记用户当前焦点在哪个 `session_id`）。手机端单栏一次聚焦一个会话，但其余会话后台并发运行与列表角标实时提醒。

#### （B）Gateway 多会话并发管理与无队头阻塞设计（Go）

1. 消除全局大锁：按会话分片的运行时与状态锁：
   - `SessionManager` 用 64 个分片桶（`[64]struct{ sync.RWMutex; sessions map[string]*SessionRuntime }`）管理会话运行时对象，按 `hash(session_id) % 64` 分桶，创建/查找会话运行时绝不用一把全局大 `Mutex`。
   - 每个 `SessionRuntime` 内部有自己的 `mu sync.Mutex`（只保护该会话的订阅者列表和 agent 订阅集合，**绝不在持有 `session.mu` 时调用上游网络请求或等待其他会话的锁**）。
   - **同步游标 `seq` 按会话/通道局部递增（严禁全 Gateway 一个全局原子 `seq`）**：每个 `(session_id, agent_id)` 有自己的 `uint64` 计数器。如果用一个全局 `seq`，会话 A 狂刷 100 帧会导致会话 B 的 `seq` 从 5 跳到 105，客户端检查连续性会误判「丢了 99 帧」触发全量快照重拉！所以同步协议里 `seq` 必须按订阅通道局部连续（§4.1 已按 `(session_id, agent_id)` 设计，此处作为并发硬性约束再强调）。
2. 上游 WS 分片池（防止单个 TCP 管道被大流量会话堵死其他会话）：
   - Gateway 到本地 `kap-server` 的上游 WS 默认建立 **4 条分片连接**（可配置 `upstream.ws_shards: 4`，范围 1–16）+ **1 条专用全局事件/控制连接**。
     - 普通会话按 `FNV1a(session_id) % ws_shards` 固定绑定到某条分片 WS；同一会话的 `subscribe`/`unsubscribe` 始终走同一条分片连接，状态有归属。
     - 专用全局连接订阅上游全局 `session_event`（列表元数据变更、`ui_preferences` 变更）以及执行非会话绑定的 `task.watch` 流，避免全局控制事件排在某个会话的大量 `item.delta` 后面。
     - 注意上游 `interaction` pending 帧是推给「订阅了该会话的连接」：某会话绑定在哪条分片 WS 上，它的 `interaction` 就从哪条分片 WS 来，Gateway 把各分片的 `interaction` 帧统一路由回该会话唯一的 `SessionRuntime` 状态机处理（单写入者，不会并发冲突）。
   - 某一条分片 WS 断开重连时，只影响哈希到该分片的 1/4 会话（Gateway 只对这些会话递增 `epoch` 并自动重订阅），其他 3/4 会话完全无感 —— 这本身就是多会话连接的自愈隔离。
3. Gateway 内部按「优先级三通道」执行命令（解决「发消息和紧急停止/审批不能互相堵」）：
   - **通道 1：即时控制高优先级通道（不排队，立即并发执行）**
     - 包括：停止会话/子 Agent（`:cancel`）、插队 `prompts::steer`、审批与问答回复 `POST /interactions/{id}`、队列项撤销 `queue:abort`。
     - 这些请求到达 Gateway 后直接起 goroutine 调上游（只受对应 `interaction_id` 单飞锁或 prompt_id 短互斥保护），**绝不等在该会话的普通发消息队列后面**。紧急时刻用户点了「停止」必须毫秒级直达上游，不能被前面排队的消息堵住。
   - **通道 2：会话内保序的 Prompt 投递通道（跨会话并行，同会话 FIFO）**
     - 用户快速连发「先做 1」「再做 2」「最后做 3」到同一个会话，上游必须按 1→2→3 顺序收到（Gateway 保序）。
     - 实现方式（第五轮修正，废弃 `JobSnooze(100ms)` 保序方案）：每条 `outbox_prompts` 投递行在事务内分配同 `(session_id, agent_id)` 单调递增的 `delivery_seq`，并由 **`delivery_lanes(session_id, agent_id, active_prompt_id)` 车道表 + `advanceSessionDelivery` 链式入队器**保证同一 `(session_id, agent_id)` **任意时刻最多只有一条消息处于 River 投递在途状态**；前一条到达释放态（`submitted`/`withdrawn`/`expired_to_draft`/`failed`）时在**同一 DB 事务**里清空车道 `active_prompt_id` 并为下一条可投递消息 `InsertTx` 入队。跨会话完全并行、同会话严格 FIFO、零 `JobSnooze` 轮询热旋、无 `MaxWorkers=32` 并发抢序，完整机制与 River 源码依据见 §22.17(E)。
     - 插队（`delivery: 'steer'`）走通道 1 立即执行，不进通道 2 排队，符合「插队优先」语义。
   - **通道 3：结构变更互斥通道（受 §5 L1 租约锁保护）**
     - `compact` / `undo` / `archive` / `delete` 等按各自子锁（`compact`/`history`/`lifecycle`）互斥，锁本身由时间轮 `timingwheel` 管理 TTL 到期释放（无残留死锁）。
4. 多会话并发资源护栏：
   - Gateway 限制同时并发执行的上游 REST 最大连接数（`http.Transport.MaxIdleConnsPerHost: 64`、`MaxConnsPerHost: 128` 防止无限建立连接拖垮本地 Node 事件循环，超出部分排队毫秒级等待）。
   - 管理诊断 `/admin/overview` 增加多会话并发指标：`active_sessions`、`subscribed_sessions`、`upstream_shards_status`、`outbox_by_state`、`jobs_by_queue`（各 River 队列 running/available/retryable 数量），在 App 诊断页用条形图直观展示每个会话当前的吞吐与队列深度。

### 17.3 会话交互有必要异步化吗？—— 分层异步决策（直接回答）

**有必要，但绝不能全部异步化。** 判断标准非常朴素：
- **上游能在几百毫秒内给确定结果的操作，同步返回体验最好**（用户点了「批准」马上知道成没成，不用等一次额外的 WS 推送才知道结果）。
- **可能耗时几秒到几分钟的操作，必须任务化异步**（否则手机公网链路经过 Nginx/frp 反向代理，默认 30–60s 超时就会把连接砍掉，用户以为失败又点一次，造成重复操作）。

先看两个从源码核实的上游行为（这直接决定了我们不能瞎包异步 Job）：

1. **`PUT /sessions/{id}/prompts/{prompt_id}`（非 legacy 的 PUT 路由）本身就是「受理即回」的异步接口**：
   - 源码 `prompts.ts` `runSubmit` 中，`PUT` 路由调用 `projectSubmissionAck(outcome)` 直接返回 `{prompt_id, user_message_id, content, created_at, status?: 'queued', accepted_as: 'turn'|'steer'|'queue', submitted: true}`，**并不等 LLM 把这一轮跑完**！（只有 legacy `POST /prompts` 才会 `waitForLegacyPromptStatus` 等状态变化，我们方案从一开始就选的 `PUT`，正好避开。）
   - 另一个细节（第五轮源码纠正，推翻旧说法）：`prompts.ts` 的 `intake` 对所有非 `directSteer` 的 `PUT`/`POST` 都会创建（`promptIntake.begin`），但 **`intake.signal` 并不监听 HTTP 连接断开** —— 它只在 `:abort` 路由走到 `promptIntake.stopPrompt` 时才 abort（HTTP `close` 监听只存在于 legacy POST 的 `waitForLegacyPromptStatus` 分支，用来中止等待状态而非中止投递本身）。这有两面影响：① 好处是 **Gateway 到本机回环 `kap-server` 的请求更稳**，手机提交后立刻进电梯断网，Gateway 到上游的 PUT 依然会跑完并回执；② 代价是取消投递时**只 cancel HTTP context 或手机断网都拦不住上游继续入队**，必须显式调用上游 `POST .../prompts/{pid}:abort`（它既能撤回队列项、也能通过 `promptIntake.stopPrompt` 中止未入队的 intake，见 §22.17(D)）。
2. **手动压缩 `:compact` 也是「受理即回」**：
   - `compactSessionAction` 调 `IAgentFullCompactionService.submitManual(...)` 后立刻返回 `{accepted_as, prompt_id}`。后续压缩是立即执行还是排到轮边界（`pending_compaction`）由 WS `agent` 帧的 `compacting`/`pending_compaction` 告知，根本不需要我们另造任务队列去轮询它。

基于以上事实，把会话交互分成四类明确处理：

#### A 类：保持同步请求-响应（短超时 5s）+ 客户端乐观 UI（**不要改成后台 Job**）

| 交互 | 为什么保持同步 | 具体做法（防双击、防不确定感） |
| --- | --- | --- |
| 审批 / 问答回复 `POST /interactions/{id}` | 用户需要立刻知道「我抢到了批准权」还是「已被张三处理（`40902`/`41001`）」 | 按钮点击立即变禁用转圈（本地乐观），Gateway 在 L5 单飞保护下调上游并同步返回 `{outcome}` 或冲突详情；网络超时后用幂等键查询该 interaction 终态而不是盲目重发不同决定 |
| 会话停止 / 子 Agent 停止（`:cancel`、`task.stop`） | 取消动作本身是即时信号，上游快速返回 `{cancelled}` | UI 点击瞬间切「正在停止…」状态，同步拿 `cancelled` ack，后续真正停稳由 WS `agent.status='idle'` / `turn.ended(outcome=interrupted)` 帧收敛 UI |
| 队列排序 `:move`、队列撤销 `:abort`、`prompts::steer` | 内存队列操作毫秒级完成 | 本地拖拽/移除先乐观展示，同步请求确认；冲突（如 `queueRev` 过期）同步拿最新队列快照回弹并提示 |
| 模型 / 思考等级 / 权限模式切换（`POST /profile`） | 上游返回 `{session, agent}` 很快，不含 turn 执行 | 走 L3 字段级乐观锁同步返回；失败立即把选择器回滚为当前值并 toast 原因 |
| 重命名、Pin / Unpin | 轻量持久化操作 | 本地乐观改字/改图标，同步 PATCH 确认，失败回滚 |

#### B 类：上游原生异步受理（快 ack + WS 流跟进）—— 加「快同步、慢自动转异步」外壳处理弱网，不盲目建慢 Job

- 消息发送 `POST /api/v1/sessions/{id}/prompts:commit`（Gateway 封装接口，最终调上游 `PUT .../prompts/{prompt_id}`）：
  - 设计**双模响应（客户端一套解析兼容 `200` 与 `202`）**：
    1. Gateway 先原子消费草稿 + 同事务写 outbox 与 River 投递任务 → 请求 handler 直接订阅本次投递结果（不重复起上游请求，River worker 立即执行投递），**最多同步等 6 秒**。
    2. **6 秒内拿到上游 ack** → 直接返回 `200 OK {state:'submitted', prompt_id, accepted_as:'turn'|'steer'|'queue'}`（快路径下只花 1 个 HTTP 请求，干净利落）。
    3. **超过 6 秒还没拿到 ack**（弱网、附件正在重传、宿主短暂繁忙）→ 立即返回 `202 Accepted {state:'dispatching', prompt_id, job_id}`，后台 River Worker 继续按退避策略投递；后续结果通过 WS `prompt_delivery` 事件推送（`submitted` 或 `failed` 含补偿草稿信息），客户端也可在重连后调查询接口对账。
  - 客户端气泡从第一毫秒起就显示乐观态（`发送中` → `已发送/已排队` 或 `发送失败`），所以即便走 `202` 分支用户体感也是丝滑的，没有任何干等。
- 手动压缩 `:compact`：直接透传上游快速 ack（HTTP 超时设 10s 即可）。源码 `compactSessionResponseSchema` 精确返回 **`{accepted_as: 'compact' | 'queue', prompt_id: string}`**：`accepted_as == 'compact'` 表示压缩已开始执行，`'queue'` 表示已排入队列/预约到轮边界执行（之后由 WS `agent.compacting` 或 `pending_compaction.prompt_id` 告知进度）；UI 根据 WS `agent` 帧显示进度与预约态，取消预约走对该 `prompt_id` 的 `:abort`（已核实有效：`loopService.cancel` 先查 compaction barrier 的 `ownsPrompt(promptId)`，命中 `_pendingManual` 或 `_compacting` 时委派给 `compaction.cancel(promptId)` 清除预约或中止压缩，不会报 40402）。**compact 非严格幂等警示（第五轮源码核实 `submitManual`）**：`compactSessionRequestSchema` 原生支持 `prompt_id` 字段并传给 `submitManual({promptId, instruction})`，我们的 Gateway `:compact` handler **必须显式传客户端/Gateway 生成的 `prompt_id`**；但上游并非按传入 id 严格去重 —— 若已有 `_pendingManual`，上游返回的是**已存在 pending 的 `promptId`** 且会把它的 `instruction` 覆盖成新传的 `instruction`；若正在 `_compacting` 中则抛 `40910 COMPACTION_UNABLE`；压缩完成后同 `prompt_id` 再次提交可能再压一次。因此 Gateway 侧必须叠加：L1 `compact` 子锁 + 必填 `Idempotency-Key` 持久去重 + `compact_requests` 记录首次受理结果（重试/重放只返回缓存结果与真实 `upstream_prompt_id`，不盲目重调 `submitManual`；重复操作只更新 `queue`/`agent` 状态投影）。

#### C 类：必须做成 Gateway 持久异步任务（Job）的交互

以下操作真实耗时可能数十秒甚至数分钟，一律走 `202 + job_id + WS 进度 + 主动查询兜底`（或 Job 包在内部，对外表现为实时进度流）：

| 场景 | 为什么必须异步任务化 | 进度反馈与取消机制 |
| --- | --- | --- |
| **CLI 进程重启 / 停止后等待恢复**（§16.4 `process:restart`） | 优雅停止默认 10s + 冷启动探针最长 45s，同步 HTTP 必被反代 30s 超时砍掉 | 立即返回 `202 {job_id}`；WS `process.state` + `job.updated` 实时推送「优雅停止中 → 启动探针 → 连接上游 → 就绪」阶段进度；默认不允许取消已开始重启的子进程（或取消仅停止等待） |
| **附件上传与转存上游的流水线化** | 手机→Gateway 上传大文件 + Gateway 转存上游 `/files` 两步耗时叠加，用户边打字边传图不该互相等 | 分两步解耦：手机先把字节流式传到 Gateway（传字节本身就是流式 HTTP 带进度回调），立即获得本地 `client_file_id` 显示在草稿附件栏（状态 `uploading`）；Gateway 后台 River Worker 异步转存上游 `/files`、生成缩略图。**用户写完字点发送时若附件还在转存，发送 Worker 自动 `JobSnooze` 等待关联附件任务完成（最多等配置超时如 5 分钟），拿到有效 `file_id` 后再投递 prompt**。UI 在气泡上显示「等待附件上传中 (2/3)…」，用户可随时取消 |
| 会话冷恢复 / Fork / 重载 / 带 Worktree 的新建 | 大上下文 resume、fork 重放或 git worktree checkout 可能耗时数秒到数十秒（上游 `holdSubmissionForWorktree` 甚至会等 worktree 就绪） | 同样套 `AsyncOrSync`（3s 内完成直接 200，超时转 `202 {job_id}`），完成后 WS 推新会话 `session_id` 自动路由进入 |
| `session_wait` 等待任务跑完 | 上游 `:wait` 支持 `timeout_ms` 长达数分钟 | 不让手机长挂 HTTP：Gateway 内部持有上游长轮询 `:wait`（`session_wait` 能力位存在时优先用），对手机端通过主 WSS 实时推送会话 settled 状态（断线重连随时恢复等待，不丢任务） |
| 会话导出 ZIP（`POST /sessions/{id}/export`） | 打包日志和文件体积大、耗时久 | River 后台拉流写临时 zip → 完成 WS 推下载链接（10 分钟 TTL）→ 手机点击下载并 `share_plus` |
| 批量归档/删除/导入（`sessions::import` 等） | 批量 N 个操作逐个执行可能几十秒，部分失败不该全部回滚 | Job 进度 `{current: 3, total: 20}` + 最终返回逐项成功/失败明细数组 |
| 大仓库搜索 / grep / 大 diff 生成 | 上游执行 `grep`/`diff` 在巨型仓库可能超过 10s | 客户端请求带取消信号：离开页面或切查询词时，客户端取消 HTTP 请求 → Gateway 检测到 `r.Context().Done()` 取消转发给上游的请求 context → **上游收到 close 自动中止 grep（上游 `fs.ts` 已支持监听 close）**，不占宿主 CPU |

#### D 类：纯客户端本地乐观异步（不需要 Job ID，靠版本号/CRDT 收敛）

- Yjs 草稿打字与多设备同步、Presence 光标/typing 广播、Pin 本地秒切、队列拖拽过程跟手滑动。这些在网络返回前就已经在本地生效，网络层只在后台异步确认或按 `rev`/CRDT 协议收敛冲突。

#### 统一 `JobInfo` 契约与三个铁律（防异步化引入混乱）

- 所有异步任务对客户端统一暴露同一个简洁结构（屏蔽 River 内部表结构）：
  ```json
  {
    "job_id": "01J...", "kind": "prompt_delivery|attachment_upload|process_restart|session_fork|session_export|batch_action",
    "state": "queued|running|succeeded|failed|cancelled",
    "progress": {"current": 2, "total": 3, "label": "上传附件 2/3"},
    "session_id": "...", "created_at": "...", "updated_at": "...",
    "error": {"code": 40113, "message": "...", "retryable": false},
    "result": {}
  }
  ```
- 三个铁律（写进协议规范）：
  1. **双响应兼容**：所有支持「快同步慢异步」的接口，客户端必须同时处理 `200`（内联结果）和 `202`（含 `job_id`），两者都是成功受理。
  2. **推送 + 拉取双保险**：任务进度通过 Gateway WSS `job.updated` 主动推给任务发起者（涉密任务如进程重启只推给 admin，会话投递结果可广播给该会话有权限成员）；同时提供 `POST /api/v1/jobs:query {job_ids: [...]}` 供客户端断线重连后批量补查（把本地记录的所有未终态 `job_id` 一次查齐，不怕推送时手机刚好离线漏掉事件）。
  3. **区分「取消 UI 订阅」与「取消服务端任务」（极其重要）**：用户切到别的会话、关闭底部 Sheet、甚至杀掉 App，**只取消客户端对该 `job_id` 的事件监听，绝不自动取消 Gateway 上的任务**（发出去的任务就该在宿主上继续跑完）。只有用户主动点「取消任务」按钮调 `POST /api/v1/jobs/{job_id}:cancel` 才真正执行取消（取消未发出的投递任务 / 调上游 `:abort` / 杀转换进程）。
- **幂等键 `PROMPT_ID_CONFLICT`（`40927`）边界（源码 `error-codes.ts` 核实）**：
  - 上游对同一个 `prompt_id` 如果收到**内容不同的 body** 会报 `40927 PROMPT_ID_CONFLICT`；只有相同参数的同 id 重试才会命中 `promptAttempts` 返回原结果（`attempt.earlier`）。
  - 因此 River Worker 重试时**必须使用任务创建时序列化落库的固定字节 body 原文重发**（不能重试时重新读一遍草稿最新内容 —— 用户可能又在草稿里加了字！重发出去就变成「混合版本」或直接报 `40927` 了）。草稿后续新输入属于下一次发送的内容，这一条是异步投递正确性的核心细节。

### 17.4 直接使用成熟 Go 异步任务库的方案（分层选型）

完全赞同直接使用成熟库，不自造重试调度轮子。选型原则是：**持久任务队列要能和我们的 SQLite + 单二进制共生，不强迫用户多装一个 Redis 服务。**

#### （A）持久化异步任务队列：River（`github.com/riverqueue/river` + `riverdriver/riversqlite`）

选型依据（已核实官方文档）：
- River 从 v0.23 起提供 **`riversqlite`** 驱动，走标准 `database/sql`，官方 CI 就是用 **`modernc.org/sqlite`**（我们 §16.1 已选的无 CGO SQLite 驱动）测试的。
- 单机基准吞吐约 **10,000 jobs/s**（官方 M4 基准测试），而我们的 Gateway 负载峰值通常每秒几十到几百个任务，性能余量几个数量级，完全够用。
- 不引入 Redis / Postgres 等额外守护进程，任务表和我们的业务表放在同一个 `gateway.db`（或同目录独立 `river.db` 文件，建议**放同一个 SQLite 文件同一连接池**，这样 `InsertTx` 才能和业务表写在同一个数据库事务里！），随 Gateway 一起被 systemd 托管和备份。

用 River 替换手写 outbox 调度后获得的直接收益：

1. **事务性 Outbox（`InsertTx`）保证原子性**：
   - 在 §6.3 原子消费草稿的房间临界区里，开启一个**极短的 SQLite 写事务 `tx`**，同时执行：① 写 `outbox_prompts`（`prompt_id` 主键、`body_json` 固定快照、状态 `pending`）；② `riverClient.InsertTx(ctx, tx, PromptDeliveryArgs{PromptID: id}, &river.InsertOpts{Queue: "prompt_delivery", MaxAttempts: 5, UniqueOpts: river.UniqueOpts{ByArgs: true, ByState: ActiveUniqueStates}})`。
   - 事务提交瞬间，「草稿已消费」和「投递任务已入队」**同生共死**：Gateway 哪怕紧接着被 `kill -9`，重启后任务也必然在队列里，绝不出现草稿没了但任务没生成的黑洞。`UniqueOpts` 再辅助去重队列里同一个 `prompt_id` 的活跃任务（注意第五轮源码修正：`river.InsertOpts.UniqueOpts.ByState` 默认集合**包含 `completed`**，不显式指定会命中已完成任务把重投静默吞掉！因此显式写 `ByState: ActiveUniqueStates` 排除 `completed`，保留 `available/pending/running/scheduled/retryable`；同时以 `delivery_lanes` 车道与 `outbox_prompts` 主键作为业务幂等真正权威，见 §22.17(E)）。
2. **多命名队列做并发配额隔离（舱壁隔离直接由 River 管理）**：
   - 在 `river.Config` 配置不同队列的 `MaxWorkers`，避免慢任务挤占紧急任务线程池：
     - `prompt_delivery`：`MaxWorkers: 32`（消息投递，跨会话并发，单会话 FIFO）
     - `attachment`：`MaxWorkers: 8`（附件转存上游 `/files` 与缩略图生成）
     - `session_ops`：`MaxWorkers: 8`（慢 fork/reload/worktree 会话操作）
     - `maintenance`：`MaxWorkers: 2`（导出 ZIP、批量操作、诊断打包、清理任务——限制 2 个并发防 IO 占满）
   - 重试节奏定制：River 默认自带指数退避重试；针对 prompt 投递的 `2s/5s/15s/30s` 专属节奏，直接在 **`PromptDeliveryWorker` 上覆写官方 Worker 级方法 `NextRetry(job *river.Job[PromptDeliveryArgs]) time.Time`**（官方文档确认支持，返回 `time.Now().Add(间隔表[job.Attempt-1]) + 抖动`）—— 比配置全局 `river.RetryPolicy` 更精确，因为 `NextRetry` 只影响 `prompt_delivery` 这一类 Worker，不会改变 `attachment` 或 `maintenance` 队列的重试间隔（还可按需覆写 `Timeout(job)` 设置单任务超时）。
3. 三个关键错误返回值精准匹配我们的业务语义（已核实官方 API 签名 `func JobSnooze(duration time.Duration) error`、`func JobCancel(err error) error`）：
   - **`river.JobSnooze(d)`（延后重跑，不消耗 `MaxAttempts` 次数，但短间隔会立即抢跑——第五轮源码纠正）**：
     - 源码事实（`river/internal/jobexecutor/job_executor.go` `reportResult` 与 `maintenance/job_scheduler.go`）：snooze 确实不消耗 `attempt`（状态回写用 `jobRow.Attempt-1`），但官方为了「不让短 snooze 不友好地等调度器轮询」，**当 `d <= SchedulerInterval`（默认 `5s`）时直接走 `JobSetStateSnoozedAvailable` 把任务立即置回 `available`**（并非等 `d` 后才跑！），只有 `d > SchedulerInterval` 才进入 `scheduled` 延迟执行。同时 `JobSnooze` 仅对负数 `duration` panic（`d == 0` 合法但立即重跑）。**后果**：若按旧方案用 `JobSnooze(100ms)` 或 `500ms` 等 FIFO/附件，任务会立即回到 `available` 被 32 个 Worker 以每秒数十上百次速度疯狂重跑（纯 CPU/DB 热旋空转）！
     - 因此 **`prompt_delivery` 队列彻底不用 `JobSnooze` 做 FIFO 或等附件**：同会话 FIFO 与等附件/CLI 就绪统一由 **`delivery_lanes` 链式入队**在事件完成时触发（前序投递完成、附件转存完成、进程 Ready 时在事务里推进下一任务入队，零空转，见 §22.17(E)）。
     - `JobSnooze` 仅保留给非 `prompt_delivery` 类慢任务的少数就绪等待（如 `session_ops` 等 worktree/压缩结束）：且**必须传 `d >= 5.5s`**（> 默认 `SchedulerInterval` 5s，并加正随机抖动防同步惊群），同时用 DB 记录截止时间设置最大累计等待预算（如 5 分钟），超预算后重拉上游状态核对，严禁无限 snooze。若显式配置了非默认 `river.Config.SchedulerInterval`，阈值取 `SchedulerInterval + 500ms`。
   - **`river.JobCancel(err)`（立即停止重试，标记为取消/失败终态）**：
     - Worker 收到上游业务错误码 `40001`（参数错误）、`40113`（模型未配置）、`40401`（会话不存在）、`40927`（prompt ID 冲突）等**重试一万次也不会成功的错误**时，立即返回 `river.JobCancel(err)` 终止 River 重试，并执行对应的草稿补偿回滚与 `failed` 状态推送（用户 1 秒内看到原因，而不是干等 5 次退避 2 分钟才收到失败提示！）。
     - 而网络超时、502/503/504、上游短暂连接失败则返回普通 `err`，由 River 按重试策略自动重试（重试时发**固定 `body_json` 字节**确保幂等）。
   - 客户端主动取消：调 `POST /api/v1/jobs/{job_id}:cancel` → 对 River 调用对应取消 API 更新 job 状态并触发上下文取消 `context.Cancel`，正在运行的 HTTP 请求立即中止。
4. 状态推送桥接与 Admin 查询：
   - Worker 开始执行（`Work` 开始）、每次重试前（`ErrorHandler` 或 wrapper）、最终成功/失败时，向 `internal/jobs` 事件总线发 `job.updated` 事件，桥接到 Gateway WSS 推给前端。
   - 管理接口用 River 自带 `riverClient.JobList(ctx, ...)` / `Client.QueueGet` 读取队列中任务列表与重试原因（`attempt_errors`）——在 App 的「网关诊断 → 任务队列」页能看到哪些任务在排队、正在重试第几次、报错是什么，管理员可一键「重试失败任务」或「取消任务」（不用额外跑 `riverui` 或 `asynqmon` 服务；若未来想要独立 Web 面板，River 也有官方 `riverui` 可选挂载）。

**接入 River SQLite 驱动必须遵守的官方工程规范（官方文档明确强调，写进开发规范）**：
1. 连接池与事务锁配置：
   - 开启 WAL，写连接池 `dbWrite.SetMaxOpenConns(1)`，读连接池单独建池不限制为 1（读写分离池，读不阻塞写）。
   - DSN 必须带：`?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate`。
   - `_txlock=immediate` 的原因（官方专门警告的坑）：默认 `BEGIN DEFERRED` 先读后写升级事务时，若数据库被锁会**无视 `busy_timeout` 立即抛 `SQLITE_BUSY`**；`BEGIN IMMEDIATE` 直接拿写锁走超时等待，根治这类偶发报错。
2. 事务时间必须极短（毫秒级）：`SetMaxOpenConns(1)` 下，一个长事务会独占唯一写连接让所有其他协程排队。**任何上游 HTTP 调用、文件读写、子进程等待都严禁放在 DB 事务闭包内**（先在外部做完网络请求，再开短事务写结果）。
3. 版本锁定与迁移：
   - 官方把 `riversqlite` 标为 `experimental`（pkg.go.dev Overview 亦注明 early testing）。对策：`go.mod` 锁死具体 River 版本，升级前必读 CHANGELOG 并跑迁移测试；启动时在 Go 进程内用 River 官方迁移包 **`github.com/riverqueue/river/rivermigrate`** 自动迁移 River 自己的表（不需要外部 `river` CLI 二进制，实测代码：`mig, err := rivermigrate.New(riversqlite.New(sqldb), nil)`（Postgres 传对应 driver 对象）→ `_, err = mig.Migrate(ctx, rivermigrate.DirectionUp, nil)`，已在本机真实 SQLite 跑通），与我们业务表的迁移分开记录表管理（River 用自带 `river_migration` 表，Bun 用自带迁移表）。**并强制在 M0 末/M2 前跑一轮 24 小时持续 soak 压测**（高并发入队、`JobSnooze`、取消、Gateway 强杀重启恢复循环），确认 SQLite 队列在目标负载下稳定后才进入大规模协同开发。
4. 面向未来多实例集群的可替换抽象：
   - 虽然首版用 `riversqlite`，但 `internal/jobs` 包对外只暴露我们自己的 `JobService` 接口（`SubmitPromptDelivery`、`SubmitExport`、`QueryJobs`、`CancelJob`）和统一 `JobInfo` 模型，Worker 业务逻辑用 `river.Worker[T]` 但参数全部来自业务表查询。
   - **驱动对象与 `river.Client[*sql.Tx]` 类型统一（第二轮审计按官方 Bun 集成文档修正，重要）**：
     - `riversqlite.New(db)` 返回的是**驱动对象 `*riversqlite.Driver`**（不是 Client），正确构造是 **`river.NewClient(riversqlite.New(dbWrite), &river.Config{...})`**，得到的客户端类型是 **`*river.Client[*sql.Tx]`**（`riversqlite.Driver` 的 `TTx` 就是 `*sql.Tx`）。
     - 未来切 PostgreSQL 并仍需与 Bun 共享事务时，**使用 River 官方专为 `database/sql`（Bun/GORM）提供的驱动 `riverdatabasesql`**（官方文档专门有《Using with Bun》一篇），而不是 `riverpgxv5`（`riverpgxv5` 的 `TTx` 是 `pgx.Tx`，与 Bun 的 `*sql.Tx` 类型不匹配无法直接共用事务！）：
       - Postgres 构造：`river.NewClient(riverdatabasesql.NewWithPgxListener(sqlDB, listenerPool), &river.Config{...})`（`NewWithPgxListener` 传入一个独立的 `pgxpool.Pool` 作为 `LISTEN/NOTIFY` 监听池，SQL 查询与事务仍全走 `sqlDB`；若用纯 `riverdatabasesql.New(sqlDB)` 则是 poll-only 轮询模式）。得到的类型同样是 **`*river.Client[*sql.Tx]`** —— **两种数据库下 `s.riverClient` 的 Go 类型完全一致，都是 `*river.Client[*sql.Tx]`，与 Bun 共用 `*sql.Tx` 的 `InsertTx` 代码一行不用改**！（依据：River 官方文档 https://riverqueue.com/docs/bun 与 https://riverqueue.com/docs/database-drivers ）
   - **River 优雅停机生命周期（防关库后后台轮询报错，第二轮审计新增）**：`riverClient.Start(signalCtx)` 与主进程信号联动（或 `riverClient.Stop(ctx)` 主动停止），`river.Config` 配置 `SoftStopTimeout: 10 * time.Second`。Gateway 退出顺序必须为：① 停止接收新的 HTTP/WS 业务请求 → ② 关闭/暂停 River 拉取新任务（cancel `Start` 的 context 并等待 `<-riverClient.Stopped()` 或 `riverClient.Stop` 返回）→ ③ 按 `supervisor` 策略停止 `kimi` 子进程并断开上游 WS → ④ 最后关闭 `sqlDB` / `listenerPool`。确保 River 的后台轮询与维护 goroutine 在数据库句柄关闭前全部退出。

#### （B）纯内存临时高并发池：`github.com/alitto/pond`（辅助角色）

- 不需要落库持久化、失败重来也无副作用的任务交给 `pond` worker pool（限制 worker 数如 32，带非阻塞提交和队列容量上限）：
  - 批量目录文件 `stat` / 预取缩略图、管理页一次并发测试 20 个候选地址连通性、批量会话 `markRead` 本地扇出、图片内存尺寸探测。
  - 所有入池任务带 `context.WithTimeout`（如 10s），防止外部慢响应占死池子。

#### （C）海量短 TTL 定时器：`github.com/RussellLuo/timingwheel`（时间轮）

- 用途：§5 细粒度租约锁（TTL 3–20s）、拖拽软锁（8s）、presence 心跳过期（15s）、预览票据过期（5min）的海量短 TTL 定时回调。
- 好处：一个时间轮后台 goroutine 就能管理数万个定时器，获取锁时插入到期回调、释放锁或续期心跳时 `Stop()` 取消旧定时器并重新插入 —— 比每个锁一个 goroutine `time.Sleep` 或成百上千个独立 `time.Timer` 更省内存、无 goroutine 泄漏（配合 `go.uber.org/goleak` 测试验证）。
- 普通周期循环（探针、journal 清理、磁盘配额检查）直接用标准库 `time.Ticker` + `errgroup` 绑定 context 生命周期，不再引第三方 cron 框架。

#### （D）为什么不选 Asynq / Temporal 等（明确对比，避免后续重复讨论）

| 库 | 为什么不作为本方案默认 | 适用场景（何时可以换） |
| --- | --- | --- |
| `hibiken/asynq`（Asynq） | 强依赖外部 **Redis** 守护进程作为 broker。在每台宿主的本地 Gateway Sidecar 里，为了投递几条消息专门养一个 Redis（还要担心 Redis 持久化配置、内存淘汰策略、Redis 挂掉导致消息发不出），与「单二进制零依赖、自愈托管」目标冲突 | 若未来做中心化多实例 Gateway 且集群已有高可用 Redis，可作为多机任务队列选型（River 也有 Postgres 版可作替代） |
| Temporal / Cadence 工作流引擎 | 需要独立部署 Temporal Server 集群 + 数据库，为跨服务分布式 Saga 设计；我们的任务最长是几分钟的进程重启/文件转存，引入 Temporal 运维与心智成本极高 | 跨机房多服务复杂工作流编排（非本场景） |
| NSQ / Kafka 等消息队列中间件 | 独立的 MQ 守护进程/集群，面向跨系统高吞吐消息分发而非本地作业重试调度 | 跨系统事件总线（非本场景） |

### 17.5 多会话并发与异步任务的专项验收测试（补充进 §11）

1. 跨会话无阻塞测试：同时启动 10 个会话并发流式输出长回复，再对其中 1 个会话发起审批回复和停止操作 → 断言审批与停止在上游响应耗时 **< 300ms**（不被其他 9 个会话的输出和队列阻塞）；前端同时能在另一个会话发新消息并实时收到流式增量。
2. 会话局部 `seq` 不跳号测试：会话 A 高频产生 500 个事件而会话 B 只产生 2 个事件 → 断言会话 B 订阅者收到的 `seq` 严格连续为 `1, 2`，不会触发误报跳号快照。
3. 上游分片隔离测试：模拟 1 条上游 WS 分片连接断开 → 只影响哈希在该分片上的会话（递增 epoch 恢复快照），其余分片会话零中断。
4. 同会话 FIFO 与跨会话并行测试：对同一会话并发提交 20 条带递增序号的投递任务，对另一会话同时提交 20 条 → 断言上游收到的顺序在会话 A 内严格 `1..20` 有序，在会话 B 内严格有序，但两会话交错并行（总耗时接近单会话耗时而非两倍）。
5. 固定 body 重试与 `40927` 测试：投递时让上游第一次返回 503（或网络超时但上游已收到）→ River 自动重试 → 断言重试 body 字节与首次完全一致（上游不返回 `40927`，且消息只产生一条）。
6. 业务错误立即止损测试：构造上游返回 `40113`（模型未配置）→ 断言 Worker 通过 `river.JobCancel` **立即终止**不再重试 5 次，1 秒内收到失败状态与草稿补偿。
7. River 崩溃恢复测试：在 River Worker 执行投递途中 `kill -9` Gateway 进程 → 重新拉起 Gateway → River 恢复未完成任务并配合 `prompt_id` 对账完成投递，消息不丢不重。
8. 列表图标实时性测试：手机停留在会话列表页（不进入任何会话详情）→ 让后台某会话从运行进入待授权状态、另一项目产生 3 个运行会话 → 断言手机 2 秒内收到 `session_summary.updated` 并正确渲染「待授权」琥珀角标与项目行「盾牌×3 / 运行×3」图标；同时在手机 A 点开会话已读后，手机 B 的该会话未读蓝点 1 秒内同步消失。


---

## 18. 「永不崩溃」与错误合成回喂 LLM 的设计（精读 Pi 后适配 Kimi CLI + Gateway）

本章基于对 **Pi（`earendil-works/pi`）底层 loop 源码 `packages/agent/src/agent-loop.ts`、包 README、官方 Extensions 文档**以及 **Kimi Code `agent-core-v2` 与 `kap-server` 对应源码**的逐项核对，回答三件事：① Pi 的「永不崩溃」真正机制是什么；② 哪些部分 Kimi CLI 自己已经在做、哪些需要 Gateway 补；③ Gateway 在合成错误信息时**告知 LLM Gateway 这一层的存在与错误详情是否可行、是否值得让 Kimi CLI 自行处理**（结论：**可行且有价值，但必须走对注入通道、划清错误域、并装上防死循环与安全红线**）。

### 18.1 精读 Pi 源码：它的「永不崩溃」并不是「所有错误都发给 LLM」

很多人对 Pi 的理解停留在「捕获错误然后发给 LLM」，读完 `agent-loop.ts` 和官方扩展文档后可以精确拆成 **5 层机制 + 1 条明确的硬退出边界**：

1. 工具执行错误绝不抛出循环，而是变成该次调用的 `toolResult` 回喂模型：
   - 源码 `executePreparedToolCall` 里 `try { await tool.execute(...) } catch (error)`：捕获异常后调用 `createErrorToolResult(error.message)` 并标记 `isError: true`，包装成 `{role: 'toolResult', toolCallId: toolCall.id, isError: true, content: ...}` 放进 `context.messages`，下一轮自然喂给 LLM。
   - 官方包 README 原话：*“Throw an error when a tool fails. Do not return error messages as content. Thrown errors are caught by the agent and reported to the LLM as tool errors with `isError: true`.”*
2. 保证「每一个 toolCallId 都有对应的 toolResult」（维持模型 API 协议完整性）：
   - 用户中止时（`signal.aborted`）工具不会裸奔缺失结果，而是补发 `createErrorToolResult("Operation aborted")`（`isError: true`）—— 避免 LLM API 因「assistant 发出了 tool_use 却缺少对应 tool_result」直接拒绝下一次请求导致整个会话卡死。源码注释专门引用 issue `#9986` 强调这一点。
   - 工具不存在（`Tool ${name} not found`）、参数 schema 校验失败（`validateToolArguments` 抛错）、`beforeToolCall` 主动 `block`：全部在 `prepareToolCall` 里捕获转为即时 `isError: true` 结果。
3. 输出长度截断保护（一个极易被忽视但很精巧的永不崩溃设计）：
   - 源码 `if (message.stopReason === "length") await failToolCallsFromTruncatedMessage(...)`：当模型回复因 token 上限被截断时，**该批次所有 tool call 一律拒绝执行**（因为流式 JSON 参数可能补全解析成功但语义缺了尾巴，执行了会造成不可预期的副作用），统一合成错误结果：*“Tool call ... was not executed: the response hit the output token limit, so its arguments may be truncated. Re-issue the tool call with complete arguments.”* 让模型下一轮重新发完整参数。这是「把环境异常翻译成模型可执行的行动指令」的典范。
4. 扩展（Hooks）层的错误隔离与 Fail-Safe（官方 Extensions 文档 Error Handling 章节原文）：
   - *“Extension errors are logged, agent continues”*：普通扩展事件处理器抛错只记日志，agent 主循环继续跑。
   - *“`tool_call` errors block the tool (fail-safe)”*：`tool_call` 前置拦截钩子里的异常**宁可阻断工具执行也不能放行未知危险**，并把阻断原因作为错误结果告诉 LLM；`user_bash` 错误同样阻断而不是退回本地执行。
   - *“Tool `execute` errors ... a thrown error is caught, reported to the LLM as an error result, and execution continues”*。
5. `terminate` 提示避免无效循环：工具结果或钩子可带 `terminate: true`，当整批工具结果都为终止提示时跳过下一次自动 LLM 请求（给工具层一个「别继续空转了」的刹车手柄）。
6. 硬退出边界（关键！）：LLM 请求本身的错误与用户中止**不**回喂 LLM：
   - `runLoop` 源码明确：`if (message.stopReason === "error" || message.stopReason === "aborted") { ... emit(turn_end); emit(agent_end); return; }` —— **当模型 API 请求本身失败或用户中止时，Pi 直接硬退出本轮**，不会把「模型接口报错了」这句话再发回给这个已经出错的模型 API 去碰运气。外层调用方负责有限重试、切换模型或向人报告。

**结论**：Pi 永不崩溃的真正核心是「**分层容错 + 协议完整性兜底 + 只在模型有能力修正的域内回喂错误 + 对不可由模型解决的底层 API 故障及时止损硬退出**」，而不是无脑把错误塞回给模型。

### 18.2 Kimi CLI 本身：已经内置了什么（不需要我们重写，更不能重复打扰）

对照源码核实，Kimi Code 在工具与循环层已经具备与 Pi 同源的设计，并额外提供了很多现成的回喂通道：

| Kimi 原生机制 | 源码依据 | 已实现的容错效果 |
| --- | --- | --- |
| 工具错误转 `is_error` 结果回喂 | `packages/agent-core-v2/src/agent/toolExecutor/toolResult.ts`（`rejectToolCall`）、`toolExecutorService.ts` | 普通 Bash 非零退出、文件不存在、参数错误、权限被拒绝、btw 工具禁用等都会作为工具错误结果进入上下文，模型自行换方案。**Gateway 对此绝对不要重复发消息** |
| 模型请求自动重试 | WS `turn.updated` 携带 `retry`（`nextAttempt/maxAttempts/delayMs/statusCode`）；UI 的 `retryPresentation.ts` | 模型 429/5xx/网络抖动时上游自己退避重试；重试耗尽才结束轮次为 `outcome='failed'` |
| 内部循环提醒 `loop.remind` + `IAgentReminderService` | `reminderService.ts:97`（`createUserMessage(wrapSystemReminder(content), { origin: { kind: 'injection', variant } })`）；`toolDedupeService.ts` 防重复调工具提醒、`interruptionReminderService.ts` 中断提醒 | Kimi 官方自己在模型陷入重复调工具、被中断、目标变更时通过 `<system-reminder>` 给模型注入提醒，模型能读懂并执行 |
| `injection` 消息「模型可见、UI 无气泡」的实证 | `packages/kap-server/src/services/conversation/conversationFold.ts:433` | 源码确认：`origin?.kind === 'injection'` 的消息走 `recordModelContext({source: 'reminder', ...})` 后 **`return` 提前返回，不生成 `user_message` 会话项**！它会留在模型上下文和上下文 token 统计中（对应 `context/summary` 里的 `reminder`「系统提醒」角色），界面不出现假对话气泡 |
| 官方续跑动作 `:continue` | `routes/sessions.ts` `continueSessionAction`（约 1012–1108 行） | 仅当会话 `idle`（非 running、非暂停、无 pending 请求、非压缩中，否则报 `40901 SESSION_BUSY`）且最新轮 `status=='ended'` 且 `outcome` 为 `interrupted` 或 `failed`（且 `end_reason != 'blocked'`）（否则报 `40940 TURN_NOT_CONTINUABLE`）时，通过 `loop.continueTurn` 注入 `<system-reminder>` 包裹的续跑提示（`origin: {kind:'injection', variant:'turn_continue'}`），返回 `{continued: true}`。**不经过普通用户 prompt 路径，UI 无假用户气泡** |
| 官方 Hooks 引擎 | `docs/zh/customization/hooks.md` 与 `agentExternalHooksService.ts` | **全链路 fail-open**：脚本崩溃/超时/退出码非 0 非 2 均默认放行，绝不中断主流程（文档原话：*“即使脚本报错或超时，CLI 也不会因此中断你的工作”*）；配置热加载；`Stop` 续跑有 `stop_hook_active` 防死循环保护 |

### 18.3 核心问题回答：Gateway 在合成错误信息里告知「Gateway 这一层的存在与错误详情」，可行吗？

**我的判断：可行，而且在特定错误域里非常有必要让 Kimi CLI 的模型知道并自行处理 —— 但只对「模型有能力改变结果、且错误事实模型自己在上下文里看不到」的信息这么做，并严守下面三条边界。**

#### （A）为什么告诉模型 Gateway 的存在是对的

- 在我们架构里，Kimi CLI 的工具是在**宿主本地**跑的，但用户消息投递、附件上传转存、权限审批转发、多客户端并发协同和进程恢复都经过 **Gateway 这一中间层**。如果模型完全不知道这一层存在，一旦发生桥接层异常，它会**错误归因**：例如明明是附件经 Gateway 转存失效，模型却以为自己 Read 坏了去乱读文件；明明是宿主 CLI 进程刚被恢复重启，模型还以为之前跑着的后台命令和 shell 状态仍在，接着执行后续危险命令。
- Kimi 的模型本身就在高度适应 `system-reminder` 环境反馈（Kimi 自己的 reminderService、Hook `additionalContext` 都是这么喂模型的）。当你用清晰的标签告诉它：*这一层负责什么、这次错误出在哪个环节、有没有产生副作用、建议你下一步做什么*，模型确实具备很强的自行处理能力：先只读核查状态、换路径或参数重试、跳过非必要附件先完成其余部分、或在无法自愈时清晰地向用户请求帮助。

#### （B）三条必须守住的红线（决定这套机制是「神器」还是「灾难」）

1. 红线一：分清「错误域」，只让模型处理它能改变的错误。
   - 发给 LLM 只会让它死循环烧钱的错误，绝不发：
     - **模型 API 本身的不可重试故障**：401/403 密钥失效或额度耗尽（`AUTH_PROVISIONING_REQUIRED 40110` / 配额 401/403）、模型不存在 `40413` / 未解析 `40113`。模型 API 连不上，你再发一条消息给它，只是再失败一次。
     - **纯 Gateway↔手机链路或 Gateway 内部资源问题**：手机端断网/慢消费重同步、Gateway 用户 JWT 过期、管理员 ACL 拒绝、Gateway 磁盘满、时间轮锁超时未抢到 —— 这些是 Gateway 和人该处理的，塞给模型纯属浪费上下文并干扰主线任务。
     - **尚未送达模型的用户消息投递失败**：用户的某句话在 Gateway outbox 投递前就失败了（如附件 `41003` 且本地无原件、参数 `40001`），**模型根本没见过这句话**！绝不能往会话里注入「用户刚才发的消息失败了」，否则模型会问「你刚才说了什么？」污染对话。此类失败只退回草稿 + UI 报错（§6.3 已定）。
   - 适合发给 LLM 自行处理的（模型在上下文里看不到、且知道后能调整行为）：
     - **已进入模型上下文或正在执行的任务中，附件/媒体因 Gateway 桥接或过期问题未能物化**，模型可能误以为看到了图 —— 必须告诉它附件实际不可用，禁止臆测图片内容。
     - **宿主 `kimi web` 进程崩溃后由 Gateway 重启/恢复，或远程会话发生非用户主动的中断恢复**，导致执行现场（后台进程、环境变量、未落盘临时文件、执行到一半的命令）状态不确定 —— 必须提醒模型先只读核查状态，不要盲目重跑非幂等命令。
     - **多客户端协同导致的上下文外部变化**：例如用户授权或拒绝了某项跨会话操作、协同锁接管导致正在准备的某个 Gateway 外部动作被取消 —— 模型需要知道外部条件变了。
     - **瞬时模型 API 故障耗尽自动重试导致轮次失败**（`StopFailure` 上报 `errorType` 为超时/连接/5xx 类）：模型本身没做错什么，Gateway 在严格次数预算内触发官方 `:continue` 让它接着做（同 Pi 外层有限 retry 思路，只是恢复发生在 turn 之间而非硬塞给当前死掉的流）。
2. 红线二：`outcome_state`（副作用确定性）必须写进错误信息 —— 这是模型能安全自行处理的关键。
   - 普通系统超时最坑的地方是「结果未知」：一个 Bash 写文件或部署脚本，到底是没跑成，还是已经执行了一半才超时？如果告诉模型一句干巴巴的 `timeout`，模型很可能直接重跑一遍，导致重复插入数据、重复推送或重复建资源。
   - 所以 Gateway 合成给模型的每条错误信息都必须带 `outcome_state` 三态之一：
     - `no_side_effects`（确认未产生副作用，如请求在上游执行前就被拒绝/未发出）：可以放心换参数或重试。
     - `completed_side_effects`（确认副作用已完成，只是回执在路上丢了）：**明确告诉模型不要重跑，直接做下一步**。
     - `unknown_may_have_side_effects`（不确定是否执行了一部分）：**明确要求模型先用只读命令/读文件核实当前状态，再决定是否补做剩余步骤，禁止盲目整体重跑**。
3. 红线三：绝对不在「用户刚按下停止」后把模型自动叫醒，绝不泄露 Gateway 内部凭据与控制权。
   - 用户手动停止（`Interrupt` hook 触发或 `outcome === 'interrupted'`）后 **30 秒内（或直到用户主动发新消息前）禁止一切 Gateway 自动续跑**。用户按停就是想让机器停下，任何自动「错误恢复」把模型拉起来都是严重违背用户意图的 bug。
   - **告知模型 Gateway 存在 ≠ 把 Gateway 的内部管理权限交给模型**。给模型的文本里：
     - **绝不包含**：Gateway 内部管理 API 的密钥、`server.token`、hook 共享密钥、内部特权端口路径、其他用户的私人身份信息。
     - **明确写禁令**：`Do not attempt to kill, signal, or restart the local CLI or gateway processes yourself, and do not try to bypass permission approvals.`（模型手里有 Bash 工具，如果不写这句，它在「热心自愈」时可能去 `kill` 进程或 curl 本机端口，把会话搞崩！）。
   - **人类始终知情、可随时叫停**：每次 Gateway 自动向 LLM 注入恢复信息或调用 `:continue`，都会广播一条轻量 `gateway.notice` 事件并在 App 里显示成低干扰系统提示卡（如「Gateway 已通知模型恢复（第 1/2 次）· 点击停止自动恢复」），并记入审计日志。多人共用会话时，其他协作者能看到这是网关自动行为而非某个同事发的指令。

### 18.4 落地架构：两部分怎么配合（零修改 Kimi 二进制）

整体分三层：**Kimi 原生自愈（已有，直接用） → Gateway 错误分类与路由大脑 → 两条官方注入通道**。

#### （A）Gateway 自身先做到「永不崩溃」（Go 进程级容错）

在给 LLM 合成错误之前，Gateway 自己不能因为一次 panic 挂掉：
- 所有手动 `go ...` 启动的后台 goroutine 统一通过 `safeGo(name string, fn func(ctx context.Context))` 启动器：`defer` 中 `recover()` 捕获 panic，记录 `slog.Error` 与 `debug.Stack()` 堆栈、递增 `gateway_panic_total` Prometheus 计数并写治理事件，按策略重启该后台循环（带退避，如 WS 分片循环），**绝不让单个协程 panic 崩溃整个 Gateway 进程**。
- HTTP 路由全局 `chi` Recoverer 定制版：捕获 panic 返回脱敏的 500 包络（`code: 50001`），不泄露堆栈给客户端。
- River Worker：River 官方机制本身会 recover Worker panic 并记为一次失败尝试走退避重试（达到 `MaxAttempts` 进 discarded/failed），我们在 `ErrorHandler` 里把 panic 和重试耗尽事件接上通知与补偿逻辑。
- WS 连接级隔离：单个下游手机或单条上游分片的读写出错只关闭对应连接并触发该分片重连，不影响整个 `Hub`。

#### （B）Gateway 错误归一化模型 `BridgeError` 与路由决策器

所有进入 Gateway 的错误（REST envelope `code`、HTTP 状态码、WS close 码、River Job 终态、子进程退出、ACL/锁错误）先归一化为内部结构：

```go
type BridgeError struct {
    Code         string // 语义码，如 UPSTREAM_TIMEOUT / FILE_EXPIRED_AFTER_RETRY / MODEL_RATE_LIMIT
    NumericCode  int    // 上游 code（如 41003 / 40901 / 40113）
    Layer        string // local_tool | model_provider | kap_server | gateway_relay | client_transport | auth_quota
    Phase        string // pre_dispatch | prompt_ack | in_turn | attachment_upload | session_reload | approval_relay | process_restart
    Retryable    bool
    OutcomeState string // no_side_effects | completed_side_effects | unknown_may_have_side_effects
    Message      string // 脱敏后的事实描述（≤400 字符）
    SessionID    string
    AgentID      string
    ErrorType    string // StopFailure 上报的原始错误类名（如有）
}
```

**路由决策表（决定谁来处理、走哪条通道）**：

| 错误场景 | 归属层 | 给 LLM 反馈？ | 采用通道与动作 |
| --- | --- | --- | --- |
| 普通工具执行失败（Bash/Read/Edit/参数错/审批被拒带 feedback） | `local_tool` | **否**（Kimi 已原生回喂） | 只更新 UI 工具卡状态；Gateway 零干预 |
| 模型请求正在 `turn.retry` 退避中 | `model_provider` | **否**（重试中别添乱） | UI 展示重试倒计时（§7.2 已定） |
| 模型请求重试耗尽，`StopFailure` 上报瞬时网络/超时/5xx 类 `errorType`（或 `turn` 变 `failed` 且符合 `:continue` 条件） | `model_provider` | **是（预算内）** | 走**通道 B-1 官方 `:continue`**（自动续跑，连发最多 2 次后熔断交给人） |
| 模型 401/403 配额/鉴权失败、模型未配置 `40113`、模型下架 | `auth_quota` / `model_provider` | **否（禁止重试烧钱）** | App 弹明确动作卡：「去登录/检查额度」「一键切换可用模型」；可预填草稿 |
| 上下文超长（`context_length_exceeded` / 触发模型长度上限类失败） | `model_provider` | **不盲目重发**（原样重发必再炸） | App 提供「一键压缩上下文后重试」（先 `:compact` 成功后由用户确认或单次受限续跑）；上下文提醒里建议精简大文件读取 |
| 已进入轮次/上下文的附件在物化或展示阶段因 Gateway 桥接/过期问题不可用（模型可能误以为看过） | `gateway_relay` | **是（告知事实，防止幻觉）** | 优先级：**通道 A `pending_context_notes` 捎带注入**；若当前 turn 已空闲且需要模型立即调整后续计划，走**通道 B-2 自定义恢复 prompt** |
| 宿主 `kimi web` 崩溃后 Gateway 自动重启恢复，期间有 turn 中断或状态不明 | `kap_server` / `gateway_relay` | **是（重点告知副作用不确定，默认不盲目自动重跑）** | 通过 `SessionStart` Hook 的 `additionalContext` 注入现场恢复说明；默认由 App 弹「宿主曾重启，是否继续任务？」让用户一键确认调 `:continue`（开启「重启后自动继续」项目策略时才在预算内自动调，但必须先让模型看到只读核查提醒 —— 见下方组合顺序） |
| 用户主动停止（`Interrupt` / `interrupted`） | `user_intent` | **否** | 冻结一切自动恢复至少到用户下次主动发消息 |
| 手机断网、Gateway JWT 过期、WS 慢消费重同步、Gateway 磁盘告警 | `client_transport` / `gateway_local` | **否** | Gateway 自愈重连/快照对齐、UI 横幅或重新登录引导 |

注：对于「宿主重启恢复后既想自动继续、又必须先让模型知道副作用未知」的组合需求，**顺序必须是：先通过 Hook 注入或随轮附带的 `<system-reminder>` 提醒让模型看到 `unknown_may_have_side_effects` 的核查要求，再触发续跑** —— 因为单独调 `:continue` 只带固定的通用文案（`No new user message was sent. Continue the interrupted work...`），不含副作用警告。实现上更简单稳妥的做法就是：重启恢复场景默认用**通道 B-2 自定义恢复消息**（文本里同时包含状态核查说明和「请在完成只读核查后从中断处继续」的指令），一次投递就同时完成「告知风险 + 指示继续」，不用先注入再发两条。

#### （C）通道 A（首选，零额外 LLM 调用、原生 UI 无气泡）：官方 Hooks `additionalContext` 捎带队列

利用 Kimi 官方 Hooks 给上下文「捎带便条」，不专门触发模型调用，在下一个自然的模型请求节点把信息送进模型上下文：

1. 安装方式（对宿主 `~/.kimi-code/config.toml` 安全写入）：
   - 提供命令 `kimi-gateway install-hooks`（`uninstall-hooks` 卸载）与开关配置 `auto_heal.install_hooks: true`。
   - **铁律一（保护配置文件格式与合法性）**：官方明确警告 `[[hooks]]` 只允许 `event`、`matcher`、`command`、`timeout` 四个键，多写会导致整个 `config.toml` 加载失败；且不能整文件反序列化重写（会洗掉用户所有注释）。做法：**在 `config.toml` 末尾追加一段带标记的受管文本块**：
     ```toml
     # >>> kimi-gateway managed hooks (do not edit between markers) >>>
     [[hooks]]
     event = "PostToolBatch"
     command = "/usr/local/bin/kimi-gateway hook-relay"
     timeout = 3

     [[hooks]]
     event = "UserPromptSubmit"
     command = "/usr/local/bin/kimi-gateway hook-relay"
     timeout = 3

     [[hooks]]
     event = "SessionStart"
     command = "/usr/local/bin/kimi-gateway hook-relay"
     timeout = 3
     # <<< kimi-gateway managed hooks <<<
     ```
   - **铁律二（原子写入 + 语法校验 + 备份）**：写入前先把原文件备份为 `config.toml.kimi-gw.bak-<timestamp>`，在内存中拼接原文 + 受管块后用 `pelletier/go-toml/v2` 的 `toml.Unmarshal` **仅做解析校验**（不输出序列化结果），确认合法后以原文件权限（如 `0644`）写临时文件并 `os.Rename` 原子替换。卸载时按标记精确移除该段再做一次 TOML 解析校验。重复执行同一条 `command` 的 hook 官方会去重（文档：*“command 完全相同的多条规则只运行一次”*），但我们的标记块保证幂等不重复添加。
   - 注意 hooks 是用户级配置对该 `KIMI_CODE_HOME` 下所有会话生效，官方热加载（默认开 `watch`；若用户设了 `KIMI_CODE_WATCH=false`，`install-hooks` 提示可执行一次 `:reload` 生效）。
2. 本地回调安全（防本机伪造注入）：
   - `hook-relay` 是同一个 Go 二进制的子命令（启动仅几毫秒）：从 `stdin` 读 JSON（限制最大 1MB），转发给 Gateway 内部回环接口 `POST http://127.0.0.1:<internal_port>/internal/hooks/event`，Header 带共享密钥（读取 `<gateway_data_dir>/hook_secret` 文件内容，该文件权限 `0600` 仅属主可读）。Gateway 校验共享密钥与来源 IP 为回环地址，失败返回非 2 的状态或空响应。
   - **Fail-Open 极致保护**：`hook-relay` 内部 HTTP 客户端总超时设 **800ms**，任何错误（连不上 Gateway、超时、解析失败、panic）都**静默以退出码 `0` 退出且不打印任何 stdout/stderr**（或只向 Gateway 写失败计数），绝不让 Hook 错误拖慢或阻断 Kimi CLI 主流程！（同时契合官方 5s `PostToolBatch` 有界等待窗口。）
3. 队列弹出与注入映射：
   - Gateway 为每个 `(session_id, agent_id)`（session 级通知 `agent_id` 为 `*` 匹配所有 agent）维护一个小的 `pending_context_notes` 队列（内存 + SQLite `context_notes` 表持久化，防止 Gateway 重启丢提醒）。
   - `hook-relay` 调内部接口时带上 `event` 和 stdin 解析出的 `session_id`、`agent_id`（若有）：
     - 事件为 `PostToolBatch`、`UserPromptSubmit` 或 `SessionStart` 时，Gateway 检查对应会话是否有待投递 notes（或 `SessionStart` 有刚恢复的环境说明）：
       - 有则按时间顺序取出最多 **3 条**（总字符数裁剪到 **≤ 2,000 字符**，单条 ≤ 800 字符），拼成简洁的要点文本，返回 HTTP JSON：
         `{"hookSpecificOutput": {"additionalContext": "<内容正文>"}}`
         （`hook-relay` 原样把这段 JSON 写到 `stdout` 并以 exit 0 结束）。
       - 没有则返回 `{}`（空 JSON），`hook-relay` stdout 什么都不输出、exit 0。
     - Kimi 收到 `additionalContext` 后，官方源码（`agentExternalHooksService.ts`）会把它用 `wrapSystemReminder` 包裹，以 **`origin: {kind: 'injection'}`** 调 `loop.remind` 注入 —— 根据 `conversationFold.ts:433` 的结论，它**直接进入模型上下文但不产生任何 UI 用户气泡**，同时透明地计入上下文占用的「系统提醒（reminder）」桶（用户在 §7.3 上下文查看里能看到占了多少 token，完全可审计！）。
   - 为防止 Hook 弹出 notes 后模型还没读到该 turn 就失败了导致 notes 丢失：notes 表记录 `delivered_at`（投递给 Hook 的时间）而非立即物理删除，若 60s 内未观察到该会话产生新的 assistant 输出（说明该轮可能没跑成）则自动把该条 note 重新放回队列（幂等标记 `note_id` 防重复放回同一条）。

#### （D）通道 B（主动触发模型行动，消耗一次模型请求）：官方 `:continue` 与带元数据的恢复消息

当错误发生在模型当前工作流上、必须让模型**立刻接着干或改变计划**（等不到下一次自然工具批次）时，走主动通道（严格受下方 §18.5 门禁约束）：

1. B-1：官方 `POST /api/v1/sessions/{sid}:continue`（用于纯瞬时 API 故障断轮，最干净）：
   - 适用：模型 provider 瞬时网络/超时/5xx 重试耗尽导致 `turn.outcome='failed'`，且错误内容不涉及模型看不到的外部环境变更。
   - 直接调上游 `:continue`，同步拿到 `{continued: true}` 或处理 `40901`（正忙则转为通道 A 排队）与 `40940`（不可续跑则降级提示用户）。全程走 Kimi 原生 `turn_continue` 注入，模型上下文与官方 Web/App 体验零污染。
2. B-2：自定义结构化恢复消息（`PUT /api/v1/sessions/{sid}/prompts/{prompt_id}`）：
   - 适用：需要把具体 `BridgeError`（`outcome_state`、附件缺失、重启后状态核查）明确告诉模型，并让它立即按指引行动的场景（如重启恢复核查后继续、关键附件在上下文中失效需调整计划）。
   - 请求构造：
     - `prompt_id`：Gateway 生成的确定性 ULID（与 `context_notes` / 治理记录里的 `recovery_id` 绑定，重复重试同一 `prompt_id` 与相同 body 字节，绝不触发 `40927`）。
     - `delivery`：会话 `idle` 时默认（作为新轮执行）；会话正在 `running` 时默认 **`queue`**（排在当前轮后，不抢断；除非用户手动点了「插队告知模型」才用 `steer`）。
     - `content`：`[{type: 'text', text: "<system-reminder>\n" + 结构化正文 + "\n</system-reminder>"}]`（使用模型最熟悉的 `<system-reminder>` 语义包裹）。
     - `metadata`：`{"gateway_event": "recovery_feedback", "recovery_id": "<id>", "gateway_signature": "<hash>", "gateway_origin": "auto"|"user_manual"}`（上游 `clientMetadata` 会进入 `user_message` 的 `metadata` 字段）。
   - 客户端渲染适配（保证我们 App 界面干净）：
     - Flutter reducer 在渲染 `user_message` item 前检查 `item.metadata['gateway_event']`：
       - 命中 `'recovery_feedback'` 时**不画成普通人类用户发言气泡**，而是渲染为一条居左低权重的**系统运行时提示卡**（样式对齐官方 `notice` / `system` 行：小盾牌/齿轮图标 + 标题「运行时自愈反馈 · 第 1/2 次」+ 一行摘要 + chevron，默认**折叠**不展开，点开看格式化后的错误事实与建议）。这也符合我们「所有过程信息具备不展开模式」和「不把 Gateway 噪音伪装成用户发言」的要求。
     - 若用户在未改造的官方 Web 浏览器里打开同一会话，它会显示为一段带 `<system-reminder>` 标签的文本块 —— 文本开头明确写了「Runtime feedback from the remote session relay (not a message typed by the user)」，人类一眼能理解这不是某同事打字发的，不会造成误解。

### 18.5 防死循环与多人安全门禁（比模板本身更重要）

所有主动恢复（`:continue` 或自定义恢复 prompt）在入队前必须通过下面 6 道闸（Go `autoHealer.canTrigger(err, sessionSnapshot)` 集中实现，全部可单元测试）：

1. 意图闸（用户停止绝对优先）：监听上游 `Interrupt` 状态与 `turn.outcome == 'interrupted'`。一旦用户手动停止，标记该会话 `user_halted = true`（直到用户或同事手动发出新 prompt 才清除）。`user_halted == true` 时**任何自动恢复一律拒绝执行**。
2. 预算闸（每次成功 turn 重置）：
   - 维护 `consecutive_auto_recoveries`（自上次 `turn.outcome == 'completed'` 以来的 Gateway 自动恢复次数）。
   - 默认上限 **`max_auto_recoveries = 2`**。第 1、2 次可自动执行；达到 2 次后熔断本会话自动恢复（进入冷却直至出现一次 `completed` 或用户手动操作），向所有在线客户端推送卡片「自动恢复已达上限（2 次），已暂停防止循环」并给出「再试一次」手动按钮。用户点「再试一次」视为人工授权单次恢复（`gateway_origin = 'user_manual'`，不计入自动预算但同样要求间隔）。
3. 去重闸：计算 `signature = sha256(Layer + NumericCode + 归一化Message)`（归一化时去掉时间戳和随机数字 ID）。同一 `(session_id, signature)` 在 **120 秒**内只允许注入一次；相同持续错误再来时只更新本地诊断状态，不再往模型上下文里塞重复内容。
4. 时间间隔闸：同一会话两次主动恢复之间最小间隔 **10 秒**（配合 `PostToolBatch` 的 5s 窗口，防状态还没落稳又发一次）。
5. 状态闸：执行前实时查 `loop` 状态（上游 `agent` 帧缓存或 `GET /sessions/{id}`）：若 `compacting == true` 或 `pending_compaction != null` 或 `session_access.writable == false`（跨进程被锁）→ 不主动 `:continue`（上游也会拒绝），自定义消息降级为 `delivery: 'queue'` 或转入通道 A 等待锁释放。
6. 错误类型白名单闸：显式拒绝自动恢复的码集合：`40110/40111/40112`（鉴权）、`40113/40413`（模型未配置/不存在）、配额不足 401/403、用户权限拒绝（ACL `403`）、纯 Gateway 内部参数错误。上下文超长错误绝不直接 `:continue`，只走「先 `:compact` → 成功后再按预算续跑」的组合流程（且 compact 失败 `40910` 则立即停手交给人）。

### 18.6 给 LLM 的合成错误信息模板（精炼、准确、可直接执行）

模板设计要求：用清晰的 `<system-reminder>` 包裹；首行明确声明**这不是用户手打的指令**（防模型把它当成新需求改变原目标）；字段化写清来源层、阶段、副作用状态、错误码与行动指引；全文控制在 **150–300 tokens** 左右（省上下文，模型读得快）。

**模板 1：宿主进程重启/会话恢复后状态不确定（默认走通道 B-2 或 SessionStart `additionalContext`）**
```text
<system-reminder>
Runtime environment notice from the remote session relay (system-generated, NOT typed by the user):
- source_layer: gateway_relay / local_cli_host (files and commands run locally on the host; remote messaging and session relay pass through the gateway)
- event: host_cli_restarted_and_session_restored
- outcome_state: unknown_may_have_side_effects
- detail: The local CLI server process restarted and this session was restored. Any command or file operation that was in-flight at restart time may have partially completed, and previously running non-detached child processes may no longer be running.
- guidance: Before continuing the interrupted task, verify current state using READ-ONLY checks first (read target files, check git status, check whether expected processes or ports exist). Do not blindly re-run non-idempotent commands (writes, pushes, installs, deletes). Continue only the steps confirmed incomplete.
- safety: Do not kill, signal, or restart local CLI or gateway processes yourself, and do not bypass approval prompts.
</system-reminder>
```

**模板 2：上下文/消息中的附件在中继或存储侧失效（模型看不到图，防止幻觉）**
```text
<system-reminder>
Runtime environment notice from the remote session relay (system-generated, NOT typed by the user):
- source_layer: gateway_relay (attachment bridge)
- phase: attachment_materialization
- outcome_state: no_side_effects
- code: ATTACHMENT_UNAVAILABLE_AFTER_RETRY (upstream 41003 / FILE_EXPIRED)
- detail: Attachment "<文件名>" referenced in recent context could not be loaded or refreshed by the relay bridge. Its visual/file contents are NOT available to you right now.
- guidance: Do NOT claim to have seen or analyzed this attachment and do not guess its contents. Continue any work that does not depend on it, or briefly ask the user to re-attach it. Do not repeatedly reference the expired file id.
- safety: Do not kill or restart local CLI or gateway processes yourself.
</system-reminder>
```

**模板 3：后台工具执行期间的 Gateway 桥接告警（适合通道 A 捎带，`additionalContext` 片段）**
```text
Relay environment update (from remote gateway, not a user instruction): network between the remote client and the gateway was interrupted for ~35s and has recovered. Your local execution on the host was not affected, but any remote user approval that expired during this window will need to be re-requested through normal permission flow. Outcome state for local tool calls: unchanged.
```

**背景告知（告知 Gateway 存在的正确粒度）**：
- 不需要每条消息都贴架构背景。在上述错误模板首次出现或 `SessionStart`（开启配置时）附带一段 **2 行、约 40 tokens** 的背景说明即可：
  `You are running behind a remote control relay (Kimi Bridge Gateway): tools execute on this host, while user prompts, attachments and permission responses may be relayed remotely. Errors tagged source_layer=gateway_relay originate from that relay, not from your code.`
  这样模型既清楚知道有 Gateway 这一层、能在出错时正确归因，又不会把上下文塞满基础设施说明。

### 18.7 接口与管理配置（纳入 OpenAPI 与管理页）

- 会话级开关与策略（存 Gateway `project_meta` / `session_settings` 表，项目 `owner` 或系统 `admin` 可改）：
  - `auto_recovery_enabled`（默认 `true`）：是否允许通道 B 主动恢复。
  - `max_auto_recoveries`（默认 `2`，可调 0–5）：连续自动恢复上限。
  - `restart_auto_continue`（默认 `false`，保守）：宿主 CLI 重启恢复后是否不经人工确认直接自动续跑。默认 `false` 时重启后 App 弹出「是否继续任务」卡（用户点确认后注入模板 1 执行）。
- Gateway 配置项：
  - `auto_heal.install_hooks`（默认 `true`）：自动安装受管 Hook 实现通道 A；若用户环境禁用了 Hook 或不喜欢改 `config.toml`，关掉后通道 A 自动降级（需要注入时只在会话 `idle` 走通道 B-2 自定义消息，绝不强改配置）。
  - `auto_heal.hook_internal_port`（默认仅绑 `127.0.0.1` 随机可用端口或由主服务同端口路径隔离加 secret 校验，简化部署推荐直接复用主监听端口下的 `/internal/hooks/event` 路径 + 强制 secret Header，不额外开公网可达的新端口！若主端口暴露公网，`/internal/*` 路径也强制校验 `hook_secret` 且拒绝非回环来源 IP 直连内部接口（反代后校验 `X-Forwarded-For` 不可信，仅认直连 RemoteAddr 或单独绑 loopback 内网监听端口 —— **更安全稳妥的做法：内部 hook 回调单独开一个仅绑 `127.0.0.1` 的临时回环监听端口**，从架构上保证公网根本摸不到内部注入接口！采纳独立 loopback 监听端口）。
- 新增管理 API（`admin` 或会话 `owner` 可查看/操作）：
  - `GET /api/v1/sessions/{sid}/recovery-state`：返回当前自动恢复预算已用次数、是否熔断、`user_halted` 状态、排队中的 `pending_context_notes` 条数与最近 5 次恢复历史。
  - `POST /api/v1/sessions/{sid}/recovery:trigger`：手动触发一次恢复（body `{instruction?: string, mode: 'continue' | 'explain_and_continue'}`，对应用户点「让模型带着错误信息继续排查」按钮）。
  - `POST /api/v1/sessions/{sid}/recovery:reset`：重置自动恢复预算与熔断。

### 18.8 测试与验收（补充进测试体系）

1. Hook 配置保护测试：在含复杂中文注释与已有 `[[hooks]]` 规则的 `config.toml` 上连续执行 `install-hooks` → `install-hooks` → `uninstall-hooks` → 断言幂等（重复安装不重复块）、卸载后原有注释与其他 hook 字节级保留、注入配置合法 TOML 且仅含允许的 4 个键。
2. Hook Fail-Open 测试：杀掉 Gateway 进程后触发 `PostToolBatch`/`UserPromptSubmit`/`SessionStart` → 断言 `kimi-gateway hook-relay` 在 **≤1s** 内以 exit code 0 静默退出、无任何 stdout 输出，Kimi CLI 主流程零延迟感知不到故障。
3. `additionalContext` 无气泡注入测试：启动真实 `kimi web` 带受管 hooks，向 `pending_context_notes` 放入测试提醒，跑一轮对话触发 `PostToolBatch` → 断言：① `GET .../context/summary` 的 `reminder` 组 token 数增加且 `/context/items` 里能看到该 reminder 文本（模型上下文确实收到了）；② `GET .../turns` 的 items 里**没有出现 `user_message` 类型的假气泡**。
4. 用户停止优先测试：会话在跑时用户点停止（产生 `interrupted`），随后模拟 `StopFailure` 或投递错误事件 → 断言 30s 内及直到下次用户主动发消息前，Gateway **0 次**自动调用 `:continue` 或发送恢复 prompt。
5. 防死循环熔断测试：Mock 模型连续返回 503 失败 → 验证 Gateway 第一次、第二次自动恢复，第三次起进入熔断只发 App 提示不再自动发请求；随后 mock 一轮成功 `completed` → 断言预算计数自动清零恢复。
6. 副作用保护模板测试：模拟超时发生在工具执行之后（人为构造 `outcome_state=unknown_may_have_side_effects`），断言发给模型的文本包含只读核查指令且不含任何 Gateway token/密钥/内部管理端口字符串（自动正则扫描防泄密）。


---

## 19. Gateway 数据库层设计：ORM 选型与可换库架构

用户提问：「关于 Gateway 上的数据库交互，考虑使用 ORM 库吗？这样未来也预留了用户更换数据库的需求，你觉得呢？」

**我的态度：同意预留换库能力，也值得引入 ORM —— 但不能只靠一个 ORM 就觉得「换库自由」了。** 换数据库真正难的地方，一半在 SQL 语法差异（ORM 能解决大部分），另一半在 **列类型差异、事务与并发模型差异、迁移 DDL 管理，以及第三方库（River）自带的表**。因此本方案采用 **「Repository Store 接口隔离 + SQL-first ORM（`uptrace/bun`）+ 按方言显式 SQL 迁移 + River 驱动同步切换」** 的组合，而不是盲目全 ORM 化。

### 19.1 四个候选方案对比与最终选择

| 方案 | 换数据库便利度（SQLite ↔ PostgreSQL） | 纯 Go 无 CGO 支持 | 类型安全 / 性能 | 隐式黑盒与维护成本 | 结论 |
| --- | --- | --- | --- | --- | --- |
| **纯 `sqlc`（最初方案）** | **偏弱**：`sqlc` 切换 `engine: sqlite` 与 `engine: postgresql` 需要分别维护两套 SQL 查询文件并生成两套代码，带方言特性的查询（如 UPSERT、JSON 操作、时间过滤）要各写一遍，业务层得写两套适配或大量分支 | 好（配 `modernc.org/sqlite`） | 极高（编译期生成固定 SQL，零反射） | 无 ORM 魔法，但多一套 SQL 文件维护 | 不选作主线：与「用户改配置就换库」的目标不够贴合 |
| **GORM（`gorm.io/gorm`）** | 强（内置 dialector 方言切换、`clause.OnConflict` 自动处理 UPSERT 差异） | 默认 SQLite 驱动是 CGO `mattn/go-sqlite3`，需额外选 `glebarez/sqlite` 才纯 Go | 运行时反射构造 SQL，回调链较多 | 魔数较多：软删除（`DeletedAt`）自动注入条件、隐式 Preload/N+1、`AutoMigrate` 生产变更表结构风险大、关联操作可能隐式执行多条 SQL | 不作为首选：并发状态表和日志流水表较多，不希望有隐藏的查询副作用 |
| **Ent（`entgo.io/ent`）** | 强（Schema-as-code，同一套 entity 定义生成方言无关查询） | 好（可接 `modernc.org/sqlite`） | 高（代码生成类型安全查询构造器，无运行时拼 SQL 反射） | 学习成本与生成代码量较大；遇到复杂自定义 join/统计或 JSON 字段操作时常需退回手写 `predicate`；对 `[]byte` 原始事件 BLOB 大表较繁琐 | 可行备选，但本方案自定义 SQL/事务与 River 配合较多，Bun 更直接 |
| **Bun（`github.com/uptrace/bun`）—— 选定** | **强（官方多数据库方言层）**：`sqlitedialect` / `pgdialect` / `mysqldialect`，同一套查询代码和模型结构体跨库使用；底层基于标准 `database/sql` | **好**：`driver/sqliteshim` 在非 CGO 构建下自动走 `modernc.org/sqlite`，`CGO_ENABLED=0` 静态单二进制不变 | **高（SQL-first）**：链式 API 拼出的 SQL 直观可见，复杂处可随时用 `NewRaw` 写原生参数化 SQL，性能接近手写 SQL | 无 ActiveRecord 保存副作用、无强制软删除魔法（软删除只在我们显式写 `WHERE archived_at IS NULL` 时发生）；事务 `RunInTx` 暴露原生 `*sql.Tx` 便于与 River 共用同一事务 | **选用作主线** |

补充说明为什么 Bun 和 River 配合特别好：Bun 和 River 都是建立在标准库 **`database/sql`**（`*sql.DB` 与 `*sql.Tx`）之上的，二者可以直接共享同一个连接池和同一个数据库事务（§19.4 给出代码），不需要像某些自带连接池/ORM 托管运行的库那样互相隔离两套数据库连接。

### 19.2 分层边界：ORM 放在哪里，不放在哪里

坚决执行一条纪律：**业务包（`internal/hub`、`internal/locks`、`internal/collab`、`internal/auth` 等）不允许直接持有 `*bun.DB` 或拼 SQL**。

- 外层定义接口（`internal/store/`）：
  - 按领域拆小接口：`UserStore`、`DeviceStore`、`ACLStore`（项目/会话 ACL）、`ProjectMetaStore`（含软归档标记）、`DraftStore`（草稿房间快照与增量日志、`context_notes`）、`OutboxStore`（`outbox_prompts` 业务状态表）、`SyncJournalStore`（`event_journal` 游标与裁剪）、`AuditStore` / `GovernanceEventStore`、`SupervisorStore`（`supervisor_state`）、`SideChatStore`、`UserPrefsStore`。
  - 统一事务入口接口：`WithTx(ctx context.Context, fn func(ctx context.Context, tx TxContext) error) error`（`TxContext` 接口内提供各子 Store 的事务版本访问方法）。
- 实现层（`internal/store/bunstore/`）：唯一允许 import `github.com/uptrace/bun` 的包，内部用 Bun 查询构造器或 `tx.NewRaw` 实现上述接口。
- 换库对外透明：上层业务只依赖 `store.*` 接口。即使未来要换到非关系型存储（虽然不在计划内），也只需新增一套 `bunstore` 同级的实现包，业务代码一行不改。

#### ORM 使用范围 vs 显式保留原生处理的 4 类情况

1. 用 Bun ORM 查询构造器的场景（约 85% 的数据库操作）：
   用户/设备/令牌、ACL 增删查、项目元数据与软归档标记、`draft_docs` 与 `draft_updates` 读写、`context_notes` 队列弹出、`outbox_prompts` 状态更新、审计与治理事件分页查询、侧聊与用户偏好表。用 `NewSelect`/`NewInsert`/`NewUpdate`/`NewDelete` + `Where` 条件组装，清晰类型安全。
2. 绝不用业务 ORM 碰的表：**River 异步队列自身的表**
   - River 的表结构由 River 官方迁移工具和自己的 `riverdriver`（SQLite 用 `riversqlite`，Postgres 与 Bun 共用时用 `riverdatabasesql`）管理，绝不能写成 Bun model 去 `NewSelect().Model(...)` 手动改 River 的状态字段（River 内部对 job 状态的并发 lease/claim 有精细状态机，手动 UPDATE 它的表会破坏队列正确性！）。和 River 的交互**只通过 `riverClient` API 与 `riverClient.InsertTx`**。
3. 数据库维护与方言专有语句：用 `db.ExecContext` / `tx.ExecContext` 原生执行：
   - SQLite 的 PRAGMA（`journal_mode`、`busy_timeout`、`synchronous`、`foreign_keys`、`wal_checkpoint`、`PRAGMA optimize`），Postgres 下的 `ANALYZE` / 连接参数设置。
   - `event_journal` 等日志大表的批量裁剪（如 `DELETE ... WHERE id IN (SELECT ... LIMIT 500)` 分批删，避免单事务锁住全表）。
   - 这类按方言有差异的语句收在各自 `bunstore` 的方言分支文件里（用文件名或 `switch db.Driver() == dialect.SQLite` 显式分支，不走 GOOS 后缀文件名规则）。
4. 生产环境不用 ORM 自动建表/自动改表：
   - 明确禁止在服务启动时调用 `CreateTable`（Bun 的自动建表）或用 GORM 式 `AutoMigrate` 直接改线上结构。生产只跑**版本化 SQL 迁移**（见 §19.5），保证每次表结构变更都是经过审查的显式 DDL。

### 19.3 连接与方言初始化（纯 Go 零 CGO + 按库配置连接池）

配置结构（YAML 配置 `database` 节）：
```yaml
database:
  driver: "sqlite"          # sqlite（默认，零外部依赖） | postgres（团队集中部署）
  dsn: ""                   # sqlite 留空默认 ~/.kimi-gateway/gateway.db；postgres 填 postgres://user:pass@host:5432/dbname
  max_open_conns: 0         # 0 = 按驱动取安全默认值
  max_idle_conns: 4
  slow_query_ms: 200        # 超过 200ms 的 SQL 自动打 Warn 日志（带脱敏 SQL 与耗时）
```

初始化代码（官方驱动常量与 Connector 写法，可直接编译）：
```go
package bunstore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // 注册标准 database/sql 的 "pgx" 驱动，与 Bun 和 riverdatabasesql 共用
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
	"github.com/riverqueue/river/riverdriver/riversqlite"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
	"github.com/uptrace/bun/dialect/sqlitedialect"
	"github.com/uptrace/bun/driver/sqliteshim"
)

type DatabaseConfig struct {
	Driver       string // "sqlite" | "postgres"
	DSN          string
	MaxOpenConns int
	MaxIdleConns int
}

type StoreHandles struct {
	BunDB        *bun.DB
	SQLDB        *sql.DB
	ListenerPool *pgxpool.Pool // 仅 Postgres 非 nil，用于 LISTEN/NOTIFY
	River        *river.Client[*sql.Tx]
}

// OpenStore 同时初始化 Bun 与 River，并保证二者底层类型统一为 *sql.DB / *sql.Tx。
// 返回的 handles.River 尚未 Start；调用方在迁移完成后通过 handles.River.Start(ctx) 启动。
func OpenStore(ctx context.Context, cfg DatabaseConfig, workers *river.Workers) (*StoreHandles, error) {
	queues := map[string]river.QueueConfig{
		"prompt_delivery": {MaxWorkers: 32},
		"attachment":      {MaxWorkers: 8},
		"session_ops":     {MaxWorkers: 8},
		"maintenance":     {MaxWorkers: 2},
	}

	switch cfg.Driver {
	case "sqlite", "":
		base := cfg.DSN
		if !strings.HasPrefix(base, "file:") {
			base = "file:" + base
		}
		sep := "?"
		if strings.Contains(base, "?") {
			sep = "&"
		}
		fullDSN := base + sep + "_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate"
		sqldb, err := sql.Open(sqliteshim.ShimName, fullDSN)
		if err != nil {
			return nil, err
		}
		// SQLite 单写者：与 River 共用同一个连接池，限制连接为 1 避免 SQLITE_BUSY，事务必须短促
		sqldb.SetMaxOpenConns(1)
		sqldb.SetMaxIdleConns(1)
		riverClient, err := river.NewClient(riversqlite.New(sqldb), &river.Config{
			Queues: queues, Workers: workers, SoftStopTimeout: 10 * time.Second,
		})
		if err != nil {
			_ = sqldb.Close()
			return nil, err
		}
		return &StoreHandles{
			BunDB: bun.NewDB(sqldb, sqlitedialect.New()), SQLDB: sqldb, River: riverClient,
		}, nil

	case "postgres":
		sqldb, err := sql.Open("pgx", cfg.DSN) // pgx stdlib *sql.DB
		if err != nil {
			return nil, err
		}
		maxOpen := cfg.MaxOpenConns
		if maxOpen <= 0 {
			maxOpen = 20
		}
		sqldb.SetMaxOpenConns(maxOpen)
		if cfg.MaxIdleConns > 0 {
			sqldb.SetMaxIdleConns(cfg.MaxIdleConns)
		}
		sqldb.SetConnMaxLifetime(30 * time.Minute)

		// 按 River 官方 Bun 集成文档：单独建一个 pgxpool 仅用于 LISTEN/NOTIFY
		listenerPool, err := pgxpool.New(ctx, cfg.DSN)
		if err != nil {
			_ = sqldb.Close()
			return nil, err
		}
		driver := riverdatabasesql.NewWithPgxListener(sqldb, listenerPool)
		riverClient, err := river.NewClient(driver, &river.Config{
			Queues: queues, Workers: workers, SoftStopTimeout: 10 * time.Second,
		})
		if err != nil {
			listenerPool.Close()
			_ = sqldb.Close()
			return nil, err
		}
		return &StoreHandles{
			BunDB: bun.NewDB(sqldb, pgdialect.New()), SQLDB: sqldb, ListenerPool: listenerPool, River: riverClient,
		}, nil
	}
	return nil, fmt.Errorf("unsupported database driver %q", cfg.Driver)
}
```
说明（已按 River 官方《Using with Bun》文档对齐）：
- `s.riverClient`（`handles.River`）在 SQLite 和 PostgreSQL 两种模式下**类型都是 `*river.Client[*sql.Tx]`**，底层 `InsertTx` 统一接受 `*sql.Tx`（Postgres 特意选 `riverdatabasesql` 而非 `riverpgxv5`，就是为了避开 `pgx.Tx` 类型分叉）。Postgres 的 `listenerPool` 仅用于 `LISTEN/NOTIFY` 加速取任务，所有 SQL 与事务仍走 `sqldb`；`StoreHandles` 的持有者在关闭服务时负责依次 `River.Stop` → `ListenerPool.Close()` → `SQLDB.Close()`。
- SQLite 默认 DSN 由配置层在为空时填好默认路径后传入。若后续读多写少的纯查询出现排队，可额外为业务 `NewSelect` 建一个指向同一 SQLite 文件的多连接只读池 `dbRead`（`SetMaxOpenConns(8)`），但 **Bun 写事务与 River Client 必须继续使用同一个 `dbWrite`**。

慢查询与指标 Hook：实现 `bun.QueryHook`（`BeforeQuery` 把 `time.Now()` 塞进 `context.WithValue`，`AfterQuery` 算耗时并调 `slog` + Prometheus 直方图 `gateway_db_query_duration_seconds{dialect,operation}`），**日志里只记录操作名和耗时，不打印 `query` 的完整参数值**（防止草稿文本、密码哈希、token 等内容泄露进数据库慢查询日志）。

### 19.4 跨库 Schema 类型纪律与事务性 Outbox 代码示例

ORM 能翻译查询语法，但**翻译不了建表列类型和业务事务假设**。所以立以下 6 条跨库类型纪律（写进 `store` 编码规范，code review 强制检查）：

| 数据类别 | 统一 Go 字段类型 | SQLite 建表列类型（`migrations/sqlite`） | PostgreSQL 建表列类型（`migrations/postgres`） | 说明 |
| --- | --- | --- | --- | --- |
| 主键 / 业务 ID | `string`（ULID 26 字符） | `TEXT PRIMARY KEY` | `TEXT PRIMARY KEY` | 不用自增 `AUTOINCREMENT`/`SERIAL`，避免跨库迁移后序列冲突，分布式多实例插入也不冲突 |
| 时间戳 | `int64`（Unix **毫秒**） | `INTEGER NOT NULL` | `BIGINT NOT NULL` | 不依赖 `DATETIME`/`TIMESTAMPTZ` 的时区与字符串格式解析差异，跨库行为 100% 一致；Go 侧提供 `msToTime`/`timeToMs` 两个纯函数转换 |
| 布尔值 | `bool` | `BOOLEAN NOT NULL DEFAULT 0`（SQLite 数值亲和存 0/1） | `BOOLEAN NOT NULL DEFAULT false` | 两边都用布尔语义，避免把 `"true"` 字符串当布尔存 |
| JSON 元数据/配置 | 自定义类型 `type JSONMap map[string]any`（实现 `Value()`/`Scan()`） | `TEXT`（存 JSON 文本） | `JSONB` | `Scan` 接收 `[]byte` 或 `string` 统一 `json.Unmarshal`；**`Value` 统一返回 `string`**（返回 `string` 在 SQLite TEXT 与 Postgres JSONB 均可正确按文本绑定；若返回 `[]byte` 在部分 Postgres 驱动下会被当成 `BYTEA` 参数导致写 `JSONB` 报类型错误！） |
| 二进制快照（Yjs 状态/update） | `[]byte` | `BLOB` | `BYTEA` | 直接用数据库原生大二进制类型，不转 base64 存 TEXT（省 33% 空间和 CPU） |
| 可空字段 | 指针（如 `*int64`、`*string`） | `INTEGER`/`TEXT`（不带 `NOT NULL`） | `BIGINT`/`TEXT`（不带 `NOT NULL`） | 不用 `sql.NullString` 到处传，领域模型清晰 |

Bun 模型与自定义 JSON 类型示例：
```go
type JSONMap map[string]any

func (j JSONMap) Value() (driver.Value, error) {
    if j == nil { return "{}", nil }
    b, err := json.Marshal(j)
    return string(b), err
}
func (j *JSONMap) Scan(src any) error {
    if src == nil { *j = JSONMap{}; return nil }
    var b []byte
    switch v := src.(type) {
    case []byte: b = v
    case string: b = []byte(v)
    default: return fmt.Errorf("unsupported JSON scan type %T", src)
    }
    if len(b) == 0 { *j = JSONMap{}; return nil }
    return json.Unmarshal(b, j)
}

type DraftUpdateModel struct {
    bun.BaseModel `bun:"table:draft_updates,alias:du"`
    ID            string `bun:"id,pk"`           // ULID
    RoomKey       string `bun:"room_key,notnull"` // 带索引 room_key + seq
    Seq           int64  `bun:"seq,notnull"`
    UpdateData    []byte `bun:"update_data,notnull"`
    CreatedAtMs   int64  `bun:"created_at_ms,notnull"`
}
```

与 River 共用同一个事务的「事务性 Outbox」标准写法（实现 §17.4 原子投递的关键代码）：
```go
// WithTx 在内部开启事务（SQLite 写池 1 连接自动串行化；Postgres 多连接并发事务）
err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
    // 1. 用 Bun 事务写入业务表（bun.Tx 内嵌 *sql.Tx，通过 tx.Tx 暴露标准 *sql.Tx）
    if _, err := tx.NewInsert().Model(&outboxRow).Exec(ctx); err != nil {
        return err
    }
    // 2. 在同一个 *sql.Tx 里插入 River 持久任务（bun.Tx 底层的 *sql.Tx 直接传给 River）
    _, err := s.riverClient.InsertTx(ctx, tx.Tx, PromptDeliveryArgs{PromptID: p.PromptID}, &river.InsertOpts{
        Queue:      "prompt_delivery",
        MaxAttempts: 5,
        UniqueOpts: river.UniqueOpts{ByArgs: true, ByState: ActiveUniqueStates}, // ActiveUniqueStates 定义见 §22.17(E)，排除 completed
    })
    return err
})
```
验证要点（与 River 官方 Bun 文档一致，官方示例也是用 `tx, err := bunDB.BeginTx(ctx, &sql.TxOptions{})` 拿 `tx.Tx` 调 `InsertTx`）：`bun.Tx` 内嵌了 `*sql.Tx`（字段名 `Tx`），且 `s.riverClient` 类型为 `*river.Client[*sql.Tx]`（由上面的 `OpenStore` 保证），传给 `riverClient.InsertTx(ctx, tx.Tx, ...)` 后与 Bun 的 `tx.NewInsert()` 处于**同一个物理数据库事务**中，保证草稿/outbox 业务表写入与 River 任务入队原子提交、原子回滚。

> **单连接池自死锁铁律（SQLite `SetMaxOpenConns(1)` 下极重要，第二轮审计新增）**：在任何 `RunInTx` / `WithTx` 事务闭包内，**只允许调用 `tx` 上的方法（`tx.NewInsert/...`）和接受事务参数的 River 方法（`InsertTx(ctx, tx.Tx, ...)` / `InsertManyTx`）**。严禁在闭包内调用 `s.db` 的非事务查询、`dbRead` 做 read-your-writes 读取，或非 Tx 版 `riverClient` 方法（如 `riverClient.JobList`、`riverClient.Insert`）—— 非事务方法会向只有 1 个连接的 `dbWrite` 池请求新连接，而此时唯一连接正被当前未提交事务占用，会**永久阻塞自死锁**！所有需要的上下文数据必须在进入事务前读取好，事务内只做纯 SQL 写入。

### 19.5 事务与并发模型的跨库隔离（换库最容易踩的隐形坑）

SQL 语法一致不代表并发行为一致：
- **SQLite**：单文件单写者，我们之前定的 `SetMaxOpenConns(1)` 写池 + `_txlock=immediate` 是为了避免 `SQLITE_BUSY`。事务必须极短（毫秒级），严禁在事务里做网络 I/O。
- **PostgreSQL**：多连接 MVCC 行级锁，并发写吞吐高得多，但可能出现**序列化冲突（SQLSTATE `40001`）** 或死锁检测回滚（`40P01`）。

统一通过 `internal/store` 的 `WithTx` 处理差异：
- SQLite 实现：直接单事务执行，靠单连接写池与短事务纪律避免锁冲突（禁止业务在 `WithTx` 闭包里发 HTTP —— 这一条纪律在两种库下都一样强制）。
- PostgreSQL 实现：事务闭包失败返回错误且错误码为 `40001`（`serialization_failure`）或 `40P01`（`deadlock_detected`）时，**自动把事务闭包整体重试最多 3 次**（带 10ms/30ms/80ms + jitter 退避）—— 因为业务规范本来就要求闭包内不做外部网络/文件副作用（幂等纯 DB 读写），所以重试事务闭包是完全安全的！
- 行锁写法差异：`SELECT ... FOR UPDATE SKIP LOCKED` 只在个别并发争抢场景需要（我们的持久任务争抢已由 River 内部自己处理，业务表大量用乐观版本号 `WHERE version = ?` CAS 更新 —— `RowsAffected() == 0` 即冲突，**乐观 CAS 在 SQLite 和 Postgres 上行为完全一致**，优先用乐观锁而不是悲观行锁，天然跨库且性能最好）。

### 19.6 迁移管理与「未来换库」的数据搬迁工具

1. 迁移机制（显式、版本化、按方言分目录）：
   - 目录结构：
     ```
     gateway/internal/store/migrations/
       sqlite/    (0001_init.up.sql, 0002_add_side_chats.up.sql, ...)
       postgres/  (0001_init.up.sql, 0002_add_side_chats.up.sql, ...)
     ```
   - 迁移执行统一用 **`bun/migrate` 的 `Discover(embed.FS)` 加载纯 SQL 文件**（**第二轮实测纠正：不要用 `MustRegister`** —— Bun 在普通 `main.go` 文件名里调用 `MustRegister` 会因 `unsupported migration name format` 直接 panic；而 `Discover` 直接从 `embed.FS` 加载 `.up.sql`/`.down.sql`，已在本机 `bun v1.3.0` 真实跑通）：
     - SQL 文件命名必须满足 Bun 的正则 `^(\d{1,14})_([0-9a-z_\-]+)\.`，例如每个版本放**一对文件**：`migrations/sqlite/0001_init.up.sql` 与 `migrations/sqlite/0001_init.down.sql`（`postgres` 目录同理）。每个 `.up.sql` 文件内容就是纯 SQL 语句（可含多句），无需在 SQL 文件里写特殊分隔注释。
     - 加载与执行代码（已实测通过）：
       ```go
       //go:embed migrations/sqlite/*.sql migrations/postgres/*.sql
       var migrationFS embed.FS

       func loadMigrations(driverName string) (*migrate.Migrations, error) {
           sub, err := fs.Sub(migrationFS, "migrations/"+driverName) // driverName: "sqlite" 或 "postgres"
           if err != nil { return nil, err }
           migs := migrate.NewMigrations()
           if err := migs.Discover(sub); err != nil { return nil, err }
           return migs, nil
       }

       func runMigrations(ctx context.Context, db *bun.DB, driverName string) error {
           migs, err := loadMigrations(driverName)
           if err != nil { return err }
           migrator := migrate.NewMigrator(db, migs)
           if err := migrator.Init(ctx); err != nil { return err }
           if err := migrator.Lock(ctx); err != nil { return err }
           defer migrator.Unlock(context.Background())
           _, err = migrator.Migrate(ctx)
           return err
       }
       ```
     - 启动顺序：**先执行 River 自己的迁移（`rivermigrate` `DirectionUp`），再执行 Bun 业务迁移（`runMigrations`），两者都成功后**才启动 `riverClient.Start(ctx)` 接流量。
   - 迁移失败处理：启动时发现迁移失败，**拒绝启动并写清楚失败原因和备份恢复提示**（外部 systemd 看门狗不要无限秒级拉起一个因 schema 不兼容失败的 Gateway，外层 unit 本身已有 `StartLimitBurst` 保护）。升级前提供 `kimi-gateway db-backup` 先对 SQLite 执行 `VACUUM INTO '<path>'`（在线安全一致性备份）或 Postgres `pg_dump` 生成快照再升级。
2. 换数据库（SQLite → PostgreSQL）的数据搬迁流程（让用户「换库」真的能迁数据，而不是只换了个空库）：
   - 提供 CLI：`kimi-gateway db-migrate --to postgres://...`（停服维护窗口执行，要求目标 Postgres 库为空或已初始化空 schema）：
     1. 把当前 Gateway 切换到维护模式（或提示先 `systemctl stop kimi-gateway` 保证无新写入）。
     2. 对目标 Postgres 库执行全套 `migrations/postgres` 建表（River 自己的表在新库里用程序内嵌 `rivermigrate` 对 Postgres 初始化干净的新队列表，**绝不直接搬旧库 River 内部运行中间态表**）。
     3. 按固定依赖顺序从 SQLite 读出业务表（`users` → `devices` → `auth_tokens` → `project_meta` → `project_acl` → `session_acl` → `project_view/user_preferences` → `draft_docs` → `draft_updates` → `side_chats` → `user_preferences` → `context_notes` → `governance_events`/`audit_logs` 等）分批 `NewInsert().Model(&rows).Exec(ctx)` 写入 Postgres（每批 200 行一个事务）。
     4. **outbox 与 River 任务的衔接（关键技巧）**：扫描旧 SQLite `outbox_prompts` 里所有未终态（`pending`/`retrying`）的投递记录，在目标 Postgres 里写入这些 `outbox_prompts` 行，并对每一条通过新库的 `riverClient`（已连 Postgres 驱动 `riverdatabasesql`）调 `riverClient.Insert`（带 `UniqueOpts` 去重）重新创建投递任务 —— **未发出的消息在换库后由新库的 River 自动接着投递，已完成的旧任务直接丢弃不带过去**。
     5. 校验两边各表行数一致（打印每张表 `sqlite_count` vs `pg_count` 校验报告）后，用户把配置文件 `database.driver: postgres` 和 `dsn` 改好启动即可。原 SQLite 文件保留不删，作为回滚备份。

### 19.7 换库目标的合理边界与测试矩阵

- 承诺范围清晰化：
  - **首版默认并全面验证**：SQLite（`modernc.org/sqlite` 纯 Go，零依赖单机）。
  - **预留并纳入 CI 持续验证换库**：**PostgreSQL 14+**（用户场景若未来做成多团队集中部署、单 Gateway 服务几十上百并发用户，PostgreSQL 是最合适的目标；River 在 Postgres 上也是最成熟稳定的一等公民）。有了 CI 双跑，「预留换库」就是真实可交付的承诺，不是一句空话。
  - **不首版承诺**：MySQL/MariaDB（方言层 Bun 虽支持，但 MySQL 的 `TEXT` 主键索引长度、`JSON` 默认值限制、`RETURNING` 支持差异需要单独做一轮迁移 DDL 适配）。接口层设计不排斥未来加 MySQL，但首版不列入验收范围。
- CI 双数据库契约测试（强制门禁）：
  - 写一套与实现无关的 Store 契约测试包 `internal/store/storetest`：`RunSuite(t, factory func(t *testing.T) store.Store)`，覆盖所有 Store 接口方法：CRUD、复合键隔离、乐观版本 CAS 冲突、JSONMap 读写往返（含中文/嵌套数组）、`int64` 时间戳边界、事务原子回滚（在 `WithTx` 中途返回 error 断言业务表与 River 任务都没落库）、`draft_updates` 顺序与裁剪、并发 50 协程读写压力测试。
  - CI 跑两组环境执行同一套件：
    - Job 1：`sqlite`（`CGO_ENABLED=0 go test -race ./internal/store/...`）；
    - Job 2：`postgres`（GitHub Actions / 本地 docker compose 起 `postgres:16-alpine` service 容器，`go test -race` 并单独跑一遍 River `riverdatabasesql`（Postgres 下与 Bun 共用时）的 `PromptDelivery` 集成测试验证 Postgres 版 River 行为一致）。
  - 凡是只在某一个数据库上过不了的 SQL（比如误用了 SQLite 专有函数），这套 CI 在合并前直接红灯拦截，保证「换库能力」永不腐化。


---

## 20. 从 Pi 架构体系中吸收的顶层设计与实现规范（含架构级修订）

用户授权「大的架构跳转也可以，反正还没动手」。为此我们把 Pi 仓库（`reference/pi`，commit `d5c6ac0`，2026-12-28）的 `how-pi-works.md`、`session-format.md`、`message-types.md`、`compaction.md`、`rpc.md`、`rpc-commands.md`、`sessions.md`、`security.md` 与 `AGENTS.md` 完整精读了一遍，并结合对 Kimi 上游源码的新增考证，整理出 **7 项可以直接提升我们实现的顶层设计与架构级调整**。

### 20.1 架构跳转的边界（哪里能跳，哪里不能跳）

- **不改上游的部分（边界不动）**：Kimi CLI（`kap-server` / `agent-core-v2`）的会话持久化格式（wire/历史文件）、跨进程文件锁、agent loop 内部调度、`turns`/`item` 上游协议保持不变（不 fork 官方 CLI，升级零负担）。
- **全面吸收并允许架构跳转的部分（我们自己的领地）**：Gateway 与 Flutter 客户端的**数据分层投影模型、同步游标协议、队列与停止/分叉交互语义、上下文透明化 UI、错误回喂分层，以及整个项目的代码与测试工程规范**。以下几节直接覆盖/升级前文对应描述（相关冲突点已在 §4.1、§7.1、§7.2、§7.3 原地修订对齐）。

### 20.2 三层数据投影分离 + 不透明游标与 `head_marker` 同步协议

#### （A）三层分离模型（Pi `SessionEntry` → `buildSessionContext()` vs UI 渲染的核心思想）

Pi 最重要的架构抽象是：**持久化历史条目 ≠ 送给模型的上下文 ≠ 界面渲染的内容**（在 `session-format.md` 里通过 `message` / `compaction` / `context_edit` / `custom` / `custom_message(display)` / `usage` 各条目的不同投影规则实现）。

我们把整个系统（Gateway 缓存与 Flutter 本地库/UI）统一划分为清晰的三层，禁止跨层乱塞数据：

| 层级 | 名称与载体 | 包含什么 | 不包含什么（铁律） |
| --- | --- | --- | --- |
| **Layer 1 · 事实与时间线层**（Raw Timeline） | 上游 `kap-server` 的持久会话记录（事实源） + Gateway `event_journal` + Flutter `drift` 的原始 turns/items 缓存 | 按上游到达顺序记录的 `turn` / `item` 事实及其更新事件，带稳定标识与 `updated_at`；**即使上游 undo 发出 `turns.removed`，本地审计/恢复层也只做标记移除当前展示投影，不把底层审计日志改乱** | 不存纯 UI 临时提示（如 Presence 光标、「正在重连」横幅） |
| **Layer 2 · 模型上下文层**（Model Context） | 上游 Kimi 组装的 LLM 请求上下文；客户端通过 `GET /context/summary` + `/context/items` 只读查看 | **模型此刻真正能看到的内容**：system prompt、工具定义、`reminder`（系统提醒，含我们 §18 Hook 注入的 `injection` 提醒）、压缩摘要、保留段消息、后续 user/assistant/tool 消息 | 客户端本地未发送草稿、`queue` 未消费排队项（进入 turn 前模型看不到）、UI 状态提示、已被压缩省略的原始对话 |
| **Layer 3 · UI 呈现投影层**（UI Presentation） | Flutter 内存中的 `List<UiTimelineEntry>`（纯函数 reducer 合并 Layer 1 + Gateway 协同状态 + 本地乐观态生成） | 聊天气泡、思考与工具折叠卡、乐观发送/排队气泡、审批卡，以及 Gateway 本地衍生的系统提示卡（如「已撤回 N 条排队消息」「Gateway 自动恢复中」提示条） | **Layer 3 特有的提示条目永不写入 Layer 2（LLM 上下文）**，也无需调用上游接口伪造消息 |

- **「模型可见 × UI 显示」三象限对照表（实现时对照归类，不允许混淆）**：

| 信息类型 | 模型可见（Layer 2） | UI 显示（Layer 3） | 实现通道 |
| --- | --- | --- | --- |
| 用户发送的消息 / 插队 steer | 是 | 是（气泡） | `PUT .../prompts/{prompt_id}` |
| 工具执行结果 `output` | 是 | 是（工具卡折叠/展开） | 上游 loop 原生产生 |
| Gateway 上下文提醒（环境重启须知、附件失效事实） | 是 | **否**（或仅按 §18 走可选折叠系统卡） | 优先 Hook `additionalContext`（`origin: injection`，`conversationFold` 已证实不产气泡） |
| 乐观未送达气泡、「正在重连」、「已撤回 N 条消息」提示、在线光标 | **否** | **是** | 仅客户端 Layer 3 本地投影或 Gateway 纯 UI 广播事件（如 `gateway.notice` 提示，绝不调上游 prompt 注入） |

#### （B）同步协议游标升级为不透明 `cursor` + `head_marker`（借鉴 Pi `get_entries`）

Pi RPC 的 `get_entries` 设计（`rpc-commands.md`）有两点值得直接吸收：
1. 客户端游标用条目稳定标识（`since: <entryId>`）而不是纯数字下标，游标失效明确返回失败而不是静默截断；
2. 每次响应额外返回 **`leafId`**（当前叶子节点 ID），客户端一次往返就能知道「当前活跃分支头有没有移动」，无需盲目重拉全量比对。

落实到我们的同步协议（升级 §4.1 的线上格式，内部实现不变）：
- 客户端保存的游标改为**不透明字符串 `cursor`**（Gateway 编码为 `<epoch>.<channelLocalSeq>` 的 base64url 或直接字符串拼接，协议规定**客户端严禁解析 `cursor` 内容**，只能原样持久化并在下次订阅 `sub.sync {session_id, agent_id, cursor}` 或 `sync.digest` 时带回）。
- 每次同步响应（`sync.ready`、`sync.snapshot`、增量包末尾）和 `digest_ack` 都携带 **`head_marker`**（结构 `{cursor: string, last_turn_id?: string, updated_at_ms: number}`，类似 Pi `leafId` 的角色）：
  - 客户端每次对账只需比较本地保存的最新 `head_marker.cursor` 是否等于服务端返回的 `head_marker.cursor`：**相等即说明本地已追平当前最新尾部状态**；不等则按 `cursor` 拉增量。
- 若客户端传来的 `cursor` 在 Gateway 已不存在/不可解析/跨 `epoch` 失效 → Gateway **显式返回 `{type:'sync.reset_required', reason: ...}` 控制帧**（绝不只发一部分旧数据假装是增量），客户端收到后走 §4.1 快照流程替换对应区间。

### 20.3 队列与停止语义升级（Pi `streamingBehavior` + `clear_queue` 经验，结合上游源码考证）

#### （A）上游考证发现的一个必须先纠正的事实

源码核实（`loopService.ts:1210` `cancel` 与 `routes/prompts.ts:521` `abortPromptAction`）：
- `POST /sessions/{id}:cancel` 默认调用 `IAgentLoopService.cancel()`（不带 `promptId`），只取消当前活跃轮（`cancelActiveTurn`）—— **它不清空 loop 的 `inbox.normal` 普通消息队列，剩余排队的 prompt 在当前轮结束后会继续自动执行！**
- `POST /sessions/{sid}/prompts/{prompt_id}:abort` 支持按 `promptId` 取消：**对排队中的 prompt 会把它从队列撤回**（对 worktree 持有中的 prompt 走 `withdrawHeldPrompt` 撤回），重复取消已结束项报 `40402`（可幂等忽略），成功返回 `{aborted: true}`。

这正是 Pi RPC 文档里专门强调的设计：
> *"To implement interactive Esc behavior, send `clear_queue` before `abort`, then restore the returned text in the client editor. `abort` continues queued messages when they remain in the session."*

如果不做处理，我们的用户排了 3 条消息点一次「停止」，第 1 条停了 0.5 秒后第 2 条自己跑起来 —— 就是典型事故。前面 §7.1/§7.2 已原地修正。

#### （B）Gateway 统一停止接口与两种范围

Gateway 封装 **`POST /api/v1/sessions/{sid}:stop`**（前端默认停止按钮调它，不再直接裸调上游 `:cancel`）：
- body：`{scope: 'all_pending' | 'active', include_background?: bool, include_gateway_outbox?: bool}`（`include_gateway_outbox` 默认 `false`，见下方说明）。注意用 `scope` 枚举字符串，不用一堆布尔开关 flag（符合 §20.7 工程规范）；原预留的 `prompt_id_for_abort` 移除，避免单条特判与批量撤回语义混乱。
- `scope: 'active'`（**仅停止当前轮**，菜单/长按可选）：
  - 直接调上游 `:cancel`（停当前轮，队列剩余项继续），同步返回上游结果。
- `scope: 'all_pending'`（**全部停止**，主停止按钮默认行为）：
  - 在 Gateway 内对 `session_id` 获取短时 `queue_stop` 互斥锁（TTL 10s，防止两人同时点停止交叉撤回），并临时将该会话通道 2 的新普通发送请求短暂挂起（最多几百毫秒，等停止序列结束后按新到顺序入队）：
    1. **先快照当前队列**：合并内存里最新 WS `queue` 帧的 `inputs`（含 `prompt_id`、`content`、`skills`、`client_metadata`）与 `GET /sessions/{sid}/prompts` 返回的 `queued` 列表，拿到所有尚未进入 turn 的 `prompt_id` 及其**原文与附件完整快照**。
    2. **再逐个撤回队列项（先于停当前轮）**：并发（限并发 8）调用上游 `POST /sessions/{sid}/prompts/{prompt_id}:abort`；返回 `40402` 视为已被消费/取消跳过。**顺序必须是「先撤队列、再停当前轮」**，否则若先调 `:cancel`，当前轮停下的瞬间 loop 立刻拉起下一个队列项，出现停不干净的竞态窗口。
    3. **最后取消当前活跃轮**：调上游 `:cancel {include_background: body.include_background ?? false}`。
    4. **核对收敛**：完成后重新拉一次 `GET /sessions/{sid}/prompts` 确认队列剩余情况（若有极短窗口新插入的项在撤回后到达，已按步骤 0 挂起保护，此时快照一致），广播 `queue` 快照与 `stop.completed {scope, withdrawn_count}`。
  - **与 Gateway 未投递 outbox 消息的联动（第五轮 StrictMode 时序保护）**：`:stop` 撤回的是**已经到达上游**的队列；但如果该会话在 Gateway `outbox_prompts` 里还有 `pending`/`dispatching` 的未投递消息，停止完成后它们会被链式投递继续发出，造成「明明点了停止，过几秒模型又自己跑起来了」的惊吓。处理规则：① 客户端调 `:stop` 时先查本地是否已知有未投递 outbox（或 Gateway 在响应/`stop.completed` 中返回 `gateway_outbox_pending_count`），若 `>0` 在停止结果提示条里额外提供按钮**「同时撤回 Gateway 未投递的 M 条消息」**（点击调批量撤回接口把这些 outbox 行 CAS 置为 `withdrawn` 并追加回发起人个人草稿）；② 用户传入 `include_gateway_outbox: true` 时，Gateway 在 `queue_stop` 锁内**先把**该会话未发出的 outbox `pending` 行 CAS 置为 `withdrawn`（防 Worker 抢先投递）、对 `dispatching` 行走 §21.2 的 `withdraw_requested` 补撤流程，再执行上游撤队列+`:cancel`；③ **默认 `include_gateway_outbox=false` 绝不静默丢弃用户未发出消息**，但必须显式告知数量与一键撤回入口。
- **撤回消息的处理（尊重多人归属）**：
  - 撤回成功的队列项**绝不自动拼回公共共享输入框**（防多人草稿被塞入陌生内容）。
  - 在线客户端在会话流顶部/底部收到一条 Layer 3 纯 UI 提示条：「已停止，并撤回 N 条排队消息」，带两个按钮：
    - 「恢复到我的草稿」（只把**当前用户自己发起**的撤回项合并回其个人草稿；如果是别人发的消息，非本人不可见/不合并，只显示计数）；
    - 「查看详情」（弹出列表展示这 N 条被撤回消息的原文与各自发起人头像，每条旁边有自己的「放回我的草稿」或「重新排队发送」按钮，发起人点击重排走正常 `commit_send`）。
  - 若停止时所有撤回的队列项都属于当前这一个用户本人，Snackbar 直接提供一键「全部放回我的草稿」（追加插入 CRDT `Y.Text` 末尾，不覆盖用户当前新打的字）。

#### （C）排队 / 插队的显式语义与用户偏好（借鉴 Pi `streamingBehavior`）

Pi RPC 规定会话正在 streaming 时提交 `prompt` **必须显式带 `streamingBehavior: "steer" | "followUp"`**（不带就报错，不让系统替用户瞎猜要不要插队）。同时 Kimi 上游的 `UI_PREFERENCE_KEYS` 里正好内置了 `composer.running_send_mode` 偏好键。

落地规范：
- 明确定义两种模式并对齐文案（消除「插队 = 立刻杀掉当前 Bash 命令」的误解）：
  - **插队引导（`steer`）**：「当前工具执行完后立即告诉模型」—— 在当前工具批次完成、下一次调用模型之前插入消息。状态展示用上游 `queue` 帧 `steer: 'checking' | 'refused'`（评估中/被拒回退排队）。
  - **排队等待（`queue`）**：「等当前任务全部完成后执行」—— agent 没有更多工具调用或引导消息、自然停下后才轮到它。
- 会话运行中用户点主发送键时按该用户的 `running_send_mode` 走 `delivery` 参数：合法值为 `'steer' | 'queue'`（与上游 `RunningSendMode` 类型一致）。**默认值为 `'queue'` —— 注意这是对官方默认 `'steer'` 的有意调整（源码 `storage.ts` 默认 `'steer'`，官方在运行中发消息默认插队；多人共享会话下误把消息插进别人正在跑的推理里干扰大，因此多人协同 App 默认改为排队 `'queue'`，用户可在设置「运行中发送消息」里切为官方默认的「插队 steer」）**。按钮用**分裂按钮（Segmented Send / Dropdown）**显示当前默认行为（图标+文字小提示「排队」或「插队」），点击右侧小箭头可随时切换，切换后持久化到用户个人偏好（Gateway `user_preferences` 存 `composer.running_send_mode` 字符串标量，并可选择同步到上游 `ui-preferences` 的 `composer.running_send_mode`（`merge: 'scalar'`，用 `op: 'set'` 写字符串值））。
- 首次在会话运行中发消息的用户，发送按钮上方弹一次轻量气泡提示两种模式区别（关闭后不再打扰）。提示已读状态使用上游同名 `flag` 键 `notice.running_send_steer_tip_dismissed`，**写入值必须是布尔 `true`**（用 `{op:'set', value:true}`，严禁写字符串 `'1'` 触发 `40942` 类型不匹配）：上游官方 `loadRunningSendSteerTipSeen` 的逻辑是「已读标记为 true **或** `composer.running_send_mode` 已存在即视为见过提示」，因此用户一旦修改过 `running_send_mode` 上游也会自动认为已读，天然一致。

#### （D）乐观气泡严格由 `accepted_as` 与对账驱动（防「假转圈」）

上游 `PUT /prompts/{prompt_id}` 返回的 `promptSubmitResult` 有 `accepted_as: 'turn'|'steer'|'queue'`、`status`、`submitted`、`aborted` 字段（源码还显示 worktree 初始化未完成时 `holdSubmissionForWorktree` 会让消息返回 `status: 'queued', accepted_as: 'queue'`）。

乐观消息状态机（客户端 Layer 3）严格按返回值迁移，**不能一律显示「正在生成」**：
- `submitted == false` 或 `aborted == true`：上游 intake 中止导致未投递 → 气泡立即转为「已取消/撤回」并自动把原文与附件退回草稿，toast 说明原因，**绝不当作发送成功**。
- `accepted_as == 'queue'` 或 `status == 'queued'`：气泡显示为**排队卡片**（图标 + 「排队中」小标签 + 在队列中的序号，可点击定位到队列面板，提供「插队」和「撤回」按钮），**不显示模型正在打字**。当 `queue` 帧的 `canceled_prompt_ids` 包含该 `prompt_id` 或上游 `turn.started` / `user_message`（`prompt_ids` 含它）到达时，再原位替换为正式对话气泡。
- `accepted_as == 'turn'`：进入正常 turn 跟踪态，等待 `turn`/`item` 流式事件。
- `accepted_as == 'steer'`：显示「已发送引导」徽标，等待并入当前轮次。
- **兜底对账（借鉴 Pi 对 `disposition: 'handled'` 不要死等事件的警告）**：任何乐观消息进入非终态后，若 **60 秒**内既没收到对应的 `turn.started` 也没收到 `queue` 状态变更（极端情况下命令被输入处理器消费、上游静默或状态漏推），客户端自动调一次 `GET /sessions/{sid}/prompts` 并在 turn 列表里查找该 `prompt_id`：查到了按真实状态收敛；查不到且不在队列则标记「发送状态未知 · 点击核查/重试」（提供一键拉最新对话页对账），**绝不让气泡永远停在转圈状态**。

### 20.4 分叉（Fork）、克隆（Clone）与回退撤销（Undo）的明确区分

Pi 把三个相似动作分得很清（`sessions.md` + `rpc-commands.md`）：
- `/tree` 回退分支：回到历史某条用户消息把文本放回编辑器，改后发送在当前会话内长出新分支；
- `/fork`：从某个早期用户消息处复制出**新会话**，并返回被分叉消息原文放回编辑器供修改；
- `/clone`：把当前活跃分支直接完整复制为**新会话**，不带文本进编辑器（直接开干）。

我们映射到 Kimi 上游的 `:fork` 与 `:undo`，并结合源码把参数和错误处理精确化。

#### （A）上游 `:fork` 源码考证到的 3 个精确细节（实现必须遵守）

1. **`turn_index` 字段名具有误导性，它匹配的不是下标也不是 `ordinal`**：
   - 源码 `packages/agent-core-v2/src/wire/forkTurnSlice.ts:140` `sliceMainRecordsAtTurn`：用 `turns.find((turn) => turn.id === turnIndex)` 匹配，其中 `turn.id` 来自 `agent.turn.started` 记录里的数值 `turnId` —— 对应 wire `conversationTurnHeader` 的 **`turn_number` 字段**（`conversationFold.ts` 中 `addTurn` 把数值 `turnNumber` 赋给 `turn_number`，而 `ordinal` 是前端连续序号 `nextOrdinal++`，`turn_id` 是字符串）！
   - 因此客户端**不要**自己算数组下标或传 `ordinal` 给上游 `turn_index`；由客户端传 `turn_id`（字符串 wire ID）或 `turn_number`，Gateway 从上游 `GET .../turns` 找到该 turn 的 `turn_number` 传给上游 `:fork` 的 `turn_index`。若 `turn_number` 缺失（legacy 情况），由 Gateway 联调期验证 legacy `turnIndex` 映射规则后再传（首版对无 `turn_number` 的旧 turn 禁用精确分叉点、默认全量克隆兜底并说明）。
2. **包含该轮本身（截取范围精确到轮边界）**：源码 `sliceMainRecordsAtTurn` 的截取范围是 `records[start .. next.start]`，即**保留从开始到 `turn_index` 这一轮结束的全部历史（含这一轮的回复），从下一轮开始前截断**。基于这一确定行为，UI 提供三个含义直白、文案与实际结果完全一致的选项：
   - **「保留到此轮结束（继续干别的）」**：传所选轮的 `turn_number` 调 `:fork`，新会话包含到这一轮结束为止的完整历史，输入框为空，用户直接发新指令。
   - **「修改这条问题重新问（`fork_to_edit`）」**（对应 Pi `fork` 返回原文放回编辑器的交互，也是用户最常用的分叉场景）：因为上游分叉包含旧的那一轮问答，Gateway 用**一个服务端串行序列**帮用户去掉刚带过来的那一轮旧问答并把原文放进输入框：
     1. 以该用户消息所属轮的 `turn_number` 调 `:fork` 创建新会话 `newId`（并带上 `metadata` 记录来源）；
     2. 从新会话最新 `turns` 中找到刚复制过来的最后一轮，取其**新会话的字符串 `turn_id`** 调 `:undo`（上游 `undoSessionRequestSchema` **`turn_id` 为必填 string**）移除该轮旧问答；
     3. 取源轮 `user_message.text`（与对应附件引用）作为种子文本，写入新会话的草稿输入框（CRDT 个人草稿），返回 `{session, draft_seed_text, trimmed: true}`。客户端跳转进入新会话并把这段文字聚焦在输入框里，**用户改完手动点发送才发出**，不自动发送。
     - **降级边界（`40911` 压缩边界）**：上游 `undo` 若遇到跨压缩边界或不可撤销会返回 `40911 SESSION_UNDO_UNAVAILABLE`（`details.reason` 为 `compaction_boundary` / `insufficient` / `empty`）。此时不报错中断整个分叉：保留已创建的新会话和未移除的该轮，依然把原文写入输入框草稿，返回 `trimmed: false`，并在输入框上方显示一行提示「原轮紧邻上下文压缩边界未能自动移除，原文已填入草稿，可直接编辑发送」。后续 `:undo` 返回的 `removed_turn_ids` 通过 WS `turns.removed` 自动从各端界面移除。
   - **「克隆当前进度（Clone）」**：不传 `turn_index`（上游 `sliceMainRecordsForRunningFork` 若当前有正在跑的轮会把该轮以 `cancelled` 收尾快照，**不会在新会话重复执行**），完整复制当前进度到新会话，输入框为空。UI 文案写「克隆当前进度为新会话（进行中的步骤标记为已停止，不会重跑）」。
3. **拒绝分叉的条件与对应错误码**：
   - 任一 agent 正在压缩或已预约压缩、或无法获取 `history`/`quiescence` hold（另一个历史操作进行中）：抛 `SESSION_FORK_ACTIVE_TURN` → `transport/errors.ts:49` 映射为 **`40901 SESSION_BUSY`**（`msg` 带具体原因）。Gateway 对此特定 40901 在 `compacting` 结束后自动重试 1 次（最多等 30s），其余情况提示用户稍后重试。
   - worktree 初始化中（`worktrees.setup.status == 'running'`）拒绝 fork：源码 `stateInvalid` 映射为 **`40943 WORKTREE_STATE_INVALID`**（非 40901），提示「等待工作区准备完成后再分叉」。
   - `turn_index` 对应轮不存在：报 `40001 VALIDATION_FAILED`（`msg` 含 `availableTurns`）→ 客户端刷新会话 `turns` 列表重新选起点。

#### （B）统一的 Gateway 分叉与撤销接口

- **`POST /api/v1/sessions/{sid}:fork`**（Gateway 封装，扩展上游）：
  - body：`{mode: 'fork_after' | 'fork_to_edit' | 'clone', turn_id?: string, title?: string}`（显式 `mode` 判别联合，不用多个布尔参数；`mode` 为 `fork_after`/`fork_to_edit` 时 `turn_id` 必填，`clone` 时忽略 `turn_id`）。
  - 行为：
    1. `clone`：直接调上游 `:fork {title, metadata}`（不传 `turn_index`）。`fork_after`/`fork_to_edit`：Gateway 拉最新 `turns` 找到 `turn_id` 对应的 `turn_number` 传给上游 `:fork {title, turn_index: turn_number, metadata}`。
    2. `mode == 'fork_to_edit'`：按 §20.4(A)(2) 序列对新会话最后一轮调 `:undo {turn_id: <新会话该轮字符串 turn_id>}`（捕获 `40911` 优雅降级 `trimmed: false`），随后把源轮 `user_message.text` 与附件种子写入新会话的个人 CRDT 草稿房间并返回（利用 §6.4 草稿持久化，用户即使 fork 完直接退出 App，想改的话也已经保存在新会话草稿里了）。
    3. 在 Gateway `session_meta` 扩展表记录 `(new_session_id, parent_session_id, forked_from_turn_id)` 供溯源展示（在会话顶部「分叉自 <原会话标题>」小标签，点击可跳回原会话对应轮位置），并通过 `metadata` 传给上游 `:fork` 保存（`sessionForkSchema` 支持 `metadata`）。
  - 权限：需要源会话 `viewer` 以上可读（能读历史才能复制）+ 新项目会话创建权限（`editor`）；新会话创建后默认继承源会话的项目 ACL（Gateway 自动把源会话自定义 ACL 复制到新会话 ACL，避免私有会话 fork 后突然暴露给全项目人 —— 安全细节！如果源会话是 `visibility: members` 私有会话，分叉出来的新会话必须也设为 `members` 并继承原成员列表！）。
- **会话内 `Undo` 的多人保护**：
  - **上游 `:undo` 真实删除范围（第五轮源码核实 `conversationFeed.ts:233-245`，纠正文案歧义）**：`undoNow(turnId)` 先 `turns.findIndex(turn_id)` 定位，再 `turns.slice(index)` —— 它**删除 `turn_id` 及其之后的所有轮次（后缀切片），不是只删除单独一轮**！且通过 `undoQueue` 串行执行：若 `turn_id` 已不存在（例如网络超时重试时第一次已删完）抛 **`40421 TURN_NOT_FOUND`**；若起始轮 `opensWithUserInput` 为 false（不是用户输入轮）或 `anchors == 0`（跨压缩/无锚点）抛 `40911 SESSION_UNDO_UNAVAILABLE`；它只撤模型上下文与对话轮，**不回滚磁盘文件改动**。
  - 因此交互与幂等规范定为：① 顶栏/命令默认的「撤销」传**最新一轮以用户输入开头的轮的 `turn_id`**（正常情况只撤最后一轮问答）；若用户在历史中间某轮菜单点「从此处撤销」，确认框必须写明**「将移除从这一轮起的共 M 轮对话（含第 N 轮到最新一轮）」**（M 从本地有序 turn 列表算出），绝不只写模糊的「撤销此条」。② 它同样会广播 `turns.removed` **从所有在线客户端界面移除这些轮次**；当会话检测到「有其他成员在线、或历史消息中有非本人发言」时，Undo 按钮收进更多菜单并弹确认框。③ 请求保护：走 L1 `history` 子锁 + 必填 `Idempotency-Key`（Gateway 缓存首次成功的 `removed_turn_ids` 响应供超时重试回放）；无幂等键的直连/旧请求超时核对时先 `GET .../turns` 查该 `turn_id` 是否已消失 —— 已消失则按**已撤销成功收敛**（或把 `40421` 结合 `turns` 核对按幂等完成处理），绝不改传其他 `turn_id` 重发。
  - 无论个人还是多人，Undo 前都提示「文件修改不会自动回滚，如需回滚代码请使用 git」（上游 undo 是上下文/对话撤销，源码 `undoSessionAction` 只调 `feed.undo(turn_id)` 移除 turns，**不回滚磁盘文件**！这一点也必须在 UI 提示里写清楚，防止用户以为 Undo 会把改过的代码撤回去！）。
- **树/分支可视化（轻量实现，不照搬 Pi 的复杂 `/tree` 树 UI）**：
  - 上游 Kimi 会话本身是线性 turn 流 + Fork 新会话机制，因此我们在移动端用**「分叉来源链 + 分叉子会话列表」**替代复杂的树状画布：会话信息面板显示「分叉自：xxx（第 N 轮）」以及「由此分叉出的会话（N 个）」列表（读 Gateway `session_meta.parent_session_id` 索引），在手机上清晰好用，不堆叠难以点按的树节点图。

### 20.5 上下文边界可视化与「压缩后继续」一键恢复（借鉴 Pi compaction）

Pi 的压缩设计（`compaction.md`）有几点非常适合拿来提升我们的 UI 和信息透明性（上游 Kimi 本身已实现自动阈值压缩与手动压缩，我们侧重交互呈现与恢复编排）：

1. 「上下文边界分割线」与「只看模型可见部分」开关：
   - 历史 `turns` 流里遇到 `system` item `kind == 'compaction'` 时，在对话流中渲染一条**细分割线 + 折叠摘要行**（图标 + 「上下文已压缩 · 前 X tokens 已归纳为摘要，模型此后仅携带摘要与保留段（点击展开摘要）」）。
   - 用户**仍可以往上翻看到压缩前的完整聊天历史**（因为 Kimi 上游持久化保留了原始 turns，不像有些人以为压缩就删聊天记录）—— 分割线文案同时写明「上方为压缩前历史记录（模型不再逐条携带）」，消除用户对「记录去哪了」的疑惑。
   - 分割线行右侧提供一个小开关「只看模型可见上下文」：开启后 Layer 3 过滤器**临时在界面上折叠隐藏压缩边界之前的历史轮次**（只留压缩摘要卡 + 之后保留的对话），让用户直接看到「模型现在眼里的对话长什么样」（纯 UI 过滤，不动本地数据库）；再点一下恢复显示全部历史。
   - 压缩卡展开后渲染 `compaction.summary`（Markdown），底部显示 `tokens_before → tokens_after` 与 `trigger`（手动/自动）标签；`compaction.error` 非空时显示失败提示与「重试压缩」按钮。
2. 手动压缩的引导指令 chips（借鉴 Pi `/compact [instructions]` `customInstructions`）：
   - 点击「压缩上下文」弹出的轻量确认框里，除了可输入自定义聚焦指令 `instruction` 输入框，提供 3 个一键填入的快捷 chips：
     - 「重点保留当前未完成步骤与下一步计划」
     - 「重点保留已修改的文件路径与关键决策」
     - 「重点保留接口参数、报错原因与验证结果」
   - 让不擅长写压缩指令的用户也能一键生成高质量摘要。
3. 「压缩上下文并继续」一键溢出恢复（对应 Pi 的 overflow compact-and-retry，但严格串行不盲重发）：
   - 当轮次因上下文长度超限失败（§18 错误分类识别为 `context_length` 类错误）时，在失败卡 `TurnFailedCard` 上除了普通「重发」，额外提供主按钮**「压缩上下文并继续」**。
   - 点击后 Gateway 执行串行编排（同一 `job_id` 跟踪进度）：
     1. 调 `:compact {prompt_id: <Gateway 预生成并持久化在该恢复步骤记录里的固定 prompt_id>, instruction: "保留当前未完成的任务状态与下一步计划"}`（若已有 `pending_compaction`/`compacting` 则不重复调用 `submitManual`，直接跟踪现有压缩的完成事件；若重试本步骤则读取该步骤已持久化的响应 ack，不重复提交，遵守 §17.3(B) compact 非严格幂等约束）；
     2. 通过上游 WS 等待 `agent.compacting` 从 true 变回 false 且 `pending_compaction` 清空（设置超时如 120s）；
     3. 若压缩成功完成 → 调用一次受限 `:continue`（若 `:continue` 返回 `40940` 不可续跑则提示用户手动发送下一条指令）；若压缩失败/超时 → 停止后续步骤并把压缩错误原因返回 App（**绝不跳过失败的压缩直接重发超限上下文**）。

### 20.6 会话 `cwd` 锚定原则与工具结果的「内容 vs 详情」分离

#### （A）会话 `cwd` 永不静默漂移（来自 Pi `sessions.md`）

Pi 原则：*"Each session records the working directory it was created in and never changes it... tools, `@path` references, project configuration, and context files resolve from there."*

落实到我们的项目多文件夹与会话模型：
- 会话创建后，其工作目录 `cwd` 是该会话的**固定锚点**：项目后续改主目录 `/primary` 或改名称，**不影响已存在会话的 `cwd`**；客户端相对路径 mention、文件预览解析和展示都以**该会话自身的 `cwd`** 为准（不是项目最新 `root`），避免用户在老会话里点 `src/a.ts` 突然指到了新项目目录下。
- 项目编辑页只改「新项目默认目录」与项目元数据；项目 `root` 变更若涉及老会话展示，老会话副标题仍显示自己的 `cwd` 并在括号里温和提示与项目默认目录不同，不强制改。
- 目录失效保护：
  - 附加目录失效（上游 `ISessionAdditionalDirs` 的 `missingWarning` / 目录 `missing`）：会话顶部显示黄色警告条「部分附加目录不存在：...（点击管理项目目录）」，但不影响主 `cwd` 下继续工作。
  - 主 `cwd` 在宿主上已被删除或重命名：打开会话时若上游报目录/环境错误（如 `ENVIRONMENT_NOT_FOUND` 或 `cwd` 不存在），弹三选一对话框（照搬 Pi 的清晰决策逻辑，并适配 Kimi 能力）：
    1. 「只读查看历史」：打开对话流只读浏览（禁用发送与工具执行提示），方便用户复制历史信息；
    2. 「在新目录新建会话并带入背景」（用户选择宿主现存的一个有效目录，创建新会话并把 `cwd` 指向它，自动在原草稿里附上原会话引用链接/说明供继续；若上游后续支持直接修改 cwd 再升级为原地恢复）；
    3. 「取消」：返回列表。
  - **绝不在用户不知情的情况下静默换一个目录继续跑命令**（在错误目录里执行 `git reset` 或写文件是严重生产事故）。

#### （B）工具结果「给模型的内容」与「给 UI 的详情」分离（Pi `content` vs `details`）

Pi 的 `ToolResultMessage` 将发给 LLM 的 `content` 与供 UI/统计的 `details`/`usage` 严格分开（`details` 不进模型上下文，`usage` 只算统计）。
对照 Kimi 的 `tool_call` item 字段，确立我们的客户端与引用规则：
- **UI 渲染优先级**：优先用结构化 `display` 与 `fields`（例如 `plan_review` 的结构化 plan/options/review、文件变更字段）渲染专用卡片，原始 `output` 作为展开详情或兜底文本（与 §7.2 工具映射表一致）。
- **「引用工具结果给模型」时的截断保护**：如果未来在工具卡长按菜单提供「引用此输出到输入框」，插入给模型的文本默认**最多截取前 2,000 字符**（借鉴 Pi `serializeConversation` 对工具结果统一截断 2,000 字符并标注省略字符数的规则），超出部分用 `... [truncated N chars]` 标注并附上文件路径/提示模型需要完整内容时用 Read 工具读取，**绝不把几百 KB 的终端日志直接整段塞进 prompt**。
- **协议时间字段命名防混淆**：Pi 文档专门区分了 entry 的 ISO 字符串时间与 message 的毫秒数字时间（容易混）。我们自建的 Gateway↔App API 统一命名约定：**所有 Unix 毫秒整型字段一律带 `_ms` 后缀**（如 `created_at_ms`），ISO8601 字符串字段沿用上游原名（`created_at`/`started_at`），一眼可辨类型，不混用。

### 20.7 吸收进我们项目的代码与测试工程规范（源自 Pi `AGENTS.md`）

Pi 的 `AGENTS.md` 有一批非常实用的工程规则。我们将在项目根目录建立自己的 **`AGENTS.md`**（供后续编码 agent 与团队成员遵守），把以下规则本地化到 **Dart/Flutter + Go** 双端：

1. Tagged Union（判别联合）建模一切状态与结果：
   - Dart 用 `sealed class` + `freezed` union（编译期 `switch` 穷尽检查）；Go 定义带 `Kind`（字符串枚举常量）字段的显式结构体或接口 + `switch v.Kind` 分派。**绝不靠「map 里有没有某个 key」或反射字段是否非空来猜测类型分支**。例如 `UiTimelineEntry` 用 `entry_kind` 区分，sync 控制消息用 `type` 区分。
2. 只在「信任边界」做校验：
   - Wire 输入（WS/REST JSON、文件上传、外部参数）在入口做 schema/类型校验（`oapi-codegen` 请求校验 + Go 显式 validator；Dart 反序列化校验必要字段）；通过边界后的领域对象在内部模块间传递时不再到处写重复的「判空/类型检查」防御代码（防御代码只会掩盖真正的调用 bug）。
3. 禁止用序列化字符串做相等比较：
   - 严禁 `jsonEncode(a) == jsonEncode(b)`（Dart）或 `string(aBytes) == string(bBytes)` / 拼拼接大 JSON 字符串做 Map key（Go）来比较两个对象（每次比较都分配大量内存且字段顺序敏感）。状态比较用 `freezed` 值相等或逐字段比较；Map key 确需复合字符串时一次构建并复用（Pi 原话：*"Never compare values by serializing them"*）。
4. 少用布尔开关参数切换行为：
   - 一个函数不用 `bool doSomething` 参数切两种业务含义（如 `stop(clearQueue bool)`），改成两个明确命名的函数（`stopActiveTurn` / `stopAndWithdrawQueue`）或传明确的枚举参数（`scope: 'active'|'all_pending'`）—— 与 Pi Chord 规范 *"No boolean flag parameters that switch behaviour"* 一致。
5. 不可变状态与防共享切片篡改：
   - Dart 状态对象用不可变类；Go 上游 `json.RawMessage` / `[]byte` 分发给多个下游订阅者时**视为只读共享数据**，任何一个分支要修改它必须先拷贝自己的副本，严禁原地 append 改共享底层数组（防多会话并发下的数据竞争 `-race`）。
6. 依赖与供应链纪律：
   - `pubspec.lock` 提交进仓库，CI 用 `flutter pub get --enforce-lockfile`；Go 所有依赖在 `go.mod` 精确锁定，CI 执行 `go mod verify`。
   - 升级关键基础设施依赖（`river`、`ygo`、`bun`、`coder/websocket`、`dio`）前**必须先阅读目标版本 CHANGELOG / release notes** 评估破坏性变更，并在升级 PR 里附评估结论（源自 Pi 对关键依赖升级强制读 changelog 的规定）。
7. 测试纪律（与 Pi `AGENTS.md` 对齐）：
   - 禁止用固定 `sleep N` 等异步结果：测试中一律用条件轮询（带总超时上限，如 `eventually` 断言每 50ms 查一次最多 5s）或订阅具体事件完成信号（`Completer`/`stream.firstWhere`）。固定 `sleep` 要么浪费时间要么在慢 CI 上误报失败。
   - CI 默认完全离线使用 mock/faux LLM provider：测试进程显式隔离 `KIMI_CODE_HOME` 到临时空目录，不继承开发机真实模型 API Key，确保自动化测试绝不产生真实付费调用；只有手动触发的显式 E2E 环境变量开启时才跑真实 provider 用例。
   - 每个线上发现的 bug 修复必须配一条回归测试；Git 提交信息简洁明确，不加共同作者署名（延续本机既有 `AGENTS.md` 约定）。

### 20.8 安全共识：项目信任（Trust）与执行沙箱的边界（来自 Pi `security.md`）

Pi 的 `security.md` 讲得极其透彻：*"Project trust does not limit what tool calls can access or affect... Watching the transcript, using project trust, and reviewing changes do not create a security boundary."*

我们必须在产品和文档中把这一点讲清楚，避免多租户用户误以为勾选了权限就绝对安全：
1. 上游 `/workspaces/{id}/trust` 的真实范围：
   - 从源码 `workspaces.ts` 注释确认，Kimi 的这个 trust 开关控制的是**「是否加载项目级 MCP 配置」**（*"Mark the workspace trusted (project-level MCP config loads)"*）。
   - App 里点「信任此项目」时弹窗明确写：「信任后将允许加载该项目的项目级 MCP 配置（MCP 服务进程将在宿主机上以当前 CLI 用户的权限启动运行）。请仅信任来源可靠的项目。」
2. OS 执行权限边界说明（给管理员和用户的透明提示）：
   - 连接到同一台宿主 `kimi web` 的所有用户，通过会话让模型执行的 Bash 命令和文件读写，**在操作系统层面都是以运行 `kimi` 进程的那个系统账号权限执行的**。Gateway 的项目/会话 ACL 是**应用层授权**（决定谁能进入哪个会话、发指令、看界面），不是操作系统级的文件沙箱。
   - 因此 Gateway 自己的文件预览 API 要严格走 §7.6 的路径白名单（防直接 API 越权）；同时在使用手册/部署文档中明确建议：**不同信任级别的团队或不可信项目，应该部署在不同 OS 用户或容器/虚拟机中运行的独立 `kimi web` + Gateway 实例上**。
   - 这正好发挥我们 §15 **多 Host 客户端架构**的优势：强隔离的不同项目/团队各自跑在隔离的实例里，客户端只需把它们添加为不同的 Host 就能轻松切换管理，安全隔离与多项目管理两不误。
3. 会话导出与分享提醒：
   - 会话导出 ZIP 和诊断包含工具输出、文件内容与命令记录，可能夹带环境变量或密钥。App 在分享/导出前给出轻提示「导出内容可能包含敏感信息，请确认分享对象可信」，Gateway 的导出下载链接必须鉴权且有时效（不生成永久公开 URL）。


---

## 21. 排队消息顺序修改与过期废弃消息的完整治理

本章覆盖用户补充的两个重点：① 排队消息顺序修改（在精确源码语义基础上做到交互顺手、并发安全、多人不乱跳）；② 过期废弃消息的处理（异步系统必然遇到的问题：消息在离线队列、上游排队、重试途中或上下文推进后变得不再适用，或底层凭据/票据过期）。

### 21.1 排队消息顺序修改（Queue Ordering）

#### （A）上游 `queue:move` 精确契约（已从 `mailbox.move` 源码逐行核实）

源码位置：`packages/kap-server/src/routes/prompts.ts:503`（`moveQueuedAction`）与 `packages/core/src/loop/loop-actor.ts:203`（`mailbox.move`）。

- 接口：`POST /api/v1/sessions/{sid}/agents/{agent_id}/queue/{prompt_id}:move`（主 agent 传 `agent_id: "main"`），body 为 `{before_prompt_id?: string}`（schema `.default({})` 允许传 `{}`）。
- 底层只操作 `normal`（普通排队队列），**不包括正在执行的 active 项**：移动项不在 `normal` 中返回 `false` → 上游抛 `40402 PROMPT_NOT_FOUND`。
- `before_prompt_id` 四种取值的真实行为：

| `before_prompt_id` 取值 | `mailbox.move` 实际行为 | 返回值与 HTTP 结果 |
| --- | --- | --- |
| 队列中存在的另一条 `B` | 先把目标项从 `normal` 中摘除（`splice(from, 1)`），再插入到 `B` 当前所在位置（即**插到 B 前面**） | 成功，`200 OK` `data: {}` |
| **省略 / 空 `{}`** | 摘除后 `to = this.normal.length`，插入到末尾 → **移动到队尾** | 成功，`200 OK` `data: {}` |
| **等于目标项自身 `prompt_id`** | 直接 `return true`，不做任何移动（幂等空操作） | 成功，`200 OK` `data: {}` |
| **锚点 `before_prompt_id` 不在当前 `normal` 队列里**（例如它刚好被执行消费或被别人先移走了） | `return false` → 上层抛 `40402` | **`40402 PROMPT_NOT_FOUND`** |

- **两个实现时必须注意的坑**：
  1. 移动项不存在和锚点 `before_prompt_id` 不存在**返回的是同一个错误码 `40402`**，而且错误 `msg` 用的都是外层移动项的 id（`prompt {id} is not queued`）—— **客户端无法靠错误码或 msg 判断到底是哪一方不在了**，所以遇到 `40402` 的标准动作就是「重拉最新队列快照对齐」，不做盲目重试。
  2. 成功响应的 `data` 是**空对象 `{}`**，不返回移动后的队列数组 —— 新顺序必须靠随后的 WS `queue` 帧广播或 Gateway 在移动完成后主动补发的快照来确认。

#### （B）用户交互：拖拽 + 快捷按钮双通道（手机单手操作友好）

1. 队列面板（`queue` 面板）内除拖拽手柄外，为每条排队消息提供快捷操作（长按菜单或行尾滑动动作 + 桌面/平板悬停按钮）：
   - **移到队首**：计算 `before_prompt_id = 当前队列中除自身外排在第一条的 prompt_id`；若当前它本身已是第一条（或队列里只有它一条），客户端直接判定已在目标位不发请求。
   - **上移一位 / 下移一位**：根据当前权威 `queue` 列表找到目标位置，等价于「插到目标锚点前面」一次 `move`（上移一位：锚点是它当前的前一项 `before_prompt_id = 前一项.prompt_id`；下移一位：先找到下下项，存在则 `before_prompt_id = 下下项.prompt_id`，若下一项已是末尾则 `before_prompt_id` 省略移到队尾 —— 用「插到下下项前」一次原子 move 即可完成下移一位，比交换两次更稳）。
   - **移到队尾**：body 传 `{}`。
2. 不可拖拽/不可移动的排除项：
   - `active` 正在执行的项不在队列列表里，不能对它 `:move`。
   - **`steer: 'checking'`（正在评估插队的项）禁止拖拽与移动**：右侧显示小锁形图标与「插队评估中」提示（因为上游 steer check 是异步 Promise，检查完成时上游自己会调整位置，此时手动 move 容易互相覆盖位置）。检查结束变为普通排队或 `'refused'` 后自动解锁可拖。

#### （C）Gateway 原子批量重排接口 `queue:order`（防多次 move 中间态抖动）

上游只有单条 `move`，拖拽一次跨多位如果客户端连发 3 次 `move`，其他在线成员会连续看到 3 次中间跳变动画。我们在 Gateway 封装统一接口：

`POST /api/v1/sessions/{sid}/agents/{agent_id}/queue:order`（`editor` 及以上权限）：
- body（判别联合）：
  - 单条相对移动：`{"mode": "relative", "prompt_id": "...", "before_prompt_id": "...", "base_queue_rev": 12}`（`before_prompt_id` 为空字符串或省略表示移到队尾）
  - 整队列目标顺序提交：`{"mode": "reorder", "ordered_prompt_ids": ["p3", "p1", "p4"], "base_queue_rev": 12}`

Gateway 处理流程（在 per-session 的 `queue_order` 串行互斥锁内执行，TTL 10s 时间轮托管）：
1. **读取当前真实队列 `current`**：取上游最新内存队列快照（从最近 `queue` 帧缓存或 `GET .../prompts` 实时拉取），并自增/比对 `queueRev`。
2. **过期 `base_queue_rev` 的意图保留（rebase）**：
   - 若 `base_queue_rev == currentRev`：按提交目标执行。
   - 若 `base_queue_rev` 已过期（别人期间改过顺序或新增/消费了队列项）：
     - `relative` 模式：检查被移动项 `prompt_id` 与锚点 `before_prompt_id` 是否仍在最新队列中（或目标为队尾）→ **只要锚点和目标都还在，就按用户意图直接落到最新队列执行**（别人在别处插队不影响我把 `p` 放到 X 前面！）。若目标项已不在队列 → 返回 `200 {applied: false, reason: 'prompt_started_or_gone', queue: <最新快照>}` 提示「该项已开始执行或已撤回」，不报错弹窗。
     - `reorder` 模式（整列目标快照容易与并发新增冲突）：只做**交集重排** —— 把目标列表中仍存在于最新队列的项保持相对顺序重排，最新队列里「提交后别人新加的项」保留在队尾不动（不因为一个人的旧快照重排把别人刚排的消息挤乱位置），完成后在响应里告知 `merged_with_concurrent: true`。
3. **计算最优（理论最少次数）上游 `move` 调用序列并串行执行（第五轮算法修正）**：
   - 旧版「从左往右按 `target[i]` 填坑」算法在循环移位场景下远非最优（例如当前 `[1,2,3,4]`、目标 `[2,3,4,1]`，旧算法会移 2 三次共 3 次 move，而实际只需把 `1` 移到队尾 **1 次**！），与下方测试「最小步数」断言直接冲突。
   - **修正后的 LCS 锚点最优算法**（已在 Python 穷举 1..8 共 46,233 个排列 0 误差，并在 Go 实测 20,000 组 `n<80` 随机排列全部精确达到最小步数）：
     1. 先构造与 `current` 元素集合完全相同的完整目标排列 `targetFull`：取 `ordered_prompt_ids` 中仍存在于 `current` 的项，再把 `current` 中未被点名的其余项（如他人并发新增的项）按它们在 `current` 中的原相对顺序依次追加到队尾。
     2. 计算 `current` 与 `targetFull` 的一个 **LCS（最长公共子序列）** `keep` 集合 —— LCS 中的元素在目标里的相对顺序本来就正确，**一个都不用动**。
     3. 维护模拟数组 `sim` 初始为 `current`，维护锚点 `anchor`（表示 `x` 右侧紧邻的元素 ID，空串 `` 表示移到队尾）初始为 `""`；**从 `j = len(targetFull)-1` 倒序遍历到 `0`**：取 `x = targetFull[j]`，若 `x` 不在 `keep` 中，则生成一次上游调用 `:move` body `{"prompt_id" 对应路径参数, "before_prompt_id": anchor}`（当 `anchor == ""` 时 JSON body 省略 `before_prompt_id` 字段或传 `{}` 移到队尾），并把 `x` 在模拟数组 `sim` 中挪到 `anchor` 前面；**无论是否移动，最后都把 `anchor = x`**。
     4. 生成的一次完整移动计划可在执行前纯内存模拟验证最终顺序等于 `targetFull`，移动次数恒等于数学下界 **`n - |LCS|`**（任何单元素搬移排序都不可能少于 `n - |LCS|` 次）。完整可直接编译运行的 Go 实现见 §22.17(K)。
   - 执行中遇到某次 `40402`（说明该项刚好在毫秒级间隙被消费了）：从目标队列剔除该项继续后续移动，**不中断整批**，记录 `skipped_prompt_ids`。
4. **锁内合并 `queue` 帧，结束一次发布**：
   - 执行上述移动序列期间，上游会广播多次 `queue` WS 帧到 Gateway。Gateway 在该 `queue_order` 锁未释放期间把这些中间 `queue` 帧标记为「合并挂起」（只更新内部状态缓存，不向手机端立即广播中间形态）；
   - 全部完成后，Gateway 汇总一次**最新权威队列快照**，统一递增一次 `queueRev` 向所有订阅客户端广播一次干净的 `queue` 帧（附带 `reordered_by: {user_id, display_name}` 元数据），其他成员界面**直接从旧顺序平滑过渡到最后整齐顺序**，不会看到中间抽搐，并且知道是谁调整的顺序。
5. 审计与治理日志：写入治理事件 `queue.reordered {session_id, by_user_id, mode, moved_count, skipped_count}`，App 队列面板顶部在多人操作时短暂显示一行小字「李四 刚刚调整了队列顺序」。

---

### 21.2 过期废弃消息的治理（异步系统的必然问题）

「过期废弃消息」在异步分布式系统里不是小概率事件，而是由**网络延迟、离线缓存、排队积压、自动重试、多设备协同**共同决定的结构性现象。我们把它系统性地分为 **两类本质** 与 **8 种具体形态** 来治理。

#### （A）两条总原则（先分清本质，避免把「过期」做成「丢消息」）

1. 严格区分「技术过期」与「语义过期」，处理方向完全相反：
   - **技术过期（Transport / Credential / TTL 过期）**：消息本身用户还想发，只是它依赖的某个凭证/票据/游标/文件句柄过期了（如 JWT 过期、`file_id` 过了 `expires_at`、预览 ticket 过期、分页 token 过期、同步 `cursor` 过期）。**正确处理是系统自动续期、重传、重签、刷新游标后接着投递，对用户零打扰，绝不丢弃文字**。
   - **语义过期（Intent / Context 过时）**：消息内容本身没坏，但时间太久或外部上下文变了，原样执行可能做错事（如离线时在电梯里写的「把刚才那个报错修了」，几小时后报错已被别人修好；审批已经超时或被别人处理；用户已经点了撤回但后台重试任务又活了）。**正确处理原则是「绝不静默丢弃原文，也绝不盲目自动执行」—— 优先自动转入草稿箱保留（或暂停确认），把最终决定权交给人，并给出「一键发送 / 编辑 / 丢弃」**。
2. 所有自动恢复/转存草稿的写回都使用 CRDT 追加插入，永不覆盖当前输入框：无论是超时转草稿、撤回回滚草稿还是发送失败补偿，合并回个人草稿时都作为**新段落追加在草稿末尾**，绝不用旧快照整体替换用户此刻正在输入框里敲的新内容。

#### （B）消息全生命周期状态机与取消矩阵（防「僵尸重试」的核心）

先明确一条消息在异步链路里的真实路径（7 个阶段）：

`① 本地草稿（本地 SQLite/Yjs）` → `② 本地待发 outbox（断网暂存手机端）` → `③ Gateway 已受理（River 任务 + Gateway outbox 表）` → `④ 投递在途（Gateway 正在向上游发 PUT /prompts，结果未知）` → `⑤ 上游队列排队中（queue 帧可见，未开始 turn）` → `⑥ 已进入 Turn 正在执行（turn.started）` → `⑦ Turn 已结束`

针对每个阶段，「撤回/取消」与「过期处理」的真实效果完全不同，**UI 文案与后端动作必须与阶段严格对齐，绝不给用户虚假承诺**：

| 当前阶段 | 用户点「撤回/取消」时系统真正执行的动作 | 撤回保证强度与如实反馈 | 过期废弃处理策略 |
| --- | --- | --- | --- |
| ① 本地草稿 | 清空草稿（需用户确认） | 100% 不发 | 草稿本身按 §6.4 永久保留，不做 TTL 强删（用户文字神圣不可侵犯） |
| ② 本地待发 outbox（未交到 Gateway） | 直接从本地待发队列删除该条记录 | **100% 保证不会发出**（因为从未离开手机） | 超过本地意图 TTL（默认 30 分钟，可配）未发出 → 自动移回草稿并提示，不自动发出（详见类型 1） |
| ③ Gateway 已受理但还在 River 排队（`pending`） | 同一事务把 Gateway `outbox` 状态置为 `withdrawn` 并取消 River 任务 | **100% 保证不会发到上游**（前提：Worker 在调度入口检查状态，见下方三检查点） | 超 TTL 未投递成功自动置 `expired_to_draft` 并把原文追加回发起人草稿 + 推送通知 |
| ④ 投递在途（上游请求已发出未回执） | 标记 `withdraw_requested` 并 cancel 当前 HTTP 请求 context；**等上游真实回执回来后再补救**（见下方「迟到响应处理」） | **部分保证 / 可能已送达**：UI 显示「正在撤回…（结果确认中）」，不能立刻显示「已撤回」 | 受 TTL 与上游 ack 状态约束，超时对账（GET `/prompts` 与 turns 查 `prompt_id`） |
| ⑤ 上游队列排队中 | 调上游 `POST .../prompts/{pid}:abort`（或 queue `:abort`）从上游队列撤回 | 撤回成功即返回 `{aborted: true}` 保证不再执行；若报 `40402` 说明它恰在此刻出队了 → 转入阶段⑥处理 | 队列中久候超阈值（默认 60 分钟）时标「久候」预警标签，**提供一键撤回**，由人确认（原因见类型 2 边界说明） |
| ⑥ Turn 已启动执行中 | **按钮不再叫「撤回消息」，改叫「停止当前轮」**（调用 §20.3 `:stop`） | 停止后续模型推理与工具执行，但已经发生的工具输出与历史保留 | 模型执行中若引用了失效附件，走 §18 模板 2 让模型知情 |
| ⑦ 已完成/已失败 | 无撤回概念，只能编辑重发（走 §20.4 Fork）或 `:undo`（受 §20.4 约束） | 不适用 | 历史保留 |

**Gateway River Worker 的三道协作式取消检查点（消灭僵尸重试的代码级机制）**：
- Worker 处理 `PromptDeliveryArgs` 时维护 `outbox_prompts.delivery_state`（`pending` / `dispatching` / `withdraw_requested` / `withdrawn` / `submitted` / `expired_to_draft` / `failed`）：
  - **检查点 1（Worker 刚启动）**：先读 DB（或 atomic 状态缓存）查 `outbox` 状态。若不是 `pending`（已是 `withdrawn` 或 `expired_to_draft`）→ 直接返回 `nil` 结束任务，**连一次上游 HTTP 都不发**（已取消的 River 任务即使因竞争被调度也绝不执行）。
  - **检查点 2（准备发 `PUT` 上游请求前）**：开短事务把状态 `pending → dispatching`（`UPDATE ... WHERE state='pending'` 乐观 CAS，若 `RowsAffected()==0` 说明状态已被撤回线程改为 `withdrawn`，放弃投递）。
  - **检查点 3（收到上游响应后写库前）**：读取响应结果时，若发现状态已被并发改成 `withdraw_requested` → **仍然如实记录上游已接收的事实**，并触发「补偿撤回」流程（见下方）。

**迟到响应与结果未知的对账处理（消除「幽灵执行」）**：
- 用户点撤回时若消息正处于阶段④（在途 `dispatching`）：
  1. Gateway 标记 `withdraw_requested` 并尽量中止本机 HTTP 请求（注意：**本机中止 HTTP 不等于上游没收到请求**，上游可能已经收到了并开始处理！）。
  2. 后台发起一次状态确认（查询上游 `GET /sessions/{sid}/prompts` 查 `active`/`queued` 是否含该 `prompt_id`，以及拉最新 `turns` 查 `prompt_ids`）：
     - 发现该 `prompt_id` **还在上游队列里未开跑** → 立即补调上游 `prompts/{pid}:abort` 把它撤下来！撤回成功后才向用户报告「已撤回」并把文字退回草稿。
     - 发现它**已经开始了 turn 执行**（或收到迟到的 `turn`/`user_message` 事件携带该 `prompt_id`）→ **绝不向用户隐瞒或隐藏这条消息**！客户端 UI 必须把该消息纠正显示为「已发出（迟到送达）」状态（Layer 3 曾隐藏的乐观气泡恢复显示正式 turn 内容，附小标签「取消前已送达上游」），并弹出 Snackbar 告知用户「撤回时任务已开始执行，已为你准备停止按钮」，提供一键「停止当前轮」。**宁可如实告诉用户已经执行了，也不能让用户以为没发而机器却在改代码！**
- 同理，客户端在任何时刻收到上游 WS 事件（`user_message.prompt_ids` 包含本地已标记 `cancelled/expired` 的 `prompt_id`），一律**以上游事实为准重新激活该条消息的正式展示状态**。

#### （C）8 类过期废弃场景的具体规则与参数表

| 类型 | 触发场景与判定依据 | 自动处理规则（默认策略） | LLM 是否知情 | 用户交互与恢复入口 |
| --- | --- | --- | --- | --- |
| **1. 本地/网关未投递消息超意图 TTL**（离线堆积过时） | 处于阶段②或③ `pending` 的消息，当前时间 - `created_at` > `intent_ttl_ms`（默认 **30 分钟**；用户可在设置选 `10 分钟 / 30 分钟 / 2 小时 / 24 小时 / 永不过期`） | **停止自动投递**：标记 `expired_to_draft`，原文与附件引用**追加合并回该用户的个人草稿**，取消其 River 任务 | **否**（模型根本没收到，不发消息打扰模型） | 会话列表该会话标橙色 `[过期草稿]`；用户下次打开会话或前台在线时收到温和系统卡：「1 条离线排队的消息已超过 30 分钟未发出，已放入草稿，请确认是否仍适用」+「立即发送」「去编辑」「丢弃」按钮（点「立即发送」视为用户重新确认意图，立即走正常投递，不受 TTL 再限） |
| **2. 上游队列内久候未执行的消息**（上下文已演进） | 已在上游 `normal` 队列里，距 `queuedInput.created_at` 超过 `stale_queue_warn_ms`（默认 **60 分钟**） | **不自动取消上游队列**（诚实边界：上游 loop 内部自动消费队列不经 Gateway，Gateway 无法在上游出队前做拦截闸门！），只做**提前预警标记** | 不主动注入（若之后用户撤回无需 LLM 知情） | 队列面板该项右侧显示琥珀小闹钟图标 + `已等 45m` / `久候` 小标签，点击弹出菜单提供「**撤回为草稿（稍后重新确认再发）**」（`:abort` + 退回个人草稿）、「立即插队」（`prompts::steer`）、「移到队首」。让用户在翻看队列时一眼识别哪些任务已经「放凉了」 |
| **3. 插队评估中 / 插队被拒（`steer` 状态）过期或失效** | `queuedInput.steer` 为 `'checking'` 或 `'refused'`（源码已核实由 `UserPromptSubmit` Hook 阻断触发拒绝） | `checking`：不打断，设最长关注时间 10s（若 10s 后仍在 checking 未变，重拉 `GET /prompts` 与 `queue` 对账）。**`refused`：上游已自动把它移到普通队列队首，绝不当作删除处理** | 否 | `checking` 行显示「插队评估中」并禁拖拽，可点撤回（`prompts/{pid}:abort`）；`refused` 行显示正常排队样式 + 辅助小标签「**已排至队首 · 插队未获放行**」（说明「插队请求未通过策略检查，消息已作为普通消息排在最前，下一轮执行」），提供「保持排队」「重新插队」（防连点 3s 冷却）、「撤回为草稿」三个明确操作 |
| **4. 附件 `file_id` 过期 / 原件丢失 / Mention 文件失效** | 发送前检查 `expires_at`（≤5 分钟视为临期）、上游 `41003`/`40407`，或 mention 的文件路径在宿主已不存在 | - **技术过期（Gateway 有原件）**：自动重传 `POST /files` 换新 `file_id`（最多 2 次），换完接着发，用户无感。<br>- **原件已丢失（本地与 Gateway 均无原件）**：投递前预检拦截，不发送带坏引用的消息 | 投递前拦截则**否**；若已进入 turn 后模型侧读不到媒体，按 §18 模板 2 告知模型「附件不可用、勿臆测内容」 | 草稿/附件栏上失效附件卡标红「已过期，原件不可用」并带「移除」和「重新选择替换」两个按钮，文字完整保留；移除失效附件后可一键继续发送。Mention 路径失效仅作轻提示不阻塞文字发送（模型自己会用工具核查路径） |
| **5. 撤回（Cancel）与在途重试竞态 / 迟到送达** | 用户在阶段③④点撤回，或撤回后收到迟到的 `prompt_id` 响应/WS 事件 | 严格走上方（B）状态机与三检查点：`withdraw_requested` 补撤上游 `:abort`；已在执行则触发诚实提示 | 否（不为了撤回发额外解释消息给模型） | 严格按「已撤回」「撤回确认中…」「取消前已送达（可一键停止）」三种真实结果反馈 UI，绝不显示虚假撤回成功 |
| **6. 排序/配置/元数据基准版本过期** | `base_queue_rev`、`fieldRev`、`metadata_rev` 落后，或文件 `41201 FS_CONTENT_CHANGED` | 先按「意图锚点/目标值」尝试 rebase（§21.1 与 §5 规则），无法 rebase 才判冲突 | 否（这是客户端/协同层并发冲突，与模型无关） | 队列冲突刷新最新快照；模型配置冲突 toast「模型刚被 XXX 改为 Y」；文件冲突提示刷新后对比，绝不自动覆盖他人新内容 |
| **7. 审批 / 问题确认过期或被终结** | 上游 `expires_at`（源码：`created_at + 24h`）、收到 `interaction` `status:'ended'`，或回复报 `41001/41002/40902` | UI 倒计时完全以**上游 `expires_at` 字段**为准（不自己瞎设 5 分钟假倒计时）；到期或收到 ended 立即置灰卡片；重新打开会话时拉 `GET /interactions` 对齐最新状态 | 上游自己会把取消/过期结果传给模型（如 MCP 过期返回提示模型重新发起调用） | 卡片显示明确终态与原因：`已由 张三 批准`、`已过期`、`已随会话停止/重启而取消`；过期或重启失效后提供「提醒模型重新发起确认」按钮（**发送提示模型重新发起当前需要授权的操作，由模型生成新的 tool call 走全新审批流**） |
| **8. 纯技术票据、令牌、游标与接管请求有效期** | JWT 15min、预览 `ticket` 5min、分页 `page_token`、`sync.cursor`、takeover 交接请求 | **全部自动静默续期/刷新/重置**，不打断消息投递，也不计入语义 TTL | 否 | - JWT：单飞 refresh 后重放 1 次，失败仅引导重新登录；<br>- 预览 ticket：401 ticket_expired 自动重签 `manifest` 重试一次；<br>- `page_token`（`40922`）：重拉首页；<br>- `cursor`/`epoch`：`sync.reset_required` 自动快照对齐；<br>- **Takeover 交接请求**（`mode: 'graceful'` 默认协商模式下，源码 `REQUEST_TTL_MS = 15_000` **15 秒**交接窗口，含 -5s 时钟偏差容忍；对应响应 `status: 'timeout'`）：UI 在 `graceful` 接管等待提示中显示 **15 秒倒计时**，超时或收到 `status:'timeout'`/`'declined'` 自动恢复可重发状态并提示「对方未响应或拒绝接管」（`mode: 'kill_background'` 为非优雅接管不依赖此倒计时，按钮文案与确认提示与优雅接管严格区分） |

#### （D）审批「绝不自动重放批准」的安全红线（单独强调）

在异步过期处理里，有一条安全底线绝不能碰：
- **绝不在 Gateway 或客户端缓存用户的 `approved` 决定并在新的 `interaction_id` 上自动重放**（例如「上次用户批准过同类命令，这次审批过期了就自动替他批了」—— 绝对禁止！）。
- 审批批准是**针对某一次具体工具调用参数与上下文、在某一个具体时间点做出的授权**（有时效性和上下文绑定）。一旦原审批过期、被取消或因进程重启失效，唯一合法的恢复方式是：**由 Kimi 模型重新发起一次新的工具调用审批请求**，让用户或协作者在最新的上下文里重新审阅并点击批准。Gateway 只能提供「提醒模型重新发起确认」的按钮（发送一条普通指令请模型继续当前任务并重新发起所需确认），**最终决定按钮必须由人亲手点**（若项目把权限模式设为 `auto` 则按上游权限策略自动执行，那是用户事先授权的权限模式，而非重放过期审批结果）。

#### （E）后台定时清理器（Staleness Sweeper，Go 实现）

为避免给每条排队/待发消息各起一个计时器 goroutine，Gateway 用一个统一的周期维护协程（`errgroup` 管理，**每 20 秒** tick 一次）：
1. 扫描 `outbox_prompts` 中 `state = 'pending'` 且 `created_at_ms + intent_ttl_ms < now` 的记录：逐个走 CAS 更新为 `expired_to_draft`（只有 CAS 成功的那个协程执行转草稿合并，保证不重复追加草稿），触发个人草稿 CRDT 追加更新并给该用户在线设备推 `draft.expired_restored` 通知（附带原文摘要）。
2. 扫描内存中的上游 `queue` 投影：计算 `now - queuedInput.created_at` 超过 `stale_queue_warn_ms` 的项，若其「久候」标记尚未推送过则给该会话在线客户端推一次 `queue_stale_flags` 轻量更新（更新列表小闹钟图标，幂等不刷屏）。
3. 清理过期的临时 `takeover` 倒计时状态与已无活跃 `prompt_id` 的内存软锁残留（时间轮 `timingwheel` 做精确短 TTL，本 Sweeper 做兜底对账，两者互补）。

#### （F）专项测试与验收清单（纳入 CI）

1. 队列顺序精确语义测试：
   - 验证 `:move` 传 `{}` 移到队尾、传自身 id 幂等不动、传不存在锚点返回 `40402`、传已消费 prompt_id 返回 `40402`；
   - 测试 `queue:order` 的 `reorder` 最少移动算法：对随机初始队列与随机目标队列（含子集目标与并发新增项，如 `[1,2,3,4]→[2,3,4,1]` 必须只产生 1 次 move）对比，断言生成的上游 `move` 调用次数精确等于 **`n - |LCS(current, targetFull)|`**（用 DP 算 LCS 长度做断言基准）且顺序模拟结果与 `targetFull` 完全一致；属性测试跑 ≥20,000 组随机排列（§22.17(K) 的 Go 参考实现已通过）。
2. 并发插队插队加塞测试：A 拖拽把 `p1` 放到 `p4` 前的同时，B 往队列尾部插入了新消息 `p_new`、上游又消费了队首一条 → 验证 A 的重排按意图锚点 rebase 成功、`p_new` 不被挤乱且所有在线客户端只收到一次最终合并后的 `queue` 广播（无中间抖动动画）。
3. `checking` 禁拖与 `'refused'` 行为测试：Mock `UserPromptSubmit` Hook 返回阻断 → 断言 `steer` 被拒后该项进入 `'refused'` 且排在队列最前（未被删除）；UI 显示「已排至队首 · 插队未获放行」，用户点「撤回为草稿」后该项从队列消失且文字出现在个人草稿里。
4. 意图 TTL 过期转草稿测试：断网在客户端本地 outbox 攒一条消息并修改系统/测试时钟前进 31 分钟（默认 TTL 30m）→ 恢复网络 → 断言该消息**没有自动发给模型**，原文完整出现在个人草稿中，列表出现 `[过期草稿]` 提示；用户点「立即发送」后才投递到上游。
5. 三检查点防僵尸投递测试：构造 100 次并发「投递与撤回同时发生」压测 → 对每次都在「Worker 已读取 pending 但还没发 HTTP」或「HTTP 在途」的精确窗口注入撤回：
   - 在检查点 1/2 前撤回的：断言上游收到 **0 次**该 `prompt_id` 请求；
   - 在 HTTP 在途撤回的：断言要么上游队列里被补撤成功（`:abort` 成功），要么 UI 如实显示「取消前已送达」并触发停止入口，绝不出现「界面显示已撤回但模型却在跑」的状态不一致。
6. 审批过期安全测试：模拟旧 `interaction_id` 过期返回 `41001`，断言 Gateway **从不**把缓存的 `approved` 响应转发到任何新的 `interaction_id`，且 UI 原卡片显示「已过期」置灰。


---

## 22. 全文审查补充：缺失的系统级契约与工程基座

本章是全文一致性 Review 后对**遗漏部分的统一补齐**。同时明确：前文中出现的字符串形式错误标签（如 `LOCKED`、`FIELD_CONFLICT`、`PATH_FORBIDDEN_BY_POLICY`、`QUEUE_VERSION_CONFLICT` 等）均为语义说明标签，**线上包络顶层 `code` 字段一律为整数**（上游透传用上游数字码，Gateway 自产错误用 §22.4 规定的 `42xxx` 数字码段），字符串标签统一放 `details.reason` 字段供人类调试阅读。

### 22.1 Monorepo 工程目录结构与任务基座

统一采用如下顶层结构（已修正早期里程碑里 `apps/app` 的不一致写法为 `apps/mobile`）：

```
<repo-root>/
  AGENTS.md                     # 项目根工程规范（含 §20.7 全部规则，供编码 agent 阅读）
  Makefile                      # 统一命令入口（codegen / test-unit / test-integration / build）
  docs/PLAN.md                  # 本方案
  apps/
    mobile/                     # Flutter App（iOS / Android 手机与平板）
      lib/
        main.dart  app.dart
        core/                   # api(REST/Dio+重试拦截器), ws, sync, db(drift), router, theme(KimiTokens), security, lifecycle
        features/               # auth, hosts(多 Host 管理), projects, sessions, chat, collab(草稿与在线), swarm, preview(侧边栏), settings, admin(网关管理诊断)
        l10n/                   # 中英文案（默认中文）
      test/  integration_test/  android/  ios/
  packages/                     # 纯 Dart 包（不依赖 Flutter 引擎，可在 Linux CI 直接 `dart test` 毫秒级跑）
    kimi_protocol/              # 上游 kap-server 协议 Dart 模型（由上游 zod JSON Schema 脚本生成）
    gateway_api/                # Gateway↔App 自建协议模型与 WS 帧类型（由 protocol/openapi.yaml 生成）
    composer_core/              # 输入框核心纯逻辑：ComposerDoc(Y.Doc) 定义与事务封装、ComposerSourceMap 双向偏移映射、wireCodec Dart 解析与序列化
    conversation_core/          # 会话核心纯逻辑：上游 turn/item reducer、ActivityRun/TurnFold 分组、sessionDisplayStatus 优先级、重试与错误码分类纯函数
  gateway/                      # Go module（Go 1.24+，CGO_ENABLED=0 静态构建）
    go.mod
    cmd/kimi-gateway/main.go    # 子命令入口：serve, pair, doctor, status, create-admin, install-hooks, uninstall-hooks, install-service, db-backup, db-migrate
    internal/
      auth/  tenancy/  upstream/  hub/  sync/  locks/  collab/  preview/  media/
      supervisor/  jobs/  admin/  autoheal/  store/ (含 bunstore/ 与 migrations/)
  protocol/
    openapi.yaml                # Gateway↔App 自有 REST 与 WS 控制帧契约单一事实来源（SSOT）
  tool/                         # 协议代码生成脚本（上游 zod -> JSON Schema -> quicktype）
  deploy/                       # systemd unit 模板、nginx 反代样例、Dockerfile、docker-compose.yml、migration SQL
```

把 `composer_core` 和 `conversation_core` 做成**纯 Dart 包（不 import Flutter material/services）**是刻意设计：CRDT 文档映射、mention 解析、reducer、状态优先级、错误分类都是纯函数，可以在没有任何模拟器的 Linux 服务器上 1 秒内跑完上千个单测与属性测试，CI 反馈极快。

统一 `Makefile` 目标：
- `make codegen`：跑 `protocol/openapi.yaml` → `oapi-codegen`（Go）与 Dart 模型生成 + 上游 zod JSON Schema → `quicktype`（Dart 模型 + 少量 Go struct）。
- `make test-unit`：Go 侧 `CGO_ENABLED=0 go test -race ./...` + 纯 Dart 包 `packages/*` 下逐个 `dart test`（不依赖模拟器）。
- `make test-store-matrix`：跑 SQLite 与 Postgres 双引擎 `storetest` 契约套件（Postgres 用本地 docker compose 起的 `postgres:16`）。
- `make test-integration`：拉起隔离临时 `KIMI_CODE_HOME` 的 `kimi web --json` + Go Gateway + mock LLM provider 的端到端测试。
- `make build-gateway`：`CGO_ENABLED=0` 交叉编译 Linux amd64/arm64 与 macOS arm64 静态二进制到 `dist/`。

### 22.2 Gateway HTTP 路由匹配优先级与上游代理白名单（安全关键）

如果 Gateway 只做「手机请求来了就原样转发给 `127.0.0.1:<kap-server_port>`」，那么任何一个普通登录用户都能直接调 `POST /api/v1/shutdown` 关掉宿主 CLI、改 `/config` 或写 `/providers` 篡改全局模型密钥、登出 OAuth 账号 —— **这是严重的越权漏洞**。因此 Gateway 路由必须实行以下严格规则：

#### （A）匹配优先级（从高到低）

1. **根路径系统端点**：`GET /healthz`、`GET /readyz`、`GET /metrics`（Gateway 自身的健康与指标，不代理上游同名端点）。
2. **Gateway 自有精确路由（优先于一切通配参数路由匹配）**：所有在 §22.5 总索引表中列出的 Gateway 自有/增强端点（`/api/v1/auth/*`、`/api/v1/admin/*`、`/api/v1/gateway/info`、`/api/v1/preview/*`、`/api/v1/jobs*`、`/api/v1/sync/list`，以及带自定义动作后缀的 `/api/v1/sessions/{sid}:stop`、`/api/v1/sessions/{sid}/prompts:commit`、`/api/v1/sessions/{sid}/agents/{aid}/queue:order` 等）。chi 注册时精确静态段与具名动作路由先注册，**不会被上游 `/sessions/{session_id}/{tail}` 这类通配路由吃掉**（特别注意 `prompts:commit` 这类带冒号的路径段，chi 精确匹配优先级高于 `{tail}` 参数匹配，在契约测试里加专门断言验证没有路由串线）。
   - 对**与上游同名但由 Gateway 增强的路径**（如 `POST /api/v1/sessions/{sid}:fork`、重命名/`POST /sessions/{sid}/profile`、`:cancel`）：客户端调 Gateway 时由 Gateway 自有 handler 接管（执行 ACL、字段锁、加 `metadata` 后**由 Gateway 服务端在内部去调上游的真实接口**完成实际操作），绝不因为路径同名产生死循环（Gateway 上游 client 直连的是 kap-server 内部端口，不是 Gateway 自身端口）。
3. **上游代理白名单（仅显式列出的路由允许透传，且必须先过 ACL 与参数过滤）**：
   - 读操作白名单示例（均已对照机器提取的上游真实路由表核验）：`GET /api/v1/workspaces`、`GET /api/v1/sessions`、`GET /api/v1/sessions/{id}`（会话详情由此接口获取，`data` 为平铺 session 字段）、`GET /api/v1/sessions/{sid}/agents/{aid}/turns`、`GET /api/v1/models`、`GET /api/v1/skills`、`GET /api/v1/sessions/{sid}/skills`、`GET /api/v1/sessions/{sid}/interactions`、`GET /api/v1/sessions/{sid}/context/summary`、`GET /api/v1/sessions/{sid}/context/items*`、`GET /api/v1/sessions/{sid}/file-history/*`、`POST /api/v1/fs::suggest`（**mention 首选补全接口**，补入白名单否则草稿 mention 会被 Gateway 自己拦截）、`POST /api/v1/workspace/fs::suggest`、`POST /api/v1/workspace/fs::search`、`POST /api/v1/workspace/fs::list` 等（以上 fs 搜索接口在 Gateway 转发前**必须校验请求中的 `roots` 或 `workspace` 目标目录全部落在当前用户有权限的项目 `root`/`additional_dirs` 或会话 `cwd` 内**，且强制覆盖 `stream: false` 或要求客户端显式传 false，防止用任意绝对路径扫宿主机目录泄露文件名或意外触发流式输出）。
   - 受控写/流代理白名单（只放行经过 ACL 与参数检查的具体操作）：`POST /api/v1/sessions` 不裸透传（改由 Gateway 自有新建会话 handler 接管，强制要求并去重 `draft_ulid` 或 `Idempotency-Key`，防超时重试产生双胞胎会话，见 §4.3 与 §22.17(C)）、`POST /api/v1/sessions/{sid}/steer`、`POST /api/v1/sessions/{sid}/prompts::steer`（注意它对应「已排队项插队」，不能被普通 prompt 提交绕过幂等 `commit` 逻辑 —— 对客户端暴露时也走 Gateway 队列检查与单飞）、会话动作白名单（`:archive`/`:restore`/`:compact`/`:undo` 等按各自锁与权限检查）、交互回复、队列动作、`POST /files`（改走 Gateway 附件入口加大小/类型检查）、`GET /files/{file_id}`、`GET /sessions/{sid}/media/{file_id}` 等。
   - **`GET /api/v1/meta`**：代理上游 `/api/v1/meta` 后**保留上游 `data` 全部字段原样不变**，只额外添加 `gateway_version` 与 `gateway_instance_id` 两个扩展字段返回（与 §16.6 修订一致）。
4. **默认拒绝（Deny-by-default）**：
   - **不在上述白名单内的上游 `/api/v1/*` 路径与方法一律拒绝**（返回 HTTP 403 + `code: 42012`），尤其是：`POST /api/v1/shutdown`（关机！）、`GET/PUT/PATCH /api/v1/config` 中的敏感修改、`/api/v1/providers*` 写操作与凭据查看、`/api/v1/oauth/*` 账号登出与切换工作区、`/api/v1/hosts*` 修改、`/api/v1/plugins*` 安装/写文件/执行命令、`POST /api/v1/fs::content` 与 `PUT /api/v1/fs::content`（`PUT` 写宿主任意文件严禁开放给普通客户端；`GET /fs::content` 也只允许经 §7.6 路径白名单包装后的专用预览入口内部调用，不对外原样开放）、`/api/v1/ui-preferences` 必须走 Gateway 的 ACL 过滤代理（见 §22.4(C)）而非裸透传。
   - 管理员如需在 App 上管理全局 provider/账号，后续单独做专门的脱敏管理页接口，绝不靠放开上游代理实现。

### 22.3 统一幂等键与上游 `ui-preferences` 操作类型规范

#### （A）Gateway 写接口的 `Idempotency-Key` 统一约定

- 客户端对所有非幂等 POST 写请求在 HTTP Header 携带 **`Idempotency-Key: <ULID>`**（每次用户点击/操作生成一个 ULID，网络超时自动重试**复用同一个 ULID**；用户手动重新发起一个新动作则生成新 ULID）。
- Gateway 建表 `idempotency_records(user_id, idem_key, endpoint, request_hash, http_status, response_json, created_at_ms)`，主键 `(user_id, idem_key)`，默认保留 24 小时：
  - 命中同 `user_id + idem_key` 且 `request_hash`（规范化 body 的 SHA-256）相同且已执行完 → 直接回放首次保存的响应（不重复执行）。
  - 同 key 但 `request_hash` 不同 → 返回 HTTP 409 + `code: 42002`（幂等键被复用于不同内容，提示客户端 bug 或异常重试）。
  - 首次请求仍在执行中（`in_flight`）→ 后续并发同 key 请求挂起等待首个执行结果（带超时），不并发重跑。
- 这条规范与具体业务幂等（`prompt_id`、`draft_ulid`、`client_file_id`）是叠加的双保险，实现者不需要为每个接口重新发明防重机制。

#### （B）上游 `/ui-preferences` PATCH ops 类型规则（源码 `ui-preferences/common/ops.ts` 核实）

客户端通过 Gateway 改上游界面偏好时，严格按 key 的 `merge` 类型选择 `op`（否则上游返回 `40942 UI_PREFERENCE_TYPE_MISMATCH`）：

| key 类型（`UI_PREFERENCE_DEFINITIONS` 中的 `merge` 值） | 示例 key | 正确 `op` 与 `value` | 错误写法 |
| --- | --- | --- | --- |
| `set` 或 `ordered`（数组型集合） | `sidebar.pinned_sessions` | `add` / `remove`，**`value` 是单个元素字符串（sessionId）**（源码内部 `[...items, op.value]`，传数组会被当成嵌套元素！） | `value` 传字符串数组 |
| `scalar`（标量字符串/枚举） | `composer.running_send_mode` | `set`（`value` 为字符串如 `'steer'`）或 `unset` | 用 `add`（报 40942） |
| `flag`（布尔开关） | `notice.running_send_steer_tip_dismissed` | `set`（**`value` 为布尔 `true`**）或 `unset` | `value` 传 `'1'` 字符串 |
| `map`（对象映射） | `sidebar.workspace_recency_floor` | `set_field`（带 `field` 键名 + `value`）或 `unset_field` | 用 `add` |

**Gateway 代理 `/ui-preferences` 的安全过滤**：上游 `ui-preferences.json` 是宿主全局共享文件，Gateway 在读写时必须以 `user_id` 隔离保护：
- 下发给用户的 `GET /ui-preferences` 响应中，`sidebar.pinned_sessions` 等包含会话 ID 的列表必须过滤掉该用户 ACL 不可见的 ID；
- 收到 `PATCH /ui-preferences` 包含 `sidebar.pinned_sessions` 的 `add/remove` 操作时，检查 `value` 中的会话 ID 对当前用户是否可见（不可见则忽略该条 op，不替用户把无权会话写进全局置顶或删掉他人置顶），并将变更限定在该用户有权操作的范围内。

### 22.4 统一错误包络与 Gateway 自有错误码段（`42xxx`）

所有 Gateway 返回给客户端的响应统一为上游兼容包络结构 `{code: int, msg: string, data?: any, request_id: string, details?: object}`：
- **成功**：HTTP 200（或 202 已受理）且 `code == 0`，`data` 为业务数据。
- **上游业务错误透传**：保留上游的 HTTP 状态码与上游数字 `code`（如 `40401`、`40901`、`40902`、`40931`、`41003` 等）和可读 `msg`，必要时在 `details` 中附加 `decided_by`、`holder` 等扩展上下文。
- **Gateway 自产错误**：使用专属 **`42xxx`** 数字码段（不与上游任何现有码冲突）+ 匹配语义的 HTTP 状态码；客户端判断逻辑**只认 `code` 与 HTTP 状态码，绝不解析 `msg` 文本**（`msg` 面向人类可中英文切换）：

| HTTP | `code` | `details.reason`（示例） | 含义与客户端固定处理动作 |
| --- | --- | --- | --- |
| 409 | `42001` | `LOCKED` / `MUTATION_LOCKED` | L1 结构变更租约锁被占用，`details` 含 `holder_name`/`action`/`expires_at_ms` → 短暂提示并禁用对应按钮 |
| 409 | `42002` | `IDEMPOTENCY_KEY_REUSED` | 同 `Idempotency-Key` 携带了不同 body → 客户端报错并重新生成 ULID 发起新动作（不自动重试） |
| 409 | `42003` | `FIELD_CONFLICT` | profile 字段级版本冲突，`details` 附最新 `agent` 状态 → 刷新选择器并提示「刚被 XXX 修改」 |
| 409 | `42004` | `QUEUE_VERSION_CONFLICT` | 队列排序无法自动 rebase → 用响应内最新队列快照替换本地重绘 |
| 409 | `42005` | `METADATA_CONFLICT` | 标题等元数据版本冲突 → 弹冲突对比 |
| 409 | `42006` | `INTERACTION_ALREADY_DECIDED` | 审批被他人抢先处理（`details` 含 `decided_by`/`outcome`）→ 等价于 `40902` 幂等收敛置灰卡片 |
| 403 | `42007` | `PATH_FORBIDDEN_BY_POLICY` | 预览文件路径越权或命中敏感文件黑名单（§7.6）→ 显示保护提示，隐藏重试按钮 |
| 413 | `42008` | `UPLOAD_TOO_LARGE` | 超过 Gateway 配置的单文件上传大小上限 → 提示压缩或分片限制，不重试 |
| 409 | `42009` | `ATTACHMENT_MISSING` | 发送前预检发现消息引用的附件原件已丢失 → 定位高亮失效附件卡，引导移除/替换 |
| 403 | `42010` | `TENANT_FORBIDDEN` | 三级租户 ACL 权限不足 → 提示无权限并刷新成员/会话列表（若是已被移出则关闭当前页） |
| 409 | `42011` | `AUTO_RECOVERY_FUSED` | 自动恢复已达预算上限（§18）→ 显示「手动继续」确认按钮 |
| 403 | `42012` | `PROXY_ROUTE_FORBIDDEN` | 命中未开放的代理路由（§22.2）→ 客户端视为调用错误上报诊断日志，不重试 |
| 426 | `42013` | `APP_UPGRADE_REQUIRED` | App 的 `sync_protocol_version` 低于 Gateway 支持范围 → 提示升级 App，保留本地缓存只读模式 |

### 22.5 Gateway ↔ App 接口与 WS 消息总索引（补齐缺失端点 URL）

前文散落在各章的接口在此汇总。此前只写了业务概念但未给具体端点 URL 的能力（项目软归档、项目/会话 ACL 成员管理、加入申请、Gateway 附件上传与缩略图、River 队列查询、个人草稿列表）在本节给出**正式确定的路径**，实现时以本表为准。

#### （A）认证、租户、项目归档与成员管理接口（补齐部分）

| 方法与路径 | 角色 | 说明 | 响应/幂等 |
| --- | --- | --- | --- |
| `POST /api/v1/auth/bootstrap` | 公开但需 bootstrap token | 首次初始化首个 admin（见 §22.6），初始化后立即失效 | 一次性 |
| `POST /api/v1/auth/login`、`POST /auth/refresh`、`POST /auth/logout` | 公开/持票 | 用户名密码登录、refresh 轮换、登出吊销 refresh token | 按 §4.4 |
| `POST /api/v1/auth/register` | 持有效邀请码 | 用邀请码注册新用户（body `{invite_code, username, password, device_name}`） | `Idempotency-Key` |
| `GET/POST /api/v1/admin/invites`、`DELETE /api/v1/admin/invites/{id}` | 系统 `admin` | 创建/查询/作废邀请码（可预置 `project_grants`） | — |
| `GET /api/v1/auth/pairing`（内网/已登录）/ `POST /api/v1/auth/pair` | 配对码持有人 | 获取配对二维码内容 / 用一次性配对码注册或换登录 token | 配对码单次有效 |
| `POST /api/v1/auth/change-password` | 登录用户 | 修改自己的密码（需旧密码） | — |
| `GET /api/v1/projects/{workspace_id}/members` | 项目成员 | 列出项目 ACL 成员与角色 | GET |
| `PUT /api/v1/projects/{workspace_id}/members/{user_id}` | 项目 `owner` | 添加或修改项目成员角色（`owner/editor/viewer`）；不能把自己降级到无 owner（最后一个 owner 保护） | `Idempotency-Key` |
| `DELETE /api/v1/projects/{workspace_id}/members/{user_id}` | 项目 `owner` | 移除项目成员（吊销其该项目的会话订阅权限） | — |
| `POST /api/v1/projects/{workspace_id}/join-requests`、`GET /api/v1/projects/{workspace_id}/join-requests`、`POST /api/v1/join-requests/{req_id}:approve`、`:reject` | 登录用户 / 项目 `owner` | 非成员申请加入项目与 owner 审批流 | `Idempotency-Key` |
| `GET /api/v1/sessions/{sid}/acl`、`PUT /api/v1/sessions/{sid}/acl` | 会话 `owner`/项目 `owner` | 会话级 ACL（`inherited` 或自定义 `members` 列表） | `Idempotency-Key` |
| `POST /api/v1/projects/{workspace_id}:archive`、`POST .../:restore` | 项目 `owner` | **项目软归档与恢复**（更新 `project_meta.archived`，归档项目默认隐藏且禁止新建会话/发消息） | — |

#### （B）会话、Prompt、队列、同步、附件、预览与 Jobs 接口汇总

| 方法与路径 | 用途与响应模式 | 参考章节 |
| --- | --- | --- |
| `GET /api/v1/gateway/info`、`GET /api/v1/meta` | Gateway 自描述；上游 `/meta` + Gateway 扩展字段 | §16.6（已修订） |
| `GET /api/v1/sync/list?since_rev=` | 项目/会话列表增量拉取（`changes` upsert + tombstone，`reset_required` 标记） | §4.1(B) |
| `POST /api/v1/sessions/{sid}/prompts:commit` | 发送消息统一入口：body 含 `{prompt_id, payload_source?: 'consume_room'|'fixed_payload', agent_id?: string (默认 'main'，侧聊传 btwAgentId), client_yjs_update?, content?, skills?, delivery?}`（在线默认 `consume_room` 先合并客户端增量再消费；离线重投 `fixed_payload` 用固定快照防重，§22.15(A)）；6s 内上游 ack 返回 `200 {state:'submitted'...}`，超时转 `202 {state:'dispatching', job_id}`；固定 body 幂等 | §17.3(B)、§22.15(A)、§22.16(D) |
| `GET /api/v1/outbox/{prompt_id}` | 按业务 `prompt_id` 查询 Gateway `outbox_prompts` 当前投递状态（`delivery_state`、`body_rev`、`accepted_as`、错误摘要、关联 `job_id`），供客户端杀进程恢复后在本地只有 `prompt_id` 没有 `job_id` 时对账乐观气泡 | §22.17(F) |
| `POST /api/v1/sessions/{id}:stop` | 统一停止：`{scope:'all_pending'|'active', include_background?, include_gateway_outbox?}`（`all_pending` 先撤队列再 cancel；`include_gateway_outbox` 默认 false，有未投递 outbox 时提示数量与一键撤回按钮） | §20.3 |
| `POST /api/v1/sessions/{id}:fork` | Gateway 封装分叉：`{mode:'clone'|'fork_after'|'fork_to_edit', turn_id?, title?}`（`Idempotency-Key` 防重） | §20.4 |
| `POST /api/v1/sessions/{sid}/agents/{aid}/queue:order` | 队列原子排序：`relative` 或 `reorder` + `base_queue_rev` | §21.1 |
| `POST /api/v1/sessions/{id}:markRead` | 标记会话已读并跨本用户多设备同步消除未读点 | §17.1(A) |
| `GET /api/v1/drafts` | 查询当前用户在当前 Gateway 上的所有个人草稿与参与共享草稿摘要列表（草稿箱跨设备列表） | §6.4(H) |
| `PUT /api/v1/attachments/{client_file_id}` | **上传文件原件到 Gateway**（`client_file_id` 作为幂等键；支持整包流式 `Content-Length` 或断点续传 Header `Upload-Offset`，返回 `{client_file_id, size, sha256, upload_state}`） | §6.5、§17.3(C) |
| `GET /api/v1/attachments/{client_file_id}` | 查询附件在 Gateway 的转存进度与上游 `file_id` 状态 | §17.3(C) |
| `GET /api/v1/attachments/{client_file_id}/thumb` | 获取 Gateway 生成的缩略图（支持 `If-None-Match` 304） | §7.6 |
| `POST /api/v1/preview/manifest` | 统一预览清单（返回 `PreviewManifest` 含带 `ticket` 的资源 URL） | §7.6(G) |
| `GET /api/v1/preview/file?ticket=<...>` | 带票资源流（图片、文本分块 Range 等；唯一票据流路径） | §7.6(G) |
| `GET /files/{file_id}`、`GET /sessions/{sid}/media/{file_id}`（经 `/api/v1` 前缀） | 鉴权代理上游文件/媒体下载（支持 Range 与 304，校验用户对该文件所属会话的权限） | §7.6 |
| `POST /api/v1/jobs:query` | 批量查询任务状态 `{job_ids: [...]}` → `{jobs: [JobInfo]}`（断线重连对账） | §17.3 |
| `POST /api/v1/jobs/{job_id}:cancel`、`POST .../{job_id}:retry` | 取消/手动重试任务（校验发起人或 admin 权限） | §17.3 |
| `GET /api/v1/sessions/{sid}/recovery-state`、`POST .../recovery:trigger`、`POST .../recovery:reset` | 自动恢复预算查询、手动触发恢复、重置预算 | §18.7 |
| 会话权限/通用透传与系统管理 API | 上游白名单路由见 §22.2；`/admin/process*`、`/admin/connections*`、`/admin/overview`、`/admin/events`、`/admin/diagnostics:*`、`/admin/sessions/{id}:resubscribe` 见 §16.6 表；另补 `GET /api/v1/admin/queues` 与 `POST /api/v1/admin/queues/{river_job_id}:retry`（查询 River 各队列积压/失败任务并手动重试失败 River 任务） | §16.2、§16.6、§17.4 |

#### （C）Gateway ↔ App WebSocket 消息类型总目录

WSS 端点统一为 `/api/v1/ws`（用子协议或 Authorization Header 传 JWT）。外层信封统一 JSON：`{type: string, request_id?: string, channel: 'sync'|'collab'|'admin'|'presence', payload?: object, bin?: string(base64 二进制，仅 collab)}`。

| 方向 | `type` 值（channel） | 用途与载荷要点 |
| --- | --- | --- |
| C→S | `sub.sync` / `unsub`（sync） | `{session_id, agent_id, cursor?}` 订阅增量；`unsub` 退订详情流（降级回列表投影） |
| C→S | `sync.digest`（sync） | `{items: [{session_id, agent_id, cursor}], list_rev}` 定期 30s 对账 |
| C→S | `composer.commit_send` / `composer.cancel_delivery`（sync） | 也可走 REST `:commit`（默认 REST，WS 备用）；载荷同对应 REST body |
| C→S | `collab.sync` / `collab.awareness`（collab） | `bin` 携带 Yjs Sync v1/v2 消息或 Awareness 消息二进制；服务端按房间与角色校验（viewer 拒写 sync 但放行 awareness） |
| C→S | `task.watch` / `task.unwatch` / `task.stop` / `task.background`（sync） | 透传封装上游 WS 任务命令（校验会话 ACL），`task.watch` 可带 `since_offset` |
| C→S | `ping`（系统） | 应用层心跳（15s），服务端回 `pong` |
| C→S | `admin.diag.subscribe` / `admin.diag.unsubscribe`、`admin.logs.subscribe`（admin） | 按需开启实时诊断指标流与日志流（admin） |
| S→C | `response`（系统） | `{type:'response', request_id, code, msg?, data?}` 对应带 `request_id` 的上行请求回复 |
| S→C | `pong`（系统） | 回复客户端 `ping`（上游 kap-server 的 `ping` 由 Gateway 在服务端侧直接回 `pong`，不转发给手机） |
| S→C | `sync.ready` / `sync.snapshot` / `sync.catchup` / `sync.reset_required`（sync） | 同步控制与快照/增量包，均携带最新 `cursor` 与 `head_marker`（§20.2(B)） |
| S→C | `sync.resync_required`（sync） | 慢消费保护主动要求客户端快照对齐（§16.2(A)） |
| S→C | `digest_ack`（sync） | `{ok, reset_channels?: [...], list_reset?: bool, head?: ...}` 对账响应 |
| S→C | `ev`（sync，或上游原 type 透传） | 上游事件流帧（`turn`/`item`/`item.delta`/`queue`/`agent`/`context`/`goal`/`todo`/`task`/`task.list`/`interaction`/`turns`/`turns.removed`/`turns.failed`/`notice`/`session_event`/`ui_preferences`）—— 统一包 `{type:'ev', session_id?, agent_id?, channel_seq?, last_cursor, payload: <原始上游帧>}`，客户端按 `last_cursor` 落游标并解包 `payload` 走 reducer |
| S→C | `session_summary.updated`（sync） | 列表投影状态翻转（running/待授权/未读等）实时更新，不含 token delta（§17.1(D)） |
| S→C | `interaction_decided`（sync） | `{session_id, interaction_id, outcome, decided_by, decided_at_ms}` 审批被处理广播（§5 L5） |
| S→C | `draft.bound` / `draft.expired_restored`（sync） | 新建草稿绑定真实 session；超 TTL 消息已自动转回草稿通知（§6.4、§21.2） |
| S→C | `prompt_delivery`（sync） | `{prompt_id, state:'submitted'|'failed', accepted_as?, error?}` 异步发送投递结果推送 |
| S→C | `job.updated`（sync） | 统一 `JobInfo` 进度推送（只推给发起人或会话授权成员） |
| S→C | `process.state_changed` / `gateway.notice`（sync） | CLI 进程状态变更广播（全员）与 Gateway 自愈/治理提示通知（可点停止自动恢复） |
| S→C | `presence.state`（presence/collab） | 房间在线人员摘要（非 CRDT Awareness 部分的成员在线进出通知，含头像昵称） |
| S→C | `access.revoked`（sync） | 用户被移出项目/会话 ACL 时推送并强制退订相关房间（§8.1） |
| S→C | `admin.diag.snapshot` / `admin.log.line`（admin） | 按需诊断指标帧与实时日志行 |

### 22.6 首个管理员初始化、邀请与扫码配对的完整闭环（补齐遗漏）

之前方案写了「管理员邀请制注册」但没说**第一个 admin 怎么来**，补全如下：

1. 初始化 Bootstrap（二选一，推荐 CLI 方式）：
   - **方式 A（推荐）：CLI 本机创建**：部署管理员在宿主机终端执行 `kimi-gateway create-admin --username admin`（交互式输入密码，或 `--password-stdin` 管道传入，避免密码出现在 shell history/`ps` 参数里！）。CLI 直接打开本地 SQLite 库检查 `users` 表若无同名用户则插入 `system_role = 'admin'` 记录并写入 Argon2id 哈希。
   - **方式 B：首次启动 Bootstrap Token**：若 Gateway 启动时 `users` 表完全为空且未通过 CLI 创建，Gateway 自动生成一个随机 `bootstrap_token`（32 字节随机 base64url）写入 `<data_dir>/bootstrap_token`（权限 `0600`）并在终端 banner 打印一次路径提示（不打印公网 URL 带 token）。此时 App 首次连上该 Gateway 登录页会显示「服务器尚未初始化管理员」，提供初始化表单提交 `POST /api/v1/auth/bootstrap {token, username, password}`（App 用户从服务器文件读 token 填入，或扫码终端 bootstrap 二维码）。创建首个 admin 成功后 Gateway 立即删除 `bootstrap_token` 文件并关闭该路由（后续调用一律 404）。
2. 新用户邀请注册：
   - `admin` 在 App「用户管理」里生成邀请码（系统角色默认 `member`），也可给项目 `owner` 发「项目邀请码」（自带该项目 `editor` 或 `viewer` 权限预授予）。
   - 邀请码记录表 `invite_codes(id, code_hash, system_role, project_grants_json, max_uses, used_count, expires_at_ms, created_by)`：**数据库只存邀请码哈希（SHA-256）不存明文**，默认有效期 72 小时、`max_uses` 默认 1；创建时仅在响应里返回一次完整邀请链接/二维码内容 `kimi-gateway://invite?url=<gatewayBaseUrl>&code=<plainCode>`。
   - 新用户 App 点「有邀请码？注册新账号」→ 扫码或粘贴邀请链接（自动解析服务器地址与邀请码，校验该服务器 `gateway_instance_id`）→ 填用户名密码 → `POST /api/v1/auth/register` 原子核销邀请码次数并创建账号、返回 JWT。
3. 扫码配对（`kimi-gateway pair`）与邀请的关系：
   - `pair` 生成的 `pairing_code` 本质就是一张**短期（5 分钟）单次使用的邀请/授权凭证**（存内存 map + 哈希校验），扫码后引导用户在 App 里完成登录或凭配对码一键注册绑定为该主机上的一个新账号。长期登录态一律是登录后签发的 refresh token 存安全存储，二维码里绝不编码长期 token。

### 22.7 客户端本地数据库（drift）版本升级与「清缓存绝不删草稿」铁律

1. 表按「可重建性」严格分类（Schema 注释与代码注释标明）：
   - **A 类 · 用户资产表（永不自动清除）**：`composer_states`、`composer_local_updates`（未发送草稿）、本地待发 `local_outbox`（未交给 Gateway 的发送记录）、`host_profiles`（主机配置列表）、`user_local_settings`（主题/默认发送模式）、`local_read_cursors`；安全存储 `flutter_secure_storage` 中的 token 凭据；文件系统里的 `draft_attachments/` 草稿附件副本目录。
   - **B 类 · 可重建缓存表（随时可清）**：上游会话列表投影、项目列表投影、`turns`/`items` 对话缓存表、`task` 缓存、`context_summary` 缓存、`fs_preview` 文本缓存、已同步完成的 River job 本地镜像记录；图片磁盘缓存（`extended_image` 管理的 cache 目录）。
2. App 设置页提供两个明确分离的清理按钮：
   - **「清理图片与对话缓存」（安全，默认推荐）**：只删 B 类表和图片磁盘缓存 —— 弹窗明确写「不会删除任何未发送草稿与待发消息」。
   - **「重置本机全部数据」（危险）**：仅在设置最底部高级区，点击后**强制扫描 A 类本地未发送草稿和待发 outbox 数量**，若有则红字列出「本机还有 N 条未发送草稿、M 条待发送消息未同步到服务器，重置后将从本机永久删除」，要求用户手动输入「确认重置」四字或长按 3 秒确认才可执行。
3. `drift` Schema 迁移安全：
   - `schemaVersion` 只增不减，每次升级在 `migration` 的 `onUpgrade` 中显式迁移对应表结构；**迁移前先在本地文件系统复制当前 `.sqlite` 数据库文件为 `backup_before_v<n>.sqlite`（保留最近 2 个版本备份）**。
   - 若新版本 `onUpgrade` 抛异常导致无法打开数据库：捕获后自动从备份副本恢复数据库并回滚 `schemaVersion` 兼容性保护（或进入「只读恢复模式」先把本地未同步草稿导出为文本/JSON 文件让用户保存，绝不直接 `deleteDatabase` 抹掉用户草稿重新建空库！）。
   - 注销某用户/切换账号：只切换当前激活的 `owner_user_key` 作用域，**不清除本地其他账号的 A 类草稿表**（除非用户在设置里单独清理）。

### 22.8 反向代理、上传/Body 大小硬上限与部署配置（上游数值已核实）

源码核实的两个上游数字：
- Prompt 提交 body 上限：`PROMPT_BODY_MAX_BYTES = 8 * 1024 * 1024`（**8 MiB**，`prompts.ts:107`，超限报 `41307 REQUEST_BODY_MAX_BYTES`）。
  - **硬性禁令**：向模型发送图片或文件时**一律先走文件上传拿 `file_id`，再用 `{type:'image', source:{kind:'file', file_id}}` 或 `{type:'file', file_id, ...}` 引用，禁止在 prompt JSON 里放 `base64` 大字符串内嵌图片/文件**（base64 会膨胀 33%，几张原图就超过 8 MiB 被 41307 拒绝）。我们的方案本来就采用 `file_id` 引用，这里作为不可违反的铁律写明。
- 文件上传限制：上游 `@fastify/multipart` 配置为 `fileSize: Number.MAX_SAFE_INTEGER`（上游几乎不限制单文件字节大小，只受宿主磁盘与反代限制）。因此 **Gateway 必须设置自己的上传上限保护宿主磁盘**：默认单文件上限 **`200 MiB`**（配置 `media.max_upload_mb`），超过在流式接收中立即中止并返回 HTTP 413 `code: 42008`。

Nginx 反向代理推荐配置（`deploy/nginx.conf.example`，用户公网暴露 Gateway 直接照抄）：
```nginx
server {
    listen 443 ssl http2;
    server_name kimi-gw.example.com;
    ssl_certificate     /etc/ssl/kimi-gw.fullchain.pem;
    ssl_certificate_key /etc/ssl/kimi-gw.key;

    # 略大于 Gateway 默认 200MiB 单文件上限（留 multipart 边界开销）
    client_max_body_size 210m;
    client_body_timeout 120s;

    location / {
        proxy_pass http://127.0.0.1:18800;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;

        # 流式与 WS 必须关缓冲，read timeout 拉长避免空闲长连接被砍
        proxy_buffering off;
        proxy_request_buffering off;
        proxy_read_timeout 3600s;
        proxy_send_timeout 300s;
    }
}
```
- `proxy_request_buffering off` 让手机上传大附件的流式字节实时边传边处理（配合进度条准确），不被 Nginx 攒满临时文件再转发的行为干扰（注意关闭请求缓冲后 Gateway 的 `Upload-Offset` 断点逻辑按流读取计数）。
- Gateway 只在 `server.trusted_proxies`（默认 `127.0.0.1/32`）匹配时才信任 `X-Forwarded-For` / `X-Real-IP`，防止公网直连客户端伪造 IP 绕过登录限流。
- frp 场景：用 `https` 类型插件或 TCP 端口透传 Gateway 的 HTTPS 端口；**绝不把上游 `kap-server` 的 58627 端口通过 frp 直接暴露到公网**（它只绑 `127.0.0.1`）。

### 22.9 超长粘贴、移动端隐私与 Deep Link 安全（补齐遗漏）

1. 超长粘贴自动建议转 `.txt` 附件（借鉴官方 `PASTED_TEXT_LINK_BASE` 概念但用更稳的文件通道实现）：
   - 用户往输入框粘贴超过 **4,000 字符**（或超过 80 行）的大段文本时，弹一个不阻塞的轻量选择 Sheet：
     - 「作为文本文件附件添加（推荐）」：把文本写入本地草稿附件目录的 `pasted-<时间>.txt` 文件，作为普通附件走 §6.5 附件上传与持久化管线（自动享受缩略预览、大小显示、跨进程恢复、以 `{type:'file', file_id}` 发给模型，不占用输入框 UI 长度也不撑爆 CRDT 字符串）；
     - 「直接粘贴为文本」：用户坚持内联则正常插入 `Y.Text`（仍按 `Text` 处理，但提醒占上下文）。
   - 好处：不需要在 `Y.Text` 里发明并解析私有的 `PASTED_TEXT` 链接格式，完全复用附件管线，持久化和预览零新增复杂度。
2. 移动端隐私保护：
   - iOS：默认在 App 进入 `inactive`/`paused` 时在窗口顶层盖一层纯品牌色隐私遮罩（防 iOS 多任务切换缩略图泄露会话代码、密钥或私聊内容），`resumed` 时移除（无感知）。
   - Android：设置里提供「禁止截屏与后台预览保护（FLAG_SECURE）」开关（默认关，方便用户截图分享会话；安全敏感团队可开启）。
   - 日志与崩溃上报：App 侧日志拦截器在写本地日志文件前对 `token`、`password`、`Authorization`、cookie 值做正则脱敏；Release 构建关闭 debug 调试输出。
3. Deep Link 安全白名单：
   - 自定义 scheme 如 `kimiapp://h/<host_id>/s/<session_id>` 只接受 `host_id` 参数在**本地已保存的 `HostProfile` UUID 列表**中存在的跳转；未登录或 `host_id` 不存在时跳到主机选择页让用户手动选，绝不接受任何通过 URL 参数传入陌生服务器地址或 token 并自动连接的行为（防恶意链接把客户端连到攻击者的假 CLI 服务器骗取输入内容）。

### 22.10 三方版本兼容与上游 `capabilities` 能力降级映射（补齐映射表）

#### （A）三方版本协商规则（App ↔ Gateway ↔ Kimi CLI）

握手时交换并核对：`sync_protocol_version`（当前 `1`）、`composer_schema_version`（当前 `1`）、`app_version`、`gateway_version`、上游 `server_version`：
- **前向兼容通用规则**：客户端解析 WS/REST 遇到不认识的 `type` 或多余 JSON 字段一律忽略不抛异常；Gateway 对客户端发来的未知可选字段忽略。
- **协议主版本不兼容**：Gateway 在 `GET /api/v1/gateway/info` 中声明 `min_supported_sync_protocol`；若 App 的 `sync_protocol_version` 低于它，Gateway 在订阅请求时回 `426` + `code: 42013`，App 弹出「请升级 App 以获得实时协同功能」，同时**保留已缓存内容只读浏览**，不直接白屏锁死。
- **草稿 `composer_schema_version` 升级**：Gateway 和客户端解析 `Y.Doc` 时若发现 `meta.schema_version` 高于自己认识的版本，只读渲染 `text` 文本部分并提示「草稿包含新版元素，升级 App 后可完整编辑」，不强行修改或覆盖该草稿的结构化 Map。

#### （B）上游 `meta.capabilities` 11 个布尔位到具体功能的降级映射（源码 `metaCapabilitiesSchema` 实测字段）

连接任何一台 Host（Gateway 或 Direct 直连）后都读取上游 `/meta` 的 `capabilities` 对象，按位控制 UI 与自动策略（缺失字段按保守 false 或默认值处理）：

| `capabilities` 布尔位 | 对应功能 | 为 `false`（或上游不支持）时的降级行为 |
| --- | --- | --- |
| `websocket` | WS 实时事件流 | 固定为 true（协议常量定义 `z.literal(true)`），为 false 时不进入实时模式提示服务异常 |
| `file_upload` | `/files` 上传图片与附件 | 隐藏/禁用上传按钮并提示「当前服务未开启文件上传能力」；纯文本发送不受影响 |
| `fs_query` | 文件搜索、mention 文件候选、目录浏览 | `@` mention 面板保留手动输入完整路径方式；目录选择器改手动输入路径 + `fs:stat` 验证 |
| `tasks` | 后台任务列表/任务流（`task` 帧与 `task.watch`） | 隐藏任务输出流面板；已有 `task` 帧状态若也不发则以子 agent 对话页为准，Swarm 详情退化为仅查看子 agent turns |
| `interactions_list` | `GET /sessions/{sid}/interactions` 主动拉审批列表 | 不主动调该 REST，完全依赖 WS `subscribe` 后服务端自动重发的 pending `interaction` 快照帧（上游本身每次 subscribe 都会重发 pending） |
| `session_wait` | `:wait` 长等待接口 | §17 的 `session_wait` 自动退回用上游 WS 事件（`agent` idle / `turn.ended`）驱动状态判断，不影响功能 |
| `agent_close` | 侧聊 agent `:close` 接口 | 侧聊关闭按钮提示「当前 Kimi CLI 版本不支持关闭侧聊会话，升级 CLI 后可用」（可先隐藏入口） |
| `session_continue` | `:continue` 断点续跑接口 | 隐藏「继续执行」按钮；§18 自动恢复的 B-1 `:continue` 通道禁用并自动改用「B-2 自定义恢复 prompt」或手动输入继续指令 |
| `prompt_submit_ack` | `PUT /sessions/{id}/prompts/{prompt_id}` 快速幂等提交与 `accepted_as` ack | 自动降级为兼容 legacy `POST /sessions/{id}/prompts`（body 同样带固定 `prompt_id`，`legacyPromptSubmissionSchema` 支持 `prompt_id`）并保留 Gateway outbox 防重；UI 对「排队」状态提示弱化为以对账轮询为准 |
| `mcp` | MCP 服务/工具相关能力与状态 | 缺失或非 true 时不展示 MCP 专属状态角标/详情提示（工具卡仍按通用 `tool_call` 渲染），不主动调用依赖 MCP 管理的扩展入口 |
| `feedback`（schema 中为 `z.literal(true).optional()`） | 官方用户反馈上报能力（我们 App 不使用） | 首版不调用上游反馈接口，字段缺失忽略（前向兼容忽略未知 capability 字段） |

> 注：`metaCapabilitiesSchema` 共 11 个键（`websocket/file_upload/fs_query/tasks/interactions_list/session_wait/agent_close/session_continue/prompt_submit_ack/mcp` 为 `z.literal(true)`，`feedback` 为可选 `z.literal(true).optional()`），上游在未开启某能力时可能给 `false` 或省略键 —— 客户端统一按「`value == true` 才开启，其余一律保守降级」解析，不要对字段不存在抛反序列化异常。另外 `prompt_submit_ack` 降级走 legacy `POST` 时注意其 HTTP 断连只中止状态等待、且仍会受 `promptAttempts` 影响，重试照旧先查队列/turns 对账。

### 22.11 量化性能与容量基线（非功能性验收目标）

给团队一组明确的、可压测验证的数值目标（测试环境 4 核 CPU / 8GB 内存 Linux 宿主）：

- 并发连接与吞吐：单 Gateway 支持 **≥500 个同时在线的移动端 WSS 连接**、跟踪 **≥200 个活跃会话**（其中 **50 个同时处于流式输出**）；在此压力下 Gateway 内部转发处理开销（不含上游执行和公网 RTT）P95 < 20ms，对手机的控制类请求（停止/审批）从 Gateway 收到到转交上游 P95 < 50ms。
- 冷启动与恢复速度：
  - App 冷启动到渲染本地缓存项目/会话列表 **< 300ms**；
  - 进入单个会话恢复本地草稿（含 20 个附件元数据、全文 < 200KB）到可打字 **< 100ms**（不等网络）；
  - Gateway 进程重启完成 DB 初始化、River 恢复和 100 个草稿房间加载（懒加载非活跃房间，活跃前 20 个优先） **< 2s**（不含上游 `kimi` 子进程自身冷启动）。
- 长会话内存窗口策略（防止几千轮会话撑爆手机内存）：
  - 客户端内存中的完整 `items` 只保留**当前阅读窗口附近 ±30 轮**，更远处已缓存到本地 `drift` 的 turn 仅保留轻量 header 占位或释放 `items` 引用；用户向上滚动接近时再从本地 SQLite 快速水合（无网络请求，已缓存页）。滚动到很前面加载新分页时同步裁剪最底部远离视口的内存 `items`（保留滚动锚点高度估计）—— 保证 **3,000+ turns 的超长会话**中端手机滚动仍保持 55–60fps、单会话内存占用稳定在 80MB 左右。
- 数据保留与自动备份默认配额：
  - `event_journal`：每会话通道 5,000 条或 2 小时窗口先到先清；治理事件表保留 7 天；审计日志保留 90 天；诊断临时 zip 10 分钟清理。
  - Gateway 自动数据库备份：内置每日定时任务（默认每天凌晨 03:30，可配）执行 SQLite `VACUUM INTO` 生成一致性压缩备份到 `<data_dir>/backups/gateway-YYYYMMDD.db`（Postgres 模式用 `pg_dump` 外部命令或提示运维配置定时任务），**保留最近 7 份自动轮换清理**；升级迁移前额外做一次即时备份（§22.7 本地同理）。

### 22.12 离线推送通知的现实边界与可选 Push Relay 扩展（补齐边界说明）

移动端系统限制必须如实说明，不能给用户「后台永远实时收推送」的错误预期：
- iOS：App 退到后台几十秒内进程会被挂起并断开 WSS；被用户划掉强杀后**任何自建 WebSocket 都无法在后台唤醒收消息**。Android 12+ 与国产 ROM 省电策略同样会限制后台长连接与自启动。
- 首版（M1–M4）交付的通知能力：
  1. App 前台与后台短暂存活期内的**本地通知**（`flutter_local_notifications`）：收到其他会话的审批请求、Goal 完成/失败、自己发送失败事件时弹系统横幅（前台时显示顶部小横幅不打扰当前打字）；
  2. App 回前台 / 启动时**立即拉取全局待审批汇总**（列表角标 + 聚合收件箱），配合 iOS `BGTaskScheduler` 后台刷新的尽力而为唤醒（不承诺必达）；
  3. 多主机同时在线模式下的跨主机本地通知聚合（§15.4）。
- 可选第二阶段「离线推送中继（Push Relay）」架构预留（本期只预留接口，不作为首版交付项）：
  - 若用户确实需要 App 完全被杀后也能收到审批提醒，部署一个公网可达的轻量 **Push Relay 服务**（独立小程序或服务，持有 Apple APNs `.p8` Token 认证私钥和/或 FCM 服务账号凭据）。
  - Gateway 在 `admin` 配置开启推送桥接后，遇到会话进入 `pending_interaction` 且目标用户不在线时，向 Push Relay 发送经 HMAC 签名的回调；Push Relay 根据用户设备表里的 push token 推送一条**最小载荷通知**（只含 `gateway_instance_id`、`session_id`、通知类型，**默认不含文件路径、命令或代码正文**，保护隐私）。
  - 手机点击通知打开 App 后通过 deep link 跳到对应 Gateway 和会话拉取实时详情。
  - 预留接口：Gateway 侧抽象 `Notifier` 接口（首版实现 `NullNotifier`/日志实现，后续加 `PushRelayNotifier`），数据库预留 `push_devices(user_id, platform, push_token, gateway_instance_id, created_at_ms)` 表，App 预留推送权限申请与 token 注册入口（设置页默认关闭）。

### 22.13 本次全文 Review 处理的冲突清单摘要（备查）

为确保团队后续阅读旧注释或旧分支时不疑惑，本次 Review 原地修订并统一的冲突点记录如下：
1. **草稿键三套格式并存** → 统一为 §6.4 三元组主键 `(host_id, owner_user_key, scope_key)`（`s:{session_id}:a:{agent_id}` / `n:{workspace_id}:{draft_ulid}`），修正了 §7.3 侧聊与 §15.2 的旧写法。
2. **同步游标线上字段不统一**（`cursor` 与裸 `known_epoch/last_seq` 混用）→ 线上协议统一只传不透明 `cursor`（`sub.sync`、`sync.digest`、Catch-up 均已统一），`epoch/last_seq` 仅作 `cursor` 解码后的内部字段说明。
3. **Prompt 重试次数与机制两处表述差异** → 统一为 River `MaxAttempts = 5`（首次 + 4 次重试，`Worker.NextRetry` 实现 2/5/15/30s + jitter），并受 §21 取消检查点与意图 TTL 约束。
4. **`GET /api/v1/meta` 在 Gateway 上的 schema 冲突** → 改为透传上游全部原生字段（尤其保留上游布尔对象 `capabilities` 不被覆盖）并仅追加 `gateway_version`/`gateway_instance_id`；纯 Gateway 信息走新增的 `GET /api/v1/gateway/info`。
5. **预览票据流路径两个别名** → 统一为 `GET /api/v1/preview/file?ticket=...`（移除 `/preview/raw` 别名）。
6. **Bun 迁移 API 与运行时验证** → 第二轮实测进一步发现 `MustRegister` 在普通文件名中会因文件名不匹配 panic，最终统一并实测通过为 `migrate.NewMigrations()` + **`migs.Discover(embed.FS)`**（文件命名 `0001_init.up.sql`/`.down.sql`）+ `NewMigrator(db, migs)` + `Init/Lock/defer Unlock/Migrate`；River 迁移统一改为程序内嵌 `rivermigrate` 包执行（无需外部 CLI）；SQLite DSN 自动规范补 `file:` 前缀。
7. **字符串错误标签与数字 `code` 混用** → 明确顶层 `code` 恒为整数（上游码透传 + Gateway 专属 `42xxx` 段），字符串语义标签移入 `details.reason`。
8. **`running_send_mode` 默认值与 `flag` 偏好类型** → 明确官方默认 `'steer'`、本 App 多人默认 `'queue'` 是有意产品差异；`notice.running_send_steer_tip_dismissed` 写明必须传布尔 `true`（防 `40942`）；补全 `ui-preferences` 各 merge 类型的 `op`/`value` 精确规则。
9. **双地址可能误配两台不同机器的风险** → 新增 LAN 与公网地址 `gateway_instance_id` 一致性校验，不同实例拒绝绑定为同一 Host 双线路。
10. **补齐遗漏的系统级能力**：Monorepo 结构与纯 Dart 包、上游代理白名单（防 `/shutdown` 越权）、统一 `Idempotency-Key` 与错误码 `42xxx`、Gateway↔App REST/WS 消息总索引、补齐 ACL 成员/项目软归档/附件上传/Jobs/邀请码全部缺失端点 URL、首个 admin 初始化与邀请闭环、本地 DB 升级备份与「清缓存不清草稿」、Nginx 反代与 8MiB/200MiB 限制、超长粘贴转 `.txt` 附件、隐私遮罩与 Deep Link 白名单、`capabilities` 十位降级表、量化性能指标与内存窗口、离线推送边界说明。


### 22.14 第二轮深度审计记录（源码路由表机审与官方 API 核验，备查）

第二轮审计改变方法：不再只读文档文本比对，而是**用 Python 脚本从 `kap-server/src/routes/*.ts` 自动提取所有真实的 `method + path` 路由表**，逐一核对方案引用的上游 URL 与 HTTP 方法；同时把所有 fenced `go` 代码块抽出逐行审编译签名，并对照 River 官方最新文档（`riverqueue.com/docs/bun`、`/docs/database-drivers`、`/docs/inserting-and-working-jobs`）与 pkg.go.dev 核验 `Client[TTx]` 泛型签名，以及对 `kap-server` 启动期 WS upgrade 与 systemd 运行身份做安全核查。发现并原地修复了以下问题：

1. **上游 HTTP 方法与路径机审纠偏（脚本比对路由表）**：
   - 配置修改上游是 **`POST /api/v1/config`**（不是 `PUT /config`）；方案已改 `GET /config`（读）并注明写操作在 Gateway 层禁透传。
   - **上游不存在 `GET /sessions/{id}/profile` 路由**（只有 `POST /sessions/{session_id}/profile`）：已从 §22.2 代理白名单删掉该项并去除「（若有）」含糊写法；读会话详情统一用 `GET /sessions/{session_id}`，并写明其 `data` 是 session 字段平铺（非 `{session:...}`），与 `POST /profile` 返回 `{session, agent}` 的包装区分开。
   - 会话导出路由是 **`POST /api/v1/sessions/{session_id}/export`**（不是 GET，返回 `application/zip` 流；可选 body `web_log` ≤256KiB、`desktop`）：已修正 §1.2、§7.3、§7.5、§17.3 的方法说明。
   - 模型目录动作 `POST /models/{tail}`（非 GET `/models/{tail}`）：已修正 §1.2。
   - 原生批量动作 `/sessions::{action}` 经源码确认**只有 `archive` 和 `restore` 两种**（body `{ids}` ≤5000，逐项返回结果），没有原生批量删除：已补入 §1.2 并明确批量删除走 Gateway Job 逐项执行。
2. **响应枚举与错误码精确化（源码 schema 核实）**：
   - `:compact` 响应精确为 `{accepted_as: 'compact' | 'queue', prompt_id}`（补全枚举含义与取消预约关联的 `prompt_id`）。
   - `takeover` body 精确为 `{mode?: 'graceful'|'kill_background'|'cancel', request_id?}`，响应 `status` 精确为 `accepted | already_writable | declined | timeout | cancelled`；15 秒 `REQUEST_TTL_MS` 明确对应 `graceful` 模式的协商交接窗口（含 -5s 时钟偏差容忍），与 `kill_background` 区分。
   - fork 时 worktree 初始化中返回的错误码由 `stateInvalid` 确认为 **`40943 WORKTREE_STATE_INVALID`**（不再只写函数名）。
   - `turns` 分页参数核实为 `before_ordinal` 与 `page_size`（1–200，默认 50），与文档一致。
3. **WS 直连鉴权与 Origin 规则补全（`start.ts` + `origin.ts` 源码）**：
   - 上游 WS upgrade 同时支持 **`Authorization: Bearer <token>` 头（优先）与 `kimi-code.bearer.<token>` 子协议**两种凭据；无 `Origin` 头的原生客户端直接通过 Origin 校验（`origin === undefined → true`）。已明确推荐 Direct 模式原生手机用 `Authorization` Header 且不主动设 `Origin` 头。
4. **River 与 Bun 官方集成对齐（避免泛型/签名编译错误）**：
   - 核实 `riversqlite.New(dbPool)` 返回驱动对象传给 `river.NewClient`，得到 `*river.Client[*sql.Tx]`；**Postgres 侧改用官方 Bun 集成专用驱动 `riverdatabasesql.NewWithPgxListener(sqlDB, listenerPool)`**（配 `pgx` stdlib `sql.Open("pgx", ...)` 作为 `sqlDB`，单独 `pgxpool` 仅做 LISTEN/NOTIFY），使得 **SQLite 与 Postgres 两种模式下 `riverClient` 的 Go 类型统一都是 `*river.Client[*sql.Tx]`**，与 Bun `*sql.Tx` 直接共用事务（避免 `riverpgxv5` 的 `TTx=pgx.Tx` 与 `*sql.Tx` 不匹配问题）。
   - prompt 重试节奏由全局 `RetryPolicy` 改为 `PromptDeliveryWorker` 级覆写 **`NextRetry(job)`**（只作用于 prompt 队列，不改附件与维护队列节奏）。
   - 补充 River 优雅停机顺序（先停新流量与 River `Stop`/`<-Stopped()`，再停子进程与上游 WS，最后关 DB/ListenerPool）。
5. **单连接池自死锁防护与 `riversqlite` 稳定性测试加固**：
   - 补充硬铁律：`RunInTx`/`WithTx` 事务闭包内严禁调用非事务的 `s.db` 查询或 `JobList`/`Insert`（在非 Tx 方法去 1 连接池要第二条连接会永久自死锁）。
   - `riversqlite` 官方标注为实验性/早期测试阶段：在 §17.4 风险提示之外，要求 **M0/M2 对 River-SQLite 跑持续 soak 压测**（24 小时高并发入队/重试/`JobSnooze` 稳定性测试）验证后再大规模铺开。
6. **systemd 运行身份安全修正**：删除会以 root 运行的无 `User=` 系统级 unit 默认模板，改为默认推荐 **用户级 `systemd --user` 服务 + `loginctl enable-linger`**（天然共享目标用户 `~/.kimi-code` 与 `HOME`），系统级安装必须显式指定 `User`/`Group`/`Environment=HOME=`。


#### 附：第二轮审计的实机编译与运行时验证记录（非纸面推断）

审计过程中在本机构建机（Go 1.27.5，`CGO_ENABLED` 默认，测试中 `OpenStore` 使用纯 Go `sqliteshim`/`modernc` 路径）拉取了真实依赖包做了两类验证：

1. **`go build` 真实类型编译通过（验证版本：`bun v1.3.0`、`river v0.51.3`、`riversqlite v0.51.3`）**：
   - 文档 §19.3 的 `OpenStore` 函数完整编译通过 —— 证实 `riversqlite.New(sqldb)` 和 `riverdatabasesql.NewWithPgxListener(sqldb, listenerPool)` 传给 `river.NewClient` 后**推导出的类型确实都是 `*river.Client[*sql.Tx]`**；
   - §19.4 的 `s.BunDB.RunInTx` + `s.River.InsertTx(ctx, tx.Tx, p, &river.InsertOpts{Queue:..., MaxAttempts: 5, UniqueOpts: river.UniqueOpts{ByArgs: true}})` 完整编译通过（证实 `InsertOpts` 指针形式兼容）。
2. **真实 SQLite 端到端运行时测试通过（`go test` PASS）**：
   - 流程：临时 SQLite 文件 → 用程序内 `rivermigrate` 跑 `DirectionUp` 迁移 → 用 `bun/migrate` `Discover(embed.FS)` 跑 `0001_init.up.sql` 建业务表 `draft_updates`（含唯一索引 `(room_key, seq)`）→ 通过 `OpenStore` 打开 Bun 和 River → 在同一个 `BunDB.RunInTx` 事务里执行 `tx.NewInsert()` 业务写入 + `InsertTx` 投递任务 → 启动 `riverClient.Start(ctx)` 与测试 Worker。
   - **提交分支断言通过**：业务表行写入成功，Worker 在超时内真实消费了该任务（消费计数 `== 1`）。
   - **回滚分支断言通过**：在事务闭包内完成同样的业务表写入 + `InsertTx` 后返回 `error` 强制回滚 → 查询业务表该行 `COUNT(*) == 0`，且队列中不存在该 River 任务 —— **从实机运行层面证明了跨 Bun 与 River 的事务性 Outbox 原子性在 SQLite 单连接池下真实成立**。
   - 测试中额外确认：`riverClient.InsertTx` 的 `tx` 参数不可传 `nil`（传 nil 会触发底层 panic，非事务插入必须调 `riverClient.Insert`）。


### 22.15 第三轮审计补充：发送防丢字协议、Gateway/Direct 双命令适配矩阵与订阅边界

第三轮审计聚焦**数据契约与不同模式下的真实执行路径**，发现并解决了以下四个高危或易错问题（相关章节已原地修订，本节给出完整规范）。

#### （A）发送「先合并客户端状态再消费」与在线/离线双模式（修掉弱网发送丢字与离线重投发两遍的隐患）

**问题 1（在线弱网丢字）**：用户点发送时，本地刚敲的字可能还在本地 `Y.Doc` 里、尚未通过 WS 同步到 Gateway 房间。若只让 Gateway 消费服务端内存草稿，就会把旧文本发出去、漏掉最新未同步的字。
**问题 2（离线重投发两遍）**：用户离线点发送时，本地已把文本从输入框乐观移除并放进本地 outbox；等网络恢复重投时，如果既重投这份内容、又让 Gateway 去消费共享草稿，同一段话可能在草稿里又存在一份导致重复发送。

**统一解决方案**：Gateway 发送接口（`POST /api/v1/sessions/{sid}/prompts:commit` 与 WS `composer.commit_send`）的请求体使用显式判别字段 `payload_source`：

| `payload_source` 模式 | 适用时机 | 请求关键字段 | Gateway 在 `room.mu` 房间锁内的精确执行步骤 |
| --- | --- | --- | --- |
| `'consume_room'`（在线默认） | 手机当前能连上 Gateway，直接消费当前草稿发送 | `{payload_source:'consume_room', prompt_id, client_yjs_update?: base64, delivery?: 'queue'\|'steer'}` | 1. 幂等检查（`prompt_id` 已存在直接返回已知状态）→ 2. **先应用 `client_yjs_update` 合并进权威 `Y.Doc`**（先单独执行 CRDT 合并）→ 3. 从合并后的最新文档读取文本、附件与技能状态 → 4. 用固定快照字节生成 `body_json` 写 `outbox` + River `InsertTx` 事务，并在**独立纯写事务**里执行 §6.5(F) 的消费删除 → 5. 把合并与消费产生的 CRDT update 广播给房间所有协作者，**同时在 HTTP 响应里附带 `updated_doc_state`（消费完成后的 `Y.encodeStateAsUpdate`）返回给发起人** |
| `'fixed_payload'`（离线待发/失败重投） | 本地离线时已经乐观消费过草稿并把内容存进了本地 `local_outbox`，现在网络恢复进行投递 | `{payload_source:'fixed_payload', prompt_id, content: <固定 content 块数组快照>, skills?: [...], delivery, client_yjs_update?: base64}` | 1. 幂等检查 → 2. 若带 `client_yjs_update` 则合并进云端草稿房间（仅用于把用户在离线期间又新写的后续文字同步上云，**不删除草稿其他内容**）→ 3. **直接使用请求携带的固定 `content`/`skills` 快照**生成 `body_json` 投递（不再从草稿二次取内容、也不二次删除草稿！） |

关键工程细节说明：
1. **首版 `client_yjs_update` 直接传完整 `Y.encodeStateAsUpdate(localDoc)`**：CRDT `ApplyUpdate` 幂等，重复部分不会重复插入，一个普通草稿几 KB~几十 KB，HTTP 携带毫无压力，省去维护 state vector 差异编码的复杂状态（设置上限如 2MiB 防止异常超大包，超出则先走 WS 增量同步再发不带 payload 的请求）。
2. **发起端与旁观端同步清空且不怕收两次**：发起端通过 HTTP 响应里的 `updated_doc_state` 立即 `applyUpdate` 到自己的本地 `Y.Doc`（弱网时即使 WS 广播晚到或没收到，发起端也能马上清掉已发走的字）；同时 Gateway 把消费 update 通过 WS 广播给其他在线协作者。由于 CRDT 幂等，发起端随后再从 WS 收到同一份 update 时重复应用完全无副作用，两端最终一致。
3. **遵守 `ygo` 锁规则不嵌套事务**：合并 `client_yjs_update`（CRDT `ApplyUpdate`）与执行消费删除（`doc.Transact`）**分步先后执行，不在同一个 `doc.Transact` 回调内部调用 `ApplyUpdate`**，避免 `ygo` 文档锁重入死锁；两者都在外层 `room.mu` 互斥锁内完成以保证逻辑顺序。
4. **本地离线乐观气泡与回执关联**：`fixed_payload` 首次进入本地待发时，客户端在本地个人 `Y.Doc` 中删除被带走的内容（仅个人草稿模式下做本地移除；共享草稿离线时不支持离线修改共享草稿 —— **共享输入框模式离线时禁止点发送，提示「共享草稿需在线发送以避免与他人冲突」，离线时只能发自己的个人草稿副本**！这条规则彻底避免离线状态下多人共享草稿的意图歧义，强烈建议首版采用）。重投过程中气泡显示「网络恢复投递中」，拿到 `submitted` 后转正式气泡。
5. **空消费防御与发起端增量应用（第五轮 StrictMode 连点保护）**：
   - `consume_room` 在第 4 步构建 `content`/`skills` 后，若结果**文本块为空且无附件且无 `skills`**（典型来源：用户极快连点两下，第一次点击已把文本消费干净，第二次以不同 `prompt_id` 进临界区读到空草稿，或者再叠加 B 刚敲的一个字）→ Gateway **直接拒绝受理并返回 `40001`（`msg: 'nothing to send'`，不创建 `outbox` 行也不入队 River）**；客户端收到 `40001 nothing to send` 时不弹红色报错，静默清掉这次多余的乐观占位气泡。客户端同时在上层加同步点击闩锁防止连点产生第二个 `prompt_id`（见 §22.17(C)）。
   - 发起端收到 `updated_doc_state` 或 WS 消费 update 时**只做 `applyUpdate(doc, bytes, 'gateway-consume')` 增量合并，绝不替换本地 `Y.Doc` 实例、绝不把 `TextEditingController` 整串 `text = ...` 覆盖重置**（整串覆盖会打断用户正在输入的拼音 composing 并把未同步的新击键搞乱；纯 `applyUpdate` 由 CRDT 保证已消费旧 item 被墓碑删除、请求在途期间新敲的 item 原样保留，光标/selection 只需 clamp 到映射后 display 长度）。

#### （B）Gateway vs Direct 双模式命令适配矩阵（防 40001 与 zod 静默剥离字段导致错执行）

**源码风险警示**：上游 `kap-server` 的部分请求 schema（例如 `sessionForkSchema`）没有 `.strict()` —— Zod 默认行为是**静默剥离未知键**。如果客户端在 Direct 裸连模式下把 Gateway 自定义接口请求直接发给裸 kap-server：
- 调 `POST /sessions/{id}:fork` 带 `{mode:'fork_after', turn_id:'xxx', title:'...'}` → `mode` 和 `turn_id` 被 Zod 静默剥掉，`turn_index` 没传 → **用户点了「从指定轮分叉」，结果上游执行了全量克隆，而且不报错**！
- 调 `POST /sessions/{id}:stop` → 上游 `sessionActions` 没有 `'stop'` → `parseActionSuffix` 返回 `40001 unsupported action: stop`。
- 调 `/queue:order`、`/prompts:commit` → 路径不存在或路由不匹配返回 404/40001。

**解决方案（实现架构硬性约束）**：
1. 客户端 `features/chat` 等 UI 层**不直接拼上游 HTTP URL**，统一依赖抽象接口 `SessionCommandPort`（Dart interface），由工厂按当前 `HostProfile.mode` 注入两个实现之一：`GatewayCommandAdapter` 与 `DirectKapCommandAdapter`。
2. 同理在 Gateway 内部：Gateway 的 HTTP handler 收到客户端自定义 DTO 后，**必须构造全新的上游请求 DTO struct**（只含上游 schema 的合法字段如 `{title, turn_index}`），再发给上游 kap-server 同名端点 —— **绝不把客户端原始 JSON body 原样反代转发给上游同名动作**。
3. 完整功能映射表（Direct 模式下如何实现同等用户功能或明确降级）：

| 功能 | Gateway 模式（`GatewayCommandAdapter`） | Direct 裸连模式（`DirectKapCommandAdapter`） |
| --- | --- | --- |
| 发送消息 | `POST .../prompts:commit`（携带 `client_yjs_update` 先合并再消费；River outbox 后台续投，手机断网不影响 Gateway 投递） | 直接 `PUT /sessions/{sid}/prompts/{prompt_id}`（body 仅 `{content, delivery, skills?, metadata?}` 合法上游字段；固定 `prompt_id` + 固定 body 本地 outbox 重试）。**源码纠正（第五轮）**：`PUT` 的 `intake.signal` **不随手机断网/HTTP 断开而 abort**（断开后上游仍会完成投递入队，比旧描述更不容易丢消息，但也意味着「手机断网=自动取消发送」不成立）：重连后必须先查 `GET /prompts` 与最新 turns 核对 `prompt_id` 再决定是否补发；用户主动取消或需要中止未入队的 intake 时，必须显式调上游 `POST .../prompts/{pid}:abort` |
| 停止当前轮 / 全部停止 | `POST .../{id}:stop {scope}`（Gateway 加锁原子执行先撤队列再 cancel） | **客户端本地串行编排**：`scope=='all_pending'` 时先 `GET .../prompts` 拿 `queued` 列表 → 逐个并发（限 6 个）调原生 `POST .../prompts/{pid}:abort` → 再调原生 `POST .../{id}:cancel`；`scope=='active'` 直接调原生 `:cancel`。注意上游 `inbox` 队列在客户端断网后无 Gateway 代理锁，其他并发客户端同时发消息时以重拉 `GET /prompts` 对账收敛 |
| 队列顺序修改 | `POST .../agents/{aid}/queue:order`（Gateway 最少 move + 合并广播一次） | 客户端本地计算最少 move 序列，逐个调原生 `POST .../agents/{aid}/queue/{pid}:move`（**body 仅 `{before_prompt_id?}`**，不带 `base_queue_rev`/`mode` 等自定义键），完成后重拉 `GET .../prompts` 对齐；遇 `40402` 重拉快照停止后续移动 |
| 分叉 3 模式 | `POST .../{id}:fork {mode, turn_id?, title?}`（Gateway 翻译） | **客户端在 Dart 层翻译为原生 body**：`clone` → 原生 `:fork {title?}`；`fork_after`/`fork_to_edit` → 客户端从本地/远端拉到的 turn 列表取该 turn 的 **`turn_number`**，传原生 body `{title?, metadata?, turn_index: turn_number}`（**绝不把 `mode` 字段发给裸上游**）。`fork_to_edit` 随后客户端对新会话最新 turn 的字符串 `turn_id` 调 `:undo {turn_id}`（捕获 `40911` 降级）并在本地草稿写入原文 |
| Pin 置顶 | Gateway ACL 过滤代理上游 `/ui-preferences` + 用户个人视图 | 仅写本地 `drift` 表，**不调上游 `/ui-preferences`**（避免共享 token 用户互相改置顶） |
| 列表活动图标与实时角标 | Gateway `list_projection` 推 `session_summary.updated` | 客户端本地 `SessionListTracker` 从已订阅会话的原生 WS 事件更新角标；对未订阅但最近活跃的会话在**前台每 20s** 轻量拉一次 `GET /sessions?busy=true&fields=id,archived`（或 `updated_after` 增量列表）刷新 `busy`/`activity`，App 退后台即停止轮询省电 |
| Swarm 子 agent 卡片、详情与停止 | 走 Gateway 聚合投影与透传控制 | **原生直接可用**：订阅主 agent 收 `task`/`task.list` 得 `child_agent_id` → 对其 `subscribe` `agent_ids` 收子对话；停止用原生 WS `task.stop` 或原生 `:cancel {agent_id, include_background:true}`。功能不打折 |
| 上下文占用查看、文件预览（MD/图/源码） | 走 Gateway 聚合/白名单代理 | **原生直接可用**：WS `context` 帧 + `context/summary`、`context/items`、`fs:read`、`fs::suggest`、`:download` 全部上游原生存在；差异是路径安全仅靠上游自身边界与客户端自律（无 Gateway 黑名单/ACL 层），UI 保持「直连模式」标识 |
| 细粒度锁（L1–L5）、共享草稿 CRDT/光标在线、成员与 ACL 管理、项目软归档、跨设备未读同步、Gateway 自动错误恢复（§18） | 全部可用 | **不可用**：相关入口隐藏或置灰标注「需协同网关模式」；个人草稿持久化在本机（§6.4/§6.5 完整保留，含图片/文件/命令/提及）；审批并发冲突靠上游 `40902/41001` 收敛；审批回复永远不做跨端 decidedBy 标记（仅显示上游 ended/outcome 终态） |

#### （C）冷会话订阅、WS `pong` 与订阅占用的精确协议行为（源码已核实）

1. 订阅冷会话自带恢复（源码 `sessionEventBroadcaster.ts:268` `subscribe` 内部调用 `resumeSessionById` + `ensureMainAgent`）：
   - 客户端订阅一个磁盘上未驻留内存的冷会话时**不需要**先手动调 resume 接口，`subscribe` 会自动把它加载进内存。
   - 因为 `wsConnectionV1.onSubscribe` 是**等 `broadcaster.subscribe` 完成后才发 `response`**，冷会话恢复可能需要几秒到十几秒 → **客户端 `subscribe` 的 `response` 超时必须设为 30 秒**（不要用普通 REST 的 5s 超时提前放弃重试，否则每次超时重发都在上游叠加一次 resume 压力）。等待期间 UI 显示「正在打开会话…」骨架；收到 `response code === 0` 后再等首帧 `turns` 页（超时 20s），期间收到 `turns.failed` 按 `code`/`msg` 显示局部失败与重试按钮。
   - 若订阅 `response` 返回错误码 `40931`（会话正被其他进程文件锁占用导致无法以写模式 resume）：客户端展示「该会话正被 <holder> 实例占用」横幅，并提供「只读查看历史」兜底按钮 —— 直接调 REST `GET /sessions/{id}` 与 `GET .../agents/{aid}/turns` 分页拉取磁盘历史只读浏览（不持续订阅写状态），避免完全打不开历史记录。
2. 上游 WS `pong` 无 `response` 回包（源码 `wsConnectionV1.ts`）：
   - `WsConnectionV1` 的 `COMMAND_TYPES` 集合只包含 `subscribe`/`unsubscribe`/`task.*`，不含 `pong`；但 `onMessage` 在分发检查**之前**就执行了 `this.lastInboundAt = performance.now()`。
   - 因此客户端往上游发 `{type: 'pong'}`（无需 `request_id`）**确实会刷新上游心跳活性**，但**上游不会为它回任何 `response`** —— 上游连接的心跳管理逻辑**绝不能在发送 `pong` 后启动「等待 response」计时器**，否则会误判超时断连！上游本身每 10s 发 `ping` 过来，客户端收到 `ping` 立刻回 `{type:'pong'}` 就足以维持上游心跳活性；同时若 25s 没收到上游任何帧（ping 或业务帧）则主动重连。


### 22.16 第四轮审计补充：多租户默认私有策略、进程单例与房间回收、子 Agent 状态权威修正

第四轮审计聚焦**前几轮未深挖的角落（外部创建资源默认 ACL、Gateway 多进程并发启动、CRDT 房间内存生命周期、子 Agent 源码真实状态语义、侧聊与统一发送链路合并）**，发现并原地修正了以下问题。

#### （A）多租户未认领资源默认私有与目录浏览安全边界（多用户隐私漏洞级修复）

**发现的漏洞**：在一台真实宿主机上，很多会话和工作区**不是在 Gateway 上创建的**（用户直接在终端用 `kimi` TUI 跑、或在官方浏览器 Web 上新建了 workspace/会话）。这些资源在 Gateway 的 `project_acl` 与 `session_acl` 表里**没有任何记录**！如果开发者在实现鉴权函数时写成「查不到 ACL 记录就默认放行」（典型的默认宽松写法），那么**任何一个刚注册的普通 `member` 用户，一打开 App 就能看到并进入这台机器上所有 TUI 会话，读取私人代码、给 TUI 会话发指令执行 Bash**！同理：
- 直接透传 `GET /api/v1/sessions` 时，客户端省略 `workspace_id` 就能拉到全宿主的会话列表；
- 无限制代理上游 `GET /fs::browse?path=/home/other`、`GET /fs::home` 会让普通成员浏览宿主机整个目录结构和其他用户的私人项目名（`fs::home` 还会返回 `recent_roots` 最近打开过的私人目录路径）。

**硬性修复规范（写入 `internal/tenancy` 与所有相关 handler，不可省略）**：

1. 资源租户归属解析函数 `resolveAccess(userID, workspaceID, sessionID) Permission`（唯一入口，所有 REST/WS/fs/草稿接口共用，禁止各 handler 自己写 if 判断）：
   - 用户是系统 `admin` → 拥有全部访问权（绕过项目 ACL 但保留审计日志）。
   - 会话存在自定义 `session_acl`（`mode='members'`）→ 检查用户是否在 `session_members` 列表及其角色；若不在则**直接拒绝（不降级回项目 ACL）**，仅项目 `owner` 保留管理权。
   - 否则若所属 `workspace_id` 存在 `project_acl` → 按项目角色继承（并叠加 `session_acl` 角色覆盖规则）。
   - **若 `project_acl` 也不存在（未认领资源）**：查 Gateway 配置 `tenancy.unclaimed_policy`，**默认值强制为 `'admin_only'`（仅系统 `admin` 可见可用）**。非 admin 普通成员一律返回不可见/403（列表里直接不出现）。
     - Gateway 后台发现新的未认领工作区时，可在 `admin` 第一次打开「未认领工作区」管理页时提供一键「认领该项目并指定成员」，认领动作在事务中写入 `project_acl`（认领的 admin 成为该项目 `owner`）。
     - 个人独占宿主的部署（用户知道自己就是唯一使用者）可以在配置里显式把 `tenancy.unclaimed_policy` 改成 `'open'`（开放给所有注册用户）或 `'owner:<指定user_id>'`（默认归属某个固定用户）。**默认配置必须是安全的 `'admin_only'`，绝不默认 `'open'`。**
2. 列表与事件流强制按可见集合过滤（不能只在 handler 末尾 if 判断）：
   - `GET /api/v1/sessions`（包括投影查询和上游代理）：非 `admin` 请求时，Gateway 先查出该用户可见的 `workspace_id` 集合 `allowedWs`；若请求带了 `workspace_id` 参数则与 `allowedWs` 求交集，若交集为空**直接返回空分页 `{items: []}`，绝不向 kap-server 发送无过滤的全量查询**；拿到返回项后再逐条过一遍 `session_acl` 可见性过滤后才回给客户端。
   - 上游 WS 全局 `session_event`（如会话创建、元数据更新、锁变更）：Gateway 转发给某个用户的 WS 连接前，必须按该事件的 `session_id` / `workspace_id` 调用 `resolveAccess` 过滤，**禁止把上游全局 `session_event` 原样群发给所有连接**（否则 A 新建了一个私有会话，B 虽然点不开详情，却会在 WS 里收到该会话的标题和路径广播！同样适用于 `ui_preferences` 全局广播的 `changed` 里敏感键过滤）。
3. 目录浏览接口的根目录白名单（防全盘目录枚举）：
   - Gateway 配置 `projects.allowed_parent_roots`（新建项目时允许选择的父根目录列表，默认例如用户主目录下的 `~/projects`、`~/code`、`~/work` 等管理员显式配置的目录，**默认为空时回退为已有授权项目的父目录**）。
   - 对普通非 `admin` 用户：
     - `POST /api/v1/fs::suggest` / `workspace/fs::*` 的 `roots` 或 `workspace` 必须全部解析（`realpath`）落在「该用户已获授权的项目目录集合」或「`allowed_parent_roots` 之内用于选目录」的白名单范围内；越界立即拒绝 `403 code:42007`。
     - `GET /fs::browse?path=` 只允许浏览「该用户已获授权的项目目录内部」，或在新建项目选目录时浏览 `allowed_parent_roots` 内的目录（路径 `realpath` 必须等于或位于白名单前缀内）。**不允许传 `path="/"` 或任意外人 home 目录列出全部兄弟目录**。
     - `GET /fs::home` 不再原样透传上游 `recent_roots`（会泄露其他项目路径）：由 Gateway 返回 `{home: <用户首个 allowed_parent_root>, recent_roots: <过滤为只含 allowed_parent_roots 内或已授权项目的路径>}`。
     - `POST /fs::mkdir` 只允许在 `allowed_parent_roots` 内新建目录（防在系统目录乱建文件夹）。

#### （B）Gateway 进程单实例文件锁与 CRDT 草稿房间生命周期闭环

1. 进程级单实例锁（防止双进程各自维护房间内存锁导致协同错乱）：
   - 风险：虽然 TCP 端口占用会让后启动的第二个 Gateway 监听失败退出，但如果它在 `Listen` **之前**已经打开了同一个 SQLite 文件、跑了迁移、启动了 River Client，或者管理员改了端口同时跑两个 Gateway 指向同一数据目录，就会出现**两个进程各自有自己的 `room.mu` 和内存草稿副本**！那样两个进程会各自独立执行草稿消费、重复恢复 outbox 和运行后台 Sweeper，造成并发消费竞争。
   - 硬性规则（写入 `cmd/kimi-gateway serve` 最开头，在任何 DB/迁移/River/网络监听之前执行）：使用 `github.com/gofrs/flock` 对 `<data_dir>/kimi-gateway.lock` 执行 `TryLock()`（非阻塞排他锁，纯 Go 跨平台）。若返回未拿到锁 → 打印「另一个 Gateway 实例正在使用此数据目录（锁文件路径），已拒绝重复启动」并立即以非零退出码退出；进程正常退出或 panic 终止时 OS 自动释放 `flock`（也可 `defer flock.Unlock()`）。River 自身内部也有 leader election/advisory lock 配合兜底队列层，但应用层 `room.mu` 单进程语义由此文件锁在根上保证。
2. CRDT 草稿房间空闲卸载与持久化压缩（防长跑内存与 SQLite 增量无限膨胀）：
   - 房间在 Gateway 内存中的对象 `DraftRoom`（含 `doc *crdt.Doc`、`mu sync.Mutex`、在线订阅连接集合 `clients`、最后一次访问时间 `lastTouchedAt`）。一个宿主长期运行几个月可能打开过成千上万个会话草稿，如果所有草稿房间的 `Y.Doc`（含大量删除墓碑结构）永远驻留内存，Gateway RSS 会持续膨胀。
   - 生命周期规则：
     - **活跃驻留条件**：`len(clients) > 0`（至少一个在线订阅连接）或当前房间有正在执行的写/消费任务。
     - **空闲卸载（Unload）**：后台维护协程每 60s 扫描一次，对满足 `len(clients) == 0` 且 `now - lastTouchedAt > draft_room_idle_ttl`（默认 **10 分钟**）的房间，在持有 `room.mu` 时执行一次原子收尾：将当前 `doc` 的全量状态 `EncodeStateAsUpdate` 写入 `draft_docs`（更新 `snapshot_blob` 与 `updated_at_ms`），并在**同一个 SQLite 短事务**里执行 `DELETE FROM draft_updates WHERE room_key=? AND seq <= watermarkSeq` 删除已被本次快照覆盖的增量行（**`watermarkSeq` 必须是导出快照前在当前 `room.mu` 内确认的最大已落盘 seq；严禁无条件清空该房间的 `draft_updates`**，否则快照后新写入的增量会被删掉！房间的增量追加写库与 `room.mu` 顺序严格绑定，保证快照内容与 `seq <= watermarkSeq` 集合一一对应）→ 先解绑该 `DraftRoom` 的 `OnUpdate` 退订函数与 awareness 定时器，再调用 `doc.Destroy()` 释放 observer/结构引用（`ygo` 的 `Destroy` 后该指针作废不可复用），并从全局 `rooms` map 中删除该 `DraftRoom` 指针（下次任何请求访问该草稿时走 `getOrLoadRoom` 按需从 `draft_docs` + 剩余 `draft_updates` 重建全新 `Doc` 并加入 `rooms`）。
     - **定期压缩（Compact）**：对仍然活跃驻留的房间，后台每 30 分钟（或该房间未合并增量行数 > 500 条时）执行一次同样的快照覆盖 + 删除旧增量行事务，**保证重载房间时最多只需回放几百条增量而不是几万条**，房间加载时间始终在毫秒级。
     - 并发安全：卸载和压缩都在 `room.mu` 内做 DB 短事务（遵循事务内无网络 I/O 铁律）；释放内存前先从 `rooms` map 摘除该指针（在全局 `roomsMu` 锁下短暂执行），避免新请求同时拿到正在卸载的旧房间指针（用引用计数 `inflight` 或「先标记 unloading 禁止新绑定，等现有持有者归零再删 map」标准读写保护）。

#### （C）子 Agent 状态判定速查表（源码已核实，替代一切猜测）

基于第四轮源码核查（`agentState.ts:67`、`sessionAgentFeed.ts:244-255`、`getOrRestoreAgent.ts:15`、`sessionEventBroadcaster.ts:593`），子 Agent 相关 UI 状态严格按以下字段映射：

| 要判断的东西 | 唯一权威数据源 | 禁止使用什么做判断（原因） |
| --- | --- | --- |
| 子 agent 任务是否在跑 / 已完成 / 失败 / 被杀 / 超时 / 挂起 | **`task` 帧**：`status`（`running`/`ended`）、`phase`（`working`/`suspended`）、`outcome`（`completed`/`failed`/`timed_out`/`killed`/`lost`）；以及派发它的 `tool_call` item 是否收到 `item.ended`（及 `item` 的 `error`/`output`） | **`agent.status`**：`readAgentState` 只根据 loop 是否在推理返回 `running` 或 `idle`。子 agent 任务跑完后 loop 停在 `idle` 待命，重订阅已结束子 agent 被 `getOrRestoreAgent` 恢复出来的句柄也是 `idle` —— 拿 `idle` 判断「已完成」或拿它隐藏停止按钮都会错 |
| 子 agent loop 当前是否正在输出文本/调工具（卡片副标题的活动状态） | `agent.status == 'running'` + 该子 agent 最新 assistant 文本最后一行（订阅了该子 agent 时） | 不要拿它反推任务终态 |
| 子 agent 是否被永久关闭注销（不再接受新消息） | 收到 `agent` 帧 **`status: 'ended'`**（仅 `close(unloaded=false)` 时发出；收到它上游会同时移除该 agent 的订阅） | 非 main agent 因卸载但仍在元数据注册时发的是 `'idle'`，不是 `'ended'`；btw 侧聊 `:close` 才会真正关闭注销 |
| 停止子 agent 后的按钮收敛 | 收到 `task` `status:'ended'` 或工具 `item.ended`；调用 `:cancel` 返回 `{cancelled: false}` 表示 loop 已没在跑，视为无需取消的幂等成功 | 把 `{cancelled: false}` 当成报错弹红错 |

#### （D）统一 `commit` 对侧聊/多 Agent 的 `agent_id` 支持

- `prompts:commit` 请求体新增可选字段 **`agent_id`**（缺省为 `'main'`；侧聊填 `btwAgentId`，未来对某子 agent 追问也可传其子 agent id）。
- Gateway 处理校验：目标 `agent_id` 必须为该会话中合法存在的 agent（`'main'` 直接放行；非 `main` 需通过上游会话/agent 查询确认存在或属于合法已创建的侧聊 `side_chats` 记录，不存在报 `40401`/`404xx` 提示，防止往乱写的 agentId 发送）。
- 生成上游请求 `PUT /api/v1/sessions/{sid}/prompts/{prompt_id}` 的 body 时，写入上游 `promptSubmissionSchema` 原生支持的 **`agent_id` 字段**（与 `content`、`delivery`、`skills` 一起序列化为固定 `body_json` 供幂等重试），同时 Gateway 的 `queue` 帧订阅与 `turns` 消费按该 `agent_id` 通道分别跟踪（侧聊有自己独立的 `queue` 和 `turns`，不与 `main` 混队列）。
- §7.3 侧聊原描述「直接裸调 `PUT`」已原地改为统一走 `SessionCommandPort.send(agentId: btwAgentId, ...)`，在 Gateway 模式下同样走 `commit` 接口享受草稿原子消费和 River outbox 重试，消除两套发送路径分叉。

#### （E）第四轮新增专项测试

1. 未认领资源隔离测试：先在宿主机上用裸 `kimi`（不经 Gateway）创建一个 TUI 会话和 implicit workspace → 用普通 `member` 账号调 Gateway `GET /sessions`（不带 `workspace_id` 和带该 `workspace_id` 各测一次）、尝试 `sub.sync` 该 session、调 `fs::suggest` 指向该目录 → 断言**全部不可见/403**，列表响应里不含该会话与标题；而系统 `admin` 可见。把配置 `unclaimed_policy` 改为 `'open'` 后普通成员才可见。
2. 全局事件过滤测试：用户 B 在线挂着 WS，管理员或用户 A 通过 TUI 新建私有会话 → 断言 B 的 WS **没有收到**包含该私有会话标题/ID 的 `session_event` 广播。
3. 目录浏览白名单测试：`fs::browse` 传 `/`、`/home/别人`、`../` 越界路径 → 全部 `403`；`fs::home` 返回的 `recent_roots` 不含未授权目录。
4. Gateway 单实例锁测试：第一个 Gateway 持有数据目录正常运行时，用同一 `--data-dir` 手动启动第二个 `kimi-gateway serve`（即便临时改不同端口）→ 断言第二个进程在**打开 DB/启动 River 之前**立即以非零码退出并打印锁冲突提示。
5. 草稿房间卸载与压缩测试：向某草稿房间写入 1000 次增量 update → 断开全部订阅连接并推进测试时钟 10 分钟以上 → 触发维护 tick → 断言内存 `rooms` map 已释放该房间且 `draft_updates` 已压缩合并 → 再次读取该草稿，从 SQLite 重载后 `Y.Doc` 文本与原状态逐字一致。
6. 侧聊 `commit` 路由测试：从侧聊 Composer 调 `prompts:commit` 传 `agent_id = btwAgentId` → 断言上游 `PUT` body 的 `agent_id` 确实是 `btwAgentId` 而非 `main`，主 agent 的对话里**没有出现**这条侧聊消息。
7. 已结束子 Agent 详情与状态测试：跑完一个真实子 agent 任务后进入其详情页订阅 `child_agent_id` → 断言 UI 按 `task`/`tool_call` 显示已完成状态且不显示「停止」按钮（即便收到的 `agent` 帧是 `status:'idle'`）；退出详情页后断言客户端发出退订。


---

### 22.17 第五轮审计补充：引入 React StrictMode「双执行 / 挂载-卸载-重挂载 / 外部资源析构」模型专项 Review

本轮用户提出借鉴 React StrictMode 的核心思路来审查方案：*「代码快速执行两次会不会发错请求？StrictMode 在预防竞态、异步问题以及带外部资源引用的内存使用与析构问题上非常有效。」* 本轮不只改文字，而是**下载真实包源码（`yjs_dart@1.1.15`、`reearth/ygo@v1.67.0`、River `v0.51.3`）并在本机搭建临时 Dart 3.14.5 SDK + Go 1.27.5 环境做了实机对拍与运行时测试**（测试完毕已清理 `/tmp` 临时 SDK 与测试目录）。相关源码级真相已同步原地修订到 §4.3、§4.4、§6.2、§6.4、§6.5、§7.4、§16.1、§17.2–§17.4、§19.4、§20.3–§20.5、§21.1、§22.2、§22.5、§22.10、§22.15、§22.16。

#### （A）先说结论：怎么把 StrictMode「引进来」最有效

React StrictMode 在开发环境主动做四类双调用：
1. **双 render（双 `build()`）**：检验渲染是否纯函数、有没有在 `build()` 里顺手发请求/写库/创建对象泄漏；
2. **双 effect setup → cleanup → setup**：模拟组件挂载→卸载→立刻重挂载，检验副作用能否安全取消、重建，外部订阅/Timer/监听器有没有漏清理；
3. **双 state updater / 纯函数双调用**：检验状态计算是否幂等纯函数（不可变修改，不能原地 mutate 共享对象）；
4. **复用 state 快速重挂载**：检验卸载期间迟到的异步回调是否会污染重新挂载后的新状态。

**重要工程现实**：Flutter/Dart **没有** React 那种自动把 `initState`/`build`/effect 双跑一遍的全局 StrictMode 开关，而且即使生产环境不全开，**Flutter 生产里本身就有 5 个天然等效于 StrictMode 的场景**：
- **路由转场重叠**：`Navigator.push` / `go_router` 转场动画持续 200–400ms，**新页面 B 已 `initState`，旧页面 A 尚未 `dispose`**；随后 A 才 `dispose`。若 A、B 打开同一个草稿/同一会话，A 在 `dispose` 里销毁共享 `Y.Doc` 或共享 `TextEditingController` 会直接毁掉正在显示的 B。
- **快速切换与 `autoDispose` 抖动**：Tab/会话 A→B→A 秒切、Riverpod `autoDispose` 监听器瞬间归零又加回，触发 provider dispose 与重建交错。
- **横竖屏旋转、平板分栏拖拽宽度变化、折叠屏展开**：触发大范围 Widget 重建或 key 变化重建 State。
- **用户手指连点**：`setState` 置灰按钮要等下一帧 build 才生效，两次 tap 在同一帧或相邻两帧内先后进入 handler —— **在 Dart 中，第一个 `onPressed` 执行到第一个 `await` 之前是同步原子执行的**，所以同步闩锁 100% 有效，纯 UI `isLoading` 状态判断则不可靠。
- **弱网与队列 at-least-once**：Dio 重试、River 任务重跑、Gateway 重启恢复扫描、WS 断线重放 —— **同一个逻辑操作天然会被系统重试执行**。

因此我们双管齐下引入 StrictMode：
1. **架构层把 StrictMode 不变量写死成强制纪律**（幂等键在命令对象上只生成一次、句柄 `dispose` 幂等、共享资源引用计数所有权、副作用绝不放在 `build()` 或无保护 `FutureProvider` 中）；
2. **测试层自研 `StrictModeHarness` 故障注入器**（见本节 (J)），在 CI 里主动对每个命令执行器、订阅租约、草稿文档执行「并发双调用」「setup→cleanup→setup 千次循环」「延迟响应与乱序完成注入」，把 StrictMode 从「靠框架开发期魔法」变成**可重复、可进 CI 的工程验收测试**。

---

#### （B）跨语言 CRDT（`yjs_dart` ↔ `ygo`）实机对拍结果与五条 API 铁律（原「M0 spike 待验证」已提前实测定案）

**实测环境**：临时下载 Dart SDK `3.14.5`（Linux x64）+ 本机 Go `1.27.5`；依赖 `yjs_dart: 1.1.15`（pubspec 解析来源：GitHub `jagtesh/yjs-dart`，`yjs v14.0.0-22` 与 `y-protocols v1.0.5` 的 1:1 纯 Dart 翻译）与 `github.com/reearth/ygo v1.67.0`（`crdt`、`sync`、`awareness` 三包）。

**实机运行结果矩阵（全部真实跑过二进制/Dart VM 得出，非纸面推断）**：

| 测试项 | 实测结果 | 关键数值/输出 |
| --- | --- | --- |
| `yjs_dart` ↔ `ygo` V1 全量状态互转（5 个共享类型） | **通过** | Dart 侧先预建 5 类型后 `applyUpdate` 收到 `text="你好🖼️HelloWorld"`、`order=[att_a, att_b]`、`mode="skill"` |
| UTF-16 索引一致性（中文 + emoji） | **通过** | Go `ygo` 的 `YText.Len()` 返回 `15`（= UTF-16 code unit 数，不是 rune 数 13、不是 UTF-8 字节数）；删除 `utf16.Encode("你好🖼️")` 长度 `5` 的前缀后精确剩 `"HelloWorld"`。即 Dart `String.length`/`selection` 偏移与 Go `ygo` `YText` 索引单位完全一致 |
| 离线并发打字 + 消费删除双向交换 + 重复应用幂等 | **通过** | Go 删除被消费前缀并移除 `att_a`；Dart 在未收到删除前前插 `"用户B新加:"` 并追加 `att_c`；双向交换 update 且**每份 update 各重复应用 2 次** → 两端文本精确收敛为 `"用户B新加:HelloWorld"`、`order=[att_b, att_c]`、`att_a` 删除不复活、`command_state.mode` 收敛为 `"normal"` |
| 标准 y-protocols SyncStep1/Step2 握手（不手工传全量） | **通过** | Dart `writeSyncStep1` → Go `ygo/sync.ApplySyncMessage` 回 `SyncStep2`；Go `EncodeSyncStep1` → Dart `readSyncMessage` 回 `SyncStep2` 再回传 Go → 两端文本均为 `"DartClientTextGoServerText"`，双方 Map 键俱在 |
| Awareness 双向更新 | **通过** | `ygo/awareness` `ApplyUpdate` ↔ `yjs_dart` `applyAwarenessUpdate` / `encodeAwarenessUpdate` 双向解析出彼此光标状态（Go 端 states 数=2，Dart 端解析到双方 clientID） |

**`yjs_dart` 五条实测/源码铁律（写进代码规范，违反任意一条都会直接出事故）**：

1. **包名、入口与 API 方法名清单（以下方法均已在 1.1.15 包源码中逐一核对签名）**：
   - `pubspec.yaml` 依赖写 `yjs_dart: ^1.1.15`；import 写 **`package:yjs_dart/yjs_dart.dart`**（pub.dev API 实测 `/api/packages/yjs` 返回空、`/api/packages/yjs_dart` 正常）。
   - `doc.getText(name)` / `doc.getMap<T>(name)` / `doc.getArray<T>(name)` 返回类型都是**可空 `...?`**（如 `YText?`），新建后非空但调用方用 `!` 或局部变量缓存（`final text = doc.getText('text')!;`）。
   - `YText` **只有 `insert(int index, String text, [attrs])` 和 `delete(int index, [int length = 1])`、没有 `replace` 方法**，字符串取 `toString()`、`length` 为 UTF-16 长度；`YMap` 判断存在用 **`has(key)`**（不是 `containsKey`）、读取 `get(key)`、设置 `set(key, val)`、删除 `delete(key)`；`YArray` 转列表用 **`toArray()`**（没有 `toList()`）、插入 `insert(index, list)`/`push(list)`、删除 `delete(index, [length])`。
   - `doc.transact` 签名是 `void transact(void Function(Transaction tr) f, [Object? origin])`：**回调必须接收 `tr` 形参，`origin` 是第 2 个位置参数**。需要在事务内返回计算值时用 `T transactFull<T>(T Function(Transaction tr) f, [Object? origin])`。
   - 文档销毁方法是 **`doc.destroy()`**（不是 `dispose()`），递归销毁子文档、发出 `'destroy'` 并清空监听器；`ygo` 侧对应 **`doc.Destroy()`**（清空全部 `onUpdate`/内部 store，**调用后该 `*crdt.Doc` 指针作废绝不可再读写**）。
   - **`yjs_dart` 主入口 `package:yjs_dart/yjs_dart.dart` 没有导出 `mergeUpdates`**（只导出了 `applyUpdate`、`applyUpdateV2`、`encodeStateAsUpdate`、`encodeStateAsUpdateV2`、`encodeStateVector` 等；`MergeUpdatesV1` 在 `ygo` 侧是 `crdt.MergeUpdatesV1`）。所以客户端 compact **一律走「全量 `encodeStateAsUpdate` 快照覆盖 + 删除已覆盖 `seq` 增量行」**，不要去 `import 'package:yjs_dart/src/...'` 引内部未公开函数。

2. **铁律二：任何 `applyUpdate` / 回放增量 / SyncStep2 之前，必须先 `getText`/`getArray`/`getMap` 预建全部顶层共享类型（否则被静默建成 `YMap` 后类型转换崩溃）**。
   - 实测踩坑：新建 `Doc()` 直接 `applyUpdate` Go 的全量 update，随后调 `getText('text')` 抛：
     `type 'YMap<dynamic>' is not a subtype of type 'YText' in type cast`（打印 `d.share` 可见 `text`、`attachment_order` 全变成了空 `YMap<dynamic>`，文本字符串不知所踪）。
   - 根因：`yjs_dart/lib/src/utils/struct_set.dart:108-110` 在整合一个 Item 发现其父类型名不在 `doc.share` 里时，执行 `parent = doc.get(key, () => YMap<dynamic>())` 兜底建 `YMap`（与 JS Yjs 默认参数行为一致，因为 wire 里顶层根类型本身没有独立 `ContentType` 头，只有子项带 `parent` 名字）。一旦 `share['text']` 先被建成 `YMap`，之后 `getText('text')` 里的 `existing as T`（`doc.dart:163`）必然抛类型转换异常；而文本子项按 Map 语义整合后内容丢失。
   - 标准构造工厂（所有新建本地 `Y.Doc` 的唯一入口，冷启动快照恢复、房间重建、跨设备合并一律走它）：

```dart
import 'dart:typed_data';
import 'package:yjs_dart/yjs_dart.dart';

const Set<String> kComposerSharedKeys = {
  'text', 'attachment_order', 'attachments', 'command_state', 'meta',
};

YText composerText(Doc doc) => doc.getText('text')!;
YArray<String> composerAttachmentOrder(Doc doc) => doc.getArray<String>('attachment_order')!;
YMap<String> composerAttachments(Doc doc) => doc.getMap<String>('attachments')!;
YMap<String> composerCommandState(Doc doc) => doc.getMap<String>('command_state')!;
YMap<String> composerMeta(Doc doc) => doc.getMap<String>('meta')!;

/// 预建全部顶层共享类型，杜绝 struct_set.dart 把未注册根类型默认实例化为 YMap。
/// 注意：必须先调用本函数，再 applyUpdate / 应用快照或远端增量。
Doc createComposerDoc() {
  final doc = Doc();
  doc.getText('text');
  doc.getArray<String>('attachment_order');
  doc.getMap<String>('attachments');
  doc.getMap<String>('command_state');
  doc.getMap<String>('meta');
  return doc;
}

Uint8List encodeComposerFullUpdate(Doc doc) => encodeStateAsUpdate(doc);

void applyComposerUpdate(Doc doc, Uint8List update, Object? origin) {
  // origin 固定传非 local 的远端/持久化来源标识，供持久化回调区分回声避免死循环
  applyUpdate(doc, update, origin);
}
```

   - Gateway Go 侧对称做法：`ygo` 的 `ApplyUpdateV1` 实测在未预取类型时也能正常解码，但为统一规范，**加载 `DraftRoom` 时也固定先调一次 `GetText("text")`、`GetMap("attachments")`、`GetArray("attachment_order")`、`GetMap("command_state")`、`GetMap("meta")` 把类型句柄缓存在 `DraftRoom` 结构体字段里**，后续所有 `Transact` 闭包只用缓存好的字段指针（遵守 §16.1「不在 `Transact` 内调 `GetText`」的防死锁规则）。

3. **铁律三：`'update'` 事件监听器必须能接收 4 个位置参数，且内部必须自己 `try/catch` 兜底（否则异常被 `Observable` 吞掉，增量日志静默写不进去！）**。
   - 实测踩坑：按直觉写 `doc.on('update', (Uint8List u) { ... })` 或 `(u, origin) { ... }`（1 或 2 个必选形参），运行结果：**回调执行次数为 `0`**，控制台只打印一行 Warning：
     `Warning: Observable listener "update" threw: NoSuchMethodError: Closure call with mismatched arguments: ... Tried calling: main.badListener(_Uint8List, null, Instance of 'Doc', Instance of 'Transaction')`
   - 源码证据：`yjs_dart/lib/src/utils/transaction.dart:640` 发射时传 **4 个实参** `doc.emit('update', [updateBytes, transaction.origin, doc, transaction])`；而 `lib/src/lib0/observable.dart:40-49` 的 `emit` 对每个监听器执行 `Function.apply(f, args)` 并套了 `try { ... } catch (e, st) { print('Warning: ...'); }` —— 参数个数不匹配、或者**你回调函数体内部自己写的代码抛了异常**（比如 drift 写库失败、JSON 解析失败），都会被这个 catch 吞掉只 `print` 一句，**绝不向调用栈上层抛出**！
   - 因此正确持久化挂载模板如下（**字段持有同一函数引用以便 `off` 精确移除**，回调体内绝不做 `await`，只做同步入内存队列 + 自有 `try/catch` 落盘异常监控）：

```dart
typedef RawDocUpdateCallback = void Function(Uint8List update, Object? origin);

/// 挂载 ComposerDoc 的文档级增量持久化监听。
/// onBatchUpdate 必须为非阻塞同步函数（例如把 update 追加到内存队列并唤醒串行写库器），内部自行处理异常。
void Function() attachComposerUpdateListener(Doc doc, RawDocUpdateCallback onBatchUpdate) {
  // 形参必须容纳 transaction.dart 传入的 4 个位置实参 [update, origin, doc, transaction]！
  // 写成 2 个必选形参 (u, origin) {} 也会因 Function.apply 实参过多而抛 NoSuchMethodError 并被静默吞掉。
  void listener(Uint8List update, Object? origin, [Object? docObj, Object? tr]) {
    try {
      onBatchUpdate(update, origin);
    } catch (err, stack) {
      // Observable 会把异常吞掉只 print，所以业务侧必须自己捕获并上报/兜底：
      // 上报遥测、将草稿标 dirty，并在下一次 compact 时用 encodeStateAsUpdate 全量快照兜底，保证不丢字。
      // reportNonFatalError('composer_local_update_persist', err, stack);
    }
  }

  doc.on('update', listener);
  return () {
    doc.off('update', listener); // off 要求传入同一个函数引用，闭包内捕获的 listener 恰好满足
  };
}
```

   - 另外注意：远端 `applyUpdate(doc, bytes, 'gateway-sync')` 产生的本地事务也会触发 `'update'` 回调（`origin` 为你传入的 `'gateway-sync'`）—— 持久化监听器**应把远端合并进来的 update 也追加进本地 `composer_local_updates`**（这样断网冷启动本地快照回放能还原远端合并状态），而**向 Gateway WS 发送 Yjs Sync Update 时要过滤掉 origin 属于远端同步来源的事件**（用 `SyncStep1`/`encodeStateVector` 差异同步更稳，见第 4 条，远端刚下发的 diff 本地 state vector 已包含，不会重发回声）。

4. **铁律四：`yjs_dart` 的 `readSyncStep2`/`readUpdate` 内部吞掉了 `applyUpdate` 异常 —— 每次 Sync 握手完成后必须校验 state vector 收敛，不能「没抛异常=同步成功」**。
   - 源码证据：`lib/src/protocols/sync.dart:48-56`（`readSyncStep2`）和 `readUpdate` 内部是 `try { applyUpdate(...) } catch (e, st) { print('Warning: failed to apply Yjs update: ...'); }` —— 收到一条损坏/格式异常/类型冲突的同步帧时，它只打印 Warning，随后 `readSyncMessage` **正常返回 messageType 整数**，上层完全感知不到数据没合进去！
   - 工程约束：
     - Gateway↔App 的 `collab.sync` 二进制帧外层仍是 Gateway 自有信封（带 `room_key`、`frame_id`），按标准 y-protocols 消息字节传输；收端处理用 `createDecoder`/`createEncoder` + `readSyncMessage` 后，检查 `toUint8Array(replyEncoder)` 是否非空，非空才回包（空 bytes 不发送）。
     - **握手收敛校验**：一次握手静默期（如 300ms 无新 sync 帧）后，本地计算 `encodeStateVector(doc)`，并向 Gateway 请求一次房间权威 `head_state_vector`（Gateway 在 room 摘要里附带，几十字节）；两者不等或超时 3s 未收敛 → 判定本轮增量同步有丢失/被吞异常，**不要继续凭残缺文档打字**（本地未上云增量已安全存在 `composer_local_updates` 日志里），直接用 `createComposerDoc()` 新建实例拉取 Gateway 全量快照 `applyUpdate` + 重放本地 `composer_local_updates` 未同步增量完成自愈（CRDT 合并保证本地新字不丢）。

5. **铁律五：`Awareness(doc)` 自带周期 Timer 与监听，必须随 `Y.Doc` 一同销毁**。
   - 源码证据：`yjs_dart/lib/src/protocols/awareness.dart:41-47`：`Awareness(this.doc)` 构造器内立即执行 `doc.on('destroy', (_) => destroy())` 并启动 **`Timer.periodic`（间隔 `outdatedTimeout/2`）** 清理超时成员与周期重播本地 state。`Awareness.setLocalState` 每次都会递增 clock 并触发 Awareness update 编码事件（它本身不直接持久化，但如果不定期调用，远端在线状态会过期；若周期性重发又挂着已退房间的 doc，纯属浪费电与流量）。
   - 关闭顺序（客户端 `DraftSession` 销毁时严格按此顺序执行，每步幂等）：① 停止本地光标/typing 广播 Timer → ② `off('update', listener)` 移除草稿持久化监听 → ③ `awareness.destroy()`（内部取消它的 `Timer.periodic` 并清理本地监听，重复调用安全）→ ④ `doc.destroy()`（`yjs_dart` 会再触发一次 destroy 事件，幂等安全）→ ⑤ 取消外部 `StreamSubscription` 与防抖 Timer、关闭剩余 controller 引用。

---

#### （C）「快速执行两次会不会发错请求？」—— 幂等键生命周期与逐操作压测判定表

先立两条比锁更根本的总规矩（StrictMode 能防住什么、防不住什么的分水岭）：

1. **幂等标识属于「一次用户意图（Command Intent）」，不属于「一次执行尝试（Attempt）」**：
   - 所有命令在 UI 事件入口（按钮 `onPressed`、拖拽 `onReorderItem` 结束回调、菜单选择回调）构造**不可变 `CommandRequest`**，里面一次性生成 `requestId`（ULID）、`idempotencyKey`（ULID）、`promptId`（发送类）并**在产生副作用之前持久化到本地 `local_outbox` 或命令队列表**。
   - **Dio 拦截器、`retry()` 的 attempt 闭包、River Worker 的 `Work` 函数里严禁重新 `Ulid()` 生成 `Idempotency-Key` 或 `prompt_id`** —— 一旦把生成 ULID 写在重试函数体内，每次重试都是新 key，服务端幂等表形同虚设。重试只是把**同一个 `CommandRequest` 的字段原样再发一遍**。
   - 非幂等请求 body 里**禁止塞每次序列化都会变的字段**（如 `timestamp: DateTime.now().toIso8601String()`），否则客户端重试时重新 `toJson()` 会得到不同字节，触发 Gateway `request_hash` 不匹配报 `42002`（§22.3）。服务端时间由服务端自己写；客户端意图时间用 `created_at_ms` 固定存在 `CommandRequest` 里随重试原样重发。
2. **区分「StrictMode/框架双执行同一个 CommandRequest」与「用户真实连点两次产生两个不同 CommandRequest」**：
   - 前者靠 `Idempotency-Key`/`prompt_id` 去重解决；
   - 后者（两个不同的 ULID）是两次不同的意图，幂等表**按设计**不会去重（用户第二次真的想发新消息怎么办？）—— 所以对「连点发送」这类场景需要**同步点击闩锁 + 空消费兜底**双层防御，对「连点 Fork/Delete/Join」这类危险操作需要**同步闩锁 + L1/业务占位锁 + UI 确认**。

**逐操作压测判定表（「执行两次」列指同一逻辑动作被框架双执行或网络重发两次）**：

| 用户操作 | 若 handler 裸写且双执行会发生什么 | 上游原生幂等性（本轮源码核实） | 本方案修复后的防线与结果（已原地写入对应章节） |
| --- | --- | --- | --- |
| **发送消息**（`consume_room`） | 两次各生成一个 `prompt_id` → 第一条发走全文，第二条消费到空房间（或抢发协作者刚敲的字），模型收到 2 条请求 | 同 `prompt_id` + 同 fingerprint 幂等（但有缓存与内存上限约束，见 §22.17(D)）；不同 `prompt_id` 完全不幂等 | ① 客户端 `onPressed` 进入后**第一行同步设置闩锁（在任何 `await` 之前）**，2s 内或首笔未回执前拦截第二次手势；② 同一 `CommandRequest` 重试复用 `prompt_id`；③ Gateway `room.mu` 内查 `outbox_prompts` 主键命中直接返回；④ 临界区构建出空 `content` 且无 `skills` 时返回 `40001 nothing to send` 不建任务（客户端静默清理多余乐观气泡，不弹红错） |
| **新建会话** `POST /sessions` | 产生两个同名空会话 | **不幂等**（上游 `POST /sessions` 无幂等键） | 草稿首发统一以 `draft_ulid` 唯一约束绑定（§4.3）；`POST /sessions` **移出裸代理白名单**（§22.2 已改）由 Gateway handler 强制校验 `draft_ulid` 或 `Idempotency-Key` 并在事务内占位 `draft_session_bindings` |
| **附件上传到 Gateway / 转存上游 `/files`** | 两个 goroutine 同时写同一临时文件、或向上游传两次生成两个 `file_id` | `/files` 无客户端幂等键，重复传就是两份文件 | Gateway `client_file_id` 单飞锁合并并发上传；`Upload-Offset` 用 DB 偏移 CAS 防并发块覆盖；转存上游由 River `attachment` job 执行（参数 `AttachmentUploadArgs{ClientFileID, UploadEpoch}`，去重策略见 §22.17(E)） |
| **重传过期附件后重投 prompt** | 第一次 PUT 超时结果未知，重传换了新 `file_id` 导致 body 改变 → 若上游已收到则报 `40927`，或迟到的首请求与新请求交错重复入队 | 同 `prompt_id` 不同 `body` 指纹报 `40927`（指纹 = `sha256(canonicalJson({route, body}))`） | 严格两阶段：**首次 PUT 前**预检临期/过期重传并一次性冻结 `body_json` 字节；**首次 PUT 后**仅「上游明确返回 `41003`/`40407` 的 `enqueued` 前失败」才允许锁内更新 `body_json`（`body_rev+1`），超时/5xx 结果未知**永远不改 `body_json` 字节**（§4.3 已修订） |
| **会话分叉 `fork` / `clone` / `fork_to_edit`** | 多出 1..N 个分叉会话；`fork_to_edit` 若 fork 成功而 undo 超时后整体重跑，会在孤儿新会话上重复 undo，甚至误删新会话里新产生的轮次 | 上游 `:fork` 不幂等 | 强制 `Idempotency-Key` + `fork_operations` 步骤表（`idem_key PK, step, new_session_id, new_turn_id, result_json`）断点续作，同 key 永远复用同一 `new_session_id`；`202` 响应连 `job_id` 一起缓存回放（见 (G)）；**`fork_to_edit` 在 undo 和草稿播种全部完成前把 `new_session_id` 标为 `preparing_fork`，拒绝一切 `commit_send`**（利用 undo 是「后缀切片」的事实，防止把用户在准备窗口内发的消息一并删掉） |
| **撤销 `undo`** | 第一次已删了目标轮，第二次可能报错或把刚刷新的上下文删错 | 删除 `turn_id` **及之后所有轮次**（`turns.slice(index)`）；`turn_id` 已不在时抛 `40421 TURN_NOT_FOUND` | L1 `history` 锁 + `Idempotency-Key` 回放首次 `removed_turn_ids`；UI 文案明示「将移除从第 N 轮起共 M 轮」；超时核对 `GET .../turns` 查 `turn_id` 已缺席即按已撤销收敛（§20.4 已修订） |
| **手动压缩 `compact`** | 重复压缩或覆盖他人正在排队的压缩指令 | **非严格幂等**（`submitManual` 见下） | `prompt_id` 传入上游 `compact` body + L1 `compact` 锁 + `Idempotency-Key` + `compact_requests` 结果缓存（重试回放首次 ack，不重调 `submitManual`）；取消预约走 `prompts/{pid}:abort` 已核实有效（§17.3(B) 已修订） |
| **停止 `:stop` / `:cancel` / 子 agent `task.stop`** | 停止信号本身无害，但停止与并发新到队列项、Gateway 未投递 outbox 交叉 | `:cancel` 重复返回 `{cancelled:false}`（非错误）；`:stop` 是我们封装接口 | `queue_stop` 锁 + 「先撤队列再 `:cancel`」顺序；撤回的 `:abort` 对 `40402` 幂等跳过；`task.stop` 的 `40406/40904` 幂等收敛（§7.4）；Gateway 未投递 outbox 默认不静默丢弃，但返回 `gateway_outbox_pending_count` 与一键撤回按钮（`include_gateway_outbox` 选项，§20.3 已修订） |
| **审批/问答回复** `POST /interactions/{id}` | 第二次回复上游报 `40902`/`41001` 吓到用户；网络超时盲目重发不同 outcome 危险 | 已处理的 interaction 不可再改 | L5 `interaction_id` 单飞 + 结果缓存（同 decision 幂等成功、不同 decision 返回 `42006` 含 `decided_by`）；超时只查终态不自动重放批准（§21.2(D) 红线不变） |
| **队列拖拽排序 / `queue:order` / `:move`** | 在拖拽 `onUpdate` 每帧发请求或重复执行多次 move，队列中间态乱跳且与并发消费交叉 | 单条 `move` 幂等性取决于目标锚点是否还在；`before_prompt_id` 传自身是空操作 | **拖拽过程中只更新本地 UI 占位，`onReorderItem`/`onDragEnd` 松手时才提交一次 `queue:order`**（严禁在 `ReorderableListView` 的每帧回调发 HTTP）；Gateway `queue_order` 串行锁 + `base_queue_rev` 意图锚点 rebase + `40402` 重拉快照对齐；最少移动改用 LCS 最优算法（§21.1 已修订、Go 代码见 (K)） |
| **改名/模型/thinking/权限 `POST /profile`** | 重复请求或 effect 循环回写（改完发 `agent` 帧又触发写） | 上游覆盖同值本身无害，但与 `expected_field_rev` 配合会自冲突 | L3 字段级乐观锁先做 no-op 短路（当前值已等于目标值直接幂等成功返回，即使 `field_rev` 已变）；禁止在 `ref.watch(agentProvider)` 的监听/effect 里反向调 `POST /profile`（只由用户手势显式调用） |
| **Pin / Unpin 置顶** | 置顶列表里出现两个相同会话 id 或重复报错 | **上游原生幂等**（`ui-preferences/common/ops.ts`：`add` 先 `items.some` 判存在再追加、`remove` 用 `filter` 过滤删除） | 客户端本地乐观切换 + 失败回滚；Gateway ACL 过滤代理（防泄露他人私有会话 id，§22.3(B)）即可，无需担心 `add` 双写产生重复项 |
| **归档/恢复/软归档/注销/删除/侧聊关闭** | 重复归档无大碍；重复删除报 404 吓到用户；重复 `:btw` 建多个侧聊 | `:archive`/`:restore` 幂等；删除后再删报 `40401`；`:btw` 创建新 agent 不幂等 | 归档/恢复乐观幂等；删除超时 `GET` 查 404 收敛；`:btw` 走 Gateway `side_chats` 表 `(session_id, client_request_id)` 唯一约束占位，复用已创建 `btwAgentId`；`:close` 已关闭按成功处理（§7.3） |
| **注册核销邀请码 / 申请加入项目 / ACL 授权** | 邀请码 `used_count` 多扣一次；一个用户出现多条 pending 加入申请 | 上游无此业务（Gateway 自研表） | 邀请码核销 + 创建用户在同一 DB 事务内执行 `UPDATE invite_codes SET used_count = used_count + 1 WHERE code_hash=? AND used_count < max_uses` 检查 `RowsAffected()==1` + `Idempotency-Key` 回放；`join_requests` 建部分唯一索引 `(workspace_id, requester_user_id) WHERE status='pending'`，重复申请直接返回已存在的 pending 行；ACL `PUT` 天然幂等 |
| **接管 `:takeover`** | 两人同时发起或同一人重试触发多个交接协商请求 | body 支持 `request_id`；graceful 窗口 15s | 客户端把 `request_id` 设为命令幂等键原样传给上游；Gateway `takeover` 单飞 + L1 `lifecycle` 锁；`status:'timeout'`/`'declined'` 幂等终态展示（§5 L0、§21.2 类型 8） |

---

#### （D）上游 `promptAttempts` 与 `intake.signal` 源码级真相（为什么「有 `prompt_id` 就不会重」不够）

本轮逐行读了 `packages/kap-server/src/routes/prompts.ts`（195–300、820–895、924–988 行）与 `services/promptIntake/promptIntake.ts`，核实出 6 个**不看源码就会踩中**的事实：

1. **`promptAttempts` 是进程内存 Map，不是持久存储**：`const promptAttempts = new Map<string, Map<string, PromptAttemptRecord>>()`（line 924）。
   - 会话被删除时清空该 session 记录（line 166–168）；**`kap-server` 进程重启/被 supervisor 拉起新进程时全部清空**；
   - 单会话容量上限 **`PROMPT_ATTEMPTS_PER_SESSION = 256`**：每次插入新记录后若 `size > 256`，遍历删除最旧的 **`settled`（已出结果）** 记录（未 settled 的不删，line 960–963）。一个活跃会话发几百条消息就足以把之前的 attempt 记录挤掉。
   - 结论：**`prompt_id` 重试绝不能只靠上游 `promptAttempts` 兜底**，Gateway 必须有自己的持久 `outbox_prompts` 与投递前/重试前对账。
2. **fingerprint 计算方式与 URL path 分离**（lines 209–212、940）：
   - 指纹为 `sha256(canonicalJson({ route: directSteer ? 'steer' : 'prompts', body }))`，`canonicalJson` 递归排序对象键（所以 JSON 键序无关，但值、默认值展开结果、数组顺序有关）；
   - **`prompt_id` 是 URL path 参数，不在指纹 `body` 里**！这意味着：**轮换 URL 路径里的 `upstream_prompt_id` 时，`body_json` 字节可以完全保持不变**，不会触发 `40927`。
3. **命中已存在的同指纹 attempt 时会「挂起等首个结果」**（lines 941–946、213–215）：若第一次请求还在 `in-flight`（`response` Promise 未 settle），第二次同 key 请求执行 `await attempt.earlier` 会**阻塞等到第一次 settle**，再返回第一次的同一个响应。所以短时间并发双发同 `prompt_id` 不会重复入队，但第二次 HTTP 会一直挂着直到首请求完成（Gateway handler 对客户端重发请求用 outbox 查询避免自己也被挂住超时）。
4. **在 `enqueued()` 之前失败会删除 attempt 记录；之后失败则保留**（lines 964–978、820–887）：
   - 源码确认附件/媒体物化 `preparedMedia.materializeToSession(...)` 在 line 824，而 `control.enqueued()` 在 `submit`/`promptWithSkills` 成功之后才调用（lines 847、886）。所以文件不存在/过期（`40407`/`41003`）、技能不存在（`40415`）、参数校验失败（`40001`）等都发生在 `enqueued` 前 → `attempt.fail(error)` 走 `if (!enqueued && ...) attempts.delete(promptId)`（line 972）**把该 `prompt_id` 记录从 Map 删掉**！
   - 因此在收到上游**明确同步 4xx 响应**的 `enqueued` 前错误时，重传附件拿到新 `file_id`、更新 `body_json`（`body_rev+1`）并用同一 `prompt_id` 重投是安全的（不会 40927）。而网络超时、TCP reset、反代 502/504 **属于结果未知**（上游可能已经完成 `enqueued` 并返回，只是响应丢在路上）→ **严禁改 `body_json`**。
5. **被 `:abort` 中止未入队的 `intake` 会把 `{submitted:false, aborted:true}` 当「成功响应」缓存进 `promptAttempts`**（lines 289–293、521–531）：
   - `abortPromptAction`（`POST .../prompts/{id}:abort`，对应 `promptActions` 的 `:abort`；注意另一条 `queue` 路径下的 `abortQueuedAction` 只取消 loop 队列项，不碰 intake 和 barrier）先做 `withdrawHeldPrompt`，再试 `resolved.prompt.cancel({promptId: id})`，抛 `PROMPT_NOT_FOUND` 时回退调 `promptIntake.stopPrompt(session_id, id)` 中止 `intake`（返回 `{aborted:true}`）。
   - `runSubmit` catch 块看到 `intake.signal.aborted === true` 时执行 `attempt.succeed(projectAbortedSubmission(...))` —— 注意调用的是 **`succeed` 而不是 `fail`**！于是 `{prompt_id, submitted:false, aborted:true}` 被 resolve 并**缓存在 `promptAttempts` 里**。此后任何重试若还用**同一个 `prompt_id` + 同 body** 调 `PUT`，会立即命中 `earlier` 秒回缓存的 `aborted:true`，**永远不会真正把消息投递给模型**！
6. **`intake.signal` 不监听 HTTP 连接断开**：`promptIntake.begin` 只把 `AbortController` 放进内存集合（`promptIntake.ts`），`stopPrompt` 是唯一 abort 入口；HTTP `reply.raw.on('close', ...)` 只在 `legacy === true` 分支里绑定用于停止 `waitForLegacyPromptStatus` 等待，**中止的是等待 Promise，不是投递本身**。所以 Direct 模式下手机断网后 `PUT` 仍很可能在上游入队成功（好事），但取消时必须显式 `:abort`（已在 §17.3、§22.15(B) 原地修正旧描述）。

**落地协议升级（写进 `internal/outbox` 与 `PromptDeliveryWorker`）**：

- `outbox_prompts` 表核心列明确为：
  - `prompt_id TEXT PRIMARY KEY`（业务幂等主键，客户端气泡关联与跨设备同步只用这个，永不变）；
  - `upstream_prompt_id TEXT NOT NULL`（真正填进上游 URL `/prompts/{id}` 的 id，初始 = `prompt_id`；因它不进 fingerprint body，轮换它**不改变 `body_json` 字节**）；
  - `body_json BLOB/TEXT NOT NULL`（Gateway 用 Go struct 序列化一次得到的固定字节）、`body_rev INTEGER NOT NULL DEFAULT 1`；
  - `delivery_seq INTEGER NOT NULL`（同一 `(session_id, agent_id)` 内递增序号）、`delivery_state`（`pending/dispatching/withdraw_requested/withdrawn/submitted/expired_to_draft/failed`）、`attempt_count INTEGER NOT NULL DEFAULT 0`、`first_attempt_upstream_server_id TEXT`、`active_river_job_id`（或存于 `delivery_lanes`）、`intent_ttl_ms`、`created_at_ms`、`updated_at_ms`。
- Worker 规则：
  1. **收到 `200` 但 `submitted == false` 或 `aborted == true`**（以及用户手动点「重试」一条曾 `withdrawn` 的消息）：**绝不把 outbox 标 `submitted`**。先调上游 `GET /sessions/{sid}/prompts`（看 `active`/`queued`）并拉最近 1–2 页 turns（`page_size=20`，查 `prompt_ids`）核实该 `upstream_prompt_id` 是否已被上游接收：已接收 → 按上游事实标 `submitted` 收敛；确认未接收且不是用户主动撤回所致 → 在同一 DB 事务里**生成新的 `upstream_prompt_id`（新 ULID）**写入该行，`body_json` 与 `body_rev` 原封不动，再向新 URL 投递。
  2. **结果未知后的重试对账**：当一次 `PUT` 是重试（`attempt_count >= 1`）且上次失败原因是超时/连接重置/5xx 时，发新 `PUT` 前先做「轻量对账」：`GET /sessions/{sid}/prompts` + 最近 1 页 turns 查当前 `upstream_prompt_id`（总超时预算 3s）；查到已在上游（队列或 turn 里）→ 直接标 `submitted` 推进车道；查不到再发同一 `upstream_prompt_id` + 同一 `body_json`。同时若 Gateway 发现上游 `GET /meta` 的 `server_id` 或 `started_at` 相对 `first_attempt_upstream_server_id` 已变化（说明 kap-server 重启、`promptAttempts` 已清空），**跳过内存幂等幻想直接按上述对账结果决定是否补发**，杜绝上游重启后重发造成两条相同消息。
  3. **固定 body 序列化纪律**：首次准备投递时用 Go 强类型 struct（`json` tag 带 `omitempty` 的字段按上游 schema 明确处理）序列化一次为 `bodyJSON []byte` 落库；之后所有重试直接把这同一个 `[]byte` 作为 HTTP body `bytes.NewReader(bodyJSON)` 发送，绝不每次重试重新调 `json.Marshal` 重新组装 content。

---

#### （E）River 持久任务：去重 `ByState` 位掩码真相、`JobSnooze` 陷阱与车道链式投递实测实现

**本轮对照 `river@v0.51.3` / `riversqlite@v0.51.3` / `rivertype@v0.51.3` 源码并做了真实 SQLite 运行时实验**，得到三个颠覆旧方案假设的结论：

1. **`UniqueOpts` 默认 `ByState` 含 `completed`，且「谁留在唯一索引里」由旧行插入时的 `unique_states` 位掩码决定**：
   - `rivertype.UniqueOptsByStateDefault()`（`river_type.go:633`）= `[available, completed, pending, retryable, running, scheduled]` —— **包含 `completed`**（不含 `cancelled`/`discarded`）。
   - River 把 `ByState` 编码成一个字节位掩码写入 `river_job.unique_states` 列（`client.go:1894`），**写入后状态流转时不会重算更新这一列**；而部分唯一索引 `river_job_unique_idx` 的谓词是 `unique_states & (当前 state 对应位) >= 1`（`006_bulk_unique.up.sql` 的 `CASE state` 表达式）。
   - 我们在真实 SQLite 上做了对照实验并全部跑通断言：
     - **实验组 A**：一条任务用 `ActiveUniqueStates`（排除 `completed`）插入 → 跑完进入 `completed` 状态 → 因为它自身的 `unique_states` 不含 `completed` 位，**这条 completed 行立即退出了 `river_job_unique_idx` 部分唯一索引** → 随后用相同 args 再次 `Insert` 返回 `UniqueSkippedAsDuplicate == false`、拿到全新 job ID（**重投成功，不被旧 completed 任务吞掉**）；
     - **实验组 B（反例地雷）**：另一条任务用默认 `ByArgs: true`（含 `completed`）插入并完成 → 它的 `unique_states` 含 `completed` 位，**完成后依然留在唯一索引里**（注释 `UniqueOptsByStateDefault` 原文也只保证 `cancelled`/`discarded` 后可插，不含 `completed`）→ 之后再用相同 args 插入（**哪怕这一次插入显式带了排除 `completed` 的自定义 `ByState`**）依然冲突返回旧行、`UniqueSkippedAsDuplicate == true`（**被去重吞掉，不重跑**！），直到 River `JobCleaner` 清理掉这条 completed 行（受 `CompletedJobRetentionPeriod` 保留期控制）才释放。
   - **`unique` 字段标签与 `UniqueSkippedAsDuplicate` 返回值**：
     - `ByArgs: true` 在计算 unique key 时会优先只取带 `` `unique:"true"` `` struct tag 的字段（`internal/dbunique/db_unique.go` `structtag.SortedFieldsWithTag(params.Args, "unique")`）—— 因此可以给参数结构体显式打标签，避免非唯一维度字段干扰去重 key：
       `type AttachmentUploadArgs struct { ClientFileID string \`json:"client_file_id" unique:"true"\`; UploadEpoch int64 \`json:"upload_epoch" unique:"true"\`; Reason string \`json:"reason"\` }`（`UploadEpoch` 单调递增用于过期重转存开启新一轮，`Reason` 变化不影响去重）；
     - `riverClient.Insert` / `InsertTx` 返回的是 **`*rivertype.JobInsertResult`**（不是 `*river.Job`）：字段为 `Job *rivertype.JobRow`（`res.Job.ID` 是 `int64`）和 `UniqueSkippedAsDuplicate bool` —— 发生去重命中时 `res.Job.ID` 返回的是**已存在的旧 job 的 ID**（我们实测 `jNewFixed.Job.ID` 恰好等于前一条刚插入的活跃 job ID），业务代码若需要绑定 job 记录应正确处理这一点。
   - **执行规范**：凡是「允许完成后重试/重投」的任务类型，**必须从该类型的第一次插入开始、在所有插入点统一使用 `ActiveUniqueStates`**（定义见下方 Go 代码块），禁止部分插入点裸写 `UniqueOpts{ByArgs: true}`（否则会埋下 `completed` 后永久占位的任务，把后续所有重投静默吞掉！）。提供统一封装函数 `InsertPromptDeliveryRiverTx` / `InsertAttachmentRiverTx` 供所有调用点调用，代码评审禁止绕过封装直接调裸 `InsertTx`。

2. **`JobSnooze(d)` 的「假延迟」陷阱（源码 `job_executor.go:432-458` 核实）**：
   - `JobSnooze(d)` 在 `d < 0` 时 panic（`d == 0` 合法）；
   - 确实不消耗重试次数（回写参数用 `jobRow.Attempt - 1` 抵消递增）；
   - 但当 **`d <= e.SchedulerInterval`（River 默认 `JobSchedulerIntervalDefault = 5 * time.Second`）** 时，执行的不是延迟调度，而是直接调用 **`JobSetStateSnoozedAvailable`** 把任务**立刻改回 `available` 状态**放入可执行池！
   - 因此旧方案用 `JobSnooze(100ms)`（甚至 `500ms`）等待前序任务完成，**实际根本不会等待 100ms**，而是每秒几十上百次地立刻重跑同一个任务，在 SQLite 单写连接下形成灾难级空转/热旋，还会把其他会话的正常任务挤出 Worker 线程池！**`prompt_delivery` 队列彻底废弃 `JobSnooze` 做 FIFO 与附件等待**，改用下面的链式车道。

3. **River Job 终态枚举**：River 的 `JobState` 只有 `available / pending / running / retryable / scheduled / completed / cancelled / discarded` 八种，**没有名为 `'failed'` 的 state** —— 重试耗尽进入 `'discarded'`，`river.JobCancel(err)` 进入 `'cancelled'`。我们对外的 `JobInfo.state`（`queued|running|succeeded|failed|cancelled`）由业务映射产生：`retryable/scheduled/available/pending` → `'queued'`（或带 `attempt_count` 展示）、`running` → `'running'`、`completed` → `'succeeded'`、`discarded` → `'failed'`、`cancelled` → `'cancelled'`（`outbox_prompts.delivery_state` 业务状态优先）。

**车道链式投递模型（`delivery_lanes`）—— 用「单车道在途单任务 + 同事务推进」替代一切 `JobSnooze` 轮询**：

- 表 DDL（跨 SQLite/Postgres 兼容类型，按 §19.4 纪律）：
  - `delivery_lanes(session_id TEXT, agent_id TEXT, active_prompt_id TEXT NULL, active_river_job_id BIGINT/INTEGER NULL, PRIMARY KEY (session_id, agent_id))`；
- 不变量：**同一 `(session_id, agent_id)` 车道任意时刻最多只有一个 `active_prompt_id` 对应一个正在运行的 River 投递 job**。不同 `(session_id, agent_id)` 车道完全并行（`prompt_delivery` 队列 `MaxWorkers: 32` 让 32 个不同会话同时投递）。
- `advanceLaneTx`（下方完整可编译 Go 代码，已在本机用 `bun v1.3.0` + `river v0.51.3` + `riversqlite` + SQLite 实跑通过全部断言）：
  - 检查当前 `active_prompt_id`：若它在 `outbox_prompts` 里仍是 `pending/dispatching/withdraw_requested` **且** `active_river_job_id` 在 `river_job` 里仍是活跃状态（`available/pending/running/retryable/scheduled`）→ 说明前序投递正常在途，直接返回不重复入队；
  - 若前序已到终态（或 River job 已意外进入 `completed/cancelled/discarded` 终态而 outbox 还停在非终态 —— **自愈兜底分支**）→ 继续寻找下一条；
  - 取下一条 `delivery_state='pending'` 且 `delivery_seq` 最小的候选（**严格队首序，不跳号**）：若该队首 `attachments_ready = false`（附件还在转存），把车道清空为空闲（`active_prompt_id=NULL, active_river_job_id=NULL`）并返回，**由附件转存完成事件回调再次调用 `AdvanceLaneTx` 唤醒**（不空转、不抢占后面的消息顺序，UI 在后续气泡上显示「排队等待前序附件上传」）；若就绪则先 `riverClient.InsertTx` 再原子更新车道指针，与业务 `outbox` 写入处在**同一个事务**里（SQLite 单写连接 + Postgres 行写天然串行化同车道推进）；
  - **推进时机（触发 `AdvanceLaneTx` 的全部事件，全部在各自业务事务尾部调用）**：① 新消息写入 `outbox_prompts` 的 commit 事务尾部；② 某次投递进入释放态（`submitted`/`withdrawn`/`expired_to_draft`/`failed`）的 DB 事务尾部；③ 附件转存完成事务尾部；④ CLI 进程从非 Ready 变 Ready 后；⑤ Gateway 启动时 `riverClient.Start` 前扫描所有车道做一次 `AdvanceLaneTx` 恢复（对非终态 outbox 但对应 River job 已终态的孤儿车道，先按上游对账结果把 outbox 更新为 `submitted` 或重新置 `pending` 再推进）；⑥ 每 20s Staleness Sweeper（§21.2(E)）顺带对所有非空车道跑一遍幂等 `AdvanceLaneTx` 兜底防漏事件。
- Worker 与业务重试预算（`MaxAttempts` 双层配合）：
  - `PromptDeliveryWorker.Work` 开头做 §21.2 检查点 1/2：非 `pending`（或已过期 `intent_ttl_ms`）→ 在 DB 事务里更新终态并调 `AdvanceLaneTx`，返回 `nil`；
  - 真正发上游 `PUT` 前在 DB 事务里 `attempt_count += 1` 并把状态 `pending → dispatching`（CAS 失败说明被并发撤回则终止返回 `nil`）；
  - 网络/5xx 结果未知错误：若 `attempt_count < maxDeliveryAttempts`（默认 5）→ 只 `UPDATE attempt_count`（**不推进车道**，`active_prompt_id` 保持本消息确保 FIFO），然后返回普通 `err` 让 **River 对同一个 job 按 `NextRetry` 的 `2s/5s/15s/30s` 退避重跑**（River 重跑不需要重新 `Insert`！）；若达到 5 次仍失败或遇到 `40001`/`40113` 等不可重试错误（除 `41003` 特例）→ 在 DB 事务里把 outbox 置 `failed`、执行 §6.3 草稿补偿（append 回草稿）并调用 `AdvanceLaneTx` 推进下一条，然后返回 `river.JobCancel(err)` 让 River job 进入 `cancelled` 终态 —— **业务状态与车道释放由我们自己的事务保证落库，绝不依赖 River 异步标记 `discarded` 后的外部清理**。
  - `PromptDeliveryArgs` 只含 `PromptID` 一个字段（`delivery_seq` 存在 `outbox_prompts` 表里查，不要塞进 `PromptDeliveryArgs` 以免 `ByArgs` 哈希复杂化）；`PromptDeliveryArgs` 序列化 `args` 形如 `{"prompt_id":"..."}`，也便于诊断页直接展示。

（注：`rivertype` 是 River 的子模块 `github.com/riverqueue/river/rivertype`，版本与 `river` 锁一致 `v0.51.3`，正常 `go mod tidy` 会自动加入 `go.mod`；`bun.Tx` 底层通过 `tx.Tx` 暴露 `*sql.Tx` 传给 `riverClient.InsertTx` 与 Bun 共用事务。）

下面 Go 代码块为**原样从已通过测试的源文件拷贝**（在 `bun v1.3.0`、`river v0.51.3`、`riversqlite v0.51.3` 下 `go build` 通过并在真实 SQLite 上跑通全部断言）：

```go
package jobs

import (
	"context"
	"database/sql"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/uptrace/bun"
)

// ActiveUniqueStates 排除 completed/cancelled/discarded，必须在该任务类型的所有插入点统一使用。
var ActiveUniqueStates = []rivertype.JobState{
	rivertype.JobStateAvailable,
	rivertype.JobStatePending,
	rivertype.JobStateRunning,
	rivertype.JobStateScheduled,
	rivertype.JobStateRetryable,
}

type PromptDeliveryArgs struct {
	PromptID string `json:"prompt_id"`
}

func (PromptDeliveryArgs) Kind() string { return "prompt_delivery" }

// AdvanceLaneTx 必须在 Bun 写事务 tx 内调用（tx 内严禁用非事务 db 句柄查询）。
// 保证同一 (session_id, agent_id) 最多只有一条消息在 River 投递在途，跨会话并发互不阻塞。
func AdvanceLaneTx(ctx context.Context, tx bun.Tx, riverClient *river.Client[*sql.Tx], sessionID, agentID string) error {
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO delivery_lanes (session_id, agent_id, active_prompt_id, active_river_job_id) VALUES (?, ?, NULL, NULL)
		 ON CONFLICT (session_id, agent_id) DO NOTHING`, sessionID, agentID); err != nil {
		return err
	}
	var activePrompt sql.NullString
	var activeJobID sql.NullInt64
	if err := tx.QueryRowContext(ctx,
		`SELECT active_prompt_id, active_river_job_id FROM delivery_lanes WHERE session_id = ? AND agent_id = ?`,
		sessionID, agentID).Scan(&activePrompt, &activeJobID); err != nil {
		return err
	}
	if activePrompt.Valid && activePrompt.String != "" {
		var state string
		err := tx.QueryRowContext(ctx,
			`SELECT delivery_state FROM outbox_prompts WHERE prompt_id = ?`, activePrompt.String).Scan(&state)
		outboxActive := err == nil && (state == "pending" || state == "dispatching" || state == "withdraw_requested")
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		if outboxActive && activeJobID.Valid {
			var riverState string
			err = tx.QueryRowContext(ctx,
				`SELECT state FROM river_job WHERE id = ?`, activeJobID.Int64).Scan(&riverState)
			if err == nil && (riverState == "available" || riverState == "pending" || riverState == "running" || riverState == "retryable" || riverState == "scheduled") {
				return nil // 前序投递仍在真实活跃推进，保持等待
			}
			if err != nil && err != sql.ErrNoRows {
				return err
			}
		}
	}
	var cand string
	var ready bool
	err := tx.QueryRowContext(ctx,
		`SELECT prompt_id, attachments_ready FROM outbox_prompts
		 WHERE session_id = ? AND agent_id = ? AND delivery_state = 'pending'
		 ORDER BY delivery_seq ASC LIMIT 1`, sessionID, agentID).Scan(&cand, &ready)
	if err == sql.ErrNoRows {
		_, err = tx.ExecContext(ctx,
			`UPDATE delivery_lanes SET active_prompt_id = NULL, active_river_job_id = NULL WHERE session_id = ? AND agent_id = ?`, sessionID, agentID)
		return err
	}
	if err != nil {
		return err
	}
	if !ready {
		// 严格队首保序：队首在等附件转存，lane 空闲挂起等待附件完成事件唤醒，绝不跳号发后面的消息
		_, err = tx.ExecContext(ctx,
			`UPDATE delivery_lanes SET active_prompt_id = NULL, active_river_job_id = NULL WHERE session_id = ? AND agent_id = ?`, sessionID, agentID)
		return err
	}
	res, err := riverClient.InsertTx(ctx, tx.Tx, PromptDeliveryArgs{PromptID: cand}, &river.InsertOpts{
		Queue:       "prompt_delivery",
		MaxAttempts: 50, // 业务重试预算由 outbox.attempt_count 自行控制并终态落库，50 只是防 River 抢先 discard 的安全上限
		UniqueOpts:  river.UniqueOpts{ByArgs: true, ByState: ActiveUniqueStates},
	})
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx,
		`UPDATE delivery_lanes SET active_prompt_id = ?, active_river_job_id = ? WHERE session_id = ? AND agent_id = ?`,
		cand, res.Job.ID, sessionID, agentID)
	return err
}
```

车道实测覆盖的断言（在测试库 `lane_test.go` 中验证通过后纳入项目 CI）：
- 连续入队 `p1`（就绪）、`p2`（附件未就绪）、`p3`（就绪）→ `river_job` 只插入 **1 条**（`p1`），车道 `active_prompt_id == p1`；
- `p1` 完成而 `p2` 附件仍未就绪 → 车道清空空闲，`river_job` 总数不变为 1（`p3` 不插队）；
- 附件完成回调触发 `AdvanceLaneTx` → 精确入队 `p2`（`active_prompt_id == p2`，`river_job` 数变为 2）；
- `p2` 被撤回 → 同一事务推进到 `p3`（`active_prompt_id == p3`）；
- 默认 `ByState` 插入的任务完成后仍占索引吞掉后续插入（`UniqueSkippedAsDuplicate == true`），而统一用 `ActiveUniqueStates` 插入的任务完成后退出索引、新插入拿到新 ID（`UniqueSkippedAsDuplicate == false`）—— 实验结论与源码机制完全吻合。

另外针对 `POST /api/v1/jobs/{job_id}:retry`（用户手动重试失败任务）：在事务里先取消该 outbox 行残留的活跃旧 River job（若有），再把该 outbox 行重置为 `delivery_state='pending'`、`attempt_count=0`、按该车道当前 `MAX(delivery_seq)+1` 排到尾部（防止重试消息突然插队打乱用户当前期望顺序；若车道当前空闲自然立即投递）、必要时轮换 `upstream_prompt_id`（§22.17(D) 规则），然后调 `AdvanceLaneTx` —— 由于统一使用 `ActiveUniqueStates`，无论之前的 River job 是 `discarded`、`cancelled` 还是 `completed` 都不会卡住新任务入队。

---

#### （F）本地 `local_outbox` 统一崩溃恢复信封、Flutter 组件生命周期与 CRDT 持久化纪律

##### 1. 在线 `consume_room` 与离线 `fixed_payload` 的统一崩溃恢复闭环（修掉「点发送后手机立刻杀进程」的灰色地带）

现状（§22.15(A)）把发送分成了在线 `consume_room` 和离线 `fixed_payload` 两条路，但如果用户**在线点了 `consume_room` 发送，HTTP 请求刚发出或刚到达 Gateway 但响应还没回到手机时，手机进程被杀/电量耗尽关机**，重开 App 后客户端怎么知道该不该重发？重发会不会发两遍？

统一解法：客户端本地 drift 表 `local_outbox` 对所有发送动作使用**同一个信封结构持久化**：

| `local_outbox` 字段 | 在线 `consume_room` 与离线 `fixed_payload` 的取值与作用 |
| --- | --- |
| `host_id, owner_user_key, scope_key` | 三元组隔离租户与草稿作用域（与本地草稿键一致） |
| `prompt_id` | 客户端点击发送瞬间生成的业务 ULID，**永不变**（与 Gateway `outbox_prompts.prompt_id` 主键一致） |
| `first_payload_source` | 首次投递用 `'consume_room'`（在线）还是 `'fixed_payload'`（离线时） |
| `frozen_payload_json` | **点击发送那一刻**在本地从 `Y.Doc` 计算出的固定 `{content, skills, delivery, agent_id}` 快照（`consume_room` 模式下也照常算好存着，仅作崩溃恢复备用；含解析出的附件 `attId` 与本地文件相对路径快照） |
| `delivery_state` | `queued_local`（断网未交给 Gateway）→ `sending_to_gateway`（已发 HTTP/WS 请求等回执）→ `accepted_by_gateway`（拿到 `200`/`202` 或确认 Gateway `outbox` 已有该 `prompt_id`）→ `submitted`/`failed`/`withdrawn` |

**精确工作流程**：
1. 用户点发送（已同步闩锁防连点）：客户端生成 `prompt_id`，在本地事务里**一次性**完成「个人草稿模式下本地乐观消费（从本地 `Y.Doc` 删被带走内容，产出的 CRDT 删除立即生效）+ 把 `{prompt_id, first_payload_source, frozen_payload_json}` 写入 `local_outbox`（状态 `queued_local`/`sending_to_gateway`）」—— 先落盘再发网络请求！
2. 在线首次请求发 `payload_source: 'consume_room'` + `client_yjs_update`（本地全量 update）。一旦收到 Gateway `200`/`202`（或重连查询确认 Gateway `outbox_prompts` 已存在该 `prompt_id`），把 `local_outbox.delivery_state` 改为 `accepted_by_gateway` —— 此后投递职责完全移交给 Gateway 的 River 车道，手机杀进程也不影响发送。
3. **App 重启或网络恢复时扫描 `local_outbox` 中非终态行**：
   - 对 `queued_local`/`sending_to_gateway`（不确定 Gateway 到底收到没有）：**统一改用 `payload_source: 'fixed_payload'` 重投**，携带同一个 `prompt_id`、本地保存的 `frozen_payload_json`（固定 `content`/`skills`），以及当前本地 `Y.Doc` 的全量 `client_yjs_update`（仅用于把离线期间后续新写的草稿字合并上云，不删草稿）。
   - Gateway 收到这条恢复重投：① 先查 `outbox_prompts` 该 `prompt_id` —— 若首次 `consume_room` 其实已经被 Gateway 受理了，直接命中幂等返回已有状态（`submitted`/`pending`），**绝不会发第二遍**；② 若 Gateway 确实从未收到首次请求，则按 `fixed_payload` 用 `frozen_payload_json` 固定快照入库投递（不二次消费房间草稿，§22.15(A) 已有规则），同时合并 `client_yjs_update` 把其他新打字同步到房间 —— **无论第一次请求丢在了半路的哪个位置，恢复后都恰好投递一次、文字不丢也不重发两遍**！
   - `accepted_by_gateway` 但 60s 未收到终态 `prompt_delivery` 推送的行：App 用 `POST /jobs:query`（或 Gateway 按 `prompt_id` 查询 `outbox` 状态的接口，使用 Gateway 提供的轻量只读查询端点 `GET /api/v1/outbox/{prompt_id}`（已纳入 §22.5(B) 表））按 `prompt_id` 直接对账 Gateway outbox 状态更新本地气泡 —— 即使本地不知道 `job_id`（`202` 之前断线）也能凭 `prompt_id` 查到投递进度。撤回报废同样走 `outbox` 三检查点与迟到核对（§21.2）。

##### 2. Flutter Widget / Riverpod 在「路由重叠与重挂载」下的所有权纪律

- **`DraftSession` 唯一所有者 + 引用计数租约（防路由 A/B 重叠互毁 `Y.Doc`）**：
  - 草稿会话对象 `DraftSession`（含 `Doc`、预建的 5 个类型句柄、`off('update')` 退订函数、`Awareness`、防抖 Timer、串行写库队列）由按 `(host_id, owner_user_key, scope_key)` 键控的 `DraftSessionRegistry` 统一管理，**绝不放在某个 `State` 对象里私有创建私有销毁**；
  - 每个 `Composer` Widget 在 `initState` 向 Registry `acquire(key)` 拿一个 `DraftLease`（`lease.dispose()` 内部 `if (_disposed) return; _disposed = true; ...` —— **句柄级 dispose 幂等，同一句柄被调两次释放也只扣一次引用计数**）；在 `State.dispose` 里调 `lease.dispose()`；
  - Registry 内某 key 的租约计数从 1→0 时不立即销毁，启动 **300ms 延迟销毁 Timer**（覆盖路由转场重叠、StrictMode 式 `acquire→dispose→acquire` 抖动、Tab 快速切换）：期间若有新 `acquire` 到来则取消 Timer 直接复用原 `DraftSession` 和 `Y.Doc`（连 `applyUpdate` 快照重放都不用做）；300ms 到期才执行 §22.17(B) 铁律五的关闭序列落盘并 `destroy()`；
  - **每个输入框 Widget 各自创建和销毁自己的 `TextEditingController` 与 `FocusNode`**（在 `State.initState` 创建、`State.dispose` 释放），值由 `DraftSession` 当前 `ComposerSourceMap.displayText` 初始化；Widget 卸载绝不 dispose 别人的 `TextEditingController`。这样分栏同开两个相同会话输入框、或路由 A→B 过渡并存都互不干扰。
- **本地持久化单写队列 + 快照水位同事务（彻底防丢字与防旧写覆盖新写）**：
  - `attachComposerUpdateListener` 把每次本地产生的 update（含远端 `applyUpdate` 合并进来的增量）**同步追加**进内存字节队列 `_pendingWrites`（`Write` 队列元素为 `{bytes, kind}`），由一个串行 drain 协程（`_drainFuture = _drainFuture.then((_) => _drainNextBatch())`）按序写 drift；
  - **append 与 compact 走同一个串行任务队列**（单 isolate 内队列串行执行 + compact 内部读水位与写库都在同一个 drift `transaction` 闭包内用事务对象 `txn` 执行）：
    ```dart
    // 需 import 'package:drift/drift.dart' show Variable; 与 'package:yjs_dart/yjs_dart.dart'。
    Future<void> compactComposerDoc(DraftSession s) async {
      if (s.compacting) return; // 单飞互斥守卫
      s.compacting = true;
      try {
        // 排进 s 的串行 DB 任务队列，保证与 append 落盘任务严格一前一后、绝不并发交错
        await s.enqueueSerialDbTask(() => s.db.transaction(() async {
          // 1. 事务内查出当前最大已落盘增量 seq 作为水位（也可用 s 内存维护的 nextSeq-1，同事务查询最直观）
          final maxRow = await s.db.customSelect(
            'SELECT COALESCE(MAX(seq), 0) AS m FROM composer_local_updates '
            'WHERE host_id=? AND owner_user_key=? AND scope_key=?',
            variables: [Variable.withString(s.hostId), Variable.withString(s.ownerUserKey), Variable.withString(s.scopeKey)],
          ).getSingle();
          final maxSeq = maxRow.data['m'] as int;

          // 2. 同步导出当前内存 Y.Doc 全量快照（同步 CPU 函数、无 await；后续写库也只操作事务对象 txn）
          final snapshot = encodeComposerFullUpdate(s.doc);
          final preview = composerText(s.doc).toString();
          final clippedPreview = preview.length > 200 ? preview.substring(0, 200) : preview;

          // 3. 同一事务写入快照 + 仅删除 seq <= maxSeq 的旧增量（不碰 compact 期间到达内存、尚未写库的新 update）
          await s.db.customStatement(
            'UPDATE composer_states SET snapshot_blob=?, plain_text_preview=?, local_rev=local_rev+1, updated_at=? '
            'WHERE host_id=? AND owner_user_key=? AND scope_key=?',
            [snapshot, clippedPreview, DateTime.now().millisecondsSinceEpoch, s.hostId, s.ownerUserKey, s.scopeKey],
          );
          await s.db.customStatement(
            'DELETE FROM composer_local_updates '
            'WHERE host_id=? AND owner_user_key=? AND scope_key=? AND seq <= ?',
            [s.hostId, s.ownerUserKey, s.scopeKey, maxSeq],
          );
        }));
      } finally {
        s.compacting = false;
      }
    }
    ```
    （注：drift 的 `customStatement`/`customSelect` 在 `s.db.transaction(...)` 闭包内执行时会自动绑定到当前事务上下文；若项目封装了 `txn` 对象则优先显式用 `txn` 句柄查询更新，彻底杜绝误用外部 `db` 连接跳出事务。冷启动恢复顺序：`createComposerDoc()` → `applyUpdate(snapshot_blob)` → 按 `seq` 升序重放剩余 `composer_local_updates` 行。）
  - **绝不整串覆盖输入框**：任何远端 CRDT 更新、发送消费回执、撤回/过期恢复草稿追加，都只通过 `applyUpdate` 或 `YText` 局部 insert/delete 修改 `Y.Doc`，再由桥接器计算 `ComposerSourceMap` 新旧 diff 更新 `TextEditingController.value`（保留 composing 保护规则 §6.2）；**永不执行 `controller.text = fullString`**（整串赋值会把 selection 强制弹到末尾并打断 IME 拼音候选，且掩盖增量来源）。

- **Riverpod 与异步 Future 纪律（防双执行副作用与 dispose 后写状态）**：
  1. `Provider` / `FutureProvider` 的 `build()` 里**只放声明式依赖组合与只读查询**；严禁在 `build()` 中执行发送/删除/改名等写操作、创建未在 `ref.onDispose` 释放的 `Timer`/`StreamSubscription`/`Y.Doc`。
  2. 所有写操作（`sendMessage`、`stop`、`fork`、`compact`、`undo`、`replyInteraction`）实现为 `Notifier`/`AsyncNotifier` 的实例方法，UI 用 `ref.read(provider.notifier).method(cmd)` 调用；**严禁把带副作用的命令包装成 `FutureProvider` 然后 `ref.watch` 它**（`ref.watch` 依赖的 token、session 状态、参数一旦变化或 provider 被 `invalidate` 重建，`build()` 会再执行一次，导致命令重发！）。若确需自动重试的读加载，用 `FutureProvider` + `ref.watch` 共享实例缓存。
  3. 每个 `await` 之后修改 Widget 本地状态前检查 `if (!mounted) return;`，修改 Riverpod `state` 前检查 `if (!ref.mounted) return;`；跨异步边界保存 `final gen = ++_generation;` 并在回调回来后校验 `if (gen != _generation) return;`（防旧请求结果覆盖后发请求的状态，例如连续切换模型 X→Y，X 的响应晚到覆盖了 Y）。
  4. `ref.keepAlive()` 返回的 `KeepAliveLink` 必须存到局部/实例变量并在 `ref.onDispose(() => link.close())` 释放，或缓存池淘汰时统一 `close()`（不可重复调 `keepAlive()` 拿新 link 而不关旧 link，否则 `SessionRuntime` 永远留在内存无法释放）；`SessionRuntime` 被淘汰出 LRU 时清理内存中的 `List<UiTimelineEntry>` 大对象与 `Map` 缓存，但按 §17.2(A) 规则 `running` 或有未发草稿/待审批的会话不打断后台增量接收（其 `list_projection` 角标仍由全局列表流维护）。
- **并发读请求合并时的 `CancelToken` 隔离（防 A 组件销毁误杀 B 组件共享请求）**：
  - §4.4(E) 的「相同读请求 in-flight 合并」必须遵守：**共享 Future 内部使用自己独立的 `CancelToken` 和独立 `Completer`，绝不使用任何一个外部调用方传进来的 `CancelToken`**；
  - 每个订阅者拿到的是对该共享 Future 的 `.then(...)` 分支视图，订阅者取消/退出页面只移除自己的回调，**只有 `refCount` 降为 0 时才 `internalCancelToken.cancel()` 并从 `inflightMap` 移除**；
  - 完成回调一律写 `if (!completer.isCompleted) completer.complete(value);` / `if (!completer.isCompleted) completer.completeError(err);`（防止超时 timer、取消回调、网络回调三路并发触发 `complete` 两次抛 `StateError`）。同理 Go 侧 `chan` 关闭用 `sync.Once` 包裹。

---

#### （G）`Idempotency-Key` 中间件（§22.3(A)）的 5 个 StrictMode 边界补强

在 §22.3(A) 基础上补充以下硬规则，写进 Gateway 中间件实现要求：

1. **并发占位必须原子插库抢占**：不能「先 `SELECT` 看有没有 → 没有再执行 handler」（两个并发请求会同时查到空然后各自执行 handler！）。正确做法是 handler 一开始就在事务/单条 `INSERT ... ON CONFLICT DO NOTHING` 里插入 `(user_id, idem_key, endpoint, request_hash, status='in_flight', owner_token, created_at_ms)` 占位行，**检查 `RowsAffected() == 1`**：插不进的说明已有请求占位，进入查询/等待逻辑，绝不执行 handler 主体。
2. **`in_flight` 超时接管与等待预算**：同 key 并发请求最多挂起等待首个执行结果 **8 秒**（或订阅进程内 per-key `chan struct{}` 完成信号，比轮询 DB 更省）。8s 超时仍未完成时，返回 **HTTP `202 Accepted` + `code:0` + `{state:'in_progress', idem_key}`**（带 `Retry-After: 2`），客户端收到后**只能继续用同一个 `Idempotency-Key` 查询/重试，严禁生成新 ULID 重发**。若占位的 `in_flight` 行对应请求早已因进程崩溃死亡（`owner_token` 不在当前进程活跃请求表且 `updated_at_ms` 超过 60s），后续请求可申请接管：将 `status` CAS 更新回 `in_flight` 并写入新 `owner_token` 后重跑 —— **但 `:fork`、`POST /sessions` 等仍受各自业务幂等表 `fork_operations`/`draft_session_bindings` 二次兜底**，即使中间件被接管重跑也不会产生第二个业务实体。
3. **`202` 异步受理也必须落幂等响应缓存**：handler 返回 `202 {job_id}` 时立即把 `status='done'`、`http_status=202`、`response_json='{"job_id":"..."}'` 更新进 `idempotency_records`（与 `200` 同等持久化）。这样客户端重发同一个 `Idempotency-Key` 永远拿到**同一个 `job_id`**，不会每重试一次多排一个导出/批量归档任务。客户端拿到 `job_id` 后用 `POST /jobs:query` 拉最新进度，不要求幂等回放返回变化的进度值。
4. **存储期分层，业务幂等表绝不随 24h 清理**：`idempotency_records` 默认保留 24h 定期清理；但 **`draft_session_bindings(draft_ulid PK, session_id)`、`outbox_prompts(prompt_id PK)`、`fork_operations(idem_key PK)`、`session_creations(dedupe_key PK, session_id)` 这些业务幂等映射表绝不按 24h 清除**（随会话生命周期或更长保留，如 30 天未活动草稿才清理），防止隔天的跨设备迟到重试绕过去重。
5. **`request_hash` 比较与网关反向代理结合**：计算哈希用 `sha256(rawBodyBytes)`（客户端重试必须直接重发同一 `List<int>` 字节，不要重跑 `jsonEncode`）；但 endpoint 本身纳入哈希键的一部分（`endpoint` 列已在主键或查询条件中匹配），防止把 `POST /sessions/A:archive` 的 key 误用到 `/sessions/B:archive`。

---

#### （H）上游 WS 订阅复用（多客户端共享上游连接）与客户端订阅租约防震荡

**上游源码事实（`sessionEventBroadcaster.ts:260–334`）**：
- 上游按 `target`（= 一条上游 WS 连接）维护 `state.targets: Map<Target, Map<agentId, subscription>>` —— **Map 键集合语义，不是引用计数**：
  - 同一上游连接重复 `subscribe` 同一个 `(session_id, agent_id)` 不会建两份记录，但 **line 306 仍然每次都会调 `this.sync(state, target, agentId)`** → `conversations.feed` → `getOrRestoreAgent`（若子 agent 已卸载结束会**重新拉起它的句柄**）并重发一轮列表/`turns` 页；
  - 对某 `(session_id, agent_id)` 发一次 `unsubscribe`（line 313–318）会**立即删除该上游连接上这个 agent 的订阅**，不管还有没有别的下游用户在通过 Gateway 看它；
  - 上游 WS 连接断开时 `removeTarget(target)` 清理该连接所有订阅。
- 由此带来两个真实事故场景（StrictMode 重挂载 + 多用户并发都会触发）：
  1. **多成员误退订**：Alice 和 Bob 都在手机上看会话 S（经 Gateway 复用同一条上游分片 WS）。Alice 退出页面，Gateway 若把她的 `unsub` 原样转发给上游 → **Bob 的实时流立刻断了**！
  2. **StrictMode 式快速退订重订阅拉起子 agent**：用户点开子 agent 详情页又秒退又点开（或 Tab 切换 + Riverpod `autoDispose`），每次 subscribe 都触发上游 `getOrRestoreAgent` 把已经跑完的子 agent 句柄重新恢复，增加内存句柄 churn 和重复 `turns` 帧。

**Gateway 端订阅注册表（`internal/upstreamsubs`，替代透明转发 `subscribe`/`unsubscribe`）**：
- 数据结构：按 `(shardIndex, sessionID, agentID)` 记录 `clients map[clientWSConnID]bool`、`upstreamSubscribed bool`、`unsubTimer *time.Timer`（受 `mu sync.Mutex` 保护，timer 回调里再次拿锁并检查当前 `len(clients)==0` 防已重进还误退订）。
- 规则：
  - 客户端 `sub.sync` 到 Gateway：Gateway 校验 ACL 后把该连接 ID 加入集合。若集合之前为空（或该 shard WS 刚重连，`upstreamSubscribed == false`）→ 向上游发一次 `subscribe`（同 session 下多个新增 `agent_id` 合并进同一 `subscribe` 帧的 `agent_ids` 数组字段，一次传一批，减少往返）；若集合原本非空且 `upstreamSubscribed == true` → **不向该上游发新的 subscribe**（除非该客户端要求的 `cursor` 增量由 Gateway 自己从 `event_journal` 或本地缓存快照补齐，不借重订上游来拉历史）。
  - 客户端 `unsub` **或其 WS 连接断开/心跳超时死亡**：Gateway 必须在该连接的所有清理路径（`defer cleanupConn()`、写协程退出、`unsub` 处理）统一调用 `releaseAllSubsOfConn(connID)`（防客户端崩溃没发 `unsub` 造成泄漏）。从对应集合移除 `connID`；若集合变成空，**不立即退订**，启动 **`detail_unsub_grace`（默认 5 秒）宽限 Timer** 到期才向上游发 `unsubscribe`（仅针对详情流；`main` 的列表活动角标由 §4.1(B)/§17.1 `list_projection` 摘要订阅独立维持，与 §16.5 `idle_unsubscribe_after`（默认 5min）分层各司其职 —— 详情 delta 流 5s 空闲即可退，摘要状态 5min 空闲才卸载，两者互不误伤）。
  - shard WS 断开重连：对该 shard 上 `len(clients) > 0` 的所有 `(sessionID, agentID)` 重发 `subscribe`（并合并 `agent_ids`），同时按 §17.2(B) 只对这些会话递增 Gateway 对客户端的 `epoch` 走增量校验/快照对齐。
  - **`turns` 帧幂等应用**：上游重复 subscribe 或重连仍可能下发 `turns` 页帧 —— Gateway 给帧分配正常局部 `seq` 下发，客户端 reducer 处理 `turns` 帧时按 `turn_id`/`ordinal` **幂等 upsert 合并页面**（初页覆盖对应窗口区间、`before_ordinal` 页 prepend 时按 `turn_id` 去重），严禁无判断 `list.addAll(...)` 盲目追加导致分页重复气泡。

**客户端侧 `SubscriptionLeaseManager`（防本地重挂载反复发 `sub.sync`/`unsub`）**：
- 按 `(host_id, session_id, agent_id)` 维护 `refCount` 与延迟退订 Timer（默认 **2 秒**）；
- `acquire(key)` 返回 `SubscriptionHandle`（`dispose()` 幂等只减一次计数）：若当前 `pendingUnsubTimer` 还在走，直接 `cancel()` 复用现有订阅（不向 Gateway 发新 `sub.sync`，本地 `cursor` 未丢无需重新握手）；若之前完全没有订阅则向 Gateway 发 `sub.sync` 并带本地持久 `cursor`；
- 计数 1→0 时启动 2s `pendingUnsubTimer`，到期仍未被重新 acquire 才真正发 `unsub` 并释放内存大列表（`drift` 已缓存数据不动）；
- 同样机制包 `task.watch`/`task.unwatch`（详情页工具输出流 Tab 切走即延迟 2s `unwatch`）与 `admin.diag.subscribe`/`admin.diag.unsubscribe`（诊断页关闭或 WSS 断开即停止，绝不在后台常驻高频诊断流）。

---

#### （I）外部资源与句柄析构责任矩阵 + Hook/自愈幂等补强

##### 1. 外部资源与句柄析构责任矩阵（写入项目 `AGENTS.md` 与 Code Review Checklist）

原则：**每个资源有且只有一个明确 Owner；创建与释放在同一层配对；`dispose`/`close`/`cancel` 方法全部写成幂等安全；跨组件共享资源用租约计数释放，绝不由单个消费者强行关闭。**

| 资源 | 唯一所有者（Owner） | 创建位置 | 释放方法与时机 | 防双释放/误释放硬规则 | 典型泄漏或崩溃症状 |
| --- | --- | --- | --- | --- | --- |
| 全局本地 `drift` SQLite DB 实例 | App 根级单例 `AppDatabase` | `main` 启动初始化一次 | **App 生命周期内不 close**；仅完全退出进程自然释放（或执行「重置本机全部数据」且已停所有 provider 后关闭重建） | **绝不在删除 Host、退出登录、关闭某个 `HostClientScope` 时关闭全局 DB**（所有 host 共用带 `host_id` 列的同一个 DB，关了会把其他 host 与草稿恢复全搞崩） | `SqliteException: database is closed` 导致全盘不可用 |
| 某 Host 的 `Dio` 实例 | `HostClientScope` | `HostClientScope` 构造 | 移除 Host 或登出该 Host 账号时 `dio.close(force: true)`（取消所有在途请求） | 不在每次页面 dispose 关 `Dio`；移除 Host 先停同步引擎与 WS 再 close Dio | 移除 Host 后旧请求仍回调写库/通知弹窗 |
| WSS 连接（`IOWebSocketChannel`/`WebSocketChannel`）与 `stream.listen` | `HostClientScope`（业务+协同同一条主 WSS） | 连接状态机进入 `connecting` | 状态机切重连前 cancel 旧 subscription 并 `await channel.close()`；Scope dispose 时关闭 | 重连必须先把旧 socket 标记废弃（generation+1）再关，旧 socket 迟到的 `onDone`/`onError` 不得触发第二次重连调度 | 双 socket 并存：同一条消息收两遍、双份心跳耗电 |
| 心跳/对账 `Timer`（15s ping、30s `sync.digest`、5s ack 超时、退避重连 `Timer`） | `HostClientScope` 或 `ConnectionSupervisor` | 连接建立/收到响应时重置 | 断连/Scope dispose 时 `timer?.cancel(); timer = null` | **重新调度前先 `cancel()` 旧 timer 引用再赋新值**（严禁覆盖字段丢弃旧 timer 句柄）；每次回调先判断当前连接 `generation` 是否匹配 | 重连定时器叠加指数增长、后台电量狂掉 |
| `SubscriptionHandle`（详情流、`task.watch`、诊断流租约） | 调用它的 Widget/Notifier 局部字段 | `initState`/页面打开时 `acquire()` | 在 `State.dispose`/`ref.onDispose` 调 `handle.dispose()` | `handle.dispose()` 内部幂等（只减一次引用）；**释放租约 ≠ 取消服务端 Job**（§17.3 铁律 3） | 子 agent 详情退订泄漏导致上游句柄被重复拉起；诊断流后台无限跑 |
| `DraftSession`（`Y.Doc` + `Awareness` + `update` 监听 + 防抖 Timer） | `DraftSessionRegistry`（引用计数 + 300ms 宽限） | `acquire` 首次创建 `createComposerDoc()` | 宽限到期后按 §22.17(B) 顺序：`off('update')` → `awareness.destroy()` → `doc.destroy()`、清 Timer/订阅 | 必须等最后一次脏数据 flush 落库**完成**后再 `destroy()`；`destroy()` 后清空字段引用，绝不把已 `destroy` 的 `Doc` 重新放出去给新租约使用 | `Awareness` 的 `Timer.periodic` 常驻；已销毁 Doc 再写抛异常或数据写进虚空 |
| Widget 的 `TextEditingController`/`FocusNode`/`ScrollController`/`AnimationController` | 各 Widget 自己的 `State` | `State.initState` | `State.dispose` 中先移除自建 `addListener` 再 `dispose()` | 各自拥有各自的 controller（§22.17(F)），不跨路由共享同一 controller 实例；`AnimationController` 必须在 `dispose` 前停止或随 `.dispose()` 清理 Ticker | `Ticker was active when widget disposed`、编辑框焦点乱跳 |
| 中文拼音 `composing` 远端更新暂存缓冲 `deferredRemoteOps` | `DraftSession`（按焦点持有者协调）或 `ComposerTextField` State | 远端更新撞上 composing 时 | composing 结束时 flush；Widget dispose 时丢弃未应用列表（数据仍在 `Y.Doc` 里不丢） | 丢弃 `deferredRemoteOps` 时**只清 UI 合并队列，已 apply 进 `Y.Doc` 的远端字符绝不能回滚删除** | 退出页面后焦点 controller 收到幽灵 setText |
| `VideoPlayerController` / `ChewieController` / `pdfrx` PDF 控制器 / `pro_image_editor` 控制器 | 打开对应预览的 Widget `State` | 用户点开预览时 | `dispose` 时释放；App `inactive`/`paused` 或 Tab 不可见时 `pause()` | 隐藏态必须 pause（否则切到别的会话还在放声音）；dispose 后按钮回调检查 `mounted` | 后台音频串台、原生解码器内存暴涨 |
| 大图内存与图片磁盘缓存（`extended_image`） | 全局图片缓存管理 + 各缩略图 widget 生命周期 | 加载时（URL 带 `ticket`，key 带 `etag`） | 大图预览页关闭时 `imageCache.evict` 对应 provider 或调 `clearMemoryImageCache` 有界清理；退出账号/删除 Host 清磁盘缓存目录 | **缓存 key 必须含 `etag`**（§7.6 已定），登出清理时不能清掉草稿本地 `draft_attachments/` 目录（A 类资产！） | 连看几十张原图 OOM；清缓存误删未发草稿图片 |
| 文件句柄/上传下载流（本地草稿副本复制、`MultipartFile`、导出下载 `IOSink`） | 执行该 I/O 的 `Repository`/函数调用栈 | 打开文件流时 | `try/finally` 关闭 `StreamSubscription`/`IOSink.close()`/文件 handle；取消下载删除半截 `.part` | 复制文件先写 `<name>.tmp` 再原子 rename 成正式文件，避免中断残留半个 jpg 被当成好附件 | 重启恢复出损坏的缩略图/附件副本；文件描述符耗尽 |
| Go `http.Response.Body` / 文件流 / `os.File` | 发起上游 HTTP 或打开本地文件的函数 | 拿到响应/打开文件处 | 紧邻 `defer resp.Body.Close()` / `defer f.Close()`（或在显式读取循环末尾同步关闭） | **不在持有 `room.mu` 时 `defer` 网络 Body 长挂**（函数早返回前确保读完关闭，短超时 context）；预览/导出 Range 流用独立短超时 context 而非上游根 context | fd 泄漏、`TIME_WAIT` 堆积、上游连接池耗尽 |
| Go `DraftRoom`（`crdt.Doc` + `OnUpdate` unsub + `sync.Mutex`） | `DraftRoomManager`（§22.16(B) 单实例锁保护） | `getOrLoadRoom` 时新建 | 空闲卸载时解 `OnUpdate` 订阅 → `doc.Destroy()` → 从 `rooms` map 移除 | `Destroy()` 后指针不可再用；所有操作前确认拿到的是 map 里当前活跃指针（防卸载竞态拿到旧 room 指针写进已被覆盖的快照） | 长跑几个月 Gateway RSS 无限膨胀、observer 回调风暴 |
| River Client / `timingwheel` / 后台 Sweeper `Ticker` | `StoreHandles` / `jobs` 模块 / 进程 `signalCtx` | 启动序列中（`flock` 拿锁之后） | 退出顺序严格按 §17.4：`riverClient.Stop` 并等 `<-Stopped()` → 停 supervisor 子进程/上游 WS → `timingwheel.Stop()` → 关 `sqlDB`/`listenerPool` | **绝不在 DB 关闭后才停 River/定时器**（否则停机日志刷一堆 `sql: database is closed` 甚至 panic） | 关机卡死 systemd 10s 超时后强杀、任务状态不一致 |

##### 2. Hook `pending_context_notes` 并发领取与防重复重投修订（对应 §18.4(C)）

原 §18.4(C) 有两点在高并发/长工具调用下会被「双执行」击穿，本轮补强：

1. **并发 Hook 进程重复领走同一条 note**：
   - Kimi 可能同时触发 `PostToolBatch` 和 `UserPromptSubmit`（或多个 agent 并发 Hook），两个 `hook-relay` 子进程几乎同时请求 `POST /internal/hooks/event`。若 Gateway 先 `SELECT ... WHERE delivered_at IS NULL LIMIT 3` 再在应用层循环 `UPDATE` 标记，两个请求会读到**同一批 note 并各自返回给模型一次**，造成重复注入。
   - 修复：**领取即原子状态迁移，必须在一个写事务里完成**。SQLite 模式（`BEGIN IMMEDIATE` 已由 DSN `_txlock=immediate` 保证）在事务内 `SELECT` 候选 3 条后立即 `UPDATE context_notes SET delivered_at_ms=?, delivery_count=delivery_count+1, last_delivery_hook_id=? WHERE note_id IN (...) AND delivered_at_ms IS NULL`，并核对 `RowsAffected()` 与实际返回条数一致（只有 CAS 更新成功的 note 才拼进 `additionalContext` 返回）；Postgres 模式用标准 `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 3` + `UPDATE` 同事务提交后返回。**DB 事务提交成功后才能让 `hook-relay` 拿到 stdout 响应**。
2. **60s 未观察到 assistant 输出就重投 → 长工具执行时必然重复注入**：
   - 现实场景：模型调用 Bash 跑一个 3 分钟的全量测试，期间没有新的 assistant 文本输出 —— 旧规则「60s 没看到 assistant 输出就把 note 放回队列」会在第 60 秒把 note 重投，之后每 60s 再投一次，**同一条提醒在上下文里塞满副本，直接违反防死循环初衷**。
   - 修订为三重约束：① `context_notes` 增加 `delivery_count INTEGER DEFAULT 0`，**每条 note 最多投递 2 次**（首次 + 最多 1 次补投，`delivery_count >= 2` 后标记 `exhausted` 永不自动重投，仅保留审计记录可人工查看）；② 补投条件改为「自上次 `delivered_at_ms` 起超过 **120s**，且在此期间观察到上游 `agent` 帧从 `idle` 重新进入过一次新的 `turn.started`/轮次边界或收到新的 `user_message`（说明上一轮确实可能中断重来），且该 note 尚未被同房间后续 `agent` 活动显式消费确认」；③ 注入正文末尾附一个简短机读锚点 `[relay_note_id:<note_id 前 10 位>]`，模板文案里注明「若你已在本轮上下文见过相同 relay_note_id，说明是重复投递，忽略即可无需复述」。
3. **`autoHealer` 并发触发抢占式去重（配合 §18.5 六道闸）**：
   - 上游 `turn` 失败帧重放 + `StopFailure` Hook 回调 + 客户端 `:wait` 对账可能同时报告**同一个失败 turn**，进程内 120s signature map 若用「先查 map 再 `go trigger()`」也会因 goroutine 并发同时通过检查而双发 `:continue`。
   - 修复：建表 `recovery_records(recovery_id TEXT PRIMARY KEY, session_id, agent_id, failed_turn_id, signature, channel, state, upstream_prompt_id?, created_at_ms)`，`recovery_id` 由 `sha256(session_id | agent_id | failed_turn_id | signature)` 前 16 字节确定性编码生成。任何自动恢复触发器**第一步先执行 `INSERT INTO recovery_records ... ON CONFLICT (recovery_id) DO NOTHING` 并检查 `RowsAffected() == 1`** —— 只有真正抢到唯一键插入的那一个协程（跨进程重启同样有效）才能继续调 `:continue` 或投递 B-2 prompt，其余协程直接读取已有记录返回。B-2 的 `upstream_prompt_id` 直接取该 `recovery_id`（同一次恢复重试永远同一 id，天然幂等）；`:continue` 若返回 `40901`（上游已经在运行）视为恢复已生效幂等成功，不再排队重试。

---

#### （J）`StrictModeHarness` 故障注入器与第五轮专项验收测试（纳入 CI 必跑，补充进 §11）

**为什么做注入器**：Flutter 没有内置 StrictMode 自动双跑开关，所以我们要在测试代码里主动「干 StrictMode 会干的事」—— 把一个动作/生命周期序列按最坏顺序交错执行两遍，验证系统输出与单次执行等价（即**幂等收敛性**）。除 §11 已有测试外，M0–M4 验收必须包含以下用例：

1. **`local_outbox` 崩溃恢复等价性测试（核心发消息闭环）**：
   - 模拟四种杀死 App 的精确时点：① `consume_room` HTTP 请求**已发出但客户端未收到响应**时杀进程；② Gateway 已写 `outbox` 并 River 投递成功上游但 `200` 响应在公网丢失时杀进程；③ Gateway 完全没收到请求时杀进程；④ 收到 `202` 后 WS 未推 `prompt_delivery` 就杀进程。
   - 重开 App 触发本地 `local_outbox` 扫描走 `fixed_payload` + 同 `prompt_id` 恢复重投 → **断言上游模型最终只收到 1 条该消息、内容字节与点击发送时快照完全一致、`promptAttempts` 不返回 `40927`、草稿里不残留已发出的那段字也不重复删字**。
2. **命令执行器并发双调用 + 慢响应测试（Dart + `mocktail`/假 HTTP Server）**：
   - 对 `send`、`fork`（含 `fork_to_edit`）、`compact`、`undo`、`createSession`、`:btw`、提交审批写一个通用测试包装器 `Future<void> doubleInvoke(Future<void> Function() fn) => Future.wait([fn(), fn()]);`（以及间隔 0ms/16ms/200ms 的连发序列），并人为让第一个 HTTP 请求延迟 3s 返回。
   - 断言：非幂等上游端点计数器满足——`POST /sessions` 次数 == 1（或 Gateway 返回同一 `session_id`）、`:fork` 次数 == 1（返回同一 `new_session_id`）、`:undo` 次数 ≤1、`PUT /prompts` 出现的不同 `upstream_prompt_id` 数 == 1 且每个请求体字节完全相同、`job_id` 回放一致。对客户端拦截器测试加一条静态断言：**重试拦截器源码路径下不存在 `Ulid()`/`Uuid` 新生成 `Idempotency-Key` 的调用**。
3. **`yjs_dart` 持久化监听器签名回归测试（专防升级包后签名/事件数变动被静默吞掉）**：
   - 用生产 `attachComposerUpdateListener` 挂到 `createComposerDoc()` 上，连续执行 4 个独立事务：① 只改 `text`；② 只改 `attachments` Map；③ 只改 `command_state` Map；④ 只改 `attachment_order` Array → **断言回调 4 次全部被捕获且 bytes 非空**；再 `dispose` 返回的退订函数后改第 5 次 → 断言不再触发。升级 `yjs_dart` 时这条测试若发现回调变少/被吞会立刻在 CI 爆红（不会静默丢草稿）。
4. **引用计数租约与路由重叠属性测试（`fake_async`）**：
   - 随机生成 10,000 步操作序列：`acquire` 新 handle、对**同一个 handle 重复 `dispose()` 两次**、`advance(100ms)` 推进假时钟、模拟路由 A→B 重叠 acquire 后 A 延迟 dispose、随机触发快照 compact；
   - 断言：任意时刻对 Gateway 发出的 `sub` 与 `unsub` 净订阅状态 == 实际存活 handle 引用是否非空（2s/5s 宽限对齐后）；`Doc.destroy()` 只在引用归零且宽限到期后调用恰好一次；`compact` 后随机抽 200 个时点对比内存 `Y.Doc` 全量快照与「快照表 + 剩余增量表重放结果」逐字节一致。
5. **Go 幂等中间件并发抢占压测（`go test -race`）**：
   - 100 个 goroutine 带同一 `Idempotency-Key` 并发请求 `POST :fork`（mock 上游延迟 300ms，其中第 1 次模拟上游完成但返回连接断开）→ 断言上游 `fork` handler 只被真实执行 **1 次**，其余请求全部收敛到同一个 `new_session_id`（或 `202` 下同一 `job_id`）；同 key 改一个字符 body → 除首请求外全部返回 `42002`；`202` 响应写入幂等表后换 goroutine 重放拿到相同 `job_id`。
6. **上游订阅复用无震荡测试**：
   - 模拟 50 个下游客户端对同一 `(session, agent)` 随机 `sub.sync`/`unsub`/直接断连（20% 不发 `unsub` 硬断 WSS），同时跑快速进出 200ms 间隔抖动 → 断言：任意时刻 Gateway 发给上游的 `unsubscribe` 后，若 `clients` 集合仍有成员则绝不会误退（检查上游侧收到的订阅数与「活跃客户端集合非空」逻辑一致）；快速重进未超 5s 宽限期时上游收到的 `unsubscribe` 次数为 **0**；所有客户端断开后经过宽限期上游收到的 `unsubscribe` 恰好 1 次。
7. **`delivery_lanes` 多会话并发与崩溃恢复 soak 测试（并入 §17.4 24h soak）**：
   - 20 个会话各并发提交 30 条消息，随机对其中 15% 在 `pending`/`dispatching` 阶段撤回，随机给上游注入超时（上游已收到但丢响应）和 `503`，途中 `kill -9` Gateway 再重启 → 断言：同一会话内上游实际消费的 `delivery_seq` 严格递增（被撤回的跳过，不重排不倒序）；没有任何消息发两遍（上游按 `prompt_id` 统计 distinct 与总接收次数一致）；没有车道永久卡死（所有非撤回消息在预算内到达终态）；`goleak` 验证退出无残留 goroutine，`-race` 零告警。
8. **Hook 并发领取与长工具防重测试**：
   - 20 个并发请求同时打 `/internal/hooks/event` 领取同池 3 条 note → 断言这 20 个请求返回的 `additionalContext` 中同一 `note_id` 出现总次数 **≤ 1**（不超发）；模拟 Hook 领走后模型执行 3 分钟长 Bash（期间无 assistant 输出）→ 推进测试时钟超过 180s → 断言模型后续 Hook 拿到的提醒里**同一 `note_id` 总出现次数 ≤ 2**，且超上限后不再自动重投。

---

#### （K）`queue:order` LCS 最优最少移动算法 Go 参考实现与第五轮冲突修订汇总表

下方 `queue_order.go` 已在本机 Go 1.27.5 编译，并通过 **20,000 组随机排列（`n` 在 0–79 之间随机）属性测试**：每组生成的 move 序列应用到 `current` 后结果与 `target` 完全一致，且移动次数精确等于理论下界 `n - |LCS(current, target)|`（Python 独立脚本另穷举了 `n=1..8` 全部 46,233 个排列同样 0 误差）：

```go
package queueorder

type QueueMoveOp struct {
	PromptID       string
	BeforePromptID string
}

func PlanQueueMoves(current, target []string) []QueueMoveOp {
	keep := lcsKeepSet(current, target)
	sim := append([]string(nil), current...)
	moves := make([]QueueMoveOp, 0)
	anchor := ""
	for j := len(target) - 1; j >= 0; j-- {
		x := target[j]
		if _, ok := keep[x]; !ok {
			moves = append(moves, QueueMoveOp{PromptID: x, BeforePromptID: anchor})
			sim = removeID(sim, x)
			sim = insertBeforeID(sim, x, anchor)
		}
		anchor = x
	}
	return moves
}

func lcsKeepSet(current, target []string) map[string]struct{} {
	n, m := len(current), len(target)
	keep := make(map[string]struct{})
	if n == 0 || m == 0 {
		return keep
	}
	dp := make([][]int, n+1)
	for i := range dp {
		dp[i] = make([]int, m+1)
	}
	for i := 1; i <= n; i++ {
		for j := 1; j <= m; j++ {
			if current[i-1] == target[j-1] {
				dp[i][j] = dp[i-1][j-1] + 1
			} else if dp[i-1][j] >= dp[i][j-1] {
				dp[i][j] = dp[i-1][j]
			} else {
				dp[i][j] = dp[i][j-1]
			}
		}
	}
	for i, j := n, m; i > 0 && j > 0; {
		switch {
		case current[i-1] == target[j-1]:
			keep[current[i-1]] = struct{}{}
			i--
			j--
		case dp[i-1][j] >= dp[i][j-1]:
			i--
		default:
			j--
		}
	}
	return keep
}

func removeID(s []string, id string) []string {
	out := make([]string, 0, len(s))
	for _, v := range s {
		if v != id {
			out = append(out, v)
		}
	}
	return out
}

func insertBeforeID(s []string, id, before string) []string {
	if before == "" {
		return append(s, id)
	}
	for i, v := range s {
		if v == before {
			out := make([]string, 0, len(s)+1)
			out = append(out, s[:i]...)
			out = append(out, id)
			out = append(out, s[i:]...)
			return out
		}
	}
	return append(s, id)
}
```

上游调用映射注意：
- `BeforePromptID` 为空字符串 `""` 时，发给上游 `POST /sessions/{sid}/agents/{aid}/queue/{pid}:move` 的 JSON body 传 `{}`（或 `{"before_prompt_id":""}` 不行 —— **上游 `before_prompt_id` 为空串不是合法的已有 prompt id 锚点，会查不到报 `40402`！所以代码里 `BeforePromptID == ""` 时必须序列化成空对象 `{}` 或不带该字段，绝不要传 `""` 给上游**！修正写法：用 `type queueMoveBody struct { BeforePromptID string \`json:"before_prompt_id,omitempty"\` }`，`BeforePromptID` 为空串时 `omitempty` 自动省略键，上游 schema `.default({})` 解析为 `{}` 移到队尾）。这是一条极易踩的边界细节：我们代码内部用 `""` 当「队尾」哨兵，但**上游原生接口只接受「省略字段/空对象」或「真实存在的非空 prompt_id」**，转换层务必把 `""` 映射为省略字段。
- 执行序列时若某一次上游返回 `40402`（该项或锚点刚好被消费）：从剩余未执行的 `moves` 与模拟中剔除已不存在的项，或更安全地按 §21.1(C) 第 4 步规则**重拉一次最新队列快照、以用户最终目标意图对新快照重算一次剩余计划（最多重算 1 次）后继续执行**，不盲目把旧序列剩余 move 硬打到新队列上。

**第五轮 StrictMode 专项审计冲突修订汇总（方便团队成员查旧段落时对齐权威定义）**：

| # | 旧描述位置与内容 | 问题本质（为什么会出错） | 本轮权威修订 |
| --- | --- | --- | --- |
| 1 | §6.2/§9.2 `yjs_dart`（import `package:yjs/yjs.dart`、pub 名 `yjs`/`yjs_dart`） | pub.dev 无 `yjs` 包，`yjs_dart` 入口文件是 `yjs_dart.dart` | 统一 `yjs_dart: ^1.1.15` + `package:yjs_dart/yjs_dart.dart`（§6.2、§9.2 已改） |
| 2 | §6.2 `ydoc.transact(() => ytext.replace(...), localOrigin)`；§6.5(G) `doc.on('update')` 模糊示意 | `YText` 无 `replace`；`transact` 回调必须带 `(tr)`；`'update'` 回调传 4 个实参，少写必选形参会被 `Observable` 吞异常导致 **0 次持久化回调**；未预建根类型会被默认建成 `YMap` 崩溃 | §6.2 已改 `delete+insert` 单事务；§22.17(B) 给出 `createComposerDoc` 预建工厂与 `attachComposerUpdateListener` 正确签名/退订模板 |
| 3 | 原认为 CRDT 跨语言互通留到 M0 spike 才能验证 | 实测已可提前定案：Dart 3.14.5 + `yjs_dart 1.1.15` 与 Go 1.27.5 + `ygo v1.67.0` 的 V1 update、SyncStep1/2、Awareness **双向全部实测收敛通过**；另发现 `readSyncStep2` 吞 `applyUpdate` 异常需握手后 state vector 校验 | §22.17(B) 实测结果表与铁律四 |
| 4 | §6.5(B) 把 `original_local_path`/`upload_progress`/`upload_state` 全塞进共享 `attachments` JSON | 共享 `Y.Map` 同 key 整 JSON LWW 覆盖：设备 A 上传进度更新会冲掉设备 B 的 `custom_name` 改名；本机路径对其他设备无意义；进度 tick 刷 CRDT update | 共享字段与 `draft_attachment_files` 本机私有表严格分离，本机重开仍 100% 恢复（§6.5(B) 已改） |
| 5 | §6.4(C) 与 §22.16(B) 快照压缩「删除已包含进快照的 `seq` 日志行」未写明确 `seq <= watermark` 谓词 | 快照导出后到 DELETE 之间新写入的增量行被误删丢字 | 同事务查 `maxSeq` → 无 await 同步导出快照 → 同事务 `DELETE ... AND seq <= maxSeq`；`DraftSession` 串行任务队列 + 单飞锁（§6.4(C)、§22.16(B)、§22.17(F) 已改）；Gateway 卸载房间补 `doc.Destroy()` |
| 6 | §4.3 / §21.2 类型 4「`file_id` 过期自动重传换新 `file_id` 后重发」与 §17.3「重试必须固定 `body_json` 字节否则 40927」并存矛盾 | 首次 PUT 超时结果未知时换新 `file_id` 改 body 会触发 `40927` 或与迟到请求交错重复 | 严格区分首次 PUT 前预检（可换）vs 明确 `enqueued` 前 4xx 拒绝（可锁内 `body_rev+1` 换）vs 超时/5xx 结果未知（**绝不换 body**）（§4.3 已改） |
| 7 | §4.3 把上游 `promptAttempts` 与 Gateway outbox 并列为「双层防重」依赖 | `promptAttempts` 是内存 Map（256 条 settled 驱逐、重启清空）；且 `:abort` 中止 intake 会把 `{submitted:false,aborted:true}` 缓存成 `succeed` 结果，同 id 重投秒回 aborted 永远不发 | 拆业务 `prompt_id`（永不变）与 URL 路径 `upstream_prompt_id`（可轮换，不影响 body 指纹）；重启检测 `server_id`/`started_at` + 重试前 `GET /prompts`/turns 对账（§4.3 与 §22.17(D) 已改） |
| 8 | §17.3、§4.4(E)、§22.15(B) 多处称「上游 `intake.signal` 绑定/监听 HTTP 连接断开」 | 源码 `promptIntake` 只被 `:abort` 路由的 `stopPrompt` 中止；HTTP close 只中止 legacy POST 状态等待 Promise，PUT 断连后上游仍会继续入队 | 全部原地纠正；取消投递显式调 `prompts/{pid}:abort`（不要只 cancel context）；同时肯定 Gateway 本地回环代投让弱网投递更稳（§4.4、§17.3、§22.15(B) 已改） |
| 9 | §17.2(B)、§17.4、§16.1(A) 用 `JobSnooze(100ms)`/`500ms` 实现同会话 FIFO 与等附件/CLI Ready | River 源码：当 `d <= SchedulerInterval`（默认 5s）时直接走 `JobSetStateSnoozedAvailable` **立即把 job 置回 `available` 重跑**，根本不等待！会造成高频热旋空转与并发抢序 | 废弃 `JobSnooze` 做 prompt FIFO/等附件，改用 `delivery_lanes` 单车道单在途 + 事务内链式 `InsertTx` 推进（`AdvanceLaneTx` 已实测通过）；`JobSnooze` 仅允许在其它慢任务就绪等待中用 `d >= 5.5s` 并设预算（§17.2、§17.4、§16.1 已改） |
| 10 | §17.4、§19.4 代码用 `UniqueOpts: river.UniqueOpts{ByArgs: true}` 默认状态 | 默认 `ByState` 含 `completed` 且 `unique_states` 位掩码插入后不变：完成的任务继续占用 `unique_key` 唯一索引，把后续同 args 重投**静默去重跳过**（连只在新插入时加 `ByState` 都救不回来） | 新增 `ActiveUniqueStates`（排除 `completed`，含全部 `requiredV3states`），要求该任务类型**所有插入点（含首次）统一使用**（Go 代码已实测新旧对照验证）；说明 `unique:"true"` 标签与 `JobInsertResult.Job.ID`/`UniqueSkippedAsDuplicate` 真实结构（§17.4、§19.4、§22.17(E) 已改） |
| 11 | 多客户端经 Gateway 共享上游分片 WS 时，客户端退出「主动发送退订让上游引用计数归零」（§7.4） | 上游 `sessionEventBroadcaster` 按连接存 `Map` **没有引用计数**；直接转发一个人的 `unsub` 会误退订其他同看成员；重复 `subscribe` 已订阅 agent 也会重新 `sync`/`getOrRestoreAgent` | Gateway 维护「分片 × session × agent → 下游连接集合」注册表，0→1 才 subscribe、1→0 经 5s 宽限才 unsubscribe，连接断开统一清理；客户端 `SubscriptionLeaseManager` 2s 延迟退订防抖动；已终态子 agent 用一次性 REST `turns` 读历史不常驻订阅（§7.4 与 §22.17(H) 已改） |
| 12 | §20.4/§7.5 `Undo` 文案与语义未明确「只撤一轮还是多轮」 | 源码 `conversationFeed.ts:237` `turns.slice(index)` 删的是 `turn_id` **及之后所有轮次**；`turn_id` 已删报 `40421`；压缩/非用户输入起始轮报 `40911` | 明确后缀删除语义；默认 Undo 传最新用户输入轮 `turn_id`；中间轮撤销确认框明示共 N 轮；加 L1 `history` 锁 + `Idempotency-Key` 与 `40421`/缺席核对幂等收敛（§20.4、§7.5 已改） |
| 13 | §20.4 `fork_to_edit` 只写 fork→undo→写草稿三步，无持久步骤记录与并发写入保护 | 中途超时/崩溃重试会再 fork 出新孤儿会话；用户在 fork 完但 undo 未做完前往新会话发消息会被 `:undo` 后缀切片一起删掉 | 强制 `Idempotency-Key` + `fork_operations` 步骤检查点断点续作（同一 `new_session_id`）；准备期间标 `preparing_fork` 拒绝 `commit_send`；`202` 也缓存进幂等表回放同一 `job_id`（§22.17(C)、(G)） |
| 14 | `:compact` 只写传 `instruction` 并说「取消预约走 `:abort`」，未说上游去重细节 | 上游 `compactSessionRequestSchema` 支持 `prompt_id` 传给 `submitManual`，但已有 `_pendingManual` 时上游返回旧 pending 的 id 且会**覆盖 instruction**，正在压缩时报 `40910`，完成后同 id 再调可能再压一次 | 显式传持久化 `prompt_id` + L1 `compact` 锁 + `Idempotency-Key` + `compact_requests` 结果回放；取消预约 `:abort` 已核实经 `ownsPrompt` 委派给 `compaction.cancel` 有效（§17.3(B)、§20.5 已改） |
| 15 | `:stop` 只撤上游队列和当前轮，未提 Gateway 自己 River outbox 里还没发出去的消息 | 用户点「停止」后，Gateway 未投递的 `pending` 消息随后投递成功，模型「停了几秒又自己跑起来」 | 新增 `include_gateway_outbox`（默认 false 不静默丢消息）与返回 `gateway_outbox_pending_count` + 一键撤回 Gateway 未投递消息入口（§20.3、§22.5 已改） |
| 16 | §21.1(C) 「从左往右填坑」重排算法 + §21.1(F) 最小步数断言 | 旧贪心在循环移位 `[1,2,3,4]→[2,3,4,1]` 产生 3 次 move（最优只需 1 次把 `1` 移到队尾），过不了自己的验收测试 | 改为 LCS 保留集 + 右到左 `anchor` 生成算法，移动次数恒等于 `n - |LCS|`（2 万组随机 Go 测试通过）；明确内部 `""` 表示队尾在序列化给上游时必须用 `omitempty` 省略字段而非传空串 `""`（§21.1 与 §22.17(K) 已改） |
| 17 | `POST /api/v1/sessions` 放在 §22.2 上游代理白名单直接透传 | 绕过 Gateway 的 `draft_ulid` 幂等保护，网络重试会产生双胞胎会话 | 移出裸透传，改由 Gateway 自有新建会话 handler 接管并强制 `draft_ulid`/`Idempotency-Key` 去重（§22.2 已改） |
| 18 | §22.10(B) 标题写「十个布尔位」且漏 `mcp`、`feedback` 两行 | `metaCapabilitiesSchema` 实际有 **11 个字段**（`feedback` 为可选 `literal(true)`，`mcp` 为 `literal(true)`） | 标题改 11 个布尔位并补齐 `mcp`/`feedback` 降级行与 `== true` 保守解析规则（§22.10(B) 已改） |
| 19 | §18.4 notes「60s 无 assistant 输出重新放回队列」与 Hook 并发读未领取记录 | 长工具跑 >60s 是常态，60s 重投会把同条 note 反复塞进上下文；两个并发 Hook 进程会读到同一批未领取 note 重复注入 | 单写事务 `WHERE delivered_at IS NULL` CAS 原子领取；上限最多投递 2 次 + 120s 且观察到新轮次边界才补投 + `relay_note_id` 锚点提示模型去重；`autoHealer` 增加 `recovery_records` PK 原子抢占（§22.17(I)） |
