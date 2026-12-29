# kimi-gateway 项目协作铁律（Go Sidecar 网关）

本仓库是 Kimi CLI 远程协同网关（Go 单静态二进制），GitHub 远端为 `https://github.com/simiooo/kimimi-gateway`（本地工作目录 `/home/simooo/kimimi/gateway`，与 Flutter 客户端仓库 `kimi-client` 完全独立、不共用 git 历史）。

## 设计与协议单一事实来源
- 总体方案：本仓 `docs/PLAN.md`（当前 v1.5，主母本在 `/home/simooo/kimimi/docs/PLAN.md`；含 §22.17 StrictMode 第五轮审计结论）。
- 上游协议参考源码（只读，绝不修改）：`/home/simooo/kimimi/reference/kimi-code`（`MoonshotAI/kimi-code` commit `5f67e3f`，对应 CLI 2.11.0）。
- Gateway↔App 契约冻结目录：**`protocol/`**（`openapi.yaml`、WS JSON Schema、`protocol/gen/`）。只有 CTO 指定的契约工单能修改它；业务 Builder 只读。契约与实现发现冲突时，在 4 项汇报里提出证据与建议，由 CTO 裁决，禁止私自改契约绕开。

## 冒险岛式多 Agent 工作流（必须遵守）
1. **角色分工**：CTO（主会话）负责拆单、冻结 `protocol/`、分配文件所有权、审 diff、合入 `main`、跑集成验收；Builder 子代理只在自己的工单边界内写代码。
2. **独立 worktree 与分支**：每个 Builder 在 CTO 创建的独立 worktree（`/mnt/game/kimi-wt/gateway/<ticket>`，分支 `feat/<ticket>` 或 `fix/<ticket>`）工作，绝不在别的 Builder 的 worktree 或主仓 `main` 工作树里写文件。
3. **文件所有权隔离**：
   - `cmd/kimi-gateway/main.go`、全局路由总装配、根 `Makefile`、根 `go.mod`/`go.sum` 默认归 CTO 或指定基座工单所有；业务包 Builder 通过暴露 `New(...)` 构造函数与 `RegisterRoutes(r chi.Router)` 或 handler 方法交付，**不擅自改 `cmd/kimi-gateway/main.go` 和别人负责的包**。
   - 需要新增第三方依赖时，优先先查 `go.mod` 是否已有；确实新增依赖需在汇报中列出原因，避免多工单同时改 `go.mod`/`go.sum` 冲突。
4. **提交纪律**：
   - 显式 `git add <具体文件>` 后本地 `git commit`；提交信息简洁（如 `feat(store): ...`）；使用仓库配置的 `Simooo <simooowann@gmail.com>`，**不加 `Co-authored-by` 共同作者署名**。
   - 严禁 `git stash`、`git reset --hard`、`git checkout -- <file>` 丢弃改动、`git add -A`、`git commit --no-verify`（除 CTO 明确许可）。清理 worktree 由 CTO 用 `git worktree remove`（无 `--force`）+ `git branch -d` 执行。
   - **未经用户明确指令不 push 到 GitHub 远端**，绝不 push tag、绝不 force push。
5. **台账 `governance/tasks.json` 与 Nuto**：
   - `governance/tasks.json` 只由 CTO 更新（避免多分支并发改同一 JSON 冲突）；子代理只在汇报中说明状态。
   - Nuto 操作前设 `export SQ_PARTNER_SLOT=<role>` 并在命令带 `--agent-name <role>`（如 `gw-store`、`gw-auth`、`gw-upstream`、`gw-qa`），绝不共写 `.nuto/partner`。项目标记可在本仓 `.nuto/project` 写 `kimi-gateway`。

## 构建机环境与资源红线（fedora-desktop）
- **根盘 `/` 只剩约 10GB 空闲**：所有 Go 缓存与临时文件必须走大盘。每条 shell 构建命令前统一：
  `export PATH=/home/simooo/.local/bin:/home/simooo/.local/node/bin:$PATH TMPDIR=/mnt/game/kimi-build/tmp GOCACHE=/mnt/game/kimi-build/gocache GOMODCACHE=/mnt/game/kimi-build/gomodcache`
- 默认 `CGO_ENABLED=0` 纯 Go 构建（SQLite 走 `sqliteshim`/`modernc.org/sqlite`，禁引入 CGO SQLite）。
- Go 文件名**严禁 `_windows.go`、`_linux.go` 等 GOOS 后缀**，跨平台差异用 `//go:build` 标签与 `_posix` 等中性后缀文件。
- 单测/CI **绝不读取或使用真实模型 API Key、绝不触发真实付费 LLM 调用**；集成测试若拉起真实 `kimi web`，必须隔离 `KIMI_CODE_HOME` 到临时目录并使用 faux/mock provider，或仅测 `/meta`/连接握手不发 prompt。
- 测试数据库/容器用独立名字与随机端口（如 `-p 127.0.0.1::5432`），测完清理；**绝不碰 `maple-*` 容器与数据库、不碰线上 083 K8s/DB/R2/MinIO 和角色 `CEs`**。
- 不在日志或输出里打印 token、密码哈希、JWT、私钥、hook secret；写文件涉及 secret 权限设 `0600`。

## 编码与 StrictMode/幂等红线（PLAN §20.7、§22.17）
- 判别联合用显式 `Kind`/`type` 字符串枚举 + `switch`，禁止靠「有没有某个 map key」猜类型；禁止用序列化后字节串相等比较对象。
- 禁止用固定 `time.Sleep` 等异步测试结论：用条件轮询（如每 25ms 查一次、总超时 5s）或事件/chan 完成信号 + `context.WithTimeout`。
- **River 队列纪律**：
  - 所有允许完成后重试/重投的 River 任务必须使用统一 `ActiveUniqueStates`（含 `available,pending,running,scheduled,retryable`，**排除 `completed`**）并通过统一封装函数入队，严禁某处裸写默认 `UniqueOpts{ByArgs:true}`。
  - `prompt_delivery` **禁用 `JobSnooze` 做 FIFO 或等附件**（`d <= 5s` 会立即置回 `available` 热旋）；同会话 FIFO 用 `delivery_lanes` 单车道在途 + 事务内 `AdvanceLaneTx` 推进。
  - 所有 `InsertTx` 必须传非 nil `*sql.Tx`，严禁在 Bun `RunInTx` 闭包内用非事务 `db` 句柄查询（单连接池自死锁）。
- **Prompt 发送幂等**：`outbox_prompts` 业务 `prompt_id` 与 URL 路径 `upstream_prompt_id` 分离；超时/结果未知重试固定 `body_json` 字节不换；仅上游明确 `enqueued` 前 4xx（如 `41003`/`40407`）才允许锁内更新 `body_json`（`body_rev+1`）。取消未入队投递须显式调上游 `:abort`（`intake.signal` 不监听 HTTP 断连）。
- **锁与并发**：所有共享状态有明确分片锁或 `room.mu`；锁内不做上游网络 I/O、不开长 DB 事务；`ygo` 类型句柄在 `doc.Transact` 外预取，不在 `Transact` 内调 `GetText`/`GetMap`，`Transact` 内不做 I/O（panic 不回滚）。`DraftRoom` 卸载时 `doc.Destroy()` 后指针作废。

## 测试与汇报
- 提交前至少跑通相关包的 `go test ./internal/<pkg>/...` 及 `CGO_ENABLED=1 go test -race ./internal/<pkg>/...`（本机有 gcc 支持 race，但 release 构建保持 `CGO_ENABLED=0`） 与 `go vet ./...`，保证 `gofmt` 无 diff（提交钩子会拦截未格式化 Go 文件与 GOOS 后缀文件名）。
- 子代理完成汇报**只写 4 项**：① 改动文件清单；② 实跑命令与真实结果（贴关键输出摘要，未跑通如实写失败原因，绝不伪造 PASS）；③ 契约/接口建议；④ 阻塞或风险。

## 中国软件源与镜像（强制统一）
- **Go modules**：`GOPROXY=https://goproxy.cn,direct`（已写 `go env -w`，Makefile 亦强制导出）。
- **Dart pub**：`PUB_HOSTED_URL=https://mirrors.tuna.tsinghua.edu.cn/dart-pub`（注意不要用 `pub.flutter-io.cn`，其实测归档 URL 指向故障域 `storage.flutter-io.cn` 返回 525；也不要用腾讯云 dart-pub，其 `archive_url` 回指 `pub.dev`）。
- **Flutter SDK/engine**：`FLUTTER_STORAGE_BASE_URL=https://mirrors.cloud.tencent.com/flutter`（实测腾讯云 `storage.flutter-io.cn` 和 TUNA 的 flutter 路径不可用/404，腾讯云完整可用）。
- **npm**：`registry=https://registry.npmmirror.com`（已写入用户 `~/.npmrc` 与仓库 `.npmrc`）。
- **Docker 基础镜像与容器内源**：Dockerfile 默认用可配置的国内镜像前缀（如 `ARG REGISTRY_MIRROR=docker.m.daocloud.io` → `${REGISTRY_MIRROR}/library/golang:...`）；Debian/Alpine 的 apt/apk 源替换为 `mirrors.tuna.tsinghua.edu.cn`（或阿里云 `mirrors.aliyun.com`）；容器内 `npm install` 显式指定 `--registry=https://registry.npmmirror.com`，容器内 `go build` 显式设 `GOPROXY=https://goproxy.cn,direct`。
- 不要往代码或 CI 里写 `proxy.golang.org`、`storage.googleapis.com`、`pub.dev` 直连作为默认下载源。

## 子代理模型与并发约束（用户指定）
- 子代理主用 **StepFun 国际版 DeepSeek**：调用 `Agent` 时**省略 `model` 参数**（默认自动绑定 `StepFun/deepseek-v4.1-flash`，推理 high）。
- 若 StepFun 子代理无法启动或服务报错不可用：新开子代理并显式传 `model: "Alibaba/deepseek-v4.1-flash-1214"`（**阿里 CN DeepSeek V4.1 Flash 1214**）。注意 `resume` 不能更换模型，换模型必须新派实例并在简报中交代前序现场位置。
- 为防本机内存/编译争用：同一时刻重型 `go test -race ./...` 全量并发控制在 ≤3 组，子代理日常自测只跑定向包 `./internal/<pkg>/...`。

## GitHub Actions 中的软件源例外（用户明确指示）
- **本机构建机**所有 Go/Dart/npm/Flutter/Docker 依赖拉取继续强制中国镜像（`Makefile`、`/mnt/game/kimi-build/env-*.sh`、`~/.npmrc`、`go env`）。
- **GitHub Actions workflow 安装依赖不走中国镜像**（runner 在海外，跨境拉中国源极慢），统一用官方源与成熟 setup action 并开启大依赖缓存：Flutter 用 `subosito/flutter-action@v2.24.0`（`cache: true`、`pub-cache: "true"` 缓存 SDK 与 pub 包）、Go 用 `actions/setup-go@v5`（`cache: true`）、Android/Gradle 用 `actions/setup-java@v4` + `gradle/actions/setup-gradle@v4`（Gradle wrapper 与依赖缓存），并配置 `concurrency` 自动取消同分支过期 CI 运行。

## README 指南同步纪律
- 两仓 `README.md` 维护安装/使用指南、30 秒快速接入指南与可复制的 Agent 接入 Markdown 代码块指南；发布或合入影响安装/启动/探针/端点的功能时必须同步更新 README，且 README 中承诺的探针（`/healthz`、`/readyz`、`/metrics`）与 `sd_notify` 行为必须真实可用，禁止虚标。
