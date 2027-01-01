# kimimi-gateway

Kimi CLI 远程协同网关（Go Sidecar）。它连接运行在宿主机上的官方 `kimi web`（`kap-server`，只绑 `127.0.0.1`），为手机/平板端 `kimimi-client` 提供多用户三级租户、细粒度锁、Yjs CRDT 共享与个人持久草稿、River 持久异步投递队列、会话与多文件夹项目管理、进程自愈托管、云原生探针与自愈恢复。

- GitHub 仓库：`https://github.com/simiooo/kimimi-gateway`
- Release 下载：`https://github.com/simiooo/kimimi-gateway/releases`
- 配对客户端仓库（APK 下载）：`https://github.com/simiooo/kimimi-client`
- 总体设计方案：`docs/PLAN.md`（v1.5）｜协作规范：`AGENTS.md`

---

## 一、30 秒快速接入指南（最短路径跑通）

前置条件：宿主机已安装 Kimi CLI（`kimi`），并能启动 `kimi web`（默认监听 `http://127.0.0.1:58627`）。

```bash
# 1. 启动官方 kimi web（若已在运行可跳过；只绑本机回环，安全）
kimi web --port 58627 &

# 2. 从 GitHub Releases 下载对应架构 tar.gz 与 SHA256SUMS.txt 后解压校验
#    Linux amd64 示例（VERSION 可用最新 Release 版本号，例如 0.2.0-alpha.6）：
VERSION=0.2.0-alpha.6
curl -fLO "https://github.com/simiooo/kimimi-gateway/releases/download/v${VERSION}/kimimi-gateway_${VERSION}_linux_amd64.tar.gz"
curl -fLO "https://github.com/simiooo/kimimi-gateway/releases/download/v${VERSION}/SHA256SUMS.txt"
sha256sum -c SHA256SUMS.txt --ignore-missing   # 先校验 tar.gz 压缩包本身一致
tar -xzf kimimi-gateway_${VERSION}_linux_amd64.tar.gz

# 3. 安装二进制、配置与自启动服务（用户级 systemd，无需 root）
mkdir -p ~/.local/bin ~/.config/kimimi-gateway ~/.config/systemd/user
install -m 0755 kimimi-gateway/kimimi-gateway ~/.local/bin/kimimi-gateway
cp kimimi-gateway/config.example.yaml ~/.config/kimimi-gateway/config.yaml
cp kimimi-gateway/kimimi-gateway.service ~/.config/systemd/user/kimimi-gateway.service

systemctl --user daemon-reload
systemctl --user enable --now kimimi-gateway
loginctl enable-linger "$USER"   # 退出 SSH 后仍保持运行

# 4. 验证云原生探针与服务信息（默认 listen_addr 为 0.0.0.0:18800，本机用回环访问）
curl -fsS http://127.0.0.1:18800/healthz    # Liveness 存活探针 -> 200
curl -fsS http://127.0.0.1:18800/readyz     # Readiness 就绪探针（含真实 DB ping 与迁移检查）-> 200
curl -fsS http://127.0.0.1:18800/metrics | head   # Prometheus 指标
curl -fsS http://127.0.0.1:18800/api/v1/gateway/info

> 自 `0.2.0-alpha.7` 起，`/api/v1/gateway/info` 与 `/api/v1/meta` 的 `data` 返回 `instance_name`（如 `松风书房·A3F9`）：由实例 ID 哈希确定性生成的自然意象名称。自 `0.2.0-alpha.20` 起额外返回 `hostname`（系统真实主机名）：客户端未自定义设备名称时优先用 `hostname`（旧版无 `hostname` 时依次回退域名标签、`instance_name`）。
curl -fsS http://127.0.0.1:18800/api/v1/auth/bootstrap-status  # 公开接口：{"code":0,"msg":"ok","data":{"needs_bootstrap":true}}
curl -fsS http://127.0.0.1:18800/connect | head -5   # 公开扫码落地页（无需鉴权，text/html）

# 5. 首次初始化管理员（首次启动且 users 表为空时自动生成一次性初始化码）
#    serve 启动后 stdout 会打印干净的中文启动信息卡（日常日志都走 stderr）：
#    - 「初始化码：XXXX-XXXX」8 位短码（不区分大小写，可不带短横线）与「扫码链接」明文
#    - 「全部网络接口（共 N 个）」逐行列出所有网卡地址（含 docker0 等虚拟网卡名），主地址标 (推荐)
#    - 终端二维码，内容为紧凑 HTTP 落地链接 http://<主地址>/connect#b=<初始化码>
#      （敏感初始化码放在 URL fragment，不随 HTTP 请求发送、不进访问日志）
#      手机系统相机扫码会打开 Gateway 的 /connect 落地页，点页面按钮跳转 App 一键填入；
#      用 kimimi App 内扫码则直接识别并进入初始化页。也可手输短码或读取文件
#      （旧版 64 位长 token 文件仍兼容）：
cat ~/.kimimi-gateway/bootstrap_token   # config.example.yaml 默认 data_dir 为 ~/.kimimi-gateway
curl -fsS -X POST http://127.0.0.1:18800/api/v1/auth/bootstrap \
  -H 'Content-Type: application/json' \
  -d '{"token":"<上一步的初始化码>","username":"admin","password":"<强密码至少8位>"}'
# bootstrap 成功后初始化码文件自动删除，bootstrap 接口永久关闭返回 404，
# 再查 bootstrap-status 返回 needs_bootstrap:false

# 6. 登录拿 token 验证
curl -fsS -X POST http://127.0.0.1:18800/api/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"<强密码>"}'

# 7. 需要手机/平板通过邀请加入时，生成一次性配对邀请（默认人类可读配对卡 + 终端二维码）
~/.local/bin/kimimi-gateway pair --config ~/.config/kimimi-gateway/config.yaml
# 输出包含手机连接地址、kimiapp://invite?url=...&code=... 完整邀请链接（供聊天分享）、
# 扫码链接 http://<主地址>/connect#i=<邀请码>、有效期/次数与终端二维码；
# 手机相机扫码打开 /connect 落地页（#i= 邀请码）点按钮跳转 App，App 内扫码直接识别；
# 脚本需要机读时加 --json（保持 pair_url/code/expires_at_ms 等 JSON 字段不变）
```

然后在手机/平板安装 `kimimi-client`（见客户端仓库 Release）：首次启动场景直接扫码或手输 8 位初始化码完成管理员初始化；之后用 `pair` 生成的二维码「扫码连接」，或手动添加主机填 Gateway 地址和你的账号即可。终端二维码与 `pair` 二维码编码的都是 Gateway 上的紧凑 HTTP 落地页 `/connect#b=<初始化码>` / `/connect#i=<邀请码>`：用手机系统相机扫码会打开自包含的中英文页面（不依赖外网资源），页面展示连接地址与初始化码并提供按钮跳转 `kimiapp://bootstrap?...` / `kimiapp://invite?...` 深链；用 kimimi App 内扫码则直接识别。敏感码只存在 URL fragment 中，不会发给服务器。

**启动卡与全部网卡地址**：`serve` 启动卡现在会列出本机所有非回环 IPv4 网卡地址（「全部网络接口」，含 `docker0`/`br-*` 等虚拟网卡并标注网卡名，路由选出的主出口地址排最前并标 `(推荐)`，不做截断）。若看到 `注意：当前仅监听 127.0.0.1，手机连不上` 警告，说明配置里 `server.listen_addr` 被写死为回环地址，此时启动卡不会打印误导性的手机二维码；请把 `listen_addr` 改为 `"0.0.0.0:18800"` 并重启后再扫码。

**监听与远程访问安全建议**：Gateway 默认监听 `0.0.0.0:18800`，供同一局域网内手机直接连接（Gateway 自带账号/JWT 鉴权、登录与 bootstrap 失败冷却限流）。若旧配置写死了 `listen_addr: "127.0.0.1:18800"`，启动卡会醒目提示手机连不上且列出所有网卡地址，改为 `"0.0.0.0:18800"` 重启即可。请只在可信局域网使用；公网访问务必走 HTTPS 反代（Nginx/Caddy/frp 套 TLS）或临时 SSH 隧道 `ssh -N -L 18800:127.0.0.1:18800 user@host`，不要在公网裸 HTTP 暴露。只想本机访问时把配置改回 `listen_addr: "127.0.0.1:18800"`。**上游 `kimi web`（58627）始终只绑 `127.0.0.1`，绝不暴露到公网**。

---

## 二、各操作系统安装与自启动服务

我们实现了云原生风格的探针与通知协议，安装自启动服务时可以直接对接：

| 接口 / 机制 | 方法 | 用途与行为 |
| --- | --- | --- |
| `GET /healthz` | Liveness 存活探针 | 进程存活即返回 `200 {"status":"ok"}`；用于存活检查/重启判定 |
| `GET /readyz` | Readiness 就绪探针 | 数据库 `PingContext` 与迁移完成才返回 `200 {"status":"ready"}`；数据库不可达返回 `503` |
| `GET /metrics` | Prometheus 指标 | 标准文本格式：Go 运行时与进程指标 + `kimimi_gateway_http_requests_total`、`kimimi_gateway_http_request_duration_seconds` |
| `GET /api/v1/auth/bootstrap-status` | 公开初始化状态接口 | 无需 JWT；`users` 表为空返回 `{"code":0,"msg":"ok","data":{"needs_bootstrap":true}}`，已初始化后为 `false`；客户端据此决定是否展示首次初始化页 |
| `GET /api/v1/sessions/{session_id}/file-history/changes`、`/file-history/content` | 文件变动历史只读代理 | 需会话读权限；按 `turn_number` 透传上游某轮文件变动列表，以及按 `turn_number` + `path` + 可选 `phase=start\|end` 预览该轮检查点文件内容 |
| `sd_notify` | systemd 通知 | 监听就绪后发送 `READY=1`；退出前发送 `STOPPING=1`；配置了 `WATCHDOG_USEC`（unit `WatchdogSec=`）时按半周期自动发送 `WATCHDOG=1` 心跳 |
| 进程自愈 | 退出码与锁 | 数据目录 `flock` 单实例防双开；崩溃由 systemd `Restart=always`、launchd `KeepAlive` 或 Docker `restart` 自动拉起 |

### 管理员账号管理接口（系统 admin）

以下端点均需 `Authorization: Bearer <access_token>`，且中间件每次请求都会实时查库校验账号状态与系统角色（降级或停用后旧 JWT 立即失效，不再信任 token 内的 `system_role`）：

| 接口 | 方法 | 说明与业务码 |
| --- | --- | --- |
| `/api/v1/admin/users` | `GET` | 用户列表 `{"items":[...],"total":N}`；`limit` 默认 100 上限 200、`offset` 默认 0，非法值回退默认；按 `created_at_ms`、`user_id` 升序 |
| `/api/v1/admin/users` | `POST` | 创建用户 `{"username","password","system_role"}`，`system_role` 缺省 `member`；重复用户名 409 `40002`，弱密码/非法参数 400 `40001` |
| `/api/v1/admin/users/{user_id}` | `PATCH` | 修改 `system_role` 或 `disabled`（至少传一个）；目标不存在 404 `40105`，停用本人 409 `40107`，撤销/停用最后一名可用 admin 409 `40106`；角色变更或停用会吊销该用户全部 refresh token |
| `/api/v1/admin/users/{user_id}:reset-password` | `POST` | 重置密码 `{"new_password"}` 并吊销该用户全部 refresh token；目标不存在 404 `40105` |

用户对象仅返回 `user_id`、`username`、`system_role`、`disabled`、`created_at_ms`、`updated_at_ms`，绝不包含 `password_hash`。非 admin 访问 `/api/v1/admin/*` 返回 403 `42010`；未认证、token 无效或账号已停用返回 401 `40101`（`40105`/`40106`/`40107` 永不使用 HTTP 401）。注意 `40105`/`40106`/`40107` 是本模块新增的账号管理业务码，客户端按业务码与 `details.reason`（`USER_NOT_FOUND`/`LAST_ADMIN_PROTECTED`/`CANNOT_DISABLE_SELF`）分支处理。

### 实例权限管理（仅 Gateway admin）

- 真实生效位置：所有规则都在 `tenancy.Resolver.Resolve` 单一鉴权收口内执行（REST、WS、文件系统、草稿与列表过滤均走该入口），修改后下一次请求即生效，**无需用户重新登录或刷新 token**（系统角色 `admin` 始终全权旁路，规则只作用于普通成员）。
- 接口（前缀 `/api/v1/admin/permissions`，非 admin 返回 `403 42010` `details.reason=ADMIN_REQUIRED`）：
  - `GET /overview`：返回当前 `policy.unclaimed_policy`、用户组（含成员 ID）、用户策略映射、用户项目角色、组项目角色与已知项目列表。
  - `PUT /policy` body `{"unclaimed_policy":"admin_only|viewer|open|editor|owner:<uid>"}`：实例未认领资源默认规则；`viewer` 为新增的「全体成员默认可读」档。持久化到 `instance_policy_kv` 并原子热更新 Resolver，重启后自动恢复。
  - `PUT /users/{user_id}/policy` body `{"access_mode":"inherit|read_only|denied","unclaimed_policy":""|"admin_only"|"viewer"|"open"|"editor"}`：特定用户规则。`read_only` 剥离全部写/元数据/ACL 管理能力并把角色降到只读；`denied` 拒绝该用户全部非管理员资源访问（可再配 `PUT /admin/users/{id}` 改系统角色）。重置为 `inherit` 会删除覆盖行回归正常 ACL。
  - 用户组：`POST /groups`、`PUT/DELETE /groups/{id}`、`PUT /groups/{id}/members`（`{"user_ids":[...]}` 单事务全量替换且要求所有用户真实存在，含非法用户整批 400 不落部分结果）、`PUT /groups/{id}/projects/{workspace_id}`（`{"role":"viewer|editor|"}`）、`PUT /groups/{id}/sessions/{session_id}`。删除组在同一事务内清理成员表、项目/会话组 ACL 授权，不留孤儿权限。
- 安全不变量：组在项目 ACL 与用户项目 ACL 取最高角色，但**组只授予 `viewer`/`editor`（不可授予 `owner`）**，从而不破坏「最后一个项目所有者不可被移除/降级」不变量。纯组 ACL 认领的项目视为已认领，不落入 `open` 未认领兜底。组内成员新增/移除下一次请求立即生效。
- 对应客户端页面：电脑详情 → Gateway 账户 →「权限管理」（原只读「权限规则说明」保留为页内图标入口）。
### Kimi 官方账户与模型供应商管理代理（仅 Gateway admin）

用于 App「电脑详情 → Kimi 官方账户 / 模型供应商」远程管理被控机上的 Kimi CLI，全部要求 Gateway `admin`（非 admin 一律 `403` + `42010` + `details.reason=ADMIN_REQUIRED`，未登录 `401`），显式白名单透传到上游同名 `/api/v1/...` 接口，非白名单路径仍返回 `403 42012`：

- 供应商：`GET/POST /api/v1/providers`、`GET/PUT/DELETE /api/v1/providers/{id}`、`POST /api/v1/providers:{import_catalog|import_registry|refresh|refresh_oauth|fetch_models}`、`POST /api/v1/providers/{id}:refresh`、`DELETE /api/v1/provider_registries/{id}`、`POST /api/v1/models:set_default?model=<别名>`。
- 全局配置与 models.dev 目录：`GET/POST /api/v1/config`、`GET /api/v1/catalog/providers`、`GET /api/v1/catalog/providers/{catalog_id}`。
- Kimi 官方 OAuth：`POST/GET/DELETE /api/v1/oauth/login`、`POST /api/v1/oauth/logout`、`GET /api/v1/oauth/usage`、`/userinfo`、`/workspaces`、`/region`、`POST /oauth/workspaces/switch`、`GET/POST /oauth/quota-reset-cards...`。`GET` 查询参数仅透传白名单键（如 `provider`、`language`、`page_size`、`page_token`）。
- 上游错误透传：上游包络非 0 业务码（含 HTTP 200 携带 `40412` 这类情况）映射为对应 HTTP 状态并原样透传 `code/msg`。
- 安全约定：`GET /providers/{id}` 返回的 `data` 已剥离 `api_key` 明文并附带乐观锁 `rev`（也写入 `ETag` 响应头）；请求体限制 4MB 且必须是合法 JSON 对象，日志绝不输出请求体。
- 多管理员协同：代理在进程内串行化写请求并支持 `If-Match: <rev>` 乐观锁，版本不符返回 `409` + `42003` + `details.reason=PROVIDER_CONFLICT` + `details.current_rev`（不转发上游写）；`POST /oauth/login` 默认复用当前未过期的 `pending` 设备码流程（避免后一个管理员顶掉前一个的授权页），显式传 `"force":true` 才重新发起（`force` 键转发前剥离）。


登录态有效期：`access_token` 默认 15 分钟；`refresh_token` 默认 30 天滑动续期，每次 `POST /api/v1/auth/refresh` 轮换为新 token。refresh token 默认 30 天滑动续期，60 秒内同一旧 token 幂等重放返回同一轮换结果（覆盖弱网下 refresh 响应丢失或客户端写库前重启重试，不会误判盗用把全部设备踢下线），超过 60 秒再复用旧 token 才判定为真正复用并吊销该用户全部 refresh token 会话；登出、改密、管理员停用/降级/重置密码会立即清除宽限缓存并吊销对应 refresh token。

### 2.1 Linux：用户级 `systemd --user`（推荐，非 root）

Release 压缩包内已附带 `kimimi-gateway.service`（使用 `Type=notify` 对接 `sd_notify` + `WatchdogSec=60s` 看门狗 + `Restart=always` 自愈）。默认配置 `data_dir: "~/.kimi-gateway"`：

```bash
mkdir -p ~/.local/bin ~/.config/kimimi-gateway ~/.config/systemd/user
install -m 0755 kimimi-gateway/kimimi-gateway ~/.local/bin/kimimi-gateway
[ -f ~/.config/kimimi-gateway/config.yaml ] || cp config.example.yaml ~/.config/kimimi-gateway/config.yaml
cp kimimi-gateway.service ~/.config/systemd/user/kimimi-gateway.service

systemctl --user daemon-reload
systemctl --user enable --now kimimi-gateway
loginctl enable-linger "$USER"

systemctl --user is-enabled kimimi-gateway   # 期望 enabled
systemctl --user is-active kimimi-gateway    # 期望 active
curl -fsS http://127.0.0.1:18800/readyz
journalctl --user -u kimimi-gateway -f       # 查看日常日志（日志走 stderr；首次启动信息卡在上次启动的 stdout 记录中）
```

升级（支持一键在线自更新，也可手动）：默认服务已使用 `supervise` 托管模式，可在 App 的「管理后台 → 版本更新」或调用管理员接口一键检查并更新，也可手动备份 `<data_dir>` 数据库目录 → 替换 `~/.local/bin/kimimi-gateway` → `systemctl --user restart kimimi-gateway`。

#### 托管自更新（`supervise`，Windows / macOS / Linux 通用）

- 把启动命令中的 `serve` 换成 `supervise` 即可开启托管模式（上面 2.1/2.2/2.3 的配置均已默认使用 `supervise`）。外层 `supervise` 进程作为常驻父监督器，拉起 `versions/<版本>/` 下的子进程对外提供服务。
- 管理后台接口（需系统管理员权限）：
  - `GET /api/v1/admin/update`：查询当前版本、托管状态与最近一次更新状态（`idle`/`queued`/`applying`/`succeeded`/`rolled_back`/`failed`）。
  - `POST /api/v1/admin/update:check`：检查 GitHub Releases 最新版本（含 prerelease）及当前系统架构是否有对应安装包。
  - `POST /api/v1/admin/update`：触发更新，body `{"version":"latest"}` 或指定版本如 `{"version":"0.2.0-alpha.13"}`。非托管 `serve` 模式下返回 `409` + `SUPERVISOR_REQUIRED`。
- 行为保证：先下载并通过 `SHA256SUMS.txt` 强校验、解包到独立版本目录并执行 `version` 冒烟验证，全部通过后才原子切换指针并重启**网关自身的子进程**；新进程 `/readyz` 就绪且 `/healthz` 版本匹配才算成功，超时或健康检查失败自动回滚到旧版本目录并恢复服务；Windows 通过 Job Object 保证监督器退出时子进程一并清理。整个过程**只操作网关进程，绝不重启或修改 Kimi CLI (`kimi web`) 进程**。
- 边界说明：普通版本更新无需重启父监督器；仅当 `supervise` 父监督器自身程序逻辑升级时，需要重启一次对应自启动服务（`systemctl --user restart kimimi-gateway` / `launchctl kickstart -k` / 重启任务计划）以加载新父进程。

### 2.2 macOS：`launchd` LaunchAgent

```bash
mkdir -p ~/.local/bin ~/.config/kimimi-gateway ~/Library/LaunchAgents ~/Library/Logs
install -m 0755 kimimi-gateway ~/.local/bin/kimimi-gateway
# 写配置 ~/.config/kimimi-gateway/config.yaml 后，生成 plist（把 YOUR_USER 替换为实际用户名或 $HOME 绝对路径）：
cat > ~/Library/LaunchAgents/com.kimimi.gateway.plist <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.kimimi.gateway</string>
  <key>ProgramArguments</key>
  <array>
    <string>$HOME/.local/bin/kimimi-gateway</string>
    <string>supervise</string>
    <string>--config</string>
    <string>$HOME/.config/kimimi-gateway/config.yaml</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>5</integer>
  <key>StandardOutPath</key><string>$HOME/Library/Logs/kimimi-gateway.log</string>
  <key>StandardErrorPath</key><string>$HOME/Library/Logs/kimimi-gateway.err.log</string>
</dict>
</plist>
EOF
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.kimimi.gateway.plist 2>/dev/null || launchctl load -w ~/Library/LaunchAgents/com.kimimi.gateway.plist
curl -fsS http://127.0.0.1:18800/readyz
# 重启与卸载：
# launchctl kickstart -k "gui/$(id -u)/com.kimimi.gateway"
# launchctl bootout "gui/$(id -u)/com.kimimi.gateway" && rm ~/Library/LaunchAgents/com.kimimi.gateway.plist
```

### 2.3 Windows：任务计划程序开机自启（无需管理员权限的用户级方案）

Windows 用 PowerShell 或 CMD 执行 `schtasks` 注册当前用户登录自启（二进制已做 `windows/amd64` 交叉编译兼容）：

```bat
mkdir "%USERPROFILE%\.local\bin"
mkdir "%USERPROFILE%\.config\kimimi-gateway"
tar -xzf kimimi-gateway_<版本>_windows_amd64.tar.gz
mkdir "%USERPROFILE%\.local\bin" 2>nul
copy kimimi-gateway\kimimi-gateway.exe "%USERPROFILE%\.local\bin\kimimi-gateway.exe"
copy kimimi-gateway\config.example.yaml "%USERPROFILE%\.config\kimimi-gateway\config.yaml"

schtasks /Create /TN "kimimi-gateway" /SC ONLOGON /RL LIMITED ^
  /TR "\"%USERPROFILE%\.local\bin\kimimi-gateway.exe\" supervise --config \"%USERPROFILE%\.config\kimimi-gateway\config.yaml\"" /F
schtasks /Run /TN "kimimi-gateway"
schtasks /Query /TN "kimimi-gateway" /V /FO LIST
curl http://127.0.0.1:18800/readyz
```

停止：`schtasks /End /TN "kimimi-gateway"`（若子进程未随父进程退出，可再执行 `taskkill /IM kimimi-gateway.exe /F`）；删除自启：`schtasks /Delete /TN "kimimi-gateway" /F`。

### 2.4 Docker / Kubernetes（云原生容器编排）

仓库根目录提供 `Dockerfile`（支持 `--build-arg REGISTRY_MIRROR=docker.m.daocloud.io` 国内镜像前缀覆盖）：

```bash
docker build -t kimimi-gateway:local .
docker run -d --name kimimi-gateway --restart=unless-stopped \
  -p 127.0.0.1:18800:18800 \
  -v kimimi-gw-data:/data \
  kimimi-gateway:local serve --config /etc/kimimi-gateway/config.yaml
```

Kubernetes Deployment 可直接配置探针：

```yaml
livenessProbe:
  httpGet: { path: /healthz, port: 18800 }
  initialDelaySeconds: 3
  periodSeconds: 15
readinessProbe:
  httpGet: { path: /readyz, port: 18800 }
  periodSeconds: 10
# 可加 Prometheus annotations：prometheus.io/scrape: "true"、prometheus.io/path: "/metrics"、prometheus.io/port: "18800"
```

---

## 三、给 Agent 用的安装与接入指南（可直接复制整段交给 AI Agent）

把下面 `markdown` 代码块里的全部内容复制发给你的 AI 编程/运维助手（Claude Code、Codex、Kimi、Cursor 等）即可让它代你完成宿主机安装、自启动服务配置、探针验收与客户端接入准备：

````markdown
# 任务：帮我安装并接入 kimimi-gateway（Kimi CLI 远程协同网关）

请你在我的宿主机上完成 kimimi-gateway 的安装、自启动服务配置、云原生探针验收，并给我手机/平板 App 接入所需的信息。全程注意安全，不要把任何 token、密码或私钥打印到聊天回复里。

## 已知架构与已实现接口（重要背景）
- 架构：Flutter App (`kimimi-client`) ↔ `kimimi-gateway`（Go 单静态二进制 Sidecar）↔ 宿主机本机的官方 `kimi web`（`kap-server`，只绑 `127.0.0.1`）。
- 仓库与 Release：
  - Gateway：`https://github.com/simiooo/kimimi-gateway`，Releases：`https://github.com/simiooo/kimimi-gateway/releases`
  - 客户端：`https://github.com/simiooo/kimimi-client`，Releases：`https://github.com/simiooo/kimimi-client/releases`
- **Gateway 已实现云原生探针与自愈协议**（安装后必须逐项验证，不要跳过）：
  1. `GET /healthz`：Liveness 存活探针，进程正常返回 HTTP 200；
  2. `GET /readyz`：Readiness 就绪探针，做真实数据库 Ping 与迁移检查，正常返回 HTTP 200，未就绪返回 503；
  3. `GET /metrics`：Prometheus 指标接口（含 `go_goroutines` 与 `kimimi_gateway_http_requests_total` 等指标）；
  4. `sd_notify`：进程支持向 systemd 发送 `READY=1`（就绪通知）、`STOPPING=1`（停机通知）与 `WATCHDOG=1`（看门狗心跳，由 `WatchdogSec` 驱动），因此 Linux 下推荐用 `Type=notify` + `WatchdogSec` + `Restart=always` 实现 systemd 级自动拉起与自愈；
  5. 数据目录 `flock` 单实例锁：同一数据目录不允许第二个进程重复启动（保护 SQLite 与 CRDT 草稿房间）。

## 执行步骤（请逐项执行并用真实输出验证）

### 第 1 步：环境检查与上游 `kimi web` 就绪确认
1. 识别当前操作系统与架构：`uname -s`、`uname -m`（Linux amd64/arm64、macOS arm64/amd64、Windows amd64）。
2. 确认已安装官方 Kimi CLI（`command -v kimi` / `kimi --version`）。若未安装，告诉我如何安装或经我同意后用官方 npm 源安装（不要把 API Key 贴到公开命令里）。
3. 确认 `kimi web` 在 `127.0.0.1:58627`（或我指定的端口）运行；若未运行，帮我启动它（后台运行并配置对应 OS 自启动，或先启动验证连通）：`kimi web --port 58627`（默认只绑 127.0.0.1 且自动生成持久 `server.token`）。**严禁给 `kimi web` 加 `--host 0.0.0.0` 或暴露到公网**。

### 第 2 步：下载 Release 并校验 SHA256
1. 用 GitHub CLI `gh release download <tag> --repo simiooo/kimimi-gateway --pattern "kimimi-gateway_<ver>_<os>_<arch>.tar.gz" --pattern SHA256SUMS.txt` 或从 Release 页面 API 获取资产下载（不要用猜测拼错的文件名；先列出 Release assets 确认名字）。
2. 解压前在下载目录（同时含下载的 `.tar.gz` 与 `SHA256SUMS.txt`）用 `sha256sum -c SHA256SUMS.txt --ignore-missing`（macOS 用 `shasum -a 256 -c`）核对压缩包校验和，校验不通过立即停止并报告，绝不运行未校验的二进制。

### 第 3 步：安装二进制与配置文件
1. 安装二进制到 `~/.local/bin/kimimi-gateway`（`chmod 0755`）。
2. 配置目录 `~/.config/kimimi-gateway/`，默认配置 `~/.config/kimimi-gateway/config.yaml` 权限设 `0600`；确认字段：
   - `server.listen_addr`：默认 `0.0.0.0:18800`（监听局域网供手机连接，Gateway 自带账号/JWT 鉴权与失败限流；请提醒我只在可信局域网使用并配置防火墙，公网场景必须走 HTTPS 反代或隧道，绝不裸 HTTP 暴露公网；若我明确只要本机访问，再改为 `127.0.0.1:18800`）；
   - `upstream.base_url`：填 `http://127.0.0.1:58627`（与第 1 步 `kimi web` 端口一致）；
   - `tenancy.unclaimed_policy`：**保持默认 `admin_only`**（防止其他成员看到宿主机上 TUI 创建的私人会话），除非我明确要求单人开放。
3. 运行 `~/.local/bin/kimimi-gateway version` 确认二进制能正常执行。

### 第 4 步：必须安装对应操作系统的自启动服务（不允许只在终端前台跑着交差）
根据你探测到的操作系统选择对应原生自启动方式，安装并启动后验证「已启用开机/登录自启」与「当前运行中」两个状态：
- **Linux（默认用户级 `systemd --user`，不要以 root 运行）**：
  - 使用 Release 包内附带的 `kimimi-gateway.service`（已配置 `Type=notify`、`Restart=always`、`WatchdogSec=60s`）放到 `~/.config/systemd/user/kimimi-gateway.service`；
  - 执行 `systemctl --user daemon-reload && systemctl --user enable --now kimimi-gateway`；
  - 执行 `loginctl enable-linger "$USER"` 使退出 SSH 后进程继续运行；
  - 用 `systemctl --user is-enabled kimimi-gateway`（须输出 `enabled`）、`systemctl --user is-active kimimi-gateway`（须输出 `active`）验证；若我用的是 rootless 不支持 user bus 的环境，先向我说明再改用显式指定 `User=` 与 `Environment=HOME=` 的系统级 unit。
- **macOS（`launchd` 用户级 LaunchAgent）**：
  - 创建 `~/Library/LaunchAgents/com.kimimi.gateway.plist`（`RunAtLoad=true`、`KeepAlive=true`、`ThrottleInterval=5`，`ProgramArguments` 写绝对路径 `<HOME>/.local/bin/kimimi-gateway supervise --config <HOME>/.config/kimimi-gateway/config.yaml`，标准输出与错误日志写到 `~/Library/Logs/`）；
  - 用 `launchctl bootstrap gui/$(id -u) <plist>`（或兼容 `launchctl load -w`）加载；
  - 用 `launchctl print gui/$(id -u)/com.kimimi.gateway` 验证服务已加载运行。
- **Windows（任务计划程序当前用户登录自启，无需管理员）**：
  - 用 `schtasks /Create /TN "kimimi-gateway" /SC ONLOGON /RL LIMITED /TR "\"<exe绝对路径>\" supervise --config \"<config绝对路径>\"" /F` 注册；
  - 执行 `schtasks /Run /TN "kimimi-gateway"` 启动并用 `schtasks /Query /TN "kimimi-gateway"` 验证状态为 Running。

### 第 5 步：云原生探针与指标逐项验收
服务启动后（用带超时的循环每 1 秒检查最多 30 秒，不要用无意义长 sleep）：
1. `curl -fsS http://127.0.0.1:18800/healthz` 必须返回 200；
2. `curl -fsS http://127.0.0.1:18800/readyz` 必须返回 200（若返回 503 查看数据库或数据目录权限日志修复到 200）；
3. `curl -fsS http://127.0.0.1:18800/metrics` 必须返回 200 且包含 `kimimi_gateway_http_requests_total`；
4. 记录 `curl -fsS http://127.0.0.1:18800/api/v1/gateway/info` 返回的 `gateway_instance_id`（不要把 token 当 URL 参数传），并确认公开接口 `curl -fsS http://127.0.0.1:18800/api/v1/auth/bootstrap-status` 返回 `needs_bootstrap` 字段；
5. 验证进程自愈（可选但推荐）：在确认非生产数据环境后 `kill` 一次进程（或触发一次重启），验证 `systemd`/`launchd` 能自动把它拉起并重新通过 `/readyz`。

### 第 6 步：初始化首个管理员并交给我接入信息
1. 首次启动若 `users` 表为空，`serve` 的 stdout 启动信息卡会打印一次性初始化码（`XXXX-XXXX` 8 位短码，不区分大小写可不带短横线）、扫码链接明文与终端二维码（内容 `http://<网关主地址>/connect#b=<初始化码>`，系统相机扫码打开 `/connect` 落地页点按钮跳转 App，App 内扫码直接识别），并列出全部网络接口地址（主地址标 `(推荐)`）；若仅监听 `127.0.0.1` 会打印明确警告并跳过二维码。同时 `<data_dir>`（`config.example.yaml` 默认 `~/.kimimi-gateway`）会保存一次性文件 `bootstrap_token`（权限 0600，内容为同一初始化码；存量旧长 token 文件仍兼容）。日常日志走 stderr（`journalctl --user -u kimimi-gateway -f` 查看）。请先确认 `GET /api/v1/auth/bootstrap-status` 返回 `needs_bootstrap:true`，再**在本地读取初始化码**并调用 `POST http://127.0.0.1:18800/api/v1/auth/bootstrap`（body：`{"token":"<初始化码>","username":"<我建议的用户名>","password":"<随机强密码>"}`）创建首个 admin——**不要把初始化码或密码明文打印在聊天回复里**，而是把生成的账号初始密码通过安全方式单独告诉我（或提示我自己查看本地文件设置密码）。成功后 `bootstrap_token` 文件会自动删除，`POST /api/v1/auth/bootstrap` 返回 404（正常安全设计），`bootstrap-status` 变为 `needs_bootstrap:false`。
2. 测试一次 `POST /api/v1/auth/login` 能拿到 `access_token`（只验证 HTTP 200 与 JSON 结构，不要在日志里回显完整 token）。
3. 如果我需要手机扫码加入：首次初始化时直接扫启动卡上的初始化二维码即可（或打开 `http://<网关主地址>:18800/connect` 手动输入 8 位初始化码）；已初始化后运行 `kimimi-gateway pair --config ~/.config/kimimi-gateway/config.yaml` 生成一次性配对邀请（默认输出人类可读中文配对卡 + 终端二维码，含手机连接地址、`kimiapp://invite?url=...&code=...` 邀请链接、`http://<主地址>/connect#i=<邀请码>` 扫码链接、有效期与可用次数；未传 `--url` 时会按配置 `listen_addr` 自动解析主可达局域网地址，若只监听回环会提示改 `0.0.0.0:18800`）。**如果你的脚本要解析 `pair` 输出 JSON，必须加 `--json`**（保持 `pair_url`/`code`/`expires_at_ms` 等机读字段）；并告诉我 App 里应填写的 Gateway 地址（局域网 IP:18800 / HTTPS 域名 / SSH 隧道 `127.0.0.1:18800`）。
4. 最后给我一个**简明总结**：① 自启动服务名称与查看/重启命令；② 三个云原生探针、`/metrics` 与 `/api/v1/auth/bootstrap-status` 的访问结果；③ `gateway_instance_id`；④ App 里添加 Host 时应填写的地址和登录方式；⑤ 升级和备份数据目录的方法。

## 安全红线（必须遵守）
- 不在聊天回复、公开日志、命令行 `ps` 可见参数里泄露 `bootstrap_token`、密码、JWT、`server.token` 或私钥；
- 绝不修改 `tenancy.unclaimed_policy` 为 `open`（除非我明确要求）；
- 绝不把官方 `kimi web`（58627）暴露到公网；
- 不动我机器上已有的其他项目容器、数据库或服务（尤其名字含 `maple-` 的服务或线上环境）；
- 升级版本时先备份 `<data_dir>` 数据库目录再替换二进制。
````

---

## 四、配置与本地源码构建

配置参考 `deploy/config.example.yaml`。常用配置键：
- `server.listen_addr`（默认 `0.0.0.0:18800`，局域网可达；上游 `kimi web` 仍只绑 `127.0.0.1`）/ `server.data_dir` / `server.trusted_proxies`
- `database.driver`（默认 `sqlite` 纯 Go 无 CGO；预留 `postgres`）
- `upstream.base_url`（默认 `http://127.0.0.1:58627`）与 `upstream.ws_shards`
- `upstream.home_dir`（可选：上游 Kimi home 目录用于定位 `server.token`；留空时依次看 `KIMI_CODE_HOME` 环境变量、`~/.kimi-code`）
- `auto_recovery.enabled`（默认 `true`）、`auto_recovery.manage_hooks`（默认 **`false`**：默认绝不改写用户 `config.toml`；显式设为 `true` 才会把 `hook-relay` 受管块写入 `<upstream.home_dir>/config.toml` 以启用 Hook 辅助自愈）、`auto_recovery.config_path`（可选覆盖目标配置文件路径）
- `tenancy.unclaimed_policy`（默认 `admin_only`）
- `media.max_upload_mb`（默认 200 MiB）

本地源码构建与测试：

```bash
export PATH=/home/simooo/.local/bin:/home/simooo/.local/node/bin:$PATH
export GOPROXY=https://goproxy.cn,direct CGO_ENABLED=0 TMPDIR=/tmp
export GOCACHE=/mnt/game/kimi-build/gocache GOMODCACHE=/mnt/game/kimi-build/gomodcache
go mod download
make build && make test && make test-race
```

## 五、Gateway CLI 子命令速查

| 子命令 | 用途与示例 |
| --- | --- |
| `serve --config <yaml>` | 启动完整网关（默认 `listen_addr: 0.0.0.0:18800` 供局域网手机连接，支持 `127.0.0.1:0` 随机端口；stdout 打印干净的中文启动信息卡：手机推荐地址、全部网络接口地址（含虚拟网卡名）、探针路径、首次初始化 8 位短码、`http://<主地址>/connect#b=<初始化码>` 扫码链接与终端二维码；仅监听 `127.0.0.1` 时会醒目警告手机连不上并跳过二维码；日常日志全部走 stderr。启动后把主可达 URL 写入 `<data_dir>/gateway_endpoint`，内部 Hook 回环地址写入 `<data_dir>/gateway_internal_endpoint`） |
| `create-admin --config <yaml> --username <u> [--password <p>]` | 在本地数据库创建系统管理员；也可用环境变量 `KIMI_GATEWAY_ADMIN_PASSWORD` 传密码避免命令行暴露；同名 admin 已存在时幂等成功 |
| `pair --config <yaml> [--url <外部网关URL>] [--ttl 15m] [--max-uses 1] [--json]` | 生成一次性配对邀请：默认 stdout 输出人类可读中文配对卡（手机连接地址、`kimiapp://invite?url=...&code=...` 完整邀请链接、`http://<主地址>/connect#i=<邀请码>` 扫码链接、有效期与可用次数、终端二维码及扫码提示）；未传 `--url` 时按配置 `listen_addr` 自动解析主可达局域网地址（仅监听回环会提示）。加 `--json` 输出原有机读 JSON（`pair_url`、`code`、`base_url`、`expires_at_ms` 等字段不变） |
| `hook-relay [--data-dir <dir>]` | 上游 CLI Hook 子进程入口：读取 stdin Hook JSON，带 `X-Kimimi-Hook-Secret` 转发给本机回环内部端点并限时 800ms fail-open 退出 0（不打印密钥） |
| `version` | 打印网关版本号 |

GitHub Actions 自动构建与发包：推送 `main` 自动跑 `CI`（含纯 Go 测试与静态检查）；推 tag `v...` 或在 Actions 页面手动运行 `Release`（`workflow_dispatch` 填 `version`）会交叉编译五平台包（`linux_amd64`、`linux_arm64`、`darwin_amd64`、`darwin_arm64`、`windows_amd64`，均 `CGO_ENABLED=0` 静态构建为 `.tar.gz`，Windows 包内二进制名为 `kimimi-gateway.exe`）并发布到 GitHub Releases（附 `SHA256SUMS.txt`）。


### 界面与命令行语言（中英文 i18n）
- `serve`、`create-admin`、`pair` 支持 `--lang zh` 或 `--lang en` 参数，也可用环境变量 `KIMI_GATEWAY_LANG=zh` 固定；未指定时按 `LC_ALL` → `LC_MESSAGES` → `LANG` 自动识别（`zh` 系中文，其余英文）。
- 启动信息卡、`pair` 配对卡、`create-admin` 输出、错误前缀与 `--help` 参数说明均提供中英文；二维码内容统一为 HTTP `/connect#b=` / `/connect#i=` 落地链接，`/connect` 页面自身也提供中英文切换与深色模式。
- 认证接口错误消息支持 `Accept-Language: zh`（客户端会自动按所选语言发送），未带该请求头时保持英文默认消息以兼容 API 调用方。
