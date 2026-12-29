# kimimi-gateway

Kimi CLI 远程协同网关（Go Sidecar）。连接官方 `kimi web`（`kap-server`，只绑 `127.0.0.1`），向移动端/平板端 Flutter 客户端提供多用户三级租户、细粒度锁、Yjs CRDT 共享草稿、持久异步投递队列、会话/项目管理与进程自愈托管。

- GitHub 仓库：`https://github.com/simiooo/kimimi-gateway`
- Release 下载：`https://github.com/simiooo/kimimi-gateway/releases`
- 总体设计方案：[`docs/PLAN.md`](docs/PLAN.md)（v1.5）
- 工程与协作铁律：[`AGENTS.md`](AGENTS.md)
- 配对客户端仓库：`https://github.com/simiooo/kimimi-client`

## 本地构建与测试（统一使用中国源与大盘缓存）

```bash
export PATH=/home/simooo/.local/bin:/home/simooo/.local/node/bin:$PATH
export GOPROXY=https://goproxy.cn,direct CGO_ENABLED=0 TMPDIR=/tmp
export GOCACHE=/mnt/game/kimi-build/gocache GOMODCACHE=/mnt/game/kimi-build/gomodcache
go mod download
make build        # 输出 bin/kimimi-gateway
make test         # CGO_ENABLED=0 go test
make test-race    # CGO_ENABLED=1 go test -race（本机有 gcc）
```

## 运行骨架（当前阶段）

```bash
./bin/kimimi-gateway version
./bin/kimimi-gateway serve --config deploy/config.example.yaml
# 默认监听 http://127.0.0.1:18800
# GET /healthz            -> {"status":"ok",...}
# GET /readyz             -> {"status":"ready","stage":"bootstrap"}
# GET /api/v1/gateway/info -> {code:0,data:{gateway_version,gateway_instance_id,...}}
```

## 通过 GitHub Actions 发包

- 推送到 `main` 自动运行 `.github/workflows/ci.yml`。
- 推送 tag `v...` 或在 GitHub Actions 页面手动运行 `Release` 工作流（`workflow_dispatch` 填 `version`，如 `0.1.0-alpha.1`）会构建四平台静态包并发布到 GitHub Releases（附 `SHA256SUMS.txt`）。

### systemd 用户级部署（推荐非 root 运行）
1. 解压对应架构 tar.gz，将 `kimimi-gateway` 放到 `~/.local/bin/kimimi-gateway` 并 `chmod +x`。
2. `mkdir -p ~/.config/kimimi-gateway`，将 `config.example.yaml` 复制为 `~/.config/kimimi-gateway/config.yaml` 并按需修改。
3. 将 `kimimi-gateway.service` 放到 `~/.config/systemd/user/kimimi-gateway.service`（若路径非默认，`%h` 指当前用户 HOME）。
4. `systemctl --user daemon-reload && systemctl --user enable --now kimimi-gateway`；退出登录后仍需运行可执行 `loginctl enable-linger "$USER"`。
