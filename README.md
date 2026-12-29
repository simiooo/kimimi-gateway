# kimi-gateway

Kimi CLI 远程协同网关（Go Sidecar）。连接官方 `kimi web`（`kap-server`），向移动端/平板端 Flutter 客户端提供多用户三级租户、细粒度锁、Yjs CRDT 共享草稿、持久异步投递队列、会话/项目管理与进程自愈托管。

- 总体设计方案：[`docs/PLAN.md`](docs/PLAN.md)（v1.5）
- 工程与协作铁律：[`AGENTS.md`](AGENTS.md)
- 配对客户端仓库：`https://github.com/simiooo/kimi-client`

## 开发快速开始

```bash
export PATH=/home/simooo/.local/bin:/home/simooo/.local/node/bin:$PATH
export TMPDIR=/mnt/game/kimi-build/tmp GOCACHE=/mnt/game/kimi-build/gocache GOMODCACHE=/mnt/game/kimi-build/gomodcache
go mod download
make build
make test
```
