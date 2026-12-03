# dbx-redis

[DBX](https://github.com/t8y2/dbx) 插件版 Redis / Redis Cluster 客户端：前端 workbench（沙箱 HTML）+ Go sidecar（stdio JSON-RPC）。

面向"内网集群 + 私有 CA 自签证书 + 密码认证"的场景：证书只有 CN、集群节点是 IP、无法改 CA 的情况也能连上并安全地浏览与编辑 key。

## 功能

- **多连接管理**：连接配置由 sidecar 持久化，`host.storage` 只存一份缓存副本（浏览器缓存丢失时可恢复）。
- **TLS**：支持 CA 证书文件路径或直接粘贴 PEM；可选"跳过 hostname 校验"（仍然校验 CA 链）。
- **集群**：`CLUSTER SLOTS` 自动发现，按 slot 计算 key 归属，拓扑条展示主节点。
- **浏览**：SCAN 翻页（不阻塞实例），稀疏 pattern 自动连续多轮扫描；单轮 `COUNT` 与轮数预算可调，服务端会回显实际生效值。
- **按 key 查询**：直接读取指定 key 的类型、TTL、slot 与内容。
- **五类型读写**：string / hash / list / set / zset 的字段级编辑；TTL 修改、重命名、`UNLINK` 删除、新建 key（含覆盖确认）。
- **写操作留痕**：所有写操作二次确认，并追加到本地 `audit.log`（JSONL）。

## 安装

需要 **DBX >= 0.5.68**（`host_api` = 1）。

- 商店安装：审核通过后从 DBX Store 安装签名版本（每个平台一个包）。
- 本地安装：下载对应平台的 `.dbxp`，在 DBX 的插件（Plugins）面板用"从本地文件安装"载入；具体入口以当前 DBX 版本的插件页为准。

平台支持：**仅 macOS Apple Silicon（`darwin-arm64`）**；Windows / Linux 暂不提供（后续版本再评估）。

## 连接配置

| 字段 | 说明 |
|---|---|
| 名称 | 本地显示名，仅 UI 使用 |
| Host / Port | 任意一个集群入口节点即可，拓扑由 `CLUSTER SLOTS` 自动补全 |
| 密码 | 留空表示不修改（编辑时）或无密码 |
| 启用 TLS | 勾选后必须提供 CA |
| CA 证书路径 | sidecar 直接 `os.ReadFile`，**优先于**粘贴内容 |
| 或粘贴 CA PEM | 与路径二选一，路径为空时使用 |
| 跳过 hostname 校验 | 见下节 |
| 集群模式 | 取消勾选走单机（`DB` 生效） |
| DB | 仅单机模式 |

连接对象结构：`{id,name,host,port,password,tls,caCertPath,caPem,skipHostnameVerify,cluster,db}`。

## TLS / CA / 跳过 hostname 的适用场景

- **只需要 CA**：证书 SAN 里包含你连接时使用的主机名（或 IP）→ 填 CA 即可。
- **需要跳过 hostname 校验**：内网常见情况是证书只写了 CN、没有 SAN，或者集群返回的节点地址是 IP 而证书里是域名。勾选后等价于 `redis-cli --no-verify-hostname`：
  - 仍然用你提供的 CA 做**证书链验证**（错误 CA 一定失败）；
  - 只跳过 hostname 匹配。
  - 不要对公网服务或不受控的中间人网络使用。
- **没有正确 CA**：请补 CA。本插件不支持"完全不校验"，也不读取系统信任库（v1 限制）。

## 浏览与 SCAN 配置

- **每页条数**：50 / 100 / 200，控制单次 `redis/keys` 返回的 key 数量。
- **单轮 COUNT**（默认 5000，范围 100–50000）：每轮 `SCAN` 遍历的 key 数，越大越快，单轮响应越大。
- **每页轮数**（默认 100，范围 1–500）：单次请求内每节点的扫描轮数预算。

稀疏 pattern（例如 `pnl:netflow:20261130:*`）在一次请求内会连续多轮扫描直到攒够一页，或达到轮数预算；预算耗尽时返回 `done=false`，点"下一页"继续。扫描会话保存在 sidecar 内存中（空闲 10 分钟过期，过期返回"会话失效，请重新扫描"）。

## 编辑与审计

所有写操作都会先弹确认框，确认后由 sidecar 执行并写入审计日志。审计文件路径显示在页面上：

```
<DBX_PLUGIN_DATA_DIR>/audit.log      # JSONL，一行一次写操作，含 UTC 时间
<DBX_PLUGIN_DATA_DIR>/connections.json  # 连接配置（含密码，0600）
```

`DBX_PLUGIN_DATA_DIR` 由 DBX 宿主注入，按平台在 DBX 的数据目录下。

## 限制（v1 有意不做）

- 值读取按 **64KB** 截断：截断态与大 value 只读（避免静默丢数据）；确需整体覆盖需用 `redis-cli`。
- 二进制（非合法 UTF-8）值只读，以 hex 展示；非 UTF-8 的 **key 名**不支持打开。
- 不支持 ACL username、mTLS（客户端证书）、系统信任库。
- 不做 pub/sub、慢日志、内存分析、stream 编辑、批量删除、`FLUSH*`、pnl 业务视图。
- sidecar 只走 stdio，不监听端口；网络访问仅限你配置的 Redis 地址。

## 开发

仓库结构：

```
manifest.json          # 插件清单（id / 权限 / 入口 / 贡献点）
dbx-plugin.toml        # 打包配置（Go backend 目录、附带目录）
.dbx-store.json        # 商店列表元数据（名称/描述/图标/tags/许可）
assets/plugin.svg      # 图标
ui/                    # 沙箱前端（原生 HTML/JS/CSS）
backend/               # Go sidecar（独立 Go module）
candidates/            # 提审用候选元数据
publishers/            # 提审用 publisher 记录
```

```bash
# 单元测试（Go 1.26+）
cd backend && go test ./...

# 浏览器开发宿主（需要 Node.js 22+）
npx -y @dbx-app/plugin-cli dev --path . --port 5190

# 打包（必须在目标平台本机执行，CLI 会为当前宿主平台构建 backend）
npx -y @dbx-app/plugin-cli package .
```

`dbx-plugin package` 会编译 `backend/`（`-trimpath`，产物放到 `bin/<target>/`），再把 `manifest.json`、`assets/`、`ui/` 和可执行文件打成 `dist/<id>-<version>-<target>.dbxp`，同时产出 `<id>-<version>-<target>.artifact.json`（sha256 / size / url）。产物不入库。

## 发布流程

1. 改 `manifest.json` / `.dbx-store.json` 的版本号，提交并打 tag（`v0.1.0`）。
2. push tag 触发 `.github/workflows/release.yml`：矩阵 `darwin-arm64`（macos-14）与 `windows-amd64`（windows-latest），各自 `go test ./...` → 构建 sidecar → `dbx-plugin package` → 计算 sha256/size → 上传 artifact；tag 构建额外创建 GitHub Release 并附带 `.dbxp`、`.artifact.json`、`SHA256SUMS-*.txt`、`release-candidates.json`、`<id>.json`。
3. 提审：向 [`t8y2/dbx-store`](https://github.com/t8y2/dbx-store) 的 `main` 提 PR，带 `publishers/zbg-pro.json` 与 `candidates/pro.zbg.dbx-redis.json`（仓库内同名文件可直接复制，`targets` 用 Release 里生成的为准）。
4. 审核通过后由 DBX Store 用官方密钥签名，签名后的包才是可安装的正式版本。

CI 固定 `go-version: 1.27.4` 与 `GOFLAGS=-buildvcs=false` 是为了让产物字节稳定；但 `dbx-plugin package` 会把内置 SDK 的绝对路径写进二进制，跨机器仍可能不同，所以提审用的 `sha256`/`size` 一律以 Release 附件里的 `release-candidates.json` 为准（本仓库 `candidates/` 里的值是本地参考值）。

## 提审材料（PR 模板要点）

向 `t8y2/dbx-store` 提的 PR 需要按模板说明下面五块内容，本插件对应的答案是：

- **能力（capabilities）**：一个沙箱 workbench（`pro.zbg.dbx-redis.workbench`）+ 一个原生 Go sidecar；不注册 connection-provider，不执行宿主查询，不读写插件之外的任何文件。
- **权限（permissions）**：只要 `host.storage`（存连接配置的前端缓存副本）与 `host.workbench`（渲染 workbench）。不要 `host.filesystem`（CA 由用户填路径、sidecar 直接读）、不要 `host.ai`、不要 `host.network:*`。
- **数据访问**：连接配置（含密码）由 sidecar 写到 `DBX_PLUGIN_DATA_DIR/connections.json`（0600），`host.storage` 只存同一份的缓存副本用于恢复；写操作（string/hash/list/set/zset 编辑、TTL、rename、unlink、新建 key）逐条追加到 `DBX_PLUGIN_DATA_DIR/audit.log`（JSONL，含 UTC 时间、连接、key、命令）。除此之外不采集、不上报任何数据。
- **网络访问**：只直连用户自己配置的 Redis / Redis Cluster 地址（默认 6379/7001 等，TLS 可选），不做任何外部服务、遥测、更新检查或第三方 API 调用。
- **原生 sidecar 行为**：单文件 Go 二进制，stdio JSON-RPC 2.0（JSONL），**不监听端口**（不 accept 连接），以 DBX 当前用户权限运行，只读写 `DBX_PLUGIN_DATA_DIR` 下的两个文件；源码到二进制可由 CI（`.github/workflows/release.yml`）复现构建，产物不入库。

也可参考仓库内的 `candidates/README.md`（sha/size 取数规则）与 `publishers/zbg-pro.json`。

## 许可

Apache-2.0，见 [LICENSE](LICENSE)。
