# DBX 插件版 Redis 集群客户端 设计文档

日期：2026-11-30　作者：张玲 × HighBlock-小叮当
状态：待确认
前置：`docker/redis/web-client/`（本地 Web 版，已交付并验证）
目标仓库：https://github.com/zbg-pro/dbx-redis （公开，main 分支）

## 背景与动机

现有本地 Web 版解决了"TLS CN-only 证书 + 真集群 SCAN"的痛点，但只能在本人机器上用。用户希望把它发布到 **DBX 插件市场**（[t8y2/dbx](https://github.com/t8y2/dbx)），让社区可用。

### DBX 插件体系调研结论（已查证，2026-11-30）

- DBX 是 Rust 写的轻量数据库管理器（25MB），原生支持 Redis（redis-rs 驱动）；
- 插件形态：**前端 workbench（沙箱 HTML）** + 可选 **Rust/Go 原生后端 sidecar**，打包为 `.dbxp`；
- **插件后端只支持 Rust / Go，没有 Node**——现有 Node 代码不能直接打包；
- sidecar 协议：**JSON-RPC 2.0 over stdio（JSONL 或 framed）**，官方 Go SDK 为 `dbxpluginsdk`（`Server` + `Handler.Handle(ctx, method, params, emitter)`）；
- 前端调用后端：`window.dbxPlugin.invoke(method, params, {timeoutMs})`、`notify`、`sendBinary`；**timeoutMs 默认 30s、上限 300s**，超时只表示"前端放弃等待，操作可能仍在运行"，sidecar 不中断、会话保留；
- 宿主 API：`host.getContext / getConnections / listConnections / reopenConnection / storageGet / storageSet / storageDelete / getTitle / setTitle / copy / openUrl / openWorkbench / openFilesystem / ai.* / stream.*`；
- **没有执行查询的 Host API**（纯前端插件连不了 Redis），数据访问必须走 sidecar；也没有系统文件选择器（`host.openFilesystem` 只打开插件自注册的 filesystem provider）；
- manifest 权限：`host.ai / host.binary / host.events / host.filesystem / host.storage / host.workbench`；
- 发布：**每个目标平台一个 unsigned `.dbxp`**，发布到作者仓库的 HTTPS Release → 向 `t8y2/dbx-store:main` 提 PR（`publishers/<id>.json` + `candidates/<plugin>.json`）→ 人工审核（能力/权限/网络/原生 sidecar 行为/源码到二进制可复现）→ 官方签名 → 进 catalog；
- 开发调试：`dbx-plugin dev --path . --port 5190` 需要 **Node.js 22+**（本机当前 20）；打包/发布需要 Go 与 CI。

## 已定决策

| 决策点 | 结论 | 来源 |
|---|---|---|
| 插件形态 | 前端 workbench + Go sidecar（不注册 connection-provider） | 用户选路线 A |
| 平台 | v1：**darwin-arm64 + windows-amd64**，各出一个 `.dbxp` | 用户选定 |
| 兼容范围 | **仅内网自签 CA + 密码 + 跳过 hostname**；不做 ACL username / mTLS / 系统信任库（v2 再议），UI 明示适用范围 | 用户选定 |
| 仓库 | `https://github.com/zbg-pro/dbx-redis`（公开） | 用户提供 |
| 连接配置权威存储 | sidecar 的 `DBX_PLUGIN_DATA_DIR/connections.json`（新增 `config/load|save|delete` RPC）；`host.storage` 只存前端缓存副本（含密码，可恢复），非权威 | 本次修正 builder 指出的一致性矛盾 |
| CA 证书输入 | 优先手填文件路径（sidecar 直接 `os.ReadFile`）；另支持粘贴 PEM 内容（`caPem` 字段，存配置），二选一 | 查证：无宿主文件选择器 |
| 超时与长扫描 | RPC `timeoutMs` 设 180000（3 分钟）；sidecar 常驻、扫描会话在内存（10 分钟 TTL），超时后前端可用 `sessionId` 续跑 | 查证：超时只放弃等待 |
| 二进制 value | 沿用本地版结构：合法 UTF-8 显示文本，否则 `hex` 只读；不引入 `sendBinary`（v1 无二进制编辑需求） | 设计决策 |
| 非 UTF-8 key 名 | v1 仅支持 UTF-8 key 名；SCAN 遇到非 UTF-8 key 以 `hex:` 标记展示并禁止打开，避免"点了打不开" | 设计决策 |
| 审计日志 | 写 `DBX_PLUGIN_DATA_DIR/audit.log`；UI 显示路径 + 一键复制最近 20 条（`host.copy`） | 设计决策 |
| v1 不含 | pnl 业务视图、pub/sub、慢日志、内存分析、stream 编辑、批量删除、FLUSH、多语言 | 保持通用与轻量 |

## 目标

1. 把本地 Web 版核心能力打包成 DBX 插件：多连接配置管理、TLS（CA + 跳过 hostname）、集群自动发现、按 key 查询、SCAN 翻页/稀疏 pattern 自动连续扫描、五类型编辑、写操作确认 + 本地留痕；
2. 前端 UI 复用现有 `public/`（原生 HTML/JS/CSS），只替换数据访问层（`fetch('/api/...')` → `dbxPlugin.invoke(...)`）；
3. 产出 darwin-arm64 与 windows-amd64 两个 `.dbxp`，走官方商店提审流程。

## 架构

```
DBX 宿主
├── 前端 workbench（沙箱 HTML，复用 public/）
│     ├── window.dbxPlugin.invoke("config/load" | "config/save" | "redis/test" | "redis/topology"
│     │                          | "redis/keys" | "redis/key" | "redis/edit", params, {timeoutMs})
│     └── window.dbxPlugin.request("host.storageGet/Set", ...)  ← 缓存副本
└── Go sidecar（stdio JSONL，JSON-RPC 2.0）
      ├── cmd/sidecar        入口：dbxpluginsdk.NewServer + Handler 分发
      ├── internal/config    连接配置读写（DBX_PLUGIN_DATA_DIR/connections.json，0600）
      ├── internal/rediscli  go-redis v9 客户端（单机/Cluster、TLS、CA 链验证 + 跳过 hostname）
      ├── internal/topology  CLUSTER SLOTS 解析、slot 归属、keySlot（CRC16+hash tag）
      ├── internal/scanner   多 master 并行 SCAN 会话（预算循环、去重、seen 上限、409 失效）
      ├── internal/values    五类型读写（64KB 截断、二进制只读、覆盖防线）
      └── internal/audit     写操作留痕（audit.log，JSONL）
```

### RPC 方法（sidecar 方法名）

| 方法 | 参数 | 返回 |
|---|---|---|
| `plugin/initialize` | SDK 内置 | SDK 内置 |
| `config/load` | `{}` | `{connections:[...含密码...], warnings?}` |
| `config/save` | `{connection}` | `{ok, connection}` |
| `config/delete` | `{id}` | `{ok}` |
| `redis/test` | `{connection}` | `{ok, topology?, message?}` |
| `redis/topology` | `{connection}` | `{masters, slots, clusterHint?, message?}` |
| `redis/keys` | `{connection, pattern, sessionId?, count, rounds?}` | `{sessionId, keys, done, errors, dedupeLimited, scannedRounds}` |
| `redis/key` | `{connection, key, cursor?, count?, start?, end?}` | 详情结构（同本地版 readKey） |
| `redis/edit` | `{connection, key, edit}` | `{ok, oldValue, warning?}` |
| `plugin/data` | `{}` | `{dataDir, auditPath}` |

连接对象与本地版一致：`{id,name,host,port,password,tls,caCertPath,caPem,skipHostnameVerify,cluster,db}`。

### TLS 语义（核心卖点，与本地版一致）

- 构建 `tls.Config{RootCAs: pool}`；
- `skipHostnameVerify=true`：`InsecureSkipVerify: true` + 自定义 `VerifyConnection` 手动执行 `cert.Verify(opts{Roots: pool, DNSName: ""})`——**验 CA 链、不验 hostname**，等价 `redis-cli --no-verify-hostname`；
- CA 来源：`caCertPath`（读文件）优先，否则 `caPem`（内联 PEM）；都为空且开启 TLS → 中文错误提示；
- 错误映射：hostname 不匹配 → 提示勾选跳过校验；链验证失败 → 提示检查 CA；超时 → 提示网络/VPN；密码错/NOAUTH → 提示检查密码。

### 前端适配

- `api(path, opts)` → `rpc(method, params, {timeoutMs})` 封装 `window.dbxPlugin.invoke`；`redis/keys` 与 `redis/edit` 用 180s 超时；
- 连接配置：启动时 `config/load` 为主，`host.storageGet('connections')` 为兜底；保存时 `config/save` + `host.storageSet` 双写；服务端为空时显示"从浏览器缓存恢复"（沿用本地版交互）；
- 拓扑条、扫描进度、错误 banner、确认弹窗、二进制只读、大值只读逻辑全部保留；
- `window.dbxPlugin` 不存在时（非 DBX 环境）显示明确提示，不白屏。

### manifest（v1 草稿）

```json
{
  "manifest_version": 1,
  "id": "pro.zbg.dbx-redis",
  "name": "Redis Cluster Client (TLS)",
  "version": "0.1.0",
  "publisher": "zbg-pro",
  "permissions": ["host.storage", "host.workbench"],
  "engines": { "dbx": ">=0.5.68", "host_api": "1" },
  "entrypoints": {
    "ui": { "root": "ui", "entry": "ui/index.html" },
    "backend": { "executable": "bin/redis-sidecar", "transport": "stdio-jsonl", "protocol_versions": [1] }
  },
  "contributions": [
    { "type": "workbench", "id": "pro.zbg.dbx-redis.workbench", "label": "Redis 集群客户端", "icon": "assets/plugin.svg" }
  ]
}
```

## 构建与发布

- Go：`go build -trimpath -ldflags "-s -w" -o bin/redis-sidecar ./cmd/sidecar`；
- CI 矩阵：`darwin-arm64`、`windows-amd64`（`GOOS/GOARCH`），每平台 `dbx-plugin package` 出一个 `.dbxp`；
- Release：每个平台的 `.dbxp` + sha256/size 写入 `candidates/pro.zbg.dbx-redis.json`；
- 提审：PR 到 `t8y2/dbx-store`，按模板填能力/权限/数据访问/网络访问/原生 sidecar 行为；
- 本地验证：`brew install go` + Node 22，`dbx-plugin dev --path . --port 5190` 跑通，再 `dbx-plugin package`。

## 约束

- 二进制产物不入库（`.gitignore`），由 CI 从源码构建（满足"source-to-binary provenance"审查）；
- sidecar 只走 stdio，不开端口；连接密码存插件数据目录（0600）+ host.storage；
- 所有 RPC 错误返回中文 message；
- 运行时依赖仅 go-redis v9（+ 标准库）。

## 风险

1. `VerifyConnection` 自定义链验证需真实集群冒烟验证（错误 CA 必须失败）；
2. 真实 DBX 宿主中的 sidecar 启动/生命周期未实测（dev-runtime 只模拟）；提审前需在真实 DBX 里装一遍；
3. 审核标准（权限最小化、原生行为、许可）以 `dbx-store/CONTRIBUTING.md` 为准，提审前再核对；
4. 本机缺 Go 与 Node 22，需安装后才能本地 dev 验证。

## 留给 builder 的部分

- Go 包内命名与测试组织（`go test ./...`）；
- sidecar 连接缓存策略（按连接 id 复用 + 空闲回收）；
- 前端 rpc 封装的重试/超时细节；
- CI 文件具体写法与产物体积优化。
