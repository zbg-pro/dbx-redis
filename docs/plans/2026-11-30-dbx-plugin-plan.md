# DBX 插件版 Redis 集群客户端 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把本地 Web 版 Redis 集群客户端移植为 DBX 插件（前端 workbench + Go sidecar），产出 darwin-arm64 与 windows-amd64 两个 `.dbxp`，并具备提审材料。

**Architecture:** Go sidecar 走 JSON-RPC over stdio（官方 `dbxpluginsdk`），按 `internal/{config,rediscli,topology,scanner,values,audit}` 移植本地版 `lib/*.js`；前端复用 `public/` 三件套，只把 `fetch('/api/...')` 换成 `window.dbxPlugin.invoke(...)`；连接配置以 sidecar 数据目录为准，`host.storage` 做缓存副本。

**Tech Stack:** Go 1.22+、go-redis v9、DBX Go plugin SDK（`dbxpluginsdk`）、原生 HTML/JS/CSS、GitHub Actions、`@dbx-app/plugin-cli`。

**Spec:** `docker/redis/web-client/docs/2026-11-30-dbx-plugin-design.md`
**参考实现（已交付）：** `docker/redis/web-client/`（Node 版，行为与测试用例来源）
**目标仓库：** `https://github.com/zbg-pro/dbx-redis`（公开，main）

## Global Constraints

- 运行时依赖仅 `go-redis v9` + 标准库；sidecar 只走 stdio，不开端口。
- 插件 id `pro.zbg.dbx-redis`，publisher `zbg-pro`，manifest 版本 `0.1.0`，`manifest_version: 1`。
- TLS 语义必须与 Node 版一致：**验 CA 链、`skipHostnameVerify` 时跳过 hostname**（`InsecureSkipVerify: true` + 自定义 `VerifyConnection` 手动 `cert.Verify{Roots, DNSName:""}`）；任何情况下不得无条件关闭链验证。
- 全链路二进制保真：值用 Go `string`（可存任意字节），非 UTF-8 显示 hex 且 `editable:false`；超过 64KB 的值用 `GETRANGE` 只取头部并 `editable:false`。
- 写操作防线与 Node 版一致：二进制目标未确认拒绝、超 64KB 目标未确认拒绝（`confirmOverwriteBinary` / `confirmOverwriteBig`）、集群 rename 跨槽拒绝、写前 audit 留痕（失败降级 warning）、audit 写 `DBX_PLUGIN_DATA_DIR/audit.log`。
- SCAN：每节点页内预算循环（默认 100 轮、**COUNT 5000**——实测 135 万 key 全库扫描 5000 时 5.1s、500 时 44s）；页大小由 `count` 约束，单轮命中过多时进入会话 `pending` 队列，保证大 COUNT 下不丢 key；会话 10 分钟 TTL、`seen` 上限 40 万、同 connId 重复 start 替换旧会话、会话与节点集合/connId 不一致返回 409。
- 所有 RPC 错误 `message` 用中文；`timeoutMs` 上限 300000。
- 连接配置文件权限 0600；`.dbxp`/二进制产物不入库。
- v1 仅内网自签 CA + 密码，不做 ACL username / mTLS / 系统信任库。

## Review Focus

以下 5 类是 Node 版踩过或 spec 隐含的风险，常规功能测试不会覆盖，每类都安排测试：

1. **错误 CA 必须连接失败**（`InsecureSkipVerify: true` 若同时跳过链验证，Certificate 安全形同虚设）→ Task 4 测试。
2. **跳过 hostname 时链验证仍生效**（CN 不匹配、链不对仍要失败；只有 hostname 不校验）→ Task 4 测试。
3. **非 UTF-8 / 超 64KB 目标必须被 RPC 拒绝写入**（不能只靠前端禁用）→ Task 7 测试。
4. **稀疏 pattern 的跨节点聚合与预算循环**（137 万 key 里找 15 条；页内循环、去重、`scannedRounds`）→ Task 5 测试。
5. **长扫描超时后会话可续跑**（sidecar 常驻、超时只放弃等待；`sessionId` 继续可用）→ Task 8 测试。

---

## 文件结构

```
dbx-redis/                          # 目标仓库根目录
├── manifest.json                   # DBX 插件清单
├── dbx-plugin.toml                 # 打包包含规则（assets、ui、bin）
├── assets/plugin.svg
├── ui/
│   ├── index.html                  # 从 web-client/public 复制并改 API 层
│   ├── app.js
│   └── style.css
├── cmd/sidecar/main.go             # 入口：dbxpluginsdk.NewServer + Handler
├── cmd/sidecar/handler.go          # 方法分发（config/*、redis/*、plugin/data）
├── internal/config/store.go        # 连接配置读写（0600）、校验、脱敏
├── internal/codec/codec.go         # utf8/hex、64KB 截断、JSON 探测
├── internal/topology/topology.go   # CLUSTER SLOTS 解析、slot 归属、keySlot
├── internal/rediscli/tls.go        # buildTLSConfig（链验证 + 跳过 hostname）
├── internal/rediscli/client.go     # 单机/集群客户端工厂、连接缓存、错误诊断
├── internal/scanner/scanner.go     # 并行 SCAN 会话
├── internal/values/values.go       # 五类型读（游标、截断）
├── internal/values/edit.go         # 五类型写 + 覆盖防线
├── internal/audit/audit.go         # JSONL 留痕
├── go.mod / go.sum
├── Makefile
├── .github/workflows/release.yml   # 矩阵构建 + 打包 + Release
├── candidates/pro.zbg.dbx-redis.json  # 提审 candidate（本地生成）
├── README.md
└── LICENSE
```

任务依赖：1 → (2,3 可并行) → 4 → 5 → (6,7) → 8 → 9 → 10。

---

### Task 1: 仓库脚手架与连接配置存储

**Files:**
- Create: `go.mod`（module `github.com/zbg-pro/dbx-redis`，go 1.22，require go-redis v9）
- Create: `internal/config/store.go`
- Test: `internal/config/store_test.go`
- Create: `.gitignore`（`bin/`、`dist/`、`.dbx-dev/`、`node_modules/`）

**Interfaces:**
- Consumes: 无
- Produces:
  - `type Connection struct { ID, Name, Host string; Port int; Password string; TLS bool; CACertPath, CAPem string; SkipHostnameVerify, Cluster bool; DB int }`
  - `type Store struct{...}`
  - `NewStore(path string) *Store`（path = `DBX_PLUGIN_DATA_DIR/connections.json`）
  - `(*Store) Load() ([]Connection, error)`、`Save(Connection) (Connection, error)`（按 ID upsert、缺失则生成 UUID）、`Delete(id string) (bool, error)`
  - `Validate(c Connection) error`（name/host 非空、port 1-65535、cluster 时 db==0）
  - `Sanitize(c Connection) map[string]any`（去掉 password，给 `hasPassword`）

- [ ] **Step 1: 初始化仓库与 Go 模块**

```bash
git clone https://github.com/zbg-pro/dbx-redis ~/IdeaProjects/dbx-redis 2>/dev/null || (cd ~/IdeaProjects/dbx-redis && git pull)
cd ~/IdeaProjects/dbx-redis && go mod init github.com/zbg-pro/dbx-redis && go get github.com/redis/go-redis/v9@latest && go mod tidy
```
`.gitignore` 写入 `bin/`、`dist/`、`.dbx-dev/`、`node_modules/`、`*.dbxp`。

- [ ] **Step 2: 写失败测试 `internal/config/store_test.go`**

用 `t.TempDir()`：
- `Save` 生成 ID 并落盘 0600；
- `Load` 返回全部；空文件/不存在返回空切片；
- `Save` 同 ID 覆盖（upsert）；`Delete` 后不再出现；
- `Validate`：缺 name、port=0/70000、`cluster:true db:1` 均报错；
- `Sanitize` 不含 password、`hasPassword` 正确。

- [ ] **Step 3: 运行确认失败**

Run: `cd ~/IdeaProjects/dbx-redis && go test ./internal/config -v`
Expected: FAIL（`Store` 未定义 / 编译错误）

- [ ] **Step 4: 实现 `internal/config/store.go`**

要点：文件不存在返回空切片；写入用 `os.WriteFile(path, data, 0o600)` + `os.MkdirAll(dir, 0o700)`；UUID 用 `crypto/rand` 生成（不引第三方）；`Sanitize` 返回 `map[string]any` 供 JSON 输出。

- [ ] **Step 5: 通过并提交**

Run: `go test ./internal/config -v` → PASS
```bash
git add -A && git commit -m "feat: go module and connection config store"
```

---

### Task 2: Buffer 编解码

**Files:**
- Create: `internal/codec/codec.go`
- Test: `internal/codec/codec_test.go`

**Interfaces:**
- Produces:
  - `type Decoded struct { Encoding string; Text *string; Hex *string; Editable bool; Truncated bool }`
  - `DecodeString(raw string) Decoded`
  - `Truncate(raw string, maxBytes int) (string, bool)`（UTF-8 字符边界回退）
  - `TryFormatJSON(text string) *string`
  - `const DefaultMaxBytes = 65536`

- [ ] **Step 1: 写失败测试**

对应 Node 版 `codec.test.js`：ASCII/中文 → `encoding="utf8" editable=true`；二进制 `[]byte{0x0a,0xff,0x08,0x01}` → `hex editable=false`；空串 → utf8 空；含 `\x00` → hex；`Truncate` 等长不截断、超长截断、截断点落在多字节字符中间时回退（`"中文字符"` 截 4 字节 → `"中"` 3 字节）；`TryFormatJSON` 合法/非法。

- [ ] **Step 2: 运行确认失败**

Run: `go test ./internal/codec -v`
Expected: FAIL

- [ ] **Step 3: 实现 `internal/codec/codec.go`**

判定：`utf8.ValidString(raw) && !strings.ContainsRune(raw, 0)` 才视为文本；hex 用 `hex.EncodeToString([]byte(raw))`。

- [ ] **Step 4: 通过并提交**

Run: `go test ./internal/codec -v` → PASS
```bash
git add -A && git commit -m "feat: buffer codec with utf8/hex detection and truncation"
```

---

### Task 3: 拓扑与 slot 计算

**Files:**
- Create: `internal/topology/topology.go`
- Test: `internal/topology/topology_test.go`

**Interfaces:**
- Produces:
  - `type Node struct { Host string; Port int; ID string }`
  - `type SlotRange struct { Start, End int; Master Node; Replicas []Node }`
  - `ParseClusterSlots(reply []any) ([]SlotRange, error)`（兼容 `[]any` 与 `[]interface{}` 的 JSON 反序列化形态）
  - `FindSlotOwner(ranges []SlotRange, slot int) *Node`
  - `KeySlot(key string) int`（CRC16-XMODEM + hash tag）

- [ ] **Step 1: 写失败测试**

- `ParseClusterSlots` 用真实结构 `[[0,5460,["10.80.5.36",7006,"id36"],["10.80.5.33",7003,"id33"]], ...]`；
- `FindSlotOwner`：0→7006、5460→7006、5461→7004、16383→覆盖段、16384→nil；
- `KeySlot` 已知向量：`foo=12182`、`bar=5061`、`123456789=12739`、`{user1000}.following == user1000`。

- [ ] **Step 2: 运行确认失败**

Run: `go test ./internal/topology -v`
Expected: FAIL

- [ ] **Step 3: 实现 `internal/topology/topology.go`**

CRC16 查表或位运算实现；hash tag：取第一个 `{` 到其后第一个 `}` 之间内容（空则整串）。

- [ ] **Step 4: 通过并提交**

Run: `go test ./internal/topology -v` → PASS
```bash
git add -A && git commit -m "feat: cluster slots parsing and key slot calculation"
```

---

### Task 4: TLS 语义与客户端工厂

**Files:**
- Create: `internal/rediscli/tls.go`
- Create: `internal/rediscli/client.go`
- Test: `internal/rediscli/tls_test.go`
- Test: `internal/rediscli/client_test.go`

**Interfaces:**
- Consumes: `config.Connection`、`topology.ParseClusterSlots`
- Produces:
  - `BuildTLSConfig(c config.Connection) (*tls.Config, error)`（读 `CACertPath` 或 `CAPem`，`AppendCertsFromPEM` 失败报中文错）
  - `NewClient(ctx, c config.Connection) (redis.UniversalClient, error)`（单机 `redis.NewClient` / `Cluster: redis.NewClusterClient`，`TLSConfig` 透传）
  - `type Registry struct{...}`：`Get(ctx, c) (redis.UniversalClient, error)`（按 `c.ID` 缓存）、`CloseAll()`
  - `DiagnoseFailure(c config.Connection, err error) string`（TLS 探测 + 中文提示：hostname 不匹配→提示跳过校验；链失败→检查 CA；超时→网络/VPN）
  - `PingAndTopology(ctx, c) ([]topology.SlotRange, error)`

- [ ] **Step 1: 写失败测试（纯函数，不连网）**

- `BuildTLSConfig`：`SkipHostnameVerify=true` → `InsecureSkipVerify==true` 且 `VerifyConnection!=nil`；`false` → `InsecureSkipVerify==false` 且 `VerifyConnection==nil`；
- **任何组合下 `InsecureSkipVerify` 与 `VerifyConnection` 不同时为空**（Review Focus 1/2 的静态锚点）；
- CA 为空且 `TLS=true` → 返回错误；`CAPem` 非法 PEM → 错误；
- `KeySlot/DiagnoseFailure` 的文案断言（`strings.Contains` 中文关键字）。

- [ ] **Step 2: 运行确认失败**

Run: `go test ./internal/rediscli -v`
Expected: FAIL

- [ ] **Step 3: 实现 `tls.go` 与 `client.go`**

`VerifyConnection` 必须手动 `cert.Verify(x509.VerifyOptions{Roots: pool, DNSName: ""})` 并加入中间证书；`NewClusterClient` 用 `redis.ClusterOptions{Addrs: []string{host:port}, Password, TLSConfig}`；诊断：失败时用 `net.DialTimeout`/`tls.Dial` 探测入口，把真实错误映射成中文。

- [ ] **Step 4: 通过并提交**

Run: `go test ./internal/rediscli -v` → PASS
```bash
git add -A && git commit -m "feat: tls chain verification with optional hostname skip"
```

- [ ] **Step 5: 真实集群冒烟（手动）**

写一次性 `go run ./cmd/scratch`（不入库）：用测试集群（`zh-redis-cluster-1.idc-dev.bitv-ex.com:7001`、密码文件、CA `/tmp/certs/redis/ca.pem`、`SkipHostnameVerify=true`）`PingAndTopology` 返回 3 master；再用 `/tmp/wrong-ca.pem` 必须失败。记录输出到 PR 描述。

---

### Task 5: 并行 SCAN 会话

**Files:**
- Create: `internal/scanner/scanner.go`
- Test: `internal/scanner/scanner_test.go`

**Interfaces:**
- Consumes: `topology.Node`
- Produces:
  - `type NodeScanner interface { Scan(ctx context.Context, cursor uint64, match string, count int64) ([]string, uint64, error) }`
  - `type Scanner struct{...}`；`NewScanner(opts ...Option) *Scanner`（`WithNow`、`WithSeenLimit`、`WithTTL`）
  - `Start(nodes []topology.Node, pattern, connID string) (sessionID string)`
  - `Page(sessionID string, clients map[string]NodeScanner, connID string, count, maxRounds int, scanCount int64) (PageResult, error)`（`scanCount` 默认 5000；会话内 `pending []string` 缓冲单轮超量命中）
  - `type PageResult struct { Keys []string; Done bool; Errors []NodeError; DedupeLimited bool; ScannedRounds int }`
  - 错误：会话不存在/过期 → 404、连接/节点集合不一致 → 409（带中文 message）

- [ ] **Step 1: 写失败测试（假 NodeScanner 注入）**

对应 Node 版 `scanner.test.js`：3 节点多批页内循环到 done；稀疏 pattern 前 3 轮空、第 4 轮命中；凑满 count 即停；预算耗尽 done=false 且 `ScannedRounds==maxRounds`；跨节点去重；节点报错进 errors 且 done=true；`connId` 不一致 409；节点集合不一致 409；同 connID 重复 Start 旧 session 404；`seenLimit=2` 触发 `DedupeLimited`；**单轮命中多于 count 时 pending 分页不丢 key（count=3、单轮 10 条 → 4 页取完，最后一页 done）**。

- [ ] **Step 2: 运行确认失败**

Run: `go test ./internal/scanner -v`
Expected: FAIL

- [ ] **Step 3: 实现 `internal/scanner/scanner.go`**

页内每个节点循环 `Scan(cursor, pattern, scanCount=5000)` 直到 `cursor==0`、`keys+pending+found>=count` 或 `rounds>=maxRounds`；匹配 key 先入 `session.pending`，再按 `count` 出队返回（大 COUNT 下不丢 key）；`done = 所有节点 doneNodes && pending 为空`；会话存 `cursors/doneNodes/seen/seenLimited/pending/createdAt`，`now()` 可注入。

- [ ] **Step 4: 通过并提交**

Run: `go test ./internal/scanner -v` → PASS
```bash
git add -A && git commit -m "feat: parallel multi-master scan sessions with budgeted rounds"
```

---

### Task 6: 五类型读取

**Files:**
- Create: `internal/values/values.go`
- Test: `internal/values/values_test.go`（集成，`REDIS_IT` 门控）

**Interfaces:**
- Consumes: `codec`、`topology`、`redis.UniversalClient`
- Produces:
  - `GetMeta(ctx, client, key string, ranges []topology.SlotRange) (map[string]any, error)`（`exists/type/ttl/slot/ownerNode`）
  - `ReadKey(ctx, client, key string, opts ReadOptions) (map[string]any, error)`（string/hash/list/set/zset，`meta` 附带）
  - `ReadOptions{Topology []topology.SlotRange; Cursor uint64; Count int; Start, End *int}`

- [ ] **Step 1: 写集成测试（复用本地 redis 容器 6399）**

覆盖五类型 type/ttl、string 中文、超大值（100KB）`truncated=true editable=false`、二进制值 `hex editable=false`、hash 200 字段（80B 长值强制 hashtable）游标翻完不重复、list 区间下标、set 成员、zset score、不存在 `exists=false`。

- [ ] **Step 2: 起容器并运行确认失败**

```bash
docker rm -f redis-it 2>/dev/null; docker run -d --rm --name redis-it -p 6399:6379 redis:7 && sleep 1
cd ~/IdeaProjects/dbx-redis && REDIS_IT=1 go test ./internal/values -run Integration -v
```
Expected: FAIL（未实现）

- [ ] **Step 3: 实现 `internal/values/values.go`**

string 先 `StrLen`，>64KB 用 `GetRange(0, 65535)`；hash/set/zset 用 HScan/SScan/ZScan（注意返回平铺数组解析）；list 用 `LRange(start, end)`；所有值过 `codec.Truncate` + `DecodeString`。

- [ ] **Step 4: 通过并提交**

Run: `REDIS_IT=1 go test ./internal/values -run Integration -v` → PASS
```bash
git add -A && git commit -m "feat: typed key metadata and cursored value readers"
```

---

### Task 7: 五类型写与审计留痕

**Files:**
- Create: `internal/values/edit.go`
- Create: `internal/audit/audit.go`
- Test: `internal/values/edit_test.go`（集成）
- Test: `internal/audit/audit_test.go`

**Interfaces:**
- Consumes: Task 6 的 `ReadKey`、`codec`
- Produces:
  - `type Edit struct { Op string `json:"op"`; Value, Member, Field, NewKey *string; Score *float64; Index *int; Count *int; Seconds *int64; Type, ValueEncoding *string; ConfirmOverwriteBinary, ConfirmOverwriteBig *bool }`
  - `ApplyEdit(ctx, client, key string, edit Edit, opts EditOptions) (map[string]any, error)`（`{ok, oldValue, warning?}`）
  - `internal/audit`：`NewWriter(path string) *Writer`、`Record(ctx, entry map[string]any) error`（追加 JSONL）
  - 错误：二进制目标未确认 400、超 64KB 目标未确认 400、集群 rename 跨槽 400、WRONGTYPE 400（中文）

- [ ] **Step 1: 写失败测试**

- audit：写一行合法 JSON 含 time；连续两行追加；目录不可写报错；
- 集成：各 op 生效 + oldValue + audit 行数；二进制 hash 字段 `hset` 默认拒绝且值不变；list 元素 `lset` 默认拒绝；超长 string 覆盖默认拒绝（`confirmOverwriteBig` 放行）；`create` 支持 set/zset（member 字段）；rename 单机成功、集群跨槽拒绝（slice 判断）。

- [ ] **Step 2: 运行确认失败**

Run: `REDIS_IT=1 go test ./internal/values ./internal/audit -v`
Expected: FAIL

- [ ] **Step 3: 实现**

`ApplyEdit` 顺序：参数校验 → rename 跨槽校验（`topology.KeySlot`）→ 目标可覆盖校验（读旧值：二进制/超长）→ 读旧值快照（4KB 截断）→ audit（失败设 warning）→ 执行 → 返回。`create` 按 type 分派（string=Set、hash=HSet、list=RPush、set=SAdd member、zset=ZAdd member）。

- [ ] **Step 4: 通过并提交**

Run: `REDIS_IT=1 go test ./internal/values ./internal/audit -v` → PASS
```bash
git add -A && git commit -m "feat: typed write operations with audit trail and overwrite guards"
```

---

### Task 8: sidecar 入口与 RPC 分发

**Files:**
- Create: `cmd/sidecar/main.go`
- Create: `cmd/sidecar/handler.go`
- Test: `cmd/sidecar/handler_test.go`

**Interfaces:**
- Consumes: Task 1-7 全部
- Produces:
  - `NewHandler(store *config.Store, scanner *scanner.Scanner, audit *audit.Writer, registry *rediscli.Registry) *Handler`
  - `(*Handler) Handle(ctx dbxpluginsdk.RequestContext, method string, params json.RawMessage, emitter *dbxpluginsdk.Emitter) (any, *dbxpluginsdk.PluginError)`
  - 方法：`config/load`、`config/save`、`config/delete`、`redis/test`、`redis/topology`、`redis/keys`、`redis/key`、`redis/edit`、`plugin/data`
  - `main.go`：`dbxpluginsdk.NewServer(Metadata{ID:"pro.zbg.dbx-redis", Version:"0.1.0"}, handler).Serve()`

- [ ] **Step 1: 写失败测试（SDK WithIO 喂 JSONL）**

- 用 `dbxpluginsdk.NewServer(...).WithIO(input, output, stderr).Serve()`，输入三行 JSON（initialize + `config/save` + `config/load`），断言响应 JSON 正确；
- `redis/keys` 用一个本地 redis（`REDIS_IT`）跑通首次/翻页；
- 未知方法 → `-32601`；
- 错误请求（缺 connId）→ 400 中文 message；
- **长扫描会话续跑**（Review Focus 5）：同一 `sessionId` 第二次 `redis/keys` 能继续（模拟超时后重试）。

- [ ] **Step 2: 运行确认失败**

Run: `go test ./cmd/sidecar -v`
Expected: FAIL

- [ ] **Step 3: 实现 handler 与 main**

`config/load` 读 store；`redis/*` 用 `registry.Get`；`redis/keys` 传 `maxRounds`（默认 100）与 `connId`；所有错误 `dbxpluginsdk.NewError(status, 中文)`。

- [ ] **Step 4: 通过并提交**

Run: `go test ./cmd/sidecar -v` → PASS
```bash
git add -A && git commit -m "feat: json-rpc sidecar handler and entrypoint"
```

---

### Task 9: 前端适配

**Files:**
- Create: `ui/index.html`、`ui/app.js`、`ui/style.css`（从 `web-client/public/` 复制）
- Create: `ui/rpc.js`（新，`window.dbxPlugin.invoke` 封装）

**Interfaces:**
- Consumes: Task 8 的 RPC 方法
- Produces: `rpc(method, params, opts)`；连接配置走 `config/load|save|delete`；`host.storage` 缓存兜底

- [ ] **Step 1: 复制并改造**

- `api(path, opts)` → `rpc(method, params, { timeoutMs })`；`redis/keys`、`redis/edit` 用 180000；
- 连接列表加载：`config/load`；保存：`config/save` + `host.storageSet('connections', ...)`；删除：`config/delete`；
- 恢复：`config/load` 为空且有缓存 → 显示"从浏览器缓存恢复"（调用 `config/save` 逐条恢复）；
- `window.dbxPlugin` 不存在时显示中文提示；
- 去掉 `fetch('/api/...')` 残留（grep 验证）。

- [ ] **Step 2: 无 DBX 环境下的自测**

写 `ui/devhost.html`（不入库，`.gitignore`）模拟 `window.dbxPlugin.invoke`：用 `fetch('http://127.0.0.1:7399/rpc')` 转给本地跑的 sidecar 测试进程；或者直接用 `dbx-plugin dev`（需 Node 22）。

- [ ] **Step 3: 浏览器手动验证清单**

连接增删改、TLS 集群连接、拓扑 6 节点（3 master + 3 replica）、pattern 翻页、稀疏 pattern 自动连续扫描、五类型详情/编辑、二进制只读、超大值只读、删除确认、TTL、审计日志路径显示、刷新后连接仍在。

- [ ] **Step 4: 提交**

```bash
git add -A && git commit -m "feat: dbx workbench ui adapted to plugin rpc"
```

---

### Task 10: manifest、CI、打包与提审材料

**Files:**
- Create: `manifest.json`、`dbx-plugin.toml`、`assets/plugin.svg`
- Create: `.github/workflows/release.yml`
- Create: `candidates/pro.zbg.dbx-redis.json`（本地生成，含 sha256/size）
- Create: `README.md`、`LICENSE`（Apache-2.0）

**Interfaces:**
- Consumes: Task 1-9
- Produces: `dist/*.dbxp`（darwin-arm64、windows-amd64）

- [ ] **Step 1: 写 manifest 与打包配置**

manifest 按设计文档草稿（id `pro.zbg.dbx-redis`、publisher `zbg-pro`、permissions `["host.storage","host.workbench"]`、backend `bin/redis-sidecar` stdio-jsonl、workbench 贡献）；`dbx-plugin.toml` include `assets`、`ui`、`bin`。

- [ ] **Step 2: 写 CI**

```yaml
strategy: matrix: [{goos: darwin, goarch: arm64, target: darwin-arm64}, {goos: windows, goarch: amd64, target: windows-amd64}]
steps: go test ./... → GOOS/GOARCH go build -trimpath -ldflags "-s -w" -o bin/redis-sidecar(.exe) → npm i -g @dbx-app/plugin-cli → dbx-plugin package . → sha256 → upload artifact / Release
```

- [ ] **Step 3: 本地打包验证（需本机 Go）**

```bash
brew install go   # 若未安装
go test ./... && GOOS=darwin GOARCH=arm64 go build -trimpath -ldflags "-s -w" -o bin/redis-sidecar ./cmd/sidecar
npx -y @dbx-app/plugin-cli package .   # 产出 dist/*.dbxp
```
把 sha256/size/url 填入 `candidates/pro.zbg.dbx-redis.json`。

- [ ] **Step 4: 真实 DBX 安装冒烟（手动）**

在 DBX 里加载本地 `.dbxp`（或 dev 模式）验证：workbench 打开、连接测试、集群浏览、编辑、审计。记录截图/输出。

- [ ] **Step 5: 写 README 与提审材料**

README：安装、连接配置（TLS/CA/跳过 hostname 的适用场景）、数据目录、审计、限制；提审 PR 模板要点（能力/权限/数据访问/网络访问/原生 sidecar 行为）。

- [ ] **Step 6: 提交**

```bash
git add -A && git commit -m "feat: manifest, ci matrix, packaging and submission materials"
```

---

## 自检记录

- **Spec 覆盖**：连接管理→Task 1/8/9；TLS 语义→Task 4；拓扑含 replica→Task 3/9；按 key 查询→Task 6/8；SCAN 翻页+稀疏自动连续→Task 5/8/9；五类型编辑→Task 7/8/9；确认+留痕→Task 7/9；二进制/大值只读→Task 2/6/7；配置单一真相+缓存→Task 1/8/9；多平台打包→Task 10；提审材料→Task 10。无遗漏。
- **接口一致性**：`config.Store`、`rediscli.Registry`、`scanner.Scanner.Page`、`values.ReadKey/ApplyEdit`、`Handler.Handle` 在定义与消费处签名一致。
- **Review Focus 落点**：1/2→Task 4 测试；3→Task 7；4→Task 5；5→Task 8。
- **比例**：计划以签名 + 测试断言为主，未内联大段实现。
