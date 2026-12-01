package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	dbxpluginsdk "github.com/t8y2/dbx/plugins/sdk/go/dbx-plugin-sdk"

	"github.com/zbg-pro/dbx-redis/internal/audit"
	"github.com/zbg-pro/dbx-redis/internal/codec"
	"github.com/zbg-pro/dbx-redis/internal/config"
	"github.com/zbg-pro/dbx-redis/internal/rediscli"
	"github.com/zbg-pro/dbx-redis/internal/scanner"
	"github.com/zbg-pro/dbx-redis/internal/topology"
	"github.com/zbg-pro/dbx-redis/internal/values"
)

// 分页参数的边界与本地 Web 版（lib 路由）保持一致：
// count 默认 50、上限 500；rounds 默认 100、上限 500。
const (
	defaultPageCount = 50
	maxPageCount     = 500
	maxPageRounds    = 500
	minScanCount     = 100
	maxScanCount     = 50000
)

// clusterHint 与 Web 版一致：单机模式连到集群节点时提示勾选集群模式。
const clusterHint = "该节点属于集群：建议在连接配置中勾选「集群模式」（等价 redis-cli -c），否则只能看到当前节点的数据"

// Handler 把 sidecar 的 RPC 方法分发到各内部包。
// 它不直接持有 Redis 客户端：每个请求都经 Registry.Get 取当前配置对应的连接，
// 避免配置变更后继续使用旧客户端。
type Handler struct {
	store    *config.Store
	scanner  *scanner.Scanner
	audit    *audit.Writer
	registry *rediscli.Registry
}

// NewHandler 装配 RPC 分发器。
func NewHandler(store *config.Store, scan *scanner.Scanner, auditWriter *audit.Writer, registry *rediscli.Registry) *Handler {
	return &Handler{store: store, scanner: scan, audit: auditWriter, registry: registry}
}

// Handle 实现 dbxpluginsdk.Handler；注意 plugin/initialize 由 SDK 自己处理。
func (h *Handler) Handle(_ dbxpluginsdk.RequestContext, method string, params json.RawMessage, _ *dbxpluginsdk.Emitter) (any, *dbxpluginsdk.PluginError) {
	switch method {
	case "config/load":
		return h.configLoad()
	case "config/save":
		return h.configSave(params)
	case "config/delete":
		return h.configDelete(params)
	case "redis/test":
		return h.redisTest(params)
	case "redis/topology":
		return h.redisTopology(params)
	case "redis/keys":
		return h.redisKeys(params)
	case "redis/key":
		return h.redisKey(params)
	case "redis/edit":
		return h.redisEdit(params)
	case "plugin/data":
		return h.pluginData()
	default:
		return nil, dbxpluginsdk.MethodNotFound(method)
	}
}

// ---------- config/* ----------

type saveParams struct {
	Connection *config.Connection `json:"connection"`
}

func (h *Handler) configLoad() (any, *dbxpluginsdk.PluginError) {
	connections, err := h.store.Load()
	if err != nil {
		return nil, serverError(err)
	}
	return map[string]any{"connections": connections}, nil
}

func (h *Handler) configSave(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var p saveParams
	if perr := decodeParams(params, &p); perr != nil {
		return nil, perr
	}
	if p.Connection == nil {
		return nil, badRequest("缺少 connection 参数")
	}
	if err := config.Validate(*p.Connection); err != nil {
		return nil, badRequest(err.Error())
	}
	saved, err := h.store.Save(*p.Connection)
	if err != nil {
		return nil, serverError(err)
	}
	return map[string]any{"ok": true, "connection": saved}, nil
}

type deleteParams struct {
	ID string `json:"id"`
}

func (h *Handler) configDelete(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var p deleteParams
	if perr := decodeParams(params, &p); perr != nil {
		return nil, perr
	}
	id := strings.TrimSpace(p.ID)
	if id == "" {
		return nil, badRequest("缺少 id 参数")
	}
	if _, err := h.store.Delete(id); err != nil {
		return nil, serverError(err)
	}
	return map[string]any{"ok": true}, nil
}

// ---------- plugin/* ----------

func (h *Handler) pluginData() (any, *dbxpluginsdk.PluginError) {
	dir := dbxpluginsdk.DataDir()
	auditPath := ""
	if dir != "" {
		auditPath = filepath.Join(dir, "audit.log")
	}
	return map[string]any{"dataDir": dir, "auditPath": auditPath}, nil
}

// ---------- redis/* ----------

type connectionParams struct {
	Connection *config.Connection `json:"connection"`
	ConnID     string             `json:"connId"`
}

// redisTest 用全新连接做连通性验证（失败也以 {ok:false, message} 返回，
// 与 Web 版 /test 接口一致，前端可直接展示 message）。
func (h *Handler) redisTest(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var p connectionParams
	if perr := decodeParams(params, &p); perr != nil {
		return nil, perr
	}
	conn, perr := h.resolveConnection(p.Connection, p.ConnID)
	if perr != nil {
		return nil, perr
	}
	topologyRanges, err := rediscli.PingAndTopology(context.Background(), conn)
	if err != nil {
		return map[string]any{"ok": false, "message": err.Error()}, nil
	}
	return map[string]any{"ok": true, "topology": topologyRanges}, nil
}

func (h *Handler) redisTopology(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var p connectionParams
	if perr := decodeParams(params, &p); perr != nil {
		return nil, perr
	}
	conn, perr := h.resolveConnection(p.Connection, p.ConnID)
	if perr != nil {
		return nil, perr
	}

	ctx := context.Background()
	client, err := h.registry.Get(ctx, conn)
	if err != nil {
		return nil, serverError(err)
	}
	ranges, err := rediscli.Topology(ctx, client)
	if err != nil {
		return nil, serverError(err)
	}

	masters := make([]topology.Node, 0, len(ranges))
	for _, slotRange := range ranges {
		masters = append(masters, slotRange.Master)
	}

	hint := ""
	if !conn.Cluster {
		// 单机模式连到集群节点时给前端一个明确提示；非集群节点该命令会报错，忽略即可。
		if info, infoErr := client.Do(ctx, "cluster", "info").Text(); infoErr == nil && strings.Contains(info, "cluster_enabled:1") {
			hint = clusterHint
		}
	}

	return map[string]any{"masters": masters, "slots": ranges, "clusterHint": hint}, nil
}

type keysParams struct {
	Connection *config.Connection `json:"connection"`
	ConnID     string             `json:"connId"`
	Pattern    string             `json:"pattern"`
	SessionID  string             `json:"sessionId"`
	Count      int                `json:"count"`
	Rounds     int                `json:"rounds"`
	ScanCount  int64              `json:"scanCount"`
}

func (h *Handler) redisKeys(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var p keysParams
	if perr := decodeParams(params, &p); perr != nil {
		return nil, perr
	}
	conn, perr := h.resolveConnection(p.Connection, p.ConnID)
	if perr != nil {
		return nil, perr
	}

	ctx := context.Background()
	client, err := h.registry.Get(ctx, conn)
	if err != nil {
		return nil, serverError(err)
	}
	ranges, err := rediscli.Topology(ctx, client)
	if err != nil {
		return nil, serverError(err)
	}
	nodes := masterNodes(conn, ranges)

	connID := sessionConnID(conn)
	sessionID := strings.TrimSpace(p.SessionID)
	if sessionID == "" {
		sessionID = h.scanner.Start(nodes, p.Pattern, connID)
	}

	count := clampCount(p.Count)
	rounds := clampRounds(p.Rounds)
	scanCount := clampScanCount(p.ScanCount)
	page, err := h.scanner.Page(sessionID, h.nodeClients(ctx, conn, client, nodes), connID,
		count, rounds, scanCount)
	if err != nil {
		return nil, sessionError(err)
	}

	pageErrors := page.Errors
	if pageErrors == nil {
		// nil 切片会被序列化成 null，前端 forEach 会炸；统一给空数组。
		pageErrors = []scanner.NodeError{}
	}
	return map[string]any{
		"sessionId":     sessionID,
		"keys":          h.enrichKeys(ctx, client, page.Keys),
		"done":          page.Done,
		"errors":        pageErrors,
		"dedupeLimited": page.DedupeLimited,
		"scannedRounds": page.ScannedRounds,
		"scanCount":     scanCount,
		"rounds":        rounds,
	}, nil
}

type keyParams struct {
	Connection *config.Connection `json:"connection"`
	ConnID     string             `json:"connId"`
	Key        string             `json:"key"`
	Cursor     json.RawMessage    `json:"cursor"`
	Count      int                `json:"count"`
	Start      *int               `json:"start"`
	End        *int               `json:"end"`
}

func (h *Handler) redisKey(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var p keyParams
	if perr := decodeParams(params, &p); perr != nil {
		return nil, perr
	}
	conn, perr := h.resolveConnection(p.Connection, p.ConnID)
	if perr != nil {
		return nil, perr
	}
	if strings.TrimSpace(p.Key) == "" {
		return nil, badRequest("缺少 key 参数")
	}
	cursor, perr := parseCursor(p.Cursor)
	if perr != nil {
		return nil, perr
	}

	ctx := context.Background()
	client, err := h.registry.Get(ctx, conn)
	if err != nil {
		return nil, serverError(err)
	}
	ranges, err := rediscli.Topology(ctx, client)
	if err != nil {
		return nil, serverError(err)
	}

	data, err := values.ReadKey(ctx, client, p.Key, values.ReadOptions{
		Topology: ranges,
		Cursor:   cursor,
		Count:    clampCount(p.Count),
		Start:    p.Start,
		End:      p.End,
	})
	if err != nil {
		if errors.Is(err, values.ErrUnsupportedType) {
			return nil, badRequest(err.Error())
		}
		return nil, serverError(err)
	}
	return data, nil
}

type editParams struct {
	Connection *config.Connection `json:"connection"`
	ConnID     string             `json:"connId"`
	Key        string             `json:"key"`
	Edit       *values.Edit       `json:"edit"`
}

func (h *Handler) redisEdit(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var p editParams
	if perr := decodeParams(params, &p); perr != nil {
		return nil, perr
	}
	conn, perr := h.resolveConnection(p.Connection, p.ConnID)
	if perr != nil {
		return nil, perr
	}
	if strings.TrimSpace(p.Key) == "" {
		return nil, badRequest("缺少 key 参数")
	}
	if p.Edit == nil {
		return nil, badRequest("缺少 edit 参数")
	}

	ctx := context.Background()
	client, err := h.registry.Get(ctx, conn)
	if err != nil {
		return nil, serverError(err)
	}
	ranges, err := rediscli.Topology(ctx, client)
	if err != nil {
		return nil, serverError(err)
	}

	result, err := values.ApplyEdit(ctx, client, p.Key, *p.Edit, values.EditOptions{
		Connection: conn,
		Audit:      h.audit,
		Topology:   ranges,
	})
	if err != nil {
		return nil, badRequest("写操作失败：" + err.Error())
	}
	return result, nil
}

// ---------- 辅助 ----------

// resolveConnection 支持两种入参：完整 connection 对象（前端当前连接），
// 或已保存连接的 connId（先落库再操作的流程）。
func (h *Handler) resolveConnection(conn *config.Connection, connID string) (config.Connection, *dbxpluginsdk.PluginError) {
	if conn != nil {
		if err := config.Validate(*conn); err != nil {
			return config.Connection{}, badRequest(err.Error())
		}
		return *conn, nil
	}

	connID = strings.TrimSpace(connID)
	if connID == "" {
		return config.Connection{}, badRequest("缺少连接信息：请提供 connection 对象或 connId")
	}
	connections, err := h.store.Load()
	if err != nil {
		return config.Connection{}, serverError(err)
	}
	for _, c := range connections {
		if c.ID == connID {
			return c, nil
		}
	}
	return config.Connection{}, dbxpluginsdk.NewError(404, "连接不存在，请刷新连接列表后重试")
}

// sessionConnID 给扫描会话一个稳定的归属 ID；未落库的临时连接用地址+库号兜底。
func sessionConnID(c config.Connection) string {
	if c.ID != "" {
		return c.ID
	}
	return "adhoc:" + net.JoinHostPort(c.Host, strconv.Itoa(c.Port)) + "/" + strconv.Itoa(c.DB)
}

// masterNodes 返回需要扫描的 master 节点：单机即连接本身，集群取拓扑中的主节点。
func masterNodes(conn config.Connection, ranges []topology.SlotRange) []topology.Node {
	if !conn.Cluster {
		return []topology.Node{{Host: conn.Host, Port: conn.Port}}
	}

	seen := make(map[string]struct{}, len(ranges))
	nodes := make([]topology.Node, 0, len(ranges))
	for _, slotRange := range ranges {
		master := slotRange.Master
		key := net.JoinHostPort(master.Host, strconv.Itoa(master.Port))
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		nodes = append(nodes, master)
	}
	return nodes
}

// nodeClients 为会话中的每个节点准备 SCAN 客户端。
// 集群模式下必须直连各 master（ClusterClient 的 SCAN 只覆盖单节点），
// 因此复用 Registry 但清空 ID，按节点地址各自建单机客户端。
func (h *Handler) nodeClients(ctx context.Context, conn config.Connection, client redis.UniversalClient, nodes []topology.Node) map[string]scanner.NodeScanner {
	clients := make(map[string]scanner.NodeScanner, len(nodes))
	for _, node := range nodes {
		key := scanner.NodeKey(node)
		if _, ok := clients[key]; ok {
			continue
		}
		if !conn.Cluster {
			clients[key] = redisNodeScanner{client: client}
			continue
		}

		nodeConn := conn
		nodeConn.ID = ""
		nodeConn.Cluster = false
		nodeConn.DB = 0
		nodeConn.Host = node.Host
		nodeConn.Port = node.Port
		nodeClient, err := h.registry.Get(ctx, nodeConn)
		if err != nil {
			// 建连失败也要注册一个总是返回真实错误的 scanner：
			// 既让 scanner 记为节点错误（其它主节点继续扫描），又保留失败原因。
			clients[key] = failedNodeScanner{err: err}
			continue
		}
		clients[key] = redisNodeScanner{client: nodeClient}
	}
	return clients
}

// redisNodeScanner 把 go-redis 的 Scan 适配成 scanner.NodeScanner。
type redisNodeScanner struct {
	client redis.UniversalClient
}

func (s redisNodeScanner) Scan(ctx context.Context, cursor uint64, match string, count int64) ([]string, uint64, error) {
	return s.client.Scan(ctx, cursor, match, count).Result()
}

// failedNodeScanner 是节点建连失败时的占位实现：Scan 总是返回包装后的真实
// 建连错误，让 scanner 记录的 NodeError 带着原因，而不是统一的「连接不可达」。
type failedNodeScanner struct {
	err error
}

func (s failedNodeScanner) Scan(context.Context, uint64, string, int64) ([]string, uint64, error) {
	return nil, 0, fmt.Errorf("node 连接失败：%w", s.err)
}

// enrichKeys 给扫描结果补上 type/ttl（与 Web 版一致，前端 key 列表直接展示）。
// 按 50 个一批并发查询，避免整页串行往返。
//
// key 在 JSON 边界必须区分编码：非法 UTF-8 字节会被 encoding/json 替换成
// U+FFFD，原始 key 永久丢失，前端再点开就会带坏 key 查不到。因此非 UTF-8
// key 以 hex 返回并标记 openable=false，由前端置灰不可点。
func (h *Handler) enrichKeys(ctx context.Context, client redis.UniversalClient, keys []string) []map[string]any {
	items := make([]map[string]any, len(keys))
	const chunk = 50

	for start := 0; start < len(keys); start += chunk {
		end := start + chunk
		if end > len(keys) {
			end = len(keys)
		}
		var wg sync.WaitGroup
		for i := start; i < end; i++ {
			realKey := keys[i]
			text, encoding, openable := keyIdentity(realKey)
			items[i] = map[string]any{"key": text, "keyEncoding": encoding, "openable": openable}

			wg.Add(1)
			go func(i int, realKey string) {
				defer wg.Done()
				typ, err := client.Type(ctx, realKey).Result()
				if err != nil {
					items[i]["type"] = "?"
					items[i]["ttl"] = nil
					return
				}
				var ttl any
				if duration, ttlErr := client.TTL(ctx, realKey).Result(); ttlErr == nil {
					ttl = ttlSeconds(duration)
				}
				items[i]["type"] = strings.ToLower(typ)
				items[i]["ttl"] = ttl
			}(i, realKey)
		}
		wg.Wait()
	}
	return items
}

// keyIdentity 判定 key 能否以 UTF-8 安全穿过 JSON：文本 key 原样返回，
// 二进制 key 返回 hex 并标记不可打开。复用 codec 的判定口径（UTF-8 且不含 NUL），
// 与值展示保持一致。
func keyIdentity(key string) (text, encoding string, openable bool) {
	decoded := codec.DecodeString(key)
	if decoded.Encoding == "hex" {
		if decoded.Hex != nil {
			return *decoded.Hex, "hex", false
		}
		return hex.EncodeToString([]byte(key)), "hex", false
	}
	if decoded.Text != nil {
		return *decoded.Text, "utf8", true
	}
	return key, "utf8", false
}

// ttlSeconds 与 values 包保持一致：go-redis 对 -1/-2 返回纳秒形式的负值，
// 必须原样保留，否则会被除成 0。
func ttlSeconds(ttl time.Duration) int64 {
	if ttl < 0 {
		return int64(ttl)
	}
	return int64(ttl / time.Second)
}

// decodeParams 统一处理空参数与格式错误，错误信息保持中文前缀。
func decodeParams(params json.RawMessage, out any) *dbxpluginsdk.PluginError {
	trimmed := strings.TrimSpace(string(params))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	if err := json.Unmarshal(params, out); err != nil {
		return badRequest("参数格式不正确：" + err.Error())
	}
	return nil
}

// parseCursor 接受字符串或数字形式的游标；空值表示从头开始。
func parseCursor(raw json.RawMessage) (uint64, *dbxpluginsdk.PluginError) {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return 0, nil
	}
	if unquoted, err := strconv.Unquote(text); err == nil {
		text = unquoted
	}
	cursor, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, badRequest("cursor 参数必须是数字")
	}
	return cursor, nil
}

// clampCount 限制单页条数：非正回落默认值，过大截断到上限。
func clampCount(count int) int {
	if count <= 0 {
		return defaultPageCount
	}
	if count > maxPageCount {
		return maxPageCount
	}
	return count
}

// clampRounds 限制单页内每节点的 SCAN 轮数预算，默认与 scanner 保持一致。
func clampRounds(rounds int) int {
	if rounds <= 0 {
		return scanner.DefaultMaxRounds
	}
	if rounds > maxPageRounds {
		return maxPageRounds
	}
	return rounds
}

// clampScanCount 限制单次 SCAN 的 COUNT：非正回落 scanner 默认值（5000），
// 过小/过大夹到 100/50000，避免一次 SCAN 返回过多 key 或过少导致翻页过慢。
func clampScanCount(scanCount int64) int64 {
	if scanCount <= 0 {
		return scanner.DefaultScanCount
	}
	if scanCount < minScanCount {
		return minScanCount
	}
	if scanCount > maxScanCount {
		return maxScanCount
	}
	return scanCount
}

// sessionError 把扫描会话哨兵错误映射为 404/409。
func sessionError(err error) *dbxpluginsdk.PluginError {
	switch {
	case errors.Is(err, scanner.ErrSessionNotFound):
		return dbxpluginsdk.NewError(404, err.Error())
	case errors.Is(err, scanner.ErrSessionConflict):
		return dbxpluginsdk.NewError(409, err.Error())
	default:
		return serverError(err)
	}
}

// badRequest 生成 400 错误；message 由调用方保证为中文。
func badRequest(message string) *dbxpluginsdk.PluginError {
	return dbxpluginsdk.NewError(400, message)
}

// serverError 生成 500 错误，并保证 message 带中文前缀。
func serverError(err error) *dbxpluginsdk.PluginError {
	if err == nil {
		return dbxpluginsdk.NewError(500, "服务器内部错误")
	}
	return dbxpluginsdk.NewError(500, "服务器内部错误："+err.Error())
}
