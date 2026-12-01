package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	dbxpluginsdk "github.com/t8y2/dbx/plugins/sdk/go/dbx-plugin-sdk"

	"github.com/zbg-pro/dbx-redis/internal/audit"
	"github.com/zbg-pro/dbx-redis/internal/config"
	"github.com/zbg-pro/dbx-redis/internal/rediscli"
	"github.com/zbg-pro/dbx-redis/internal/scanner"
	"github.com/zbg-pro/dbx-redis/internal/topology"
)

// itRedisAddr 是集成用例使用的本地 redis；与仓库其它 REDIS_IT 用例保持一致。
const itRedisAddr = "127.0.0.1:6399"

// lineWriter 把 sidecar 写入的字节流按行转发到 channel。
// 用 channel 而不是直接读 buffer，既避免并发写 data race，也能在用例里加超时。
type lineWriter struct {
	mu      sync.Mutex
	pending []byte
	lines   chan string
}

func newLineWriter() *lineWriter {
	return &lineWriter{lines: make(chan string, 64)}
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	data := append(w.pending, p...)
	for {
		idx := bytes.IndexByte(data, '\n')
		if idx < 0 {
			break
		}
		w.lines <- string(data[:idx])
		data = data[idx+1:]
	}
	w.pending = append([]byte(nil), data...)
	return len(p), nil
}

// rpcClient 是一条真实的 JSONL 管道：输入写 stdin，输出按行读 stdout。
type rpcClient struct {
	in   *io.PipeWriter
	out  *lineWriter
	done chan error
}

func startServer(t *testing.T, handler *Handler) *rpcClient {
	t.Helper()

	inR, inW := io.Pipe()
	out := newLineWriter()
	server := dbxpluginsdk.NewServer(metadata(), handler).WithIO(inR, out, io.Discard)

	client := &rpcClient{in: inW, out: out, done: make(chan error, 1)}
	go func() {
		err := server.Serve()
		client.done <- err
	}()

	t.Cleanup(func() {
		_ = inW.Close()
		select {
		case err := <-client.done:
			if err != nil {
				t.Errorf("sidecar Serve 退出异常：%v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("sidecar Serve 未在 5s 内退出")
		}
	})
	return client
}

// call 发一条请求并同步等待对应响应；用例内串行调用，因此响应顺序可依赖。
func (c *rpcClient) call(t *testing.T, id int, method string, params any) map[string]any {
	t.Helper()

	request := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		request["params"] = params
	}
	payload, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("序列化请求失败：%v", err)
	}
	if _, err := c.in.Write(append(payload, '\n')); err != nil {
		t.Fatalf("写入请求失败：%v", err)
	}

	select {
	case line := <-c.out.lines:
		var response map[string]any
		if err := json.Unmarshal([]byte(line), &response); err != nil {
			t.Fatalf("%s 的响应不是合法 JSON：%v（%q）", method, err, line)
		}
		return response
	case <-time.After(15 * time.Second):
		t.Fatalf("%s 在 15s 内没有响应", method)
		return nil
	}
}

// resultOf 断言响应成功并返回 result 对象。
func resultOf(t *testing.T, response map[string]any) map[string]any {
	t.Helper()
	if rawErr, ok := response["error"]; ok {
		t.Fatalf("期望成功响应，实际返回错误：%v", rawErr)
	}
	result, ok := response["result"].(map[string]any)
	if !ok {
		t.Fatalf("result 不是对象：%#v", response["result"])
	}
	return result
}

// errorOf 断言响应失败并返回错误码与 message。
func errorOf(t *testing.T, response map[string]any) (int, string) {
	t.Helper()
	rawErr, ok := response["error"].(map[string]any)
	if !ok {
		t.Fatalf("期望错误响应，实际为：%#v", response)
	}
	code, _ := rawErr["code"].(float64)
	message, _ := rawErr["message"].(string)
	return int(code), message
}

// newTestHandler 用临时数据目录装配一个真实 Handler。
func newTestHandler(t *testing.T) (*Handler, string) {
	t.Helper()

	dir := t.TempDir()
	t.Setenv(dbxpluginsdk.DataDirEnvVar, dir)

	registry := rediscli.NewRegistry()
	t.Cleanup(registry.CloseAll)

	handler := NewHandler(
		config.NewStore(filepath.Join(dir, "connections.json")),
		scanner.NewScanner(),
		audit.NewWriter(filepath.Join(dir, "audit.log")),
		registry,
	)
	return handler, dir
}

// redisIT 连接本地 redis；未设置 REDIS_IT 或连不上时跳过用例。
func redisIT(t *testing.T) *redis.Client {
	t.Helper()
	if os.Getenv("REDIS_IT") != "1" {
		t.Skip("设置 REDIS_IT=1 并启动 127.0.0.1:6399 的 redis 后运行集成用例")
	}
	client := redis.NewClient(&redis.Options{Addr: itRedisAddr})
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("本地 redis 不可用（%s）：%v", itRedisAddr, err)
	}
	return client
}

func TestServeInitializeConfigSaveLoadDelete(t *testing.T) {
	handler, dir := newTestHandler(t)
	client := startServer(t, handler)

	// 1. initialize 由 SDK 处理。
	initResult := resultOf(t, client.call(t, 1, "plugin/initialize", map[string]any{
		"host": map[string]any{"protocolVersions": []int{1}},
	}))
	if initResult["protocolVersion"] != float64(1) {
		t.Fatalf("protocolVersion 期望 1，实际 %v", initResult["protocolVersion"])
	}
	plugin, ok := initResult["plugin"].(map[string]any)
	if !ok || plugin["id"] != "pro.zbg.dbx-redis" || plugin["version"] != "0.1.0" {
		t.Fatalf("initialize plugin 信息不正确：%#v", initResult["plugin"])
	}

	// 2. 保存连接，返回落库后的完整连接（含生成的 id）。
	saveResult := resultOf(t, client.call(t, 2, "config/save", map[string]any{
		"connection": map[string]any{
			"name":     "本地测试",
			"host":     "127.0.0.1",
			"port":     6399,
			"password": "s3cret",
			"db":       2,
		},
	}))
	if saveResult["ok"] != true {
		t.Fatalf("config/save ok 期望 true，实际 %v", saveResult["ok"])
	}
	saved, ok := saveResult["connection"].(map[string]any)
	if !ok {
		t.Fatalf("config/save 没有返回 connection：%#v", saveResult)
	}
	id, _ := saved["id"].(string)
	if id == "" {
		t.Fatalf("config/save 未生成连接 id：%#v", saved)
	}

	if _, err := os.Stat(filepath.Join(dir, "connections.json")); err != nil {
		t.Fatalf("connections.json 未落盘：%v", err)
	}

	// 3. 读取配置：含密码，且与保存结果一致。
	loadResult := resultOf(t, client.call(t, 3, "config/load", map[string]any{}))
	connections, ok := loadResult["connections"].([]any)
	if !ok || len(connections) != 1 {
		t.Fatalf("config/load 期望 1 条连接，实际 %#v", loadResult["connections"])
	}
	loaded, _ := connections[0].(map[string]any)
	if loaded["id"] != id || loaded["password"] != "s3cret" || loaded["host"] != "127.0.0.1" {
		t.Fatalf("config/load 内容不正确：%#v", loaded)
	}

	// 4. 删除后为空。
	deleteResult := resultOf(t, client.call(t, 4, "config/delete", map[string]any{"id": id}))
	if deleteResult["ok"] != true {
		t.Fatalf("config/delete ok 期望 true，实际 %v", deleteResult["ok"])
	}
	empty := resultOf(t, client.call(t, 5, "config/load", map[string]any{}))
	if list, ok := empty["connections"].([]any); !ok || len(list) != 0 {
		t.Fatalf("删除后 config/load 期望空列表，实际 %#v", empty["connections"])
	}
}

func TestServeUnknownMethodAndBadParams(t *testing.T) {
	handler, _ := newTestHandler(t)
	client := startServer(t, handler)

	code, message := errorOf(t, client.call(t, 1, "no/such-method", map[string]any{}))
	if code != -32601 {
		t.Fatalf("未知方法期望 -32601，实际 %d（%s）", code, message)
	}

	// redis/keys 既没有 connection 也没有 connId。
	code, message = errorOf(t, client.call(t, 2, "redis/keys", map[string]any{"pattern": "*"}))
	if code != 400 {
		t.Fatalf("缺少连接信息期望 400，实际 %d（%s）", code, message)
	}
	if !strings.Contains(message, "连接") && !strings.Contains(message, "connId") {
		t.Fatalf("400 错误应带中文提示，实际：%q", message)
	}

	// config/save 缺 connection。
	code, message = errorOf(t, client.call(t, 3, "config/save", map[string]any{}))
	if code != 400 || message == "" {
		t.Fatalf("config/save 缺参数期望 400 + 非空 message，实际 %d（%q）", code, message)
	}
}

func TestServePluginData(t *testing.T) {
	handler, dir := newTestHandler(t)
	client := startServer(t, handler)

	data := resultOf(t, client.call(t, 1, "plugin/data", map[string]any{}))
	if data["dataDir"] != dir {
		t.Fatalf("dataDir 期望 %q，实际 %v", dir, data["dataDir"])
	}
	if data["auditPath"] != filepath.Join(dir, "audit.log") {
		t.Fatalf("auditPath 不正确：%v", data["auditPath"])
	}
}

// saveLocalConnection 通过 config/save 落一条指向本地 IT redis 的连接并返回 id。
func saveLocalConnection(t *testing.T, client *rpcClient) string {
	t.Helper()
	result := resultOf(t, client.call(t, 100, "config/save", map[string]any{
		"connection": map[string]any{
			"name": "IT 本地 redis",
			"host": "127.0.0.1",
			"port": 6399,
			"db":   0,
		},
	}))
	saved, ok := result["connection"].(map[string]any)
	if !ok {
		t.Fatalf("config/save 没有返回 connection：%#v", result)
	}
	id, _ := saved["id"].(string)
	if id == "" {
		t.Fatalf("config/save 未生成 id：%#v", saved)
	}
	return id
}

func TestRedisKeysFirstPageAndContinuation(t *testing.T) {
	it := redisIT(t)
	ctx := context.Background()
	const total = 25
	keys := make([]string, 0, total)
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("dbx:it:page:%02d", i)
		keys = append(keys, key)
		if err := it.Set(ctx, key, "v", 0).Err(); err != nil {
			t.Fatalf("写入测试 key 失败：%v", err)
		}
	}
	t.Cleanup(func() {
		it.Del(context.Background(), keys...)
	})

	handler, _ := newTestHandler(t)
	client := startServer(t, handler)
	connID := saveLocalConnection(t, client)

	first := resultOf(t, client.call(t, 1, "redis/keys", map[string]any{
		"connId":  connID,
		"pattern": "dbx:it:page:*",
		"count":   10,
		"rounds":  100,
	}))
	sessionID, _ := first["sessionId"].(string)
	if sessionID == "" {
		t.Fatalf("首屏没有返回 sessionId：%#v", first)
	}
	if first["done"] != false {
		t.Fatalf("25 个 key 取 10 个时 done 应为 false：%#v", first)
	}
	page1 := keyNames(t, first)
	if len(page1) != 10 || first["dedupeLimited"] != false {
		t.Fatalf("首屏期望 10 个 key 且未触发去重上限，实际 %d / %v：%#v", len(page1), first["dedupeLimited"], first)
	}
	for _, row := range first["keys"].([]any) {
		item, _ := row.(map[string]any)
		if item["type"] != "string" || item["ttl"] != float64(-1) {
			t.Fatalf("key 详情应为 string/-1，实际 %#v", item)
		}
		if item["keyEncoding"] != "utf8" || item["openable"] != true {
			t.Fatalf("合法 UTF-8 key 应标记 utf8/openable，实际 %#v", item)
		}
	}

	// 同一 sessionId 续跑，模拟前端超时后重试。
	second := resultOf(t, client.call(t, 2, "redis/keys", map[string]any{
		"connId":    connID,
		"pattern":   "dbx:it:page:*",
		"sessionId": sessionID,
		"count":     10,
		"rounds":    100,
	}))
	if second["sessionId"] != sessionID {
		t.Fatalf("续跑应复用同一会话，期望 %q，实际 %v", sessionID, second["sessionId"])
	}
	page2 := keyNames(t, second)
	if len(page2) != 10 {
		t.Fatalf("第二页期望 10 个 key，实际 %d：%#v", len(page2), second)
	}
	assertDisjoint(t, page1, page2)

	// 继续翻到最后一页，确认会话能走到 done。
	seen := append(append([]string{}, page1...), page2...)
	session := sessionID
	done := false
	for i := 0; i < 10 && !done; i++ {
		page := resultOf(t, client.call(t, 10+i, "redis/keys", map[string]any{
			"connId":    connID,
			"pattern":   "dbx:it:page:*",
			"sessionId": session,
			"count":     10,
			"rounds":    100,
		}))
		if page["sessionId"] != sessionID {
			t.Fatalf("翻页过程中 sessionId 不应变化")
		}
		names := keyNames(t, page)
		assertDisjoint(t, seen, names)
		seen = append(seen, names...)
		done, _ = page["done"].(bool)
	}
	if !done {
		t.Fatalf("扫描未能在预期页数内结束")
	}
	if len(seen) != total {
		t.Fatalf("期望扫到 %d 个 key，实际 %d：%v", total, len(seen), seen)
	}
}

func TestRedisKeysResumeSessionAfterTimeout(t *testing.T) {
	it := redisIT(t)
	ctx := context.Background()
	const total = 15
	keys := make([]string, 0, total)
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("dbx:it:resume:%02d", i)
		keys = append(keys, key)
		if err := it.Set(ctx, key, "v", 0).Err(); err != nil {
			t.Fatalf("写入测试 key 失败：%v", err)
		}
	}
	t.Cleanup(func() { it.Del(context.Background(), keys...) })

	handler, _ := newTestHandler(t)
	client := startServer(t, handler)
	connID := saveLocalConnection(t, client)

	first := resultOf(t, client.call(t, 1, "redis/keys", map[string]any{
		"connId":  connID,
		"pattern": "dbx:it:resume:*",
		"count":   5,
	}))
	sessionID, _ := first["sessionId"].(string)
	if sessionID == "" || len(keyNames(t, first)) != 5 {
		t.Fatalf("首屏结果不正确：%#v", first)
	}

	// 模拟前端超时后带着原 sessionId 重试：必须继续而不是从头开始。
	second := resultOf(t, client.call(t, 2, "redis/keys", map[string]any{
		"connId":    connID,
		"pattern":   "dbx:it:resume:*",
		"sessionId": sessionID,
		"count":     5,
	}))
	if second["sessionId"] != sessionID {
		t.Fatalf("续跑应返回原 sessionId，实际 %v", second["sessionId"])
	}
	resumed := keyNames(t, second)
	if len(resumed) != 5 {
		t.Fatalf("续跑页期望 5 个 key，实际 %d：%#v", len(resumed), second)
	}
	assertDisjoint(t, keyNames(t, first), resumed)
	if second["done"] != false {
		t.Fatalf("15 个 key 第 2 页后不应结束：%#v", second)
	}

	// 会话不存在时映射为 404。
	code, message := errorOf(t, client.call(t, 3, "redis/keys", map[string]any{
		"connId":    connID,
		"pattern":   "dbx:it:resume:*",
		"sessionId": "missing-session",
	}))
	if code != 404 || message == "" {
		t.Fatalf("未知会话期望 404 + 中文 message，实际 %d（%q）", code, message)
	}
}

// TestRedisKeysBinaryKey 断言非 UTF-8 key 在 RPC 边界以 hex 形式返回并标记
// openable=false，避免 JSON 把原始字节替换成 U+FFFD 后前端带坏 key 去查询。
func TestRedisKeysBinaryKey(t *testing.T) {
	it := redisIT(t)
	ctx := context.Background()
	rawKey := append([]byte("dbx:it:binary:"), 0xff, 0xfe, 0x01)
	key := string(rawKey)
	if err := it.Set(ctx, key, "v", 0).Err(); err != nil {
		t.Fatalf("写入非 UTF-8 key 失败：%v", err)
	}
	t.Cleanup(func() { it.Del(context.Background(), key) })

	handler, _ := newTestHandler(t)
	client := startServer(t, handler)
	connID := saveLocalConnection(t, client)

	result := resultOf(t, client.call(t, 1, "redis/keys", map[string]any{
		"connId":  connID,
		"pattern": "dbx:it:binary:*",
		"count":   10,
	}))
	items, ok := result["keys"].([]any)
	if !ok || len(items) != 1 {
		t.Fatalf("期望扫到 1 个非 UTF-8 key，实际 %#v", result["keys"])
	}
	item, _ := items[0].(map[string]any)
	if item["keyEncoding"] != "hex" || item["openable"] != false {
		t.Fatalf("非 UTF-8 key 应标记 hex/openable=false，实际 %#v", item)
	}
	if want := hex.EncodeToString(rawKey); item["key"] != want {
		t.Fatalf("key 应为 hex %q，实际 %v", want, item["key"])
	}
	if item["type"] != "string" || item["ttl"] != float64(-1) {
		t.Fatalf("非 UTF-8 key 的 type/ttl 不正确：%#v", item)
	}
}

// TestRedisConnectionObjectParams 锁定设计表主路径：redis/test 与 redis/keys
// 用完整 connection 对象入参（而非 connId），并固定缺 name 时的 400 行为。
func TestRedisConnectionObjectParams(t *testing.T) {
	it := redisIT(t)
	ctx := context.Background()
	key := "dbx:it:connobj"
	if err := it.Set(ctx, key, "v", 0).Err(); err != nil {
		t.Fatalf("写入测试 key 失败：%v", err)
	}
	t.Cleanup(func() { it.Del(context.Background(), key) })

	handler, _ := newTestHandler(t)
	client := startServer(t, handler)

	connection := map[string]any{
		"id":      "conn-object",
		"name":    "对象入参",
		"host":    "127.0.0.1",
		"port":    6399,
		"db":      0,
		"cluster": false,
		"tls":     false,
	}

	testResult := resultOf(t, client.call(t, 1, "redis/test", map[string]any{"connection": connection}))
	if testResult["ok"] != true {
		t.Fatalf("connection 对象 redis/test 期望 ok=true：%#v", testResult)
	}

	keysResult := resultOf(t, client.call(t, 2, "redis/keys", map[string]any{
		"connection": connection,
		"pattern":    key,
		"count":      10,
	}))
	if sessionID, _ := keysResult["sessionId"].(string); sessionID == "" {
		t.Fatalf("connection 对象 redis/keys 未返回 sessionId：%#v", keysResult)
	}
	names := keyNames(t, keysResult)
	if len(names) != 1 || names[0] != key {
		t.Fatalf("connection 对象 redis/keys 期望命中 %q，实际 %v", key, names)
	}

	// 未填名称先点「测试连接」：当前契约是 400，锁定该行为。
	code, message := errorOf(t, client.call(t, 3, "redis/test", map[string]any{
		"connection": map[string]any{"host": "127.0.0.1", "port": 6399},
	}))
	if code != 400 || !strings.Contains(message, "名称") {
		t.Fatalf("connection 缺 name 期望 400 + 名称提示，实际 %d（%q）", code, message)
	}
}

// TestRedisKeysScanCountClampEchoed 断言 scanCount 传入生效、非法值夹到边界，
// 并在响应里回显当前生效的 scanCount/rounds（供前端展示"当前配置"）。
func TestRedisKeysScanCountClampEchoed(t *testing.T) {
	it := redisIT(t)
	ctx := context.Background()
	key := "dbx:it:scancount"
	if err := it.Set(ctx, key, "v", 0).Err(); err != nil {
		t.Fatalf("写入测试 key 失败：%v", err)
	}
	t.Cleanup(func() { it.Del(context.Background(), key) })

	handler, _ := newTestHandler(t)
	client := startServer(t, handler)
	connID := saveLocalConnection(t, client)

	cases := []struct {
		name       string
		scanCount  int64
		rounds     int
		wantScan   float64
		wantRounds float64
	}{
		{"explicit", 2000, 50, 2000, 50},
		{"zero-defaults", 0, 0, 5000, 100},
		{"below-min", 50, 0, 100, 100},
		{"above-max", 999999, 9999, 50000, 500},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			result := resultOf(t, client.call(t, i+1, "redis/keys", map[string]any{
				"connId":    connID,
				"pattern":   key,
				"count":     10,
				"scanCount": c.scanCount,
				"rounds":    c.rounds,
			}))
			if result["scanCount"] != c.wantScan {
				t.Fatalf("scanCount 期望回显 %v，实际 %v", c.wantScan, result["scanCount"])
			}
			if result["rounds"] != c.wantRounds {
				t.Fatalf("rounds 期望回显 %v，实际 %v", c.wantRounds, result["rounds"])
			}
		})
	}
}

// TestClampScanCount 锁定 scanCount 的回落与上下限（不依赖 redis）。
func TestClampScanCount(t *testing.T) {
	cases := []struct {
		in   int64
		want int64
	}{
		{0, 5000},
		{-5, 5000},
		{50, 100},
		{99, 100},
		{100, 100},
		{2000, 2000},
		{5000, 5000},
		{50000, 50000},
		{50001, 50000},
		{999999, 50000},
	}
	for _, c := range cases {
		if got := clampScanCount(c.in); got != c.want {
			t.Fatalf("clampScanCount(%d) 期望 %d，实际 %d", c.in, c.want, got)
		}
	}
}

// TestNodeClientsKeepsRealConnectError 断言集群节点建连失败时，scanner 拿到的是
// 真实错误而不是统一的「连接不可达」。
func TestNodeClientsKeepsRealConnectError(t *testing.T) {
	handler, _ := newTestHandler(t)
	conn := config.Connection{ID: "c-dead-node", Host: "127.0.0.1", Port: 1, Cluster: true}
	nodes := []topology.Node{{Host: "127.0.0.1", Port: 1}}

	clients := handler.nodeClients(context.Background(), conn, nil, nodes)
	key := scanner.NodeKey(nodes[0])
	node, ok := clients[key]
	if !ok || node == nil {
		t.Fatalf("建连失败也必须注册 node scanner，实际 %#v", clients)
	}
	_, _, err := node.Scan(context.Background(), 0, "*", 10)
	if err == nil {
		t.Fatal("Scan 应返回建连错误")
	}
	if !strings.Contains(err.Error(), "node 连接失败") {
		t.Fatalf("Scan 错误 = %v，want 含「node 连接失败」", err)
	}
	if strings.Contains(err.Error(), "连接不可达，未建立连接") {
		t.Fatalf("Scan 错误 = %v，不应退化为通用「连接不可达」", err)
	}
}

// TestRedisTestKeyAndEdit 覆盖 redis/test、redis/key、redis/edit 的端到端接线
// （含写操作 audit 留痕）。
func TestRedisTestKeyAndEdit(t *testing.T) {
	it := redisIT(t)
	ctx := context.Background()
	key := "dbx:it:key:detail"
	if err := it.Set(ctx, key, "hello", 0).Err(); err != nil {
		t.Fatalf("写入测试 key 失败：%v", err)
	}
	t.Cleanup(func() { it.Del(context.Background(), key) })

	handler, dir := newTestHandler(t)
	client := startServer(t, handler)
	connID := saveLocalConnection(t, client)

	testResult := resultOf(t, client.call(t, 1, "redis/test", map[string]any{"connId": connID}))
	if testResult["ok"] != true {
		t.Fatalf("redis/test 期望 ok=true：%#v", testResult)
	}
	if slots, ok := testResult["topology"].([]any); !ok || len(slots) != 0 {
		t.Fatalf("单机拓扑期望空数组：%#v", testResult["topology"])
	}

	detail := resultOf(t, client.call(t, 2, "redis/key", map[string]any{"connId": connID, "key": key}))
	if detail["exists"] != true || detail["type"] != "string" {
		t.Fatalf("redis/key 详情不正确：%#v", detail)
	}
	value, _ := detail["value"].(map[string]any)
	if value["text"] != "hello" || value["editable"] != true {
		t.Fatalf("redis/key 值不正确：%#v", detail["value"])
	}

	edit := resultOf(t, client.call(t, 3, "redis/edit", map[string]any{
		"connId": connID,
		"key":    key,
		"edit":   map[string]any{"op": "setString", "value": "updated"},
	}))
	if edit["ok"] != true {
		t.Fatalf("redis/edit 期望 ok=true：%#v", edit)
	}
	if got, err := it.Get(ctx, key).Result(); err != nil || got != "updated" {
		t.Fatalf("写操作未生效：%q / %v", got, err)
	}

	// 写操作必须落 audit.log。
	rows := readAuditRows(t, filepath.Join(dir, "audit.log"))
	if len(rows) != 1 || rows[0]["key"] != key || rows[0]["command"] != "setString" {
		t.Fatalf("audit.log 内容不正确：%#v", rows)
	}

	// 缺 key 的参数错误映射为 400。
	code, message := errorOf(t, client.call(t, 4, "redis/key", map[string]any{"connId": connID}))
	if code != 400 || message == "" {
		t.Fatalf("缺少 key 期望 400 + 中文 message，实际 %d（%q）", code, message)
	}
}

// readAuditRows 解析 JSONL 审计文件。
func readAuditRows(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取审计文件失败：%v", err)
	}
	rows := make([]map[string]any, 0)
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("审计行不是合法 JSON：%v（%q）", err, line)
		}
		rows = append(rows, row)
	}
	return rows
}

// keyNames 提取 redis/keys 返回的 key 列表。
func keyNames(t *testing.T, result map[string]any) []string {
	t.Helper()
	raw, ok := result["keys"].([]any)
	if !ok {
		t.Fatalf("keys 不是数组：%#v", result["keys"])
	}
	names := make([]string, 0, len(raw))
	for _, entry := range raw {
		item, ok := entry.(map[string]any)
		if !ok {
			t.Fatalf("keys 元素不是对象：%#v", entry)
		}
		name, _ := item["key"].(string)
		names = append(names, name)
	}
	return names
}

// assertDisjoint 断言两页没有重复 key（会话续跑不能倒回已返回的数据）。
func assertDisjoint(t *testing.T, before, after []string) {
	t.Helper()
	seen := make(map[string]struct{}, len(before))
	for _, key := range before {
		seen[key] = struct{}{}
	}
	for _, key := range after {
		if _, dup := seen[key]; dup {
			t.Fatalf("key %q 在续跑页重复返回", key)
		}
	}
}
