package values

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"

	"github.com/zbg-pro/dbx-redis/internal/codec"
	"github.com/zbg-pro/dbx-redis/internal/topology"
)

// itAddr 是本地集成测试容器的地址（redis:7，无密码）。
const itAddr = "127.0.0.1:6399"

// TestMain 在每个集成测试前后清理 it-* 前缀的 key，避免残留污染断言。
func TestMain(m *testing.M) {
	if os.Getenv("REDIS_IT") == "" {
		os.Exit(m.Run())
	}
	client := redis.NewClient(&redis.Options{Addr: itAddr})
	cleanupITKeys(context.Background(), client)
	code := m.Run()
	cleanupITKeys(context.Background(), client)
	_ = client.Close()
	os.Exit(code)
}

func cleanupITKeys(ctx context.Context, client *redis.Client) {
	var cursor uint64
	for {
		keys, next, err := client.Scan(ctx, cursor, "it-*", 500).Result()
		if err != nil {
			return
		}
		if len(keys) > 0 {
			_ = client.Del(ctx, keys...).Err()
		}
		cursor = next
		if cursor == 0 {
			return
		}
	}
}

func itClient(t *testing.T) *redis.Client {
	t.Helper()
	if os.Getenv("REDIS_IT") == "" {
		t.Skip("未设置 REDIS_IT=1，跳过集成测试")
	}
	client := redis.NewClient(&redis.Options{Addr: itAddr})
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("连接 %s 失败：%v", itAddr, err)
	}
	return client
}

// itKey 返回带 it- 前缀的测试 key，并在测试结束时删除。
func itKey(t *testing.T, client *redis.Client, name string) string {
	t.Helper()
	key := "it-" + name
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
	return key
}

func asDecoded(t *testing.T, v any) codec.Decoded {
	t.Helper()
	d, ok := v.(codec.Decoded)
	if !ok {
		t.Fatalf("value 类型 = %T，want codec.Decoded", v)
	}
	return d
}

func asText(t *testing.T, d codec.Decoded) string {
	t.Helper()
	if d.Text == nil {
		t.Fatalf("Text = nil，want 文本；encoding=%s hex=%v", d.Encoding, d.Hex)
	}
	return *d.Text
}

func asMeta(t *testing.T, v any) map[string]any {
	t.Helper()
	meta, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("meta 类型 = %T，want map[string]any", v)
	}
	return meta
}

func TestIntegrationGetMetaTypesAndTTL(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()

	strKey := itKey(t, client, "meta-str")
	if err := client.Set(ctx, strKey, "v", 600*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	hashKey := itKey(t, client, "meta-hash")
	if err := client.HSet(ctx, hashKey, "f", "1").Err(); err != nil {
		t.Fatal(err)
	}
	listKey := itKey(t, client, "meta-list")
	if err := client.RPush(ctx, listKey, "a").Err(); err != nil {
		t.Fatal(err)
	}
	setKey := itKey(t, client, "meta-set")
	if err := client.SAdd(ctx, setKey, "m").Err(); err != nil {
		t.Fatal(err)
	}
	zsetKey := itKey(t, client, "meta-zset")
	if err := client.ZAdd(ctx, zsetKey, redis.Z{Score: 1, Member: "m"}).Err(); err != nil {
		t.Fatal(err)
	}

	cases := map[string]string{
		strKey:  "string",
		hashKey: "hash",
		listKey: "list",
		setKey:  "set",
		zsetKey: "zset",
	}
	for key, wantType := range cases {
		meta, err := GetMeta(ctx, client, key, nil)
		if err != nil {
			t.Fatalf("GetMeta(%s) error = %v", key, err)
		}
		if got := meta["exists"]; got != true {
			t.Fatalf("GetMeta(%s).exists = %v, want true", key, got)
		}
		if got := meta["type"]; got != wantType {
			t.Fatalf("GetMeta(%s).type = %v, want %s", key, got, wantType)
		}
		if _, ok := meta["slot"]; ok {
			t.Fatalf("无拓扑时不应带 slot：%v", meta)
		}
		if _, ok := meta["ownerNode"]; ok {
			t.Fatalf("无拓扑时不应带 ownerNode：%v", meta)
		}
	}

	meta, err := GetMeta(ctx, client, strKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	ttl, ok := meta["ttl"].(int64)
	if !ok {
		t.Fatalf("ttl 类型 = %T，want int64", meta["ttl"])
	}
	if ttl <= 0 || ttl > 600 {
		t.Fatalf("ttl = %d，want (0, 600]", ttl)
	}

	missingKey := itKey(t, client, "meta-missing")
	missing, err := GetMeta(ctx, client, missingKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 1 || missing["exists"] != false {
		t.Fatalf("不存在的 key meta = %v，want {exists:false}", missing)
	}
}

func TestIntegrationGetMetaTopology(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "meta-topo")
	if err := client.Set(ctx, key, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}

	ranges := []topology.SlotRange{{
		Start:  0,
		End:    16383,
		Master: topology.Node{Host: "10.0.0.9", Port: 7001, ID: "id9"},
	}}
	meta, err := GetMeta(ctx, client, key, ranges)
	if err != nil {
		t.Fatal(err)
	}
	slot, ok := meta["slot"].(int)
	if !ok {
		t.Fatalf("slot 类型 = %T，want int", meta["slot"])
	}
	if want := topology.KeySlot(key); slot != want {
		t.Fatalf("slot = %d，want %d", slot, want)
	}
	owner, ok := meta["ownerNode"].(*topology.Node)
	if !ok || owner == nil {
		t.Fatalf("ownerNode = %v，want *topology.Node", meta["ownerNode"])
	}
	if owner.Host != "10.0.0.9" || owner.Port != 7001 || owner.ID != "id9" {
		t.Fatalf("ownerNode = %+v，want 10.0.0.9:7001 id9", *owner)
	}

	// 无过期时间的 key，Redis 返回 -1。
	ttl, ok := meta["ttl"].(int64)
	if !ok || ttl != -1 {
		t.Fatalf("ttl = %v，want -1", meta["ttl"])
	}
}

func TestIntegrationReadStringUTF8(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "str")
	const raw = "净流入 +12.5"
	if err := client.Set(ctx, key, raw, 0).Err(); err != nil {
		t.Fatal(err)
	}

	r, err := ReadKey(ctx, client, key, ReadOptions{})
	if err != nil {
		t.Fatalf("ReadKey error = %v", err)
	}
	if r["exists"] != true {
		t.Fatalf("exists = %v，want true", r["exists"])
	}
	if r["type"] != "string" {
		t.Fatalf("type = %v，want string", r["type"])
	}
	if got, ok := r["length"].(int64); !ok || got != int64(len(raw)) {
		t.Fatalf("length = %v，want %d", r["length"], len(raw))
	}
	d := asDecoded(t, r["value"])
	if d.Encoding != "utf8" {
		t.Fatalf("encoding = %q，want utf8", d.Encoding)
	}
	if got := asText(t, d); got != raw {
		t.Fatalf("text = %q，want %q", got, raw)
	}
	if !d.Editable || d.Truncated {
		t.Fatalf("editable=%v truncated=%v，want editable 且未截断", d.Editable, d.Truncated)
	}
	if d.Hex != nil {
		t.Fatalf("hex = %v，want nil", *d.Hex)
	}

	meta := asMeta(t, r["meta"])
	if meta["type"] != "string" {
		t.Fatalf("meta.type = %v，want string", meta["type"])
	}
	if meta["ttl"] != int64(-1) {
		t.Fatalf("meta.ttl = %v，want -1", meta["ttl"])
	}

	// 前端直接消费 JSON：文本值的 hex 必须是 null，编码字段必须存在。
	blob, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("JSON 序列化失败：%v", err)
	}
	var wire map[string]any
	if err := json.Unmarshal(blob, &wire); err != nil {
		t.Fatalf("JSON 反序列化失败：%v", err)
	}
	value, ok := wire["value"].(map[string]any)
	if !ok {
		t.Fatalf("JSON value 类型 = %T，want object", wire["value"])
	}
	if value["encoding"] != "utf8" || value["hex"] != nil || value["text"] != raw {
		t.Fatalf("JSON value = %v，want encoding=utf8 hex=null text=%q", value, raw)
	}
	if value["editable"] != true || value["truncated"] != false {
		t.Fatalf("JSON editable/truncated = %v/%v，want true/false", value["editable"], value["truncated"])
	}
}

func TestIntegrationReadStringTruncated(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "big")
	raw := strings.Repeat("x", 100*1024)
	if err := client.Set(ctx, key, raw, 0).Err(); err != nil {
		t.Fatal(err)
	}

	r, err := ReadKey(ctx, client, key, ReadOptions{})
	if err != nil {
		t.Fatalf("ReadKey error = %v", err)
	}
	if got, ok := r["length"].(int64); !ok || got != int64(len(raw)) {
		t.Fatalf("length = %v，want %d", r["length"], len(raw))
	}
	d := asDecoded(t, r["value"])
	if !d.Truncated {
		t.Fatal("truncated = false，want true")
	}
	if d.Editable {
		t.Fatal("editable = true，want false（截断后不可编辑）")
	}
	text := asText(t, d)
	if len(text) != codec.DefaultMaxBytes {
		t.Fatalf("text 长度 = %d，want %d", len(text), codec.DefaultMaxBytes)
	}
	if text != raw[:codec.DefaultMaxBytes] {
		t.Fatal("截断内容不是原值前 64KB")
	}
}

func TestIntegrationReadStringTruncatedUTF8(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "big-cjk")
	// 40000 个 3 字节汉字 = 120000 字节：64KB 边界落在字符中间，
	// 截断必须回退到字符边界，否则整值会被 DecodeString 判成 hex。
	raw := strings.Repeat("中", 40000)
	if err := client.Set(ctx, key, raw, 0).Err(); err != nil {
		t.Fatal(err)
	}

	r, err := ReadKey(ctx, client, key, ReadOptions{})
	if err != nil {
		t.Fatalf("ReadKey error = %v", err)
	}
	if got, ok := r["length"].(int64); !ok || got != int64(len(raw)) {
		t.Fatalf("length = %v，want %d", r["length"], len(raw))
	}
	d := asDecoded(t, r["value"])
	if d.Encoding != "utf8" {
		t.Fatalf("encoding = %q，want utf8（截断不能把多字节字符切成半截）", d.Encoding)
	}
	if !d.Truncated {
		t.Fatal("truncated = false，want true")
	}
	if d.Editable {
		t.Fatal("editable = true，want false（截断后不可编辑）")
	}
	text := asText(t, d)
	if !utf8.ValidString(text) {
		t.Fatal("截断结果不是合法 UTF-8")
	}
	if len(text) > codec.DefaultMaxBytes {
		t.Fatalf("text 长度 = %d，超过 %d", len(text), codec.DefaultMaxBytes)
	}
	// 3 字节字符，截断点必须落在字符边界上。
	if len(text)%3 != 0 {
		t.Fatalf("截断点不在字符边界：长度 %d", len(text))
	}
	if text != strings.Repeat("中", len(text)/3) {
		t.Fatal("截断结果不是原值的前缀")
	}
	if strings.ContainsRune(text, utf8.RuneError) {
		t.Fatal("截断结果含替换字符，说明切坏了 UTF-8")
	}
	// 只允许为了对齐字符边界回退不足一个 4 字节字符。
	if len(text) < codec.DefaultMaxBytes-3 {
		t.Fatalf("text 长度 = %d，回退过多（应尽量接近 %d）", len(text), codec.DefaultMaxBytes)
	}
}

func TestIntegrationReadStringBinary(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "bin")
	if err := client.Set(ctx, key, string([]byte{0x0a, 0xff, 0x01}), 0).Err(); err != nil {
		t.Fatal(err)
	}

	r, err := ReadKey(ctx, client, key, ReadOptions{})
	if err != nil {
		t.Fatalf("ReadKey error = %v", err)
	}
	d := asDecoded(t, r["value"])
	if d.Encoding != "hex" {
		t.Fatalf("encoding = %q，want hex", d.Encoding)
	}
	if d.Hex == nil || *d.Hex != "0aff01" {
		t.Fatalf("hex = %v，want 0aff01", d.Hex)
	}
	if d.Text != nil {
		t.Fatalf("text = %q，want nil", *d.Text)
	}
	if d.Editable {
		t.Fatal("editable = true，want false（二进制只读）")
	}
	if d.Truncated {
		t.Fatal("truncated = true，want false")
	}
}

func TestIntegrationReadHashPagination(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "hash")
	entries := make(map[string]any, 200)
	for i := 0; i < 200; i++ {
		// 80B 长值超过 hash-max-listpack-value(64B)，强制 hashtable 编码，
		// 才能验证真实游标分页而不是一次性返回整个 listpack。
		entries[fmt.Sprintf("f%d", i)] = fmt.Sprintf("v%d-%s", i, strings.Repeat("x", 80))
	}
	if err := client.HSet(ctx, key, entries).Err(); err != nil {
		t.Fatal(err)
	}
	if enc, err := client.ObjectEncoding(ctx, key).Result(); err != nil || enc != "hashtable" {
		t.Fatalf("encoding = %q err=%v，want hashtable（测试前置条件不成立）", enc, err)
	}

	seen := make(map[string]bool, 200)
	var cursor uint64
	pages := 0
	for {
		r, err := ReadKey(ctx, client, key, ReadOptions{Cursor: cursor, Count: 20})
		if err != nil {
			t.Fatalf("ReadKey error = %v", err)
		}
		if r["type"] != "hash" {
			t.Fatalf("type = %v，want hash", r["type"])
		}
		items, ok := r["items"].([]hashItem)
		if !ok {
			t.Fatalf("items 类型 = %T，want []hashItem", r["items"])
		}
		for _, item := range items {
			field := asText(t, item.Field)
			if seen[field] {
				t.Fatalf("字段 %s 在翻页中重复", field)
			}
			seen[field] = true
			var idx int
			if _, err := fmt.Sscanf(field, "f%d", &idx); err != nil {
				t.Fatalf("字段名异常 %q：%v", field, err)
			}
			want := fmt.Sprintf("v%d-%s", idx, strings.Repeat("x", 80))
			if got := asText(t, item.Value); got != want {
				t.Fatalf("字段 %s 的值 = %q，want %q", field, got, want)
			}
		}

		cursorText, ok := r["cursor"].(string)
		if !ok {
			t.Fatalf("cursor 类型 = %T，want string", r["cursor"])
		}
		pages++
		if cursorText == "0" {
			break
		}
		cursor, err = strconv.ParseUint(cursorText, 10, 64)
		if err != nil {
			t.Fatalf("cursor %q 无法解析：%v", cursorText, err)
		}
		if pages > 20 {
			t.Fatal("翻页次数过多，游标未推进")
		}
	}
	if len(seen) != 200 {
		t.Fatalf("翻完共 %d 个字段，want 200", len(seen))
	}
	if pages < 2 {
		t.Fatalf("pages = %d，want >= 2（应发生真实分页）", pages)
	}
}

func TestIntegrationReadListRange(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "list")
	values := make([]any, 0, 10)
	for i := 0; i < 10; i++ {
		values = append(values, fmt.Sprintf("e%d", i))
	}
	if err := client.RPush(ctx, key, values...).Err(); err != nil {
		t.Fatal(err)
	}

	page := func(start, end int) map[string]any {
		t.Helper()
		r, err := ReadKey(ctx, client, key, ReadOptions{Start: &start, End: &end})
		if err != nil {
			t.Fatalf("ReadKey(%d,%d) error = %v", start, end, err)
		}
		return r
	}

	first := page(0, 4)
	if first["type"] != "list" {
		t.Fatalf("type = %v，want list", first["type"])
	}
	if first["start"] != 0 || first["end"] != 4 {
		t.Fatalf("start/end = %v/%v，want 0/4", first["start"], first["end"])
	}
	if first["cursor"] != nil {
		t.Fatalf("list cursor = %v，want nil", first["cursor"])
	}
	blob, err := json.Marshal(first)
	if err != nil {
		t.Fatalf("JSON 序列化失败：%v", err)
	}
	if !strings.Contains(string(blob), `"cursor":null`) {
		t.Fatalf("list 的 JSON 应包含 \"cursor\":null：%s", blob)
	}
	if !strings.Contains(string(blob), `"index":0`) {
		t.Fatalf("list 的 JSON 应包含 \"index\":0：%s", blob)
	}
	items, ok := first["items"].([]listItem)
	if !ok {
		t.Fatalf("items 类型 = %T，want []listItem", first["items"])
	}
	if len(items) != 5 {
		t.Fatalf("items 长度 = %d，want 5", len(items))
	}
	for i, item := range items {
		if item.Index != i {
			t.Fatalf("items[%d].index = %d，want %d", i, item.Index, i)
		}
		if got, want := asText(t, item.Value), fmt.Sprintf("e%d", i); got != want {
			t.Fatalf("items[%d].value.text = %q，want %q", i, got, want)
		}
	}

	second := page(5, 9)
	secondItems := second["items"].([]listItem)
	if len(secondItems) != 5 {
		t.Fatalf("第二页长度 = %d，want 5", len(secondItems))
	}
	if secondItems[0].Index != 5 || secondItems[4].Index != 9 {
		t.Fatalf("第二页下标 = %d..%d，want 5..9", secondItems[0].Index, secondItems[4].Index)
	}
	if got := asText(t, secondItems[4].Value); got != "e9" {
		t.Fatalf("第二页末尾 = %q，want e9", got)
	}

	// 只给 start 时按 count 推算 end。
	start := 5
	r, err := ReadKey(ctx, client, key, ReadOptions{Start: &start, Count: 3})
	if err != nil {
		t.Fatal(err)
	}
	if r["start"] != 5 || r["end"] != 7 {
		t.Fatalf("start/count 推得的 end = %v/%v，want 5/7", r["start"], r["end"])
	}
	if got := len(r["items"].([]listItem)); got != 3 {
		t.Fatalf("items 长度 = %d，want 3", got)
	}

	// 默认区间：0..49，本 key 只有 10 个元素。
	all, err := ReadKey(ctx, client, key, ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if all["start"] != 0 || all["end"] != 49 {
		t.Fatalf("默认区间 = %v/%v，want 0/49", all["start"], all["end"])
	}
	if got := len(all["items"].([]listItem)); got != 10 {
		t.Fatalf("默认 items 长度 = %d，want 10", got)
	}
}

func TestIntegrationReadSetMembers(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "set")
	if err := client.SAdd(ctx, key, "m1", "m2").Err(); err != nil {
		t.Fatal(err)
	}

	r, err := ReadKey(ctx, client, key, ReadOptions{})
	if err != nil {
		t.Fatalf("ReadKey error = %v", err)
	}
	if r["type"] != "set" {
		t.Fatalf("type = %v，want set", r["type"])
	}
	items, ok := r["items"].([]codec.Decoded)
	if !ok {
		t.Fatalf("items 类型 = %T，want []codec.Decoded", r["items"])
	}
	got := make([]string, 0, len(items))
	for _, item := range items {
		got = append(got, asText(t, item))
	}
	sort.Strings(got)
	if fmt.Sprint(got) != "[m1 m2]" {
		t.Fatalf("members = %v，want [m1 m2]", got)
	}
	if r["cursor"] != "0" {
		t.Fatalf("cursor = %v，want \"0\"", r["cursor"])
	}
}

func TestIntegrationReadZsetScores(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "zset")
	if err := client.ZAdd(ctx, key,
		redis.Z{Score: 1.5, Member: "a"},
		redis.Z{Score: 2.5, Member: "b"},
	).Err(); err != nil {
		t.Fatal(err)
	}

	scores := make(map[string]float64)
	var cursor uint64
	pages := 0
	for {
		r, err := ReadKey(ctx, client, key, ReadOptions{Cursor: cursor})
		if err != nil {
			t.Fatalf("ReadKey error = %v", err)
		}
		if r["type"] != "zset" {
			t.Fatalf("type = %v，want zset", r["type"])
		}
		items, ok := r["items"].([]zsetItem)
		if !ok {
			t.Fatalf("items 类型 = %T，want []zsetItem", r["items"])
		}
		for _, item := range items {
			scores[asText(t, item.Member)] = item.Score
		}
		cursorText, ok := r["cursor"].(string)
		if !ok {
			t.Fatalf("cursor 类型 = %T，want string", r["cursor"])
		}
		pages++
		if cursorText == "0" {
			break
		}
		cursor, err = strconv.ParseUint(cursorText, 10, 64)
		if err != nil {
			t.Fatalf("cursor %q 无法解析：%v", cursorText, err)
		}
		if pages > 10 {
			t.Fatal("翻页次数过多，游标未推进")
		}
	}
	if len(scores) != 2 || scores["a"] != 1.5 || scores["b"] != 2.5 {
		t.Fatalf("scores = %v，want a=1.5 b=2.5", scores)
	}
}

func TestIntegrationReadMissingKey(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "not-exist")

	r, err := ReadKey(ctx, client, key, ReadOptions{})
	if err != nil {
		t.Fatalf("ReadKey error = %v", err)
	}
	if len(r) != 1 || r["exists"] != false {
		t.Fatalf("ReadKey(不存在) = %v，want {exists:false}", r)
	}
}

func TestIntegrationReadUnsupportedType(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "stream")
	if err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: key,
		Values: map[string]any{"f": "v"},
	}).Err(); err != nil {
		t.Fatal(err)
	}

	_, err := ReadKey(ctx, client, key, ReadOptions{})
	if !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("ReadKey(stream) error = %v，want ErrUnsupportedType", err)
	}
	if !strings.Contains(err.Error(), "stream") {
		t.Fatalf("错误信息应包含类型名：%v", err)
	}
}
