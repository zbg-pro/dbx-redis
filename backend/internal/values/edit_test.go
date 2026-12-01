package values

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/zbg-pro/dbx-redis/internal/audit"
	"github.com/zbg-pro/dbx-redis/internal/codec"
	"github.com/zbg-pro/dbx-redis/internal/config"
	"github.com/zbg-pro/dbx-redis/internal/topology"
)

func strPtr(s string) *string { return &s }

func intPtr(i int) *int { return &i }

func floatPtr(f float64) *float64 { return &f }

func int64Ptr(i int64) *int64 { return &i }

func boolPtr(b bool) *bool { return &b }

// itAudit 返回写入临时目录的 audit Writer 及其文件路径。
func itAudit(t *testing.T) (*audit.Writer, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "audit.log")
	return audit.NewWriter(path), path
}

// auditRows 读取审计文件并逐行解析。
func auditRows(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取审计文件失败：%v", err)
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil
	}
	lines := strings.Split(trimmed, "\n")
	rows := make([]map[string]any, 0, len(lines))
	for i, line := range lines {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("审计第 %d 行不是合法 JSON：%v", i+1, err)
		}
		rows = append(rows, row)
	}
	return rows
}

// mustOldValue 取出结果里的 oldValue 并断言是对象。
func mustOldValue(t *testing.T, result map[string]any) map[string]any {
	t.Helper()
	old, ok := result["oldValue"].(map[string]any)
	if !ok {
		t.Fatalf("oldValue 类型 = %T，want map[string]any", result["oldValue"])
	}
	return old
}

// mustSnapshot 取出 oldValue.value 并断言是 codec.Decoded。
func mustSnapshot(t *testing.T, old map[string]any) codec.Decoded {
	t.Helper()
	d, ok := old["value"].(codec.Decoded)
	if !ok {
		t.Fatalf("oldValue.value 类型 = %T，want codec.Decoded", old["value"])
	}
	return d
}

func mustOK(t *testing.T, result map[string]any, err error) map[string]any {
	t.Helper()
	if err != nil {
		t.Fatalf("ApplyEdit 失败：%v", err)
	}
	if ok, _ := result["ok"].(bool); !ok {
		t.Fatalf("ok = %v，want true", result["ok"])
	}
	return result
}

// differentSlotKeys 返回两个必然落在不同槽位的 key，并把它们注册进清理。
func differentSlotKeys(t *testing.T, client *redis.Client, prefix string) (string, string) {
	t.Helper()
	a := prefix + "-a"
	for i := 0; i < 200; i++ {
		b := fmt.Sprintf("%s-b%d", prefix, i)
		if topology.KeySlot(a) != topology.KeySlot(b) {
			t.Cleanup(func() { _ = client.Del(context.Background(), a, b).Err() })
			return a, b
		}
	}
	t.Fatalf("找不到与 %s 不同槽的 key", a)
	return "", ""
}

func TestIntegrationApplyEditSetStringWithAudit(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-str")
	if err := client.Set(ctx, key, "old", 0).Err(); err != nil {
		t.Fatal(err)
	}

	writer, path := itAudit(t)
	opts := EditOptions{
		Connection: config.Connection{ID: "c1", Name: "本地"},
		Audit:      writer,
	}
	result, err := ApplyEdit(ctx, client, key, Edit{Op: "setString", Value: strPtr("new")}, opts)
	mustOK(t, result, err)

	old := mustOldValue(t, result)
	if old["type"] != "string" {
		t.Fatalf("oldValue.type = %v，want string", old["type"])
	}
	snapshot := mustSnapshot(t, old)
	if snapshot.Text == nil || *snapshot.Text != "old" {
		t.Fatalf("oldValue.value = %+v，want 文本 old", snapshot)
	}

	if got, err := client.Get(ctx, key).Result(); err != nil || got != "new" {
		t.Fatalf("GET = %q, %v，want new", got, err)
	}

	rows := auditRows(t, path)
	if len(rows) != 1 {
		t.Fatalf("审计行数 = %d，want 1", len(rows))
	}
	row := rows[0]
	if row["command"] != "setString" || row["key"] != key {
		t.Fatalf("审计行 = %v，want command=setString key=%s", row, key)
	}
	if row["connId"] != "c1" || row["connName"] != "本地" {
		t.Fatalf("审计连接信息 = %v/%v", row["connId"], row["connName"])
	}
	if _, ok := row["time"].(string); !ok {
		t.Fatalf("审计行缺少 time：%v", row)
	}
}

func TestIntegrationApplyEditAuditAppendsPerOperation(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-audit-rows")

	writer, path := itAudit(t)
	opts := EditOptions{Audit: writer}
	for i, value := range []string{"a", "b", "c"} {
		if _, err := ApplyEdit(ctx, client, key, Edit{Op: "setString", Value: strPtr(value)}, opts); err != nil {
			t.Fatalf("第 %d 次写入失败：%v", i+1, err)
		}
	}
	if rows := auditRows(t, path); len(rows) != 3 {
		t.Fatalf("审计行数 = %d，want 3", len(rows))
	}
}

func TestIntegrationApplyEditHashOps(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-hash")

	if _, err := ApplyEdit(ctx, client, key, Edit{Op: "hset", Field: strPtr("f1"), Value: strPtr("v1")}, EditOptions{}); err != nil {
		t.Fatalf("hset 失败：%v", err)
	}
	if got, err := client.HGet(ctx, key, "f1").Result(); err != nil || got != "v1" {
		t.Fatalf("HGET = %q, %v，want v1", got, err)
	}

	result, err := ApplyEdit(ctx, client, key, Edit{Op: "hdel", Field: strPtr("f1")}, EditOptions{})
	mustOK(t, result, err)
	old := mustOldValue(t, result)
	if old["field"] != "f1" {
		t.Fatalf("oldValue.field = %v，want f1", old["field"])
	}
	if snapshot := mustSnapshot(t, old); snapshot.Text == nil || *snapshot.Text != "v1" {
		t.Fatalf("oldValue.value = %+v，want v1", snapshot)
	}
	if got, err := client.HExists(ctx, key, "f1").Result(); err != nil || got {
		t.Fatalf("HEXISTS = %v, %v，want false", got, err)
	}
}

func TestIntegrationApplyEditListOps(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-list")
	if err := client.RPush(ctx, key, "a", "b").Err(); err != nil {
		t.Fatal(err)
	}

	result, err := ApplyEdit(ctx, client, key, Edit{Op: "lset", Index: intPtr(0), Value: strPtr("A")}, EditOptions{})
	mustOK(t, result, err)
	old := mustOldValue(t, result)
	if old["index"] != 0 {
		t.Fatalf("oldValue.index = %v，want 0", old["index"])
	}
	if snapshot := mustSnapshot(t, old); snapshot.Text == nil || *snapshot.Text != "a" {
		t.Fatalf("oldValue.value = %+v，want a", snapshot)
	}

	if _, err := ApplyEdit(ctx, client, key, Edit{Op: "lpush", Value: strPtr("head")}, EditOptions{}); err != nil {
		t.Fatalf("lpush 失败：%v", err)
	}
	if _, err := ApplyEdit(ctx, client, key, Edit{Op: "rpush", Value: strPtr("tail")}, EditOptions{}); err != nil {
		t.Fatalf("rpush 失败：%v", err)
	}
	if _, err := ApplyEdit(ctx, client, key, Edit{Op: "lrem", Value: strPtr("A"), Count: intPtr(0)}, EditOptions{}); err != nil {
		t.Fatalf("lrem 失败：%v", err)
	}

	got, err := client.LRange(ctx, key, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"head", "b", "tail"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("list = %v，want %v", got, want)
	}
}

func TestIntegrationApplyEditSetAndZsetOps(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()

	setKey := itKey(t, client, "edit-set")
	if _, err := ApplyEdit(ctx, client, setKey, Edit{Op: "sadd", Member: strPtr("m1")}, EditOptions{}); err != nil {
		t.Fatalf("sadd 失败：%v", err)
	}
	if ok, err := client.SIsMember(ctx, setKey, "m1").Result(); err != nil || !ok {
		t.Fatalf("SISMEMBER = %v, %v，want true", ok, err)
	}
	result, err := ApplyEdit(ctx, client, setKey, Edit{Op: "srem", Member: strPtr("m1")}, EditOptions{})
	mustOK(t, result, err)
	if old := mustOldValue(t, result); old["member"] != "m1" {
		t.Fatalf("oldValue.member = %v，want m1", old["member"])
	}
	if ok, err := client.SIsMember(ctx, setKey, "m1").Result(); err != nil || ok {
		t.Fatalf("删除后 SISMEMBER = %v, %v，want false", ok, err)
	}

	zsetKey := itKey(t, client, "edit-zset")
	if _, err := ApplyEdit(ctx, client, zsetKey, Edit{Op: "zadd", Member: strPtr("m1"), Score: floatPtr(1)}, EditOptions{}); err != nil {
		t.Fatalf("zadd 失败：%v", err)
	}
	result, err = ApplyEdit(ctx, client, zsetKey, Edit{Op: "zadd", Member: strPtr("m1"), Score: floatPtr(9)}, EditOptions{})
	mustOK(t, result, err)
	zold := mustOldValue(t, result)
	if zold["member"] != "m1" {
		t.Fatalf("oldValue.member = %v，want m1", zold["member"])
	}
	if score, ok := zold["score"].(float64); !ok || score != 1 {
		t.Fatalf("oldValue.score = %v，want 1", zold["score"])
	}
	if score, err := client.ZScore(ctx, zsetKey, "m1").Result(); err != nil || score != 9 {
		t.Fatalf("ZSCORE = %v, %v，want 9", score, err)
	}
	if _, err := ApplyEdit(ctx, client, zsetKey, Edit{Op: "zrem", Member: strPtr("m1")}, EditOptions{}); err != nil {
		t.Fatalf("zrem 失败：%v", err)
	}
	if _, err := client.ZScore(ctx, zsetKey, "m1").Result(); err != redis.Nil {
		t.Fatalf("zrem 后 ZSCORE 错误 = %v，want redis.Nil", err)
	}
}

func TestIntegrationApplyEditTTLAndUnlink(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()

	ttlKey := itKey(t, client, "edit-ttl")
	if err := client.Set(ctx, ttlKey, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	result, err := ApplyEdit(ctx, client, ttlKey, Edit{Op: "expire", Seconds: int64Ptr(600)}, EditOptions{})
	mustOK(t, result, err)
	if ttl, ok := mustOldValue(t, result)["ttl"].(int64); !ok || ttl != -1 {
		t.Fatalf("expire 前 oldValue.ttl = %v，want -1", mustOldValue(t, result)["ttl"])
	}
	if ttl, err := client.TTL(ctx, ttlKey).Result(); err != nil || ttl <= 0 {
		t.Fatalf("TTL = %v, %v，want > 0", ttl, err)
	}

	result, err = ApplyEdit(ctx, client, ttlKey, Edit{Op: "persist"}, EditOptions{})
	mustOK(t, result, err)
	if ttl, ok := mustOldValue(t, result)["ttl"].(int64); !ok || ttl <= 0 {
		t.Fatalf("persist 前 oldValue.ttl = %v，want > 0", mustOldValue(t, result)["ttl"])
	}
	if ttl, err := client.TTL(ctx, ttlKey).Result(); err != nil || int64(ttl) != -1 {
		t.Fatalf("persist 后 TTL = %v, %v，want -1", ttl, err)
	}

	delKey := itKey(t, client, "edit-unlink")
	if err := client.Set(ctx, delKey, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyEdit(ctx, client, delKey, Edit{Op: "unlink"}, EditOptions{}); err != nil {
		t.Fatalf("unlink 失败：%v", err)
	}
	if n, err := client.Exists(ctx, delKey).Result(); err != nil || n != 0 {
		t.Fatalf("EXISTS = %d, %v，want 0", n, err)
	}
}

func TestIntegrationApplyEditRenameSingleAndCrossSlot(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()

	oldKey := itKey(t, client, "edit-rename-old")
	newKey := itKey(t, client, "edit-rename-new")
	if err := client.Set(ctx, oldKey, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	result, err := ApplyEdit(ctx, client, oldKey, Edit{Op: "rename", NewKey: strPtr(newKey)}, EditOptions{
		Connection: config.Connection{Cluster: false},
	})
	mustOK(t, result, err)
	if old := mustOldValue(t, result); old["newExists"] != false {
		t.Fatalf("oldValue.newExists = %v，want false", old["newExists"])
	}
	if n, _ := client.Exists(ctx, oldKey).Result(); n != 0 {
		t.Fatalf("rename 后旧 key 仍存在")
	}
	if got, err := client.Get(ctx, newKey).Result(); err != nil || got != "v" {
		t.Fatalf("rename 后新 key = %q, %v，want v", got, err)
	}

	crossA, crossB := differentSlotKeys(t, client, "it-edit-cross")
	if topology.KeySlot(crossA) == topology.KeySlot(crossB) {
		t.Fatalf("测试前提不成立：%s 与 %s 同槽", crossA, crossB)
	}
	if err := client.Set(ctx, crossA, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	_, err = ApplyEdit(ctx, client, crossA, Edit{Op: "rename", NewKey: &crossB}, EditOptions{
		Connection: config.Connection{Cluster: true},
	})
	if err == nil || !strings.Contains(err.Error(), "跨槽") {
		t.Fatalf("跨槽 rename 错误 = %v，want 含「跨槽」", err)
	}
	if got, err := client.Get(ctx, crossA).Result(); err != nil || got != "v" {
		t.Fatalf("被拒绝后原值 = %q, %v，want v", got, err)
	}
}

func TestIntegrationApplyEditCreateAllTypes(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()

	strKey := itKey(t, client, "edit-create-str")
	if _, err := ApplyEdit(ctx, client, strKey, Edit{Op: "create", Type: strPtr("string"), Value: strPtr("v")}, EditOptions{}); err != nil {
		t.Fatalf("create string 失败：%v", err)
	}
	if got, err := client.Get(ctx, strKey).Result(); err != nil || got != "v" {
		t.Fatalf("create string GET = %q, %v，want v", got, err)
	}

	hashKey := itKey(t, client, "edit-create-hash")
	if _, err := ApplyEdit(ctx, client, hashKey, Edit{Op: "create", Type: strPtr("hash"), Field: strPtr("f"), Value: strPtr("1")}, EditOptions{}); err != nil {
		t.Fatalf("create hash 失败：%v", err)
	}
	if got, err := client.HGet(ctx, hashKey, "f").Result(); err != nil || got != "1" {
		t.Fatalf("create hash HGET = %q, %v，want 1", got, err)
	}

	listKey := itKey(t, client, "edit-create-list")
	if _, err := ApplyEdit(ctx, client, listKey, Edit{Op: "create", Type: strPtr("list"), Value: strPtr("e")}, EditOptions{}); err != nil {
		t.Fatalf("create list 失败：%v", err)
	}
	if got, err := client.LRange(ctx, listKey, 0, -1).Result(); err != nil || strings.Join(got, ",") != "e" {
		t.Fatalf("create list LRANGE = %v, %v，want [e]", got, err)
	}

	setKey := itKey(t, client, "edit-create-set")
	if _, err := ApplyEdit(ctx, client, setKey, Edit{Op: "create", Type: strPtr("set"), Member: strPtr("m1")}, EditOptions{}); err != nil {
		t.Fatalf("create set 失败：%v", err)
	}
	if ok, err := client.SIsMember(ctx, setKey, "m1").Result(); err != nil || !ok {
		t.Fatalf("create set SISMEMBER = %v, %v，want true", ok, err)
	}

	zsetKey := itKey(t, client, "edit-create-zset")
	if _, err := ApplyEdit(ctx, client, zsetKey, Edit{Op: "create", Type: strPtr("zset"), Member: strPtr("m1"), Score: floatPtr(2)}, EditOptions{}); err != nil {
		t.Fatalf("create zset 失败：%v", err)
	}
	if score, err := client.ZScore(ctx, zsetKey, "m1").Result(); err != nil || score != 2 {
		t.Fatalf("create zset ZSCORE = %v, %v，want 2", score, err)
	}
}

func TestIntegrationApplyEditCreateOnExistingCollections(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()

	// 已有 hash 上 create hash：类型匹配，纯追加，确认后应成功且保留原字段。
	hashKey := itKey(t, client, "edit-create-existing-hash")
	if err := client.HSet(ctx, hashKey, "f0", "v0").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyEdit(ctx, client, hashKey, Edit{Op: "create", Type: strPtr("hash"), Field: strPtr("f1"), Value: strPtr("v1"), ConfirmOverwriteExisting: boolPtr(true)}, EditOptions{}); err != nil {
		t.Fatalf("已有 hash 上 create hash 失败：%v", err)
	}
	if got, err := client.HGet(ctx, hashKey, "f0").Result(); err != nil || got != "v0" {
		t.Fatalf("原字段 f0 = %q, %v，want v0", got, err)
	}
	if got, err := client.HGet(ctx, hashKey, "f1").Result(); err != nil || got != "v1" {
		t.Fatalf("新字段 f1 = %q, %v，want v1", got, err)
	}

	// 已有 set 上 create set：追加成员，应成功且保留原成员。
	setKey := itKey(t, client, "edit-create-existing-set")
	if err := client.SAdd(ctx, setKey, "m0").Err(); err != nil {
		t.Fatal(err)
	}
	result, err := ApplyEdit(ctx, client, setKey, Edit{Op: "create", Type: strPtr("set"), Member: strPtr("m1"), ConfirmOverwriteExisting: boolPtr(true)}, EditOptions{})
	mustOK(t, result, err)
	if old := mustOldValue(t, result); old["member"] != "m1" {
		t.Fatalf("oldValue.member = %v，want m1", old["member"])
	}
	if ok, err := client.SIsMember(ctx, setKey, "m0").Result(); err != nil || !ok {
		t.Fatalf("原成员 m0 = %v, %v，want true", ok, err)
	}
	if ok, err := client.SIsMember(ctx, setKey, "m1").Result(); err != nil || !ok {
		t.Fatalf("新成员 m1 = %v, %v，want true", ok, err)
	}

	// 已有 list 上 create list：尾部追加，应成功且保留原元素。
	listKey := itKey(t, client, "edit-create-existing-list")
	if err := client.RPush(ctx, listKey, "e0").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyEdit(ctx, client, listKey, Edit{Op: "create", Type: strPtr("list"), Value: strPtr("e1"), ConfirmOverwriteExisting: boolPtr(true)}, EditOptions{}); err != nil {
		t.Fatalf("已有 list 上 create list 失败：%v", err)
	}
	if got, err := client.LRange(ctx, listKey, 0, -1).Result(); err != nil || strings.Join(got, ",") != "e0,e1" {
		t.Fatalf("list = %v, %v，want [e0 e1]", got, err)
	}

	// 已有 zset 上 create zset：追加成员并记录旧 score。
	zsetKey := itKey(t, client, "edit-create-existing-zset")
	if err := client.ZAdd(ctx, zsetKey, redis.Z{Score: 1, Member: "m0"}).Err(); err != nil {
		t.Fatal(err)
	}
	result, err = ApplyEdit(ctx, client, zsetKey, Edit{Op: "create", Type: strPtr("zset"), Member: strPtr("m1"), Score: floatPtr(2), ConfirmOverwriteExisting: boolPtr(true)}, EditOptions{})
	mustOK(t, result, err)
	if old := mustOldValue(t, result); old["member"] != "m1" {
		t.Fatalf("oldValue.member = %v，want m1", old["member"])
	}
	if score, err := client.ZScore(ctx, zsetKey, "m0").Result(); err != nil || score != 1 {
		t.Fatalf("原成员 score = %v, %v，want 1", score, err)
	}
	if score, err := client.ZScore(ctx, zsetKey, "m1").Result(); err != nil || score != 2 {
		t.Fatalf("新成员 score = %v, %v，want 2", score, err)
	}
}

func TestIntegrationApplyEditCreateStringSnapshotsOldValue(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-create-overwrite")
	if err := client.Set(ctx, key, "old-text", 0).Err(); err != nil {
		t.Fatal(err)
	}

	writer, path := itAudit(t)
	result, err := ApplyEdit(ctx, client, key, Edit{
		Op:                       "create",
		Type:                     strPtr("string"),
		Value:                    strPtr("new-text"),
		ConfirmOverwriteExisting: boolPtr(true),
	}, EditOptions{Audit: writer})
	mustOK(t, result, err)

	old := mustOldValue(t, result)
	if old["type"] != "string" {
		t.Fatalf("oldValue.type = %v，want string", old["type"])
	}
	if snapshot := mustSnapshot(t, old); snapshot.Text == nil || *snapshot.Text != "old-text" {
		t.Fatalf("oldValue.value = %+v，want 文本 old-text", snapshot)
	}

	rows := auditRows(t, path)
	if len(rows) != 1 {
		t.Fatalf("审计行数 = %d，want 1", len(rows))
	}
	auditOld, ok := rows[0]["oldValue"].(map[string]any)
	if !ok {
		t.Fatalf("审计 oldValue 类型 = %T", rows[0]["oldValue"])
	}
	auditValue, ok := auditOld["value"].(map[string]any)
	if !ok || auditValue["text"] != "old-text" {
		t.Fatalf("审计 oldValue.value = %v，want text=old-text", auditOld["value"])
	}
	if got, err := client.Get(ctx, key).Result(); err != nil || got != "new-text" {
		t.Fatalf("GET = %q, %v，want new-text", got, err)
	}
}

func TestIntegrationApplyEditRejectsBinaryTargets(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	binary := string([]byte{0x0a, 0xff})

	// string 覆盖
	strKey := itKey(t, client, "edit-bin-str")
	if err := client.Set(ctx, strKey, binary, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyEdit(ctx, client, strKey, Edit{Op: "setString", Value: strPtr("hello")}, EditOptions{}); err == nil || !strings.Contains(err.Error(), "二进制") {
		t.Fatalf("二进制 string 覆盖错误 = %v，want 含「二进制」", err)
	}
	if got, err := client.Get(ctx, strKey).Result(); err != nil || got != binary {
		t.Fatalf("被拒绝后 string 原值 = %q, %v，want 二进制原值", got, err)
	}
	if _, err := ApplyEdit(ctx, client, strKey, Edit{Op: "setString", Value: strPtr("hello"), ConfirmOverwriteBinary: boolPtr(true)}, EditOptions{}); err != nil {
		t.Fatalf("显式确认后覆盖失败：%v", err)
	}
	if got, err := client.Get(ctx, strKey).Result(); err != nil || got != "hello" {
		t.Fatalf("确认后 GET = %q, %v，want hello", got, err)
	}

	// hash 字段覆盖
	hashKey := itKey(t, client, "edit-bin-hash")
	if err := client.HSet(ctx, hashKey, "f", binary).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyEdit(ctx, client, hashKey, Edit{Op: "hset", Field: strPtr("f"), Value: strPtr("x")}, EditOptions{}); err == nil || !strings.Contains(err.Error(), "二进制") {
		t.Fatalf("二进制 hash 字段覆盖错误 = %v，want 含「二进制」", err)
	}
	if got, err := client.HGet(ctx, hashKey, "f").Result(); err != nil || got != binary {
		t.Fatalf("被拒绝后 hash 字段 = %q, %v，want 二进制原值", got, err)
	}

	// list 元素覆盖
	listKey := itKey(t, client, "edit-bin-list")
	if err := client.RPush(ctx, listKey, binary).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyEdit(ctx, client, listKey, Edit{Op: "lset", Index: intPtr(0), Value: strPtr("x")}, EditOptions{}); err == nil || !strings.Contains(err.Error(), "二进制") {
		t.Fatalf("二进制 list 元素覆盖错误 = %v，want 含「二进制」", err)
	}
	if got, err := client.LIndex(ctx, listKey, 0).Result(); err != nil || got != binary {
		t.Fatalf("被拒绝后 list 元素 = %q, %v，want 二进制原值", got, err)
	}
}

func TestIntegrationApplyEditRejectsBigStringTarget(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-big")
	big := strings.Repeat("x", 100*1024)
	if err := client.Set(ctx, key, big, 0).Err(); err != nil {
		t.Fatal(err)
	}

	if _, err := ApplyEdit(ctx, client, key, Edit{Op: "setString", Value: strPtr("short")}, EditOptions{}); err == nil || !strings.Contains(err.Error(), "64KB") {
		t.Fatalf("超长值覆盖错误 = %v，want 含「64KB」", err)
	}
	if length, err := client.StrLen(ctx, key).Result(); err != nil || length != int64(len(big)) {
		t.Fatalf("被拒绝后 STRLEN = %d, %v，want %d", length, err, len(big))
	}

	result, err := ApplyEdit(ctx, client, key, Edit{
		Op:                  "setString",
		Value:               strPtr("short"),
		ConfirmOverwriteBig: boolPtr(true),
	}, EditOptions{})
	mustOK(t, result, err)
	if got, err := client.Get(ctx, key).Result(); err != nil || got != "short" {
		t.Fatalf("确认后 GET = %q, %v，want short", got, err)
	}
}

func TestIntegrationApplyEditSnapshotTruncatesAt4KB(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-snapshot")
	if err := client.Set(ctx, key, strings.Repeat("y", 10000), 0).Err(); err != nil {
		t.Fatal(err)
	}

	result, err := ApplyEdit(ctx, client, key, Edit{
		Op:                  "setString",
		Value:               strPtr("z"),
		ConfirmOverwriteBig: boolPtr(true),
	}, EditOptions{})
	mustOK(t, result, err)

	snapshot := mustSnapshot(t, mustOldValue(t, result))
	if !snapshot.Truncated {
		t.Fatalf("oldValue.value.truncated = false，want true")
	}
	if snapshot.Text == nil {
		t.Fatalf("oldValue.value 缺少文本")
	}
	if len(*snapshot.Text) != 4096 {
		t.Fatalf("oldValue.value 长度 = %d，want 4096", len(*snapshot.Text))
	}
}

func TestIntegrationApplyEditAuditFailureSetsWarning(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-audit-warn")
	if err := client.Set(ctx, key, "a", 0).Err(); err != nil {
		t.Fatal(err)
	}

	blocker := filepath.Join(t.TempDir(), "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	writer := audit.NewWriter(filepath.Join(blocker, "audit.log"))

	result, err := ApplyEdit(ctx, client, key, Edit{Op: "setString", Value: strPtr("b")}, EditOptions{Audit: writer})
	mustOK(t, result, err)
	warning, _ := result["warning"].(string)
	if warning == "" {
		t.Fatalf("warning = %v，want 非空字符串", result["warning"])
	}
	if got, err := client.Get(ctx, key).Result(); err != nil || got != "b" {
		t.Fatalf("audit 失败后 GET = %q, %v，want b（写操作仍应生效）", got, err)
	}
}

func TestIntegrationApplyEditWrongTypeRejectedInChinese(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()

	// hset 打在 string key 上：读目标旧值即暴露真实类型不匹配。
	strKey := itKey(t, client, "edit-wrongtype-str")
	if err := client.Set(ctx, strKey, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	_, err := ApplyEdit(ctx, client, strKey, Edit{Op: "hset", Field: strPtr("f"), Value: strPtr("1")}, EditOptions{})
	if err == nil || !strings.Contains(err.Error(), "类型与操作不匹配") {
		t.Fatalf("hset on string 错误 = %v，want 中文类型不匹配提示", err)
	}

	// setString 打在 hash key 上：覆盖防线 GET 返回 WRONGTYPE。
	hashKey := itKey(t, client, "edit-wrongtype-hash")
	if err := client.HSet(ctx, hashKey, "f", "v").Err(); err != nil {
		t.Fatal(err)
	}
	_, err = ApplyEdit(ctx, client, hashKey, Edit{Op: "setString", Value: strPtr("x")}, EditOptions{})
	if err == nil || !strings.Contains(err.Error(), "类型与操作不匹配") {
		t.Fatalf("setString on hash 错误 = %v，want 中文类型不匹配提示", err)
	}
	if got, err := client.HGet(ctx, hashKey, "f").Result(); err != nil || got != "v" {
		t.Fatalf("被拒绝后 hash 字段 = %q, %v，want v", got, err)
	}
}

func TestIntegrationApplyEditValidationErrors(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-invalid")

	cases := []struct {
		name string
		edit Edit
		want string
	}{
		{"缺少 op", Edit{}, "缺少操作类型 op"},
		{"setString 缺 value", Edit{Op: "setString"}, "缺少 value"},
		{"hset 缺 field", Edit{Op: "hset", Value: strPtr("v")}, "hset 需要 field"},
		{"hdel 缺 field", Edit{Op: "hdel"}, "hdel 需要 field"},
		{"lset 缺 index", Edit{Op: "lset", Value: strPtr("v")}, "lset 需要整型 index"},
		{"lpush 缺 value", Edit{Op: "lpush"}, "缺少 value"},
		{"lrem 缺 value", Edit{Op: "lrem"}, "缺少 value"},
		{"sadd 缺 member", Edit{Op: "sadd"}, "缺少 member"},
		{"srem 缺 member", Edit{Op: "srem"}, "缺少 member"},
		{"zadd 缺 score", Edit{Op: "zadd", Member: strPtr("m")}, "zadd 需要数字 score"},
		{"zrem 缺 member", Edit{Op: "zrem"}, "缺少 member"},
		{"expire 非正数", Edit{Op: "expire", Seconds: int64Ptr(0)}, "seconds 必须是正整数"},
		{"rename 缺 newKey", Edit{Op: "rename"}, "rename 需要 newKey"},
		{"create 缺 type", Edit{Op: "create", Value: strPtr("v")}, "create 需要 type"},
		{"create 未知 type", Edit{Op: "create", Type: strPtr("stream"), Value: strPtr("v")}, "不支持的 key 类型"},
		{"create hash 缺 field", Edit{Op: "create", Type: strPtr("hash"), Value: strPtr("v")}, "hash 需要 field"},
		{"create set 缺 member", Edit{Op: "create", Type: strPtr("set")}, "缺少 member"},
		{"未知 op", Edit{Op: "nope"}, "不支持的操作"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ApplyEdit(ctx, client, key, tc.edit, EditOptions{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("错误 = %v，want 含 %q", err, tc.want)
			}
		})
	}
}

func TestIntegrationApplyEditValueEncodingHex(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	hexEncoding := "hex"

	key := itKey(t, client, "edit-hex")
	if _, err := ApplyEdit(ctx, client, key, Edit{
		Op:            "setString",
		Value:         strPtr("0aff"),
		ValueEncoding: &hexEncoding,
	}, EditOptions{}); err != nil {
		t.Fatalf("hex 写入失败：%v", err)
	}
	if got, err := client.Get(ctx, key).Result(); err != nil || got != string([]byte{0x0a, 0xff}) {
		t.Fatalf("hex 写入结果 = %q, %v，want 二进制 0a ff", got, err)
	}

	invalidKey := itKey(t, client, "edit-hex-invalid")
	if _, err := ApplyEdit(ctx, client, invalidKey, Edit{
		Op:            "setString",
		Value:         strPtr("zz"),
		ValueEncoding: &hexEncoding,
	}, EditOptions{}); err == nil || !strings.Contains(err.Error(), "hex 编码格式不正确") {
		t.Fatalf("非法 hex 错误 = %v，want 格式提示", err)
	}
	if n, err := client.Exists(ctx, invalidKey).Result(); err != nil || n != 0 {
		t.Fatalf("非法 hex 不应写入，EXISTS = %d, %v", n, err)
	}
}

// cmdRecorder 记录真正发往 Redis 的命令名，用来证明防线/快照没有整值 GET。
type cmdRecorder struct {
	mu   sync.Mutex
	cmds []string
}

func (r *cmdRecorder) DialHook(next redis.DialHook) redis.DialHook { return next }

func (r *cmdRecorder) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		r.mu.Lock()
		r.cmds = append(r.cmds, strings.ToLower(cmd.Name()))
		r.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (r *cmdRecorder) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (r *cmdRecorder) reset() {
	r.mu.Lock()
	r.cmds = nil
	r.mu.Unlock()
}

func (r *cmdRecorder) has(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, cmd := range r.cmds {
		if cmd == name {
			return true
		}
	}
	return false
}

func (r *cmdRecorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.cmds...)
}

func recordCommands(t *testing.T, client *redis.Client) *cmdRecorder {
	t.Helper()
	recorder := &cmdRecorder{}
	client.AddHook(recorder)
	return recorder
}

// mustDecoded 断言 v 是 codec.Decoded 并返回。
func mustDecoded(t *testing.T, v any) codec.Decoded {
	t.Helper()
	d, ok := v.(codec.Decoded)
	if !ok {
		t.Fatalf("快照类型 = %T，want codec.Decoded", v)
	}
	return d
}

// 超大 string 的覆盖防线与快照都必须走 STRLEN/GETRANGE，不能整值 GET。
func TestIntegrationApplyEditBigStringAvoidsFullGet(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-big-noget")
	big := strings.Repeat("x", 100*1024)
	if err := client.Set(ctx, key, big, 0).Err(); err != nil {
		t.Fatal(err)
	}

	recorder := recordCommands(t, client)
	_, err := ApplyEdit(ctx, client, key, Edit{Op: "setString", Value: strPtr("short")}, EditOptions{})
	if err == nil || !strings.Contains(err.Error(), "64KB") {
		t.Fatalf("超大值覆盖错误 = %v，want 含「64KB」", err)
	}
	if recorder.has("get") {
		t.Fatalf("防线阶段不应整值 GET，实际命令：%v", recorder.list())
	}
	if !recorder.has("strlen") || !recorder.has("getrange") {
		t.Fatalf("防线阶段应使用 STRLEN/GETRANGE，实际命令：%v", recorder.list())
	}
	if length, err := client.StrLen(ctx, key).Result(); err != nil || length != int64(len(big)) {
		t.Fatalf("被拒绝后 STRLEN = %d, %v，want %d", length, err, len(big))
	}

	recorder.reset()
	result, err := ApplyEdit(ctx, client, key, Edit{
		Op:                  "setString",
		Value:               strPtr("short"),
		ConfirmOverwriteBig: boolPtr(true),
	}, EditOptions{})
	mustOK(t, result, err)
	snapshot := mustSnapshot(t, mustOldValue(t, result))
	if !snapshot.Truncated {
		t.Fatalf("oldValue.value.truncated = false，want true")
	}
	if snapshot.Text == nil || len(*snapshot.Text) != 4096 {
		t.Fatalf("oldValue.value 长度 = %v，want 4096", snapshot.Text)
	}
	if recorder.has("get") {
		t.Fatalf("快照阶段不应整值 GET，实际命令：%v", recorder.list())
	}
	if !recorder.has("getrange") {
		t.Fatalf("快照阶段应使用 GETRANGE，实际命令：%v", recorder.list())
	}
}

// 超大 hash field 的防线只用 HSTRLEN 判长度，不读取整值。
func TestIntegrationApplyEditBigHashFieldUsesStrLen(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-big-hash")
	if err := client.HSet(ctx, key, "f", strings.Repeat("h", 100*1024)).Err(); err != nil {
		t.Fatal(err)
	}

	recorder := recordCommands(t, client)
	_, err := ApplyEdit(ctx, client, key, Edit{Op: "hset", Field: strPtr("f"), Value: strPtr("v")}, EditOptions{})
	if err == nil || !strings.Contains(err.Error(), "64KB") {
		t.Fatalf("超大 hash 字段覆盖错误 = %v，want 含「64KB」", err)
	}
	if recorder.has("hget") {
		t.Fatalf("防线阶段不应整值 HGET，实际命令：%v", recorder.list())
	}
	if !recorder.has("hstrlen") {
		t.Fatalf("防线阶段应使用 HSTRLEN，实际命令：%v", recorder.list())
	}

	result, err := ApplyEdit(ctx, client, key, Edit{
		Op:                  "hset",
		Field:               strPtr("f"),
		Value:               strPtr("v"),
		ConfirmOverwriteBig: boolPtr(true),
	}, EditOptions{})
	mustOK(t, result, err)
	snapshot := mustSnapshot(t, mustOldValue(t, result))
	if !snapshot.Truncated || snapshot.Text == nil || len(*snapshot.Text) != 4096 {
		t.Fatalf("hash 旧值快照 = %+v，want 4096 字节截断", snapshot)
	}
}

// rename 覆盖目标 key 时同样要过二进制/超大防线，并把目标旧值写进快照。
func TestIntegrationApplyEditRenameProtectsTarget(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	binary := string([]byte{0x0a, 0xff})

	oldKey := itKey(t, client, "edit-rename-guard-old")
	binTarget := itKey(t, client, "edit-rename-guard-bin")
	if err := client.Set(ctx, oldKey, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, binTarget, binary, 0).Err(); err != nil {
		t.Fatal(err)
	}

	_, err := ApplyEdit(ctx, client, oldKey, Edit{Op: "rename", NewKey: strPtr(binTarget)}, EditOptions{})
	if err == nil || !strings.Contains(err.Error(), "二进制") {
		t.Fatalf("rename 覆盖二进制目标错误 = %v，want 含「二进制」", err)
	}
	if got, gerr := client.Get(ctx, binTarget).Result(); gerr != nil || got != binary {
		t.Fatalf("被拒绝后目标值 = %q, %v，want 二进制原值", got, gerr)
	}

	result, err := ApplyEdit(ctx, client, oldKey, Edit{
		Op:                     "rename",
		NewKey:                 strPtr(binTarget),
		ConfirmOverwriteBinary: boolPtr(true),
	}, EditOptions{})
	mustOK(t, result, err)
	old := mustOldValue(t, result)
	if old["newExists"] != true || old["targetType"] != "string" {
		t.Fatalf("oldValue = %v，want newExists=true targetType=string", old)
	}
	targetSnapshot := mustDecoded(t, old["targetValue"])
	if targetSnapshot.Editable || targetSnapshot.Hex == nil || *targetSnapshot.Hex != "0aff" {
		t.Fatalf("targetValue = %+v，want hex 0aff 只读", targetSnapshot)
	}

	// 超大文本目标：未确认拒绝，确认后放行且快照 4KB 截断。
	bigOld := itKey(t, client, "edit-rename-guard-big-old")
	bigTarget := itKey(t, client, "edit-rename-guard-big")
	if err := client.Set(ctx, bigOld, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, bigTarget, strings.Repeat("b", 100*1024), 0).Err(); err != nil {
		t.Fatal(err)
	}
	_, err = ApplyEdit(ctx, client, bigOld, Edit{Op: "rename", NewKey: strPtr(bigTarget)}, EditOptions{})
	if err == nil || !strings.Contains(err.Error(), "64KB") {
		t.Fatalf("rename 覆盖超大目标错误 = %v，want 含「64KB」", err)
	}
	result, err = ApplyEdit(ctx, client, bigOld, Edit{
		Op:                  "rename",
		NewKey:              strPtr(bigTarget),
		ConfirmOverwriteBig: boolPtr(true),
	}, EditOptions{})
	mustOK(t, result, err)
	targetSnapshot = mustDecoded(t, mustOldValue(t, result)["targetValue"])
	if !targetSnapshot.Truncated || targetSnapshot.Text == nil || len(*targetSnapshot.Text) != 4096 {
		t.Fatalf("targetValue = %+v，want 4096 字节截断", targetSnapshot)
	}
}

// create 命中已存在的 key 时必须显式确认，避免静默整 key 覆盖。
func TestIntegrationApplyEditCreateOnExistingNeedsConfirmation(t *testing.T) {
	client := itClient(t)
	ctx := context.Background()
	key := itKey(t, client, "edit-create-existing-guard")
	if err := client.Set(ctx, key, "old-text", 0).Err(); err != nil {
		t.Fatal(err)
	}

	_, err := ApplyEdit(ctx, client, key, Edit{Op: "create", Type: strPtr("string"), Value: strPtr("new-text")}, EditOptions{})
	if err == nil || !strings.Contains(err.Error(), "已存在") || !strings.Contains(err.Error(), "confirmOverwriteExisting") {
		t.Fatalf("create 覆盖已存在 key 错误 = %v，want 含「已存在」与 confirmOverwriteExisting", err)
	}
	if got, gerr := client.Get(ctx, key).Result(); gerr != nil || got != "old-text" {
		t.Fatalf("被拒绝后原值 = %q, %v，want old-text", got, gerr)
	}

	if _, err := ApplyEdit(ctx, client, key, Edit{
		Op:                       "create",
		Type:                     strPtr("string"),
		Value:                    strPtr("new-text"),
		ConfirmOverwriteExisting: boolPtr(true),
	}, EditOptions{}); err != nil {
		t.Fatalf("确认后 create 失败：%v", err)
	}
	if got, gerr := client.Get(ctx, key).Result(); gerr != nil || got != "new-text" {
		t.Fatalf("确认后 GET = %q, %v，want new-text", got, gerr)
	}

	// 集合也是同一语义：存在即需确认，确认后按原有追加/修改语义执行。
	hashKey := itKey(t, client, "edit-create-existing-guard-hash")
	if err := client.HSet(ctx, hashKey, "f0", "v0").Err(); err != nil {
		t.Fatal(err)
	}
	_, err = ApplyEdit(ctx, client, hashKey, Edit{
		Op: "create", Type: strPtr("hash"), Field: strPtr("f1"), Value: strPtr("v1"),
	}, EditOptions{})
	if err == nil || !strings.Contains(err.Error(), "confirmOverwriteExisting") {
		t.Fatalf("已有 hash 上 create 错误 = %v，want 需确认", err)
	}
	if _, err := ApplyEdit(ctx, client, hashKey, Edit{
		Op: "create", Type: strPtr("hash"), Field: strPtr("f1"), Value: strPtr("v1"),
		ConfirmOverwriteExisting: boolPtr(true),
	}, EditOptions{}); err != nil {
		t.Fatalf("确认后 create hash 失败：%v", err)
	}
	if got, gerr := client.HGet(ctx, hashKey, "f0").Result(); gerr != nil || got != "v0" {
		t.Fatalf("确认后原字段 f0 = %q, %v，want v0", got, gerr)
	}

	// 新 key 不需要确认。
	newKey := itKey(t, client, "edit-create-new-guard")
	if _, err := ApplyEdit(ctx, client, newKey, Edit{
		Op: "create", Type: strPtr("string"), Value: strPtr("v"),
	}, EditOptions{}); err != nil {
		t.Fatalf("新 key create 不应要求确认：%v", err)
	}
}

func TestRedactedArgsFoldsLongValue(t *testing.T) {
	long := strings.Repeat("a", 600)
	args := redactedArgs(Edit{Op: "setString", Value: &long})
	got, ok := args["value"].(string)
	if !ok {
		t.Fatalf("args.value 类型 = %T，want string", args["value"])
	}
	if !strings.HasPrefix(got, strings.Repeat("a", 512)) || !strings.HasSuffix(got, "…(600 chars)") {
		t.Fatalf("折叠结果 = %q，want 512 字符 + 原始长度", got)
	}

	short := "ok"
	if args := redactedArgs(Edit{Op: "setString", Value: &short}); args["value"] != "ok" {
		t.Fatalf("短值 = %v，want ok", args["value"])
	}

	if _, ok := redactedArgs(Edit{Op: "persist"})["value"]; ok {
		t.Fatal("未提供的字段不应出现在 audit args 里")
	}
}
