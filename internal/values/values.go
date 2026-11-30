// Package values 读取五类 Redis key 的元信息与值：string、hash、list、set、zset。
//
// 输出结构与 Web 版（lib/values.js）保持一致，便于前端直接复用：
// 值统一过 codec 的截断与编码判定（文本可编辑、二进制退化为 hex 只读），
// hash/set/zset 按真实游标分页，list 按下标区间读取。
package values

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/zbg-pro/dbx-redis/internal/codec"
	"github.com/zbg-pro/dbx-redis/internal/topology"
)

// ErrUnsupportedType 表示 key 存在但类型不在五类可读类型内（如 stream）。
// 调用方可据此映射为 400，与 Web 版一致。
var ErrUnsupportedType = errors.New("暂不支持的 key 类型")

// DefaultCount 是 hash/set/zset 单次 SCAN 与 list 默认页的元素个数（与 Web 版一致）。
const DefaultCount = 50

// ReadOptions 控制一次值读取的分页与区间。
//   - Topology：集群拓扑；为空时 meta 不带 slot/ownerNode（单机行为）。
//   - Cursor/Count：hash/set/zset 的游标与单页条数。
//   - Start/End：list 的下标区间，nil 时 start=0、end=start+count-1。
type ReadOptions struct {
	Topology []topology.SlotRange
	Cursor   uint64
	Count    int
	Start    *int
	End      *int
}

// hashItem 是 hash 的一个字段。
type hashItem struct {
	Field codec.Decoded `json:"field"`
	Value codec.Decoded `json:"value"`
}

// listItem 是 list 的一个元素及其下标。
type listItem struct {
	Index int           `json:"index"`
	Value codec.Decoded `json:"value"`
}

// zsetItem 是 zset 的一个成员及其 score。
type zsetItem struct {
	Member codec.Decoded `json:"member"`
	Score  float64       `json:"score"`
}

// GetMeta 返回 key 的 exists/type/ttl，并在给定拓扑时附带 slot 与 ownerNode。
// key 不存在时只返回 {"exists": false}，与 Web 版一致。
func GetMeta(ctx context.Context, client redis.UniversalClient, key string, ranges []topology.SlotRange) (map[string]any, error) {
	exists, err := client.Exists(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	if exists == 0 {
		return map[string]any{"exists": false}, nil
	}

	typ, err := client.Type(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	ttl, err := client.TTL(ctx, key).Result()
	if err != nil {
		return nil, err
	}

	meta := map[string]any{
		"exists": true,
		"type":   strings.ToLower(typ),
		"ttl":    ttlSeconds(ttl),
	}
	if len(ranges) > 0 {
		slot := topology.KeySlot(key)
		meta["slot"] = slot
		meta["ownerNode"] = topology.FindSlotOwner(ranges, slot)
	}
	return meta, nil
}

// ReadKey 读取 key 的类型化内容，并把 meta 附在结果里。
// key 不存在时返回 {"exists": false}；类型不受支持时返回 ErrUnsupportedType。
func ReadKey(ctx context.Context, client redis.UniversalClient, key string, opts ReadOptions) (map[string]any, error) {
	meta, err := GetMeta(ctx, client, key, opts.Topology)
	if err != nil {
		return nil, err
	}
	exists, _ := meta["exists"].(bool)
	if !exists {
		return map[string]any{"exists": false}, nil
	}

	typ, _ := meta["type"].(string)
	var result map[string]any
	switch typ {
	case "string":
		result, err = readString(ctx, client, key)
	case "hash":
		result, err = readHash(ctx, client, key, opts.Cursor, normalizeCount(opts.Count))
	case "list":
		result, err = readList(ctx, client, key, opts)
	case "set":
		result, err = readSet(ctx, client, key, opts.Cursor, normalizeCount(opts.Count))
	case "zset":
		result, err = readZset(ctx, client, key, opts.Cursor, normalizeCount(opts.Count))
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedType, typ)
	}
	if err != nil {
		return nil, err
	}

	result["exists"] = true
	result["meta"] = meta
	return result, nil
}

// readString 先取长度：超过 64KB 时只取头部 64KB，避免把整个大 value 读进内存。
func readString(ctx context.Context, client redis.UniversalClient, key string) (map[string]any, error) {
	length, err := client.StrLen(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	if length > int64(codec.DefaultMaxBytes) {
		// 多取 3 字节：让 codec.Truncate 在 64KB 边界处能回退到完整字符的
		// 起始位置，避免把 3/4 字节字符切成半截后被误判为二进制。
		head, err := client.GetRange(ctx, key, 0, int64(codec.DefaultMaxBytes+2)).Result()
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":   "string",
			"value":  decodeValue(head, true),
			"length": length,
		}, nil
	}

	raw, err := client.Get(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"type":   "string",
		"value":  decodeValue(raw, false),
		"length": length,
	}, nil
}

func readHash(ctx context.Context, client redis.UniversalClient, key string, cursor uint64, count int) (map[string]any, error) {
	cmd := client.HScan(ctx, key, cursor, "", int64(count))
	if err := cmd.Err(); err != nil {
		return nil, err
	}
	flat, next := cmd.Val()
	items := make([]hashItem, 0, len(flat)/2)
	for i := 0; i+1 < len(flat); i += 2 {
		items = append(items, hashItem{
			Field: decodeValue(flat[i], false),
			Value: decodeValue(flat[i+1], false),
		})
	}
	return map[string]any{
		"type":   "hash",
		"items":  items,
		"cursor": formatCursor(next),
	}, nil
}

func readSet(ctx context.Context, client redis.UniversalClient, key string, cursor uint64, count int) (map[string]any, error) {
	cmd := client.SScan(ctx, key, cursor, "", int64(count))
	if err := cmd.Err(); err != nil {
		return nil, err
	}
	members, next := cmd.Val()
	items := make([]codec.Decoded, 0, len(members))
	for _, member := range members {
		items = append(items, decodeValue(member, false))
	}
	return map[string]any{
		"type":   "set",
		"items":  items,
		"cursor": formatCursor(next),
	}, nil
}

func readZset(ctx context.Context, client redis.UniversalClient, key string, cursor uint64, count int) (map[string]any, error) {
	cmd := client.ZScan(ctx, key, cursor, "", int64(count))
	if err := cmd.Err(); err != nil {
		return nil, err
	}
	flat, next := cmd.Val()
	items := make([]zsetItem, 0, len(flat)/2)
	for i := 0; i+1 < len(flat); i += 2 {
		score, err := strconv.ParseFloat(flat[i+1], 64)
		if err != nil {
			return nil, fmt.Errorf("zset 成员 %q 的 score %q 无法解析: %w", flat[i], flat[i+1], err)
		}
		items = append(items, zsetItem{
			Member: decodeValue(flat[i], false),
			Score:  score,
		})
	}
	return map[string]any{
		"type":   "zset",
		"items":  items,
		"cursor": formatCursor(next),
	}, nil
}

func readList(ctx context.Context, client redis.UniversalClient, key string, opts ReadOptions) (map[string]any, error) {
	from := 0
	if opts.Start != nil {
		from = *opts.Start
	}
	to := from + normalizeCount(opts.Count) - 1
	if opts.End != nil {
		to = *opts.End
	}

	values, err := client.LRange(ctx, key, int64(from), int64(to)).Result()
	if err != nil {
		return nil, err
	}
	items := make([]listItem, 0, len(values))
	for i, value := range values {
		items = append(items, listItem{
			Index: from + i,
			Value: decodeValue(value, false),
		})
	}
	return map[string]any{
		"type":   "list",
		"items":  items,
		"start":  from,
		"end":    to,
		"cursor": nil,
	}, nil
}

// decodeValue 把原始值截断到 64KB 并判定文本/二进制。
// 截断态必须只读：页面只看到前 64KB，保存会静默丢掉其余数据。
func decodeValue(raw string, truncated bool) codec.Decoded {
	text, cut := codec.Truncate(raw, codec.DefaultMaxBytes)
	d := codec.DecodeString(text)
	if truncated || cut {
		d.Truncated = true
		d.Editable = false
	}
	return d
}

// normalizeCount 把非正的页大小回落到默认值，保证游标每次都能推进。
func normalizeCount(count int) int {
	if count <= 0 {
		return DefaultCount
	}
	return count
}

// ttlSeconds 把 go-redis 的时长换算成 Redis 原生的秒语义。
// go-redis 对 -1（永久）/ -2（不存在）不做乘法，直接返回纳秒形式的
// -1ns/-2ns，因此负值必须原样保留，否则会被除成 0。
func ttlSeconds(ttl time.Duration) int64 {
	if ttl < 0 {
		return int64(ttl)
	}
	return int64(ttl / time.Second)
}

// formatCursor 以字符串回传游标：前端用 detail.cursor === '0' 判断结束。
func formatCursor(cursor uint64) string {
	return strconv.FormatUint(cursor, 10)
}
