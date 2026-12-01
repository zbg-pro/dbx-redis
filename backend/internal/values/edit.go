package values

// 写操作与覆盖防线。
//
// 执行顺序与 Web 版 lib/values.js 的 applyEdit 一致：
// 参数校验 → rename 跨槽校验 → 目标可覆盖校验（二进制/超长）→ 读旧值快照（4KB 截断）
// → audit 留痕（失败降级为 warning，不阻断写操作）→ 执行 → 返回 {ok, oldValue, warning?}。

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"

	"github.com/zbg-pro/dbx-redis/internal/audit"
	"github.com/zbg-pro/dbx-redis/internal/codec"
	"github.com/zbg-pro/dbx-redis/internal/config"
	"github.com/zbg-pro/dbx-redis/internal/topology"
)

// SnapshotMaxBytes 是写前旧值快照的截断阈值（4KB，与 Web 版一致）。
// 快照只用于审计展示，截断后仍足以说明「改的是什么」。
const SnapshotMaxBytes = 4096

// editRedactLimit 是 audit 参数里 value/member 保留的最大字符数，超出部分折叠。
const editRedactLimit = 512

// Edit 是一次写操作的完整描述，字段与前端提交的 JSON 一一对应。
// 必填字段用指针区分「未提供」与「零值」。
type Edit struct {
	Op                       string   `json:"op"`
	Value                    *string  `json:"value"`
	Member                   *string  `json:"member"`
	Field                    *string  `json:"field"`
	NewKey                   *string  `json:"newKey"`
	Score                    *float64 `json:"score"`
	Index                    *int     `json:"index"`
	Count                    *int     `json:"count"`
	Seconds                  *int64   `json:"seconds"`
	Type                     *string  `json:"type"`
	ValueEncoding            *string  `json:"valueEncoding"`
	ConfirmOverwriteBinary   *bool    `json:"confirmOverwriteBinary"`
	ConfirmOverwriteBig      *bool    `json:"confirmOverwriteBig"`
	ConfirmOverwriteExisting *bool    `json:"confirmOverwriteExisting"`
}

// EditOptions 是写操作的运行期依赖。
//   - Connection：连接配置，Cluster 决定 rename 是否需要跨槽校验。
//   - Audit：留痕写入器，为 nil 时不留痕。
//   - Topology：集群拓扑，供调用方按需附带（与 reads 的 ReadOptions 保持一致）。
type EditOptions struct {
	Connection config.Connection
	Audit      *audit.Writer
	Topology   []topology.SlotRange
}

// ApplyEdit 执行一次类型化写操作，返回 {ok, oldValue, warning?}。
func ApplyEdit(ctx context.Context, client redis.UniversalClient, key string, edit Edit, opts EditOptions) (map[string]any, error) {
	if err := validateEdit(key, edit, opts); err != nil {
		return nil, err
	}
	if err := assertCreateTargetNew(ctx, client, key, edit); err != nil {
		return nil, err
	}
	if err := assertTargetOverwritable(ctx, client, key, edit); err != nil {
		return nil, err
	}

	oldValue, err := oldValueFor(ctx, client, key, edit)
	if err != nil {
		return nil, wrapTypeError(err)
	}

	var warning string
	if opts.Audit != nil {
		entry := map[string]any{
			"connId":   opts.Connection.ID,
			"connName": opts.Connection.Name,
			"key":      key,
			"command":  edit.Op,
			"args":     redactedArgs(edit),
			"oldValue": oldValue,
		}
		if err := opts.Audit.Record(ctx, entry); err != nil {
			warning = "操作留痕失败: " + err.Error()
		}
	}

	if err := executeEdit(ctx, client, key, edit); err != nil {
		return nil, wrapTypeError(err)
	}

	result := map[string]any{"ok": true, "oldValue": oldValue}
	if warning != "" {
		result["warning"] = warning
	}
	return result, nil
}

// validateEdit 做纯参数校验，不触碰 Redis。
func validateEdit(key string, edit Edit, opts EditOptions) error {
	if edit.Op == "" {
		return errors.New("缺少操作类型 op")
	}

	switch edit.Op {
	case "setString":
		return requireValue(edit)
	case "hset", "hdel":
		if edit.Field == nil {
			return fmt.Errorf("%s 需要 field", edit.Op)
		}
		if edit.Op == "hset" {
			return requireValue(edit)
		}
	case "lset":
		if edit.Index == nil {
			return errors.New("lset 需要整型 index")
		}
		return requireValue(edit)
	case "lpush", "rpush", "lrem":
		return requireValue(edit)
	case "sadd", "srem":
		return requireMember(edit)
	case "zadd":
		if edit.Member == nil {
			return errors.New("缺少 member")
		}
		if edit.Score == nil || math.IsNaN(*edit.Score) {
			return errors.New("zadd 需要数字 score")
		}
	case "zrem":
		return requireMember(edit)
	case "expire":
		if edit.Seconds == nil || *edit.Seconds <= 0 {
			return errors.New("seconds 必须是正整数")
		}
	case "persist", "unlink":
		// 无必填参数。
	case "rename":
		if edit.NewKey == nil || *edit.NewKey == "" {
			return errors.New("rename 需要 newKey")
		}
		// 集群模式下 RENAME 无法跨槽路由，必须在客户端先拒绝。
		if opts.Connection.Cluster && topology.KeySlot(key) != topology.KeySlot(*edit.NewKey) {
			return errors.New("集群模式下 RENAME 不支持跨槽 key")
		}
	case "create":
		return validateCreate(edit)
	default:
		return fmt.Errorf("不支持的操作: %s", edit.Op)
	}
	return nil
}

// validateCreate 校验 create 按类型分派时各自需要的数据。
func validateCreate(edit Edit) error {
	if edit.Type == nil || *edit.Type == "" {
		return errors.New("create 需要 type")
	}
	switch *edit.Type {
	case "string", "list":
		return requireValue(edit)
	case "hash":
		if edit.Field == nil {
			return errors.New("hash 需要 field")
		}
		return requireValue(edit)
	case "set":
		return requireMember(edit)
	case "zset":
		if edit.Member == nil {
			return errors.New("缺少 member")
		}
		if edit.Score == nil || math.IsNaN(*edit.Score) {
			return errors.New("zset 需要 score")
		}
	default:
		return fmt.Errorf("不支持的 key 类型: %s", *edit.Type)
	}
	return nil
}

func requireValue(edit Edit) error {
	if edit.Value == nil {
		return errors.New("缺少 value")
	}
	return nil
}

func requireMember(edit Edit) error {
	if edit.Member == nil {
		return errors.New("缺少 member")
	}
	return nil
}

// assertCreateTargetNew 阻止 create 静默命中已存在的 key：整 key 覆盖（string）
// 或往已有集合写入都必须由调用方显式确认。
func assertCreateTargetNew(ctx context.Context, client redis.UniversalClient, key string, edit Edit) error {
	if edit.Op != "create" || boolValue(edit.ConfirmOverwriteExisting) {
		return nil
	}
	typ, err := client.Type(ctx, key).Result()
	if err != nil {
		return wrapTypeError(err)
	}
	typ = strings.ToLower(typ)
	if typ == "none" {
		return nil
	}
	requested := ""
	if edit.Type != nil {
		requested = *edit.Type
	}
	if requested == "string" {
		return fmt.Errorf("key 已存在（type=%s），继续将整 key 覆盖；确认请传 confirmOverwriteExisting:true", typ)
	}
	return fmt.Errorf("key 已存在（type=%s），新数据将写入已有 key；确认请传 confirmOverwriteExisting:true", typ)
}

// targetHead 是覆盖防线需要的旧值信息：至多 defenseHeadBytes 字节的内容，
// 以及真实总长度（用于判断是否超过 64KB 而不必整值读取）。
type targetHead struct {
	text       string
	totalBytes int64
	exists     bool
}

// defenseHeadBytes 是覆盖防线判定的读取上限，与回传前端的 64KB 阈值一致。
const defenseHeadBytes = codec.DefaultMaxBytes

// headSlack 多读几个字节，保证按字节截断时能回退到 UTF-8 字符边界。
const headSlack = utf8.UTFMax

// assertTargetOverwritable 是覆盖写防线：目标旧值若是二进制或被截断的超大值，
// 必须由调用方显式确认，否则拒绝写入（不能只靠前端禁用）。
func assertTargetOverwritable(ctx context.Context, client redis.UniversalClient, key string, edit Edit) error {
	target, err := readTargetBuffer(ctx, client, key, edit)
	if err != nil {
		return wrapTypeError(err)
	}
	if !target.exists {
		return nil
	}

	if !boolValue(edit.ConfirmOverwriteBinary) && !codec.DecodeString(target.text).Editable {
		return errors.New("目标值为非 UTF-8 二进制数据，禁止直接覆盖；确认要覆盖请传 confirmOverwriteBinary:true")
	}
	if !boolValue(edit.ConfirmOverwriteBig) && target.totalBytes > int64(codec.DefaultMaxBytes) {
		return errors.New("目标值超过 64KB，页面只展示了截断内容，直接覆盖会丢失其余数据；确认要整体覆盖请传 confirmOverwriteBig:true（建议先用 redis-cli 处理）")
	}
	return nil
}

// readTargetBuffer 读取本次写操作会覆盖到的旧值头部，用于覆盖防线判断。
// 只有 setString（整个 key）、hset（字段）、lset（下标）、rename（目标 key）
// 有目标旧值；create 按 type 决定目标：string 看整个 key、hash 看字段，
// list/set/zset 是追加语义，无目标。
//
// 防线读取一律长度优先：string 先 STRLEN 再 GETRANGE，hash 先 HSTRLEN，
// 超大值只取头部而不是整值，避免为 64KB 以上的值分配双份内存。
func readTargetBuffer(ctx context.Context, client redis.UniversalClient, key string, edit Edit) (targetHead, error) {
	switch {
	case edit.Op == "setString" || (edit.Op == "create" && edit.Type != nil && *edit.Type == "string"):
		return readStringHead(ctx, client, key, defenseHeadBytes)
	case edit.Op == "hset" || (edit.Op == "create" && edit.Type != nil && *edit.Type == "hash"):
		if edit.Field == nil {
			return targetHead{}, nil
		}
		return readHashFieldHead(ctx, client, key, *edit.Field)
	case edit.Op == "lset" && edit.Index != nil:
		raw, err := client.LIndex(ctx, key, int64(*edit.Index)).Result()
		if errors.Is(err, redis.Nil) {
			return targetHead{}, nil
		}
		if err != nil {
			return targetHead{}, err
		}
		// LINDEX 没有区间读取，只能整取一次；截断后再交给防线判定。
		text, _ := codec.Truncate(raw, defenseHeadBytes)
		return targetHead{text: text, totalBytes: int64(len(raw)), exists: true}, nil
	case edit.Op == "rename" && edit.NewKey != nil:
		return readRenameTargetHead(ctx, client, *edit.NewKey)
	default:
		return targetHead{}, nil
	}
}

// readStringHead 用 STRLEN + GETRANGE 读取 string 的前 limit 字节。
// 空字符串与不存在的 key 都用 STRLEN=0 表示，再用 EXISTS 区分。
func readStringHead(ctx context.Context, client redis.UniversalClient, key string, limit int64) (targetHead, error) {
	total, err := client.StrLen(ctx, key).Result()
	if err != nil {
		return targetHead{}, err
	}
	if total == 0 {
		n, err := client.Exists(ctx, key).Result()
		if err != nil {
			return targetHead{}, err
		}
		return targetHead{exists: n > 0}, nil
	}
	raw, err := client.GetRange(ctx, key, 0, limit+headSlack-1).Result()
	if err != nil {
		return targetHead{}, err
	}
	text, _ := codec.Truncate(raw, int(limit))
	return targetHead{text: text, totalBytes: total, exists: true}, nil
}

// readHashFieldHead 用 HSTRLEN 判断字段长度：超过 64KB 时不再 HGET 整值，
// 只回长度交给 confirmOverwriteBig 判定。HGET 没有区间读取，小字段整取一次。
func readHashFieldHead(ctx context.Context, client redis.UniversalClient, key, field string) (targetHead, error) {
	length, err := client.HStrLen(ctx, key, field).Result()
	if err != nil {
		return targetHead{}, err
	}
	if length == 0 {
		exists, err := client.HExists(ctx, key, field).Result()
		if err != nil {
			return targetHead{}, err
		}
		return targetHead{exists: exists}, nil
	}
	if length > int64(codec.DefaultMaxBytes) {
		return targetHead{totalBytes: length, exists: true}, nil
	}
	raw, err := client.HGet(ctx, key, field).Result()
	if errors.Is(err, redis.Nil) {
		return targetHead{}, nil
	}
	if err != nil {
		return targetHead{}, err
	}
	return targetHead{text: raw, totalBytes: int64(len(raw)), exists: true}, nil
}

// readRenameTargetHead 对 rename 的目标 key 做与普通写入一致的防线判定：
// string 走长度优先读取；集合只能用 MEMORY USAGE 估算大小（二进制无法抽样判定）。
func readRenameTargetHead(ctx context.Context, client redis.UniversalClient, key string) (targetHead, error) {
	typ, err := client.Type(ctx, key).Result()
	if err != nil {
		return targetHead{}, err
	}
	switch strings.ToLower(typ) {
	case "none":
		return targetHead{}, nil
	case "string":
		return readStringHead(ctx, client, key, defenseHeadBytes)
	default:
		size, err := client.MemoryUsage(ctx, key).Result()
		if err != nil {
			// MEMORY USAGE 不可用时不能可靠判断大小，保守放行（不阻断 rename）。
			return targetHead{exists: true}, nil
		}
		return targetHead{exists: true, totalBytes: size}, nil
	}
}

// oldValueFor 读取写前旧值快照，结构对齐 Web 版 oldValueFor。
// create 按 type 复用对应写操作的快照字段，避免「覆盖已有 string/hash」时审计丢值。
func oldValueFor(ctx context.Context, client redis.UniversalClient, key string, edit Edit) (map[string]any, error) {
	typ, err := client.Type(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	typ = strings.ToLower(typ)
	if typ == "none" {
		return map[string]any{"type": "none"}, nil
	}

	op := edit.Op
	if op == "create" && edit.Type != nil {
		switch *edit.Type {
		case "string":
			op = "setString"
		case "hash":
			op = "hset"
		case "set":
			op = "sadd"
		case "zset":
			op = "zadd"
		case "list":
			op = "rpush"
		}
	}

	switch op {
	case "setString":
		// 只取 4KB 头部，不为超大值整值 GET。
		head, err := readStringHead(ctx, client, key, SnapshotMaxBytes)
		if err != nil {
			return nil, err
		}
		return map[string]any{"type": typ, "value": snapshotHead(head)}, nil
	case "hset", "hdel":
		old := map[string]any{"type": typ, "field": deref(edit.Field)}
		if edit.Field != nil {
			value, err := hashFieldSnapshot(ctx, client, key, *edit.Field)
			if err != nil {
				return nil, err
			}
			old["value"] = value
		}
		return old, nil
	case "lset":
		old := map[string]any{"type": typ, "index": deref(edit.Index)}
		if edit.Index != nil {
			raw, err := client.LIndex(ctx, key, int64(*edit.Index)).Result()
			if err != nil && !errors.Is(err, redis.Nil) {
				return nil, err
			}
			old["value"] = snapshotValue(raw, err == nil)
		}
		return old, nil
	case "sadd", "srem":
		return map[string]any{"type": typ, "member": deref(edit.Member)}, nil
	case "zadd", "zrem":
		old := map[string]any{"type": typ, "member": deref(edit.Member)}
		if edit.Member != nil {
			score, err := client.ZScore(ctx, key, *edit.Member).Result()
			switch {
			case errors.Is(err, redis.Nil):
				old["score"] = nil
			case err != nil:
				return nil, err
			default:
				old["score"] = score
			}
		}
		return old, nil
	case "expire", "persist":
		ttl, err := client.TTL(ctx, key).Result()
		if err != nil {
			return nil, err
		}
		return map[string]any{"type": typ, "ttl": ttlSeconds(ttl)}, nil
	case "rename":
		return renameOldValue(ctx, client, typ, edit)
	default:
		return map[string]any{"type": typ}, nil
	}
}

// renameOldValue 记录 rename 的目标 key 状态；目标存在时附带 4KB 快照，
// 因为 RENAME 会覆盖（销毁）目标 key，审计必须留下它的旧值。
func renameOldValue(ctx context.Context, client redis.UniversalClient, typ string, edit Edit) (map[string]any, error) {
	old := map[string]any{"type": typ}
	if edit.NewKey == nil {
		return old, nil
	}
	targetType, err := client.Type(ctx, *edit.NewKey).Result()
	if err != nil {
		return nil, err
	}
	targetType = strings.ToLower(targetType)
	old["newExists"] = targetType != "none"
	if targetType == "none" {
		return old, nil
	}
	old["targetType"] = targetType
	if targetType == "string" {
		head, err := readStringHead(ctx, client, *edit.NewKey, SnapshotMaxBytes)
		if err != nil {
			return nil, err
		}
		old["targetValue"] = snapshotHead(head)
		return old, nil
	}
	if size, err := client.MemoryUsage(ctx, *edit.NewKey).Result(); err == nil {
		old["targetBytes"] = size
	}
	return old, nil
}

// hashFieldSnapshot 读取 hash 字段的旧值快照。HGET 没有区间读取，超大字段
// 只能整取一次后立即截断（单次分配，不存在防线 + 快照双份内存）。
func hashFieldSnapshot(ctx context.Context, client redis.UniversalClient, key, field string) (any, error) {
	length, err := client.HStrLen(ctx, key, field).Result()
	if err != nil {
		return nil, err
	}
	if length == 0 {
		exists, err := client.HExists(ctx, key, field).Result()
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, nil
		}
		return snapshotValue("", true), nil
	}
	raw, err := client.HGet(ctx, key, field).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return snapshotValue(raw, true), nil
}

// snapshotValue 把旧值截断到 4KB 并判定编码；exists=false 时返回 nil（JSON null）。
func snapshotValue(raw string, exists bool) any {
	if !exists {
		return nil
	}
	text, cut := codec.Truncate(raw, SnapshotMaxBytes)
	decoded := codec.DecodeString(text)
	decoded.Truncated = cut
	return decoded
}

// snapshotHead 由「头部 + 真实长度」拼出快照，避免为超大值再整值读取。
func snapshotHead(head targetHead) any {
	if !head.exists {
		return nil
	}
	text, cut := codec.Truncate(head.text, SnapshotMaxBytes)
	decoded := codec.DecodeString(text)
	decoded.Truncated = cut || head.totalBytes > int64(len(text))
	return decoded
}

// executeEdit 真正落库；create 按 type 分派，set/zset 用 member 而非 value。
func executeEdit(ctx context.Context, client redis.UniversalClient, key string, edit Edit) error {
	switch edit.Op {
	case "setString":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		return client.Set(ctx, key, value, 0).Err()
	case "create":
		return executeCreate(ctx, client, key, edit)
	case "hset":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		return client.HSet(ctx, key, *edit.Field, value).Err()
	case "hdel":
		return client.HDel(ctx, key, *edit.Field).Err()
	case "lset":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		return client.LSet(ctx, key, int64(*edit.Index), value).Err()
	case "lpush":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		return client.LPush(ctx, key, value).Err()
	case "rpush":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		return client.RPush(ctx, key, value).Err()
	case "lrem":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		count := int64(0)
		if edit.Count != nil {
			count = int64(*edit.Count)
		}
		return client.LRem(ctx, key, count, value).Err()
	case "sadd":
		member, err := prepareValue(edit, "member")
		if err != nil {
			return err
		}
		return client.SAdd(ctx, key, member).Err()
	case "srem":
		member, err := prepareValue(edit, "member")
		if err != nil {
			return err
		}
		return client.SRem(ctx, key, member).Err()
	case "zadd":
		member, err := prepareValue(edit, "member")
		if err != nil {
			return err
		}
		return client.ZAdd(ctx, key, redis.Z{Score: *edit.Score, Member: member}).Err()
	case "zrem":
		member, err := prepareValue(edit, "member")
		if err != nil {
			return err
		}
		return client.ZRem(ctx, key, member).Err()
	case "expire":
		return client.Expire(ctx, key, time.Duration(*edit.Seconds)*time.Second).Err()
	case "persist":
		return client.Persist(ctx, key).Err()
	case "unlink":
		return client.Unlink(ctx, key).Err()
	case "rename":
		return client.Rename(ctx, key, *edit.NewKey).Err()
	default:
		return fmt.Errorf("不支持的操作: %s", edit.Op)
	}
}

// executeCreate 按 type 分派新建：string=Set、hash=HSet、list=RPush、set=SAdd、zset=ZAdd。
func executeCreate(ctx context.Context, client redis.UniversalClient, key string, edit Edit) error {
	switch *edit.Type {
	case "string":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		return client.Set(ctx, key, value, 0).Err()
	case "hash":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		return client.HSet(ctx, key, *edit.Field, value).Err()
	case "list":
		value, err := prepareValue(edit, "value")
		if err != nil {
			return err
		}
		return client.RPush(ctx, key, value).Err()
	case "set":
		member, err := prepareValue(edit, "member")
		if err != nil {
			return err
		}
		return client.SAdd(ctx, key, member).Err()
	case "zset":
		member, err := prepareValue(edit, "member")
		if err != nil {
			return err
		}
		return client.ZAdd(ctx, key, redis.Z{Score: *edit.Score, Member: member}).Err()
	default:
		return fmt.Errorf("不支持的 key 类型: %s", *edit.Type)
	}
}

// prepareValue 取 value/member 并处理 valueEncoding=hex 的显式二进制写入。
func prepareValue(edit Edit, field string) (string, error) {
	var raw *string
	switch field {
	case "value":
		raw = edit.Value
	case "member":
		raw = edit.Member
	}
	if raw == nil {
		return "", fmt.Errorf("缺少 %s", field)
	}
	if edit.ValueEncoding != nil && *edit.ValueEncoding == "hex" {
		decoded, err := hex.DecodeString(*raw)
		if err != nil {
			return "", errors.New("hex 编码格式不正确")
		}
		return string(decoded), nil
	}
	return *raw, nil
}

// redactedArgs 把 Edit 序列化为 audit 参数，并把超长 value/member 折叠，避免日志膨胀。
func redactedArgs(edit Edit) map[string]any {
	data, err := json.Marshal(edit)
	if err != nil {
		return map[string]any{"op": edit.Op}
	}
	var args map[string]any
	if err := json.Unmarshal(data, &args); err != nil {
		return map[string]any{"op": edit.Op}
	}
	// 与 Web 版 { ...edit } 一致：未提供的字段不落日志，避免 args 里全是 null。
	for key, value := range args {
		if value == nil {
			delete(args, key)
		}
	}
	for _, field := range []string{"value", "member"} {
		raw, ok := args[field].(string)
		if !ok || utf8.RuneCountInString(raw) <= editRedactLimit {
			continue
		}
		runes := []rune(raw)
		args[field] = fmt.Sprintf("%s…(%d chars)", string(runes[:editRedactLimit]), len(runes))
	}
	return args
}

// wrapTypeError 把 Redis 的 WRONGTYPE 应答转成中文 400 语义。
func wrapTypeError(err error) error {
	if err == nil {
		return nil
	}
	if strings.Contains(err.Error(), "WRONGTYPE") {
		return fmt.Errorf("key 当前类型与操作不匹配（%s）", err.Error())
	}
	return err
}

func boolValue(v *bool) bool {
	return v != nil && *v
}

// deref 把可选字段指针解引用，nil 时返回 nil（JSON null）。
func deref[T any](v *T) any {
	if v == nil {
		return nil
	}
	return *v
}
