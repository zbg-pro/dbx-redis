// Package scanner 实现多主节点并行的键扫描会话。
//
// 单机与集群共用同一套语义：一次 Start 建立会话，之后每页请求对每个尚未
// 扫完的节点循环执行 SCAN，直到游标归零、凑满页大小或耗尽本轮预算。
// 每个节点的 SCAN 并发执行（"并行"指节点间并行，而非同一节点多个游标），
// 结果按 Start 时的节点顺序聚合，保证输出稳定。
//
// 两个关键设计：
//   - 大 COUNT（默认 5000，135 万 key 全量扫描从 44s 降到约 5s）单轮可能
//     命中远超页大小的 key，因此匹配结果先进入会话内 pending 队列，再按页
//     大小出队，避免分页丢 key。
//   - 会话内维护跨页 seen 集合去重（集群中 key 只属于一个主节点，但拓扑
//     抖动与分批游标可能重复返回同一 key），超过 seenLimit 后停止去重并
//     置 DedupeLimited，防止内存无上限增长。
package scanner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zbg-pro/dbx-redis/internal/topology"
)

const (
	// DefaultScanCount 是单次 SCAN 的 COUNT：5000 在 135 万 key 的库上
	// 约 5s 扫完，远快于 COUNT=500 的 44s。
	DefaultScanCount int64 = 5000
	// DefaultMaxRounds 是单页内每个节点的 SCAN 轮数预算，防止极稀疏的
	// pattern 让一次请求长时间不返回。
	DefaultMaxRounds = 100
	// DefaultPageCount 是调用方传入非正页大小时的回落值。与 scanCount、
	// maxRounds 的处理保持一致：非法入参回落默认而不是新增错误分支，
	// 否则 count<=0 会让会话永远返回空页、游标不推进。
	DefaultPageCount = 100
	// DefaultSeenLimit 是跨页去重集合的上限，约 40 万 key。
	DefaultSeenLimit = 400000
	// DefaultTTL 是扫描会话的空闲存活时间。
	DefaultTTL = 10 * time.Minute
)

// ErrSessionNotFound 表示扫描会话不存在或已过期（对应 HTTP 404）。
var ErrSessionNotFound = errors.New("扫描会话已过期，请重新刷新")

// ErrSessionConflict 表示会话不属于当前连接，或节点集合已与当前拓扑不一致
// （对应 HTTP 409）。
var ErrSessionConflict = errors.New("扫描会话已失效，请刷新后重试")

// NodeScanner 是单个节点上执行 SCAN 的最小能力，便于注入假实现。
// 语义与 Redis 的 SCAN 一致：返回下一游标与一批 key，游标 0 表示扫完。
type NodeScanner interface {
	Scan(ctx context.Context, cursor uint64, match string, count int64) ([]string, uint64, error)
}

// NodeError 是某个节点在扫描中报出的错误。节点出错只记录、不中断其它
// 节点，该节点随即被标记为完成，避免每页重复撞同一个坏节点。
type NodeError struct {
	Node    string `json:"node"`
	Message string `json:"message"`
}

// PageResult 是一页扫描结果。
type PageResult struct {
	Keys          []string    `json:"keys"`
	Done          bool        `json:"done"`
	Errors        []NodeError `json:"errors"`
	DedupeLimited bool        `json:"dedupeLimited"`
	ScannedRounds int         `json:"scannedRounds"`
}

// Option 定制 Scanner 的时钟、去重上限与 TTL。
type Option func(*Scanner)

// WithNow 注入时钟，便于测试 TTL 与过期。
func WithNow(now func() time.Time) Option {
	return func(s *Scanner) {
		if now != nil {
			s.now = now
		}
	}
}

// WithSeenLimit 设置跨页去重集合的上限；非正值忽略。
func WithSeenLimit(limit int) Option {
	return func(s *Scanner) {
		if limit > 0 {
			s.seenLimit = limit
		}
	}
}

// WithTTL 设置会话空闲存活时间；非正值忽略。
func WithTTL(ttl time.Duration) Option {
	return func(s *Scanner) {
		if ttl > 0 {
			s.ttl = ttl
		}
	}
}

// Scanner 管理多主节点扫描会话。可被多个请求并发使用：会话之间互不影响，
// 同一会话上的并发 Page 由会话自身互斥串行化。
type Scanner struct {
	now       func() time.Time
	seenLimit int
	ttl       time.Duration

	sessions sync.Map // map[string]*session
}

// session 是一次扫描会话的状态。
//
// 扫描进度（cursors/doneNodes/seen/pending）由 mu 保护；空闲时间与关闭标记
// 用原子字段，使 Start/cleanup 不必等待正在扫描的会话释放锁。
type session struct {
	mu sync.Mutex

	// 以下字段创建后不再修改，无需加锁读取。
	connID    string
	pattern   string
	order     []string // 节点标识，按 Start 传入顺序，决定结果聚合顺序
	createdAt time.Time

	cursors     map[string]uint64 // 每个节点的下一游标
	doneNodes   map[string]struct{}
	seen        map[string]struct{}
	seenLimited bool
	pending     []string

	lastUsed atomic.Int64 // UnixNano，最近一次 Page 时间
	closed   atomic.Bool
}

// touch 记录会话最近使用时间。
func (sess *session) touch(now time.Time) {
	sess.lastUsed.Store(now.UnixNano())
}

// idleFor 返回会话已空闲的时长。
func (sess *session) idleFor(now time.Time) time.Duration {
	return now.Sub(time.Unix(0, sess.lastUsed.Load()))
}

// NewScanner 创建一个扫描会话管理器。
func NewScanner(opts ...Option) *Scanner {
	s := &Scanner{
		now:       time.Now,
		seenLimit: DefaultSeenLimit,
		ttl:       DefaultTTL,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// NodeKey 返回节点在 clients map 与会话中的标识（host:port）。
func NodeKey(node topology.Node) string {
	return net.JoinHostPort(node.Host, strconv.Itoa(node.Port))
}

// Start 为给定节点集合建立扫描会话，返回会话 ID。
// 同一 connID 重复 Start 会替换旧会话，避免旧会话的 seen 无限累积；
// connID 为空时不做替换。
func (s *Scanner) Start(nodes []topology.Node, pattern, connID string) string {
	now := s.now()
	s.cleanup(now)

	if connID != "" {
		s.sessions.Range(func(k, v any) bool {
			if sess := v.(*session); sess.connID == connID {
				s.closeSession(k.(string), sess)
			}
			return true
		})
	}

	cursors := make(map[string]uint64, len(nodes))
	order := make([]string, 0, len(nodes))
	for _, node := range nodes {
		key := NodeKey(node)
		if _, ok := cursors[key]; ok {
			continue
		}
		cursors[key] = 0
		order = append(order, key)
	}

	id := newSessionID()
	sess := &session{
		connID:    connID,
		pattern:   pattern,
		order:     order,
		createdAt: now,
		cursors:   cursors,
		doneNodes: make(map[string]struct{}),
		seen:      make(map[string]struct{}),
	}
	sess.touch(now)
	s.sessions.Store(id, sess)
	return id
}

// Page 取一页扫描结果。
//
// clients 以 NodeKey 为键提供各节点的 SCAN 能力；会话中的每个节点都必须
// 出现在 clients 中，否则视为拓扑变化返回 ErrSessionConflict（409）。
// count 是本页最多返回的 key 数；maxRounds 是单页内每个节点的 SCAN 轮数
// 预算（<=0 用 DefaultMaxRounds）；scanCount 是单次 SCAN 的 COUNT（<=0 用
// DefaultScanCount）。Done 为 true 表示所有节点游标归零且 pending 已排空。
func (s *Scanner) Page(sessionID string, clients map[string]NodeScanner, connID string, count, maxRounds int, scanCount int64) (PageResult, error) {
	now := s.now()
	if scanCount <= 0 {
		scanCount = DefaultScanCount
	}
	if maxRounds <= 0 {
		maxRounds = DefaultMaxRounds
	}
	if count <= 0 {
		count = DefaultPageCount
	}

	s.cleanup(now)
	value, ok := s.sessions.Load(sessionID)
	if !ok {
		return PageResult{}, ErrSessionNotFound
	}
	sess := value.(*session)

	sess.mu.Lock()
	defer sess.mu.Unlock()

	if sess.closed.Load() || sess.idleFor(now) > s.ttl {
		return PageResult{}, ErrSessionNotFound
	}
	if connID != "" && sess.connID != "" && connID != sess.connID {
		return PageResult{}, fmt.Errorf("%w：扫描会话不属于当前连接，请刷新后重试", ErrSessionConflict)
	}
	for _, key := range sess.order {
		if _, ok := clients[key]; !ok {
			return PageResult{}, fmt.Errorf("%w：节点 %s 不在当前拓扑中（拓扑变化或节点掉线），请刷新后重试", ErrSessionConflict, key)
		}
	}
	// 反向校验：拓扑新增主节点时 clients 会多出会话未包含的节点，静默跳过会
	// 少扫一整个主节点且没有任何痕迹，必须按"节点集合不一致"拒绝。
	for key := range clients {
		if _, ok := sess.cursors[key]; !ok {
			return PageResult{}, fmt.Errorf("%w：当前拓扑新增了会话未包含的节点 %s，请刷新后重试", ErrSessionConflict, key)
		}
	}

	// 上一页单轮命中过多时多出来的 key 先出队，保证大 COUNT 下不丢 key。
	keys := takePending(sess, newKeysBuffer(count), count)
	if len(keys) >= count {
		sess.touch(now)
		return PageResult{
			Keys:          keys,
			Done:          false,
			DedupeLimited: sess.seenLimited,
			ScannedRounds: 0,
		}, nil
	}

	// 页内循环扫描：稀疏 pattern（如 pnl:netflow:* 只占 0.001%）也能在单次
	// 请求内推进足够远，而不是每页只扫一小批、翻几千页都找不到。
	budget := len(keys) + len(sess.pending)

	results := make([]nodeResult, len(sess.order))
	var wg sync.WaitGroup
	for i, key := range sess.order {
		if _, done := sess.doneNodes[key]; done {
			results[i] = nodeResult{key: key, skipped: true}
			continue
		}
		client := clients[key]
		if client == nil {
			results[i] = nodeResult{key: key, err: fmt.Errorf("节点 %s 连接不可达，未建立连接", key)}
			continue
		}
		wg.Add(1)
		go func(i int, key string, client NodeScanner, cursor uint64) {
			defer wg.Done()
			found, next, rounds, err := scanNode(context.Background(), client, cursor, sess.pattern, scanCount, maxRounds, count, budget)
			results[i] = nodeResult{key: key, keys: found, cursor: next, rounds: rounds, err: err}
		}(i, key, client, sess.cursors[key])
	}
	wg.Wait()

	scannedRounds := 0
	var nodeErrors []NodeError
	for _, result := range results {
		scannedRounds += result.rounds
		if result.skipped {
			continue
		}
		sess.cursors[result.key] = result.cursor
		if result.err != nil {
			nodeErrors = append(nodeErrors, NodeError{Node: result.key, Message: result.err.Error()})
			sess.doneNodes[result.key] = struct{}{}
		} else if result.cursor == 0 {
			sess.doneNodes[result.key] = struct{}{}
		}
		for _, key := range result.keys {
			if key == "" {
				continue
			}
			if !sess.seenLimited {
				if len(sess.seen) >= s.seenLimit {
					sess.seenLimited = true
				} else if _, dup := sess.seen[key]; dup {
					continue
				} else {
					sess.seen[key] = struct{}{}
				}
			}
			sess.pending = append(sess.pending, key)
		}
	}

	keys = takePending(sess, keys, count)
	sess.touch(now)

	allDone := true
	for _, key := range sess.order {
		if _, done := sess.doneNodes[key]; !done {
			allDone = false
			break
		}
	}
	done := allDone && len(sess.pending) == 0
	if done {
		s.closeSession(sessionID, sess)
	}

	return PageResult{
		Keys:          keys,
		Done:          done,
		Errors:        nodeErrors,
		DedupeLimited: sess.seenLimited,
		ScannedRounds: scannedRounds,
	}, nil
}

// nodeResult 是单个节点在本页内的扫描结果。
type nodeResult struct {
	key     string
	keys    []string
	cursor  uint64
	rounds  int
	err     error
	skipped bool // 该节点此前已扫完，本页跳过
}

// scanNode 在单页内循环 SCAN 一个节点，直到游标归零、凑满 count 或耗尽
// rounds 预算。budget 是本页进入扫描前已累计的 key 数（已返回 + pending），
// 用于判断是否还需要继续扫。
func scanNode(ctx context.Context, client NodeScanner, cursor uint64, pattern string, scanCount int64, maxRounds, count, budget int) ([]string, uint64, int, error) {
	var found []string
	rounds := 0
	for rounds < maxRounds {
		batch, next, err := client.Scan(ctx, cursor, pattern, scanCount)
		rounds++
		if err != nil {
			// 本轮之前的命中仍然有效，继续交给调用方返回，避免白扫。
			return found, cursor, rounds, err
		}
		cursor = next
		found = append(found, batch...)
		if cursor == 0 {
			return found, cursor, rounds, nil
		}
		if budget+len(found) >= count {
			return found, cursor, rounds, nil
		}
	}
	return found, cursor, rounds, nil
}

// newKeysBuffer 按页大小预分配结果切片，同时避免调用方传入过大的 count 时
// 一次分配过多内存。
func newKeysBuffer(count int) []string {
	hint := count
	if hint < 0 {
		hint = 0
	}
	if hint > 1024 {
		hint = 1024
	}
	return make([]string, 0, hint)
}

// takePending 从会话 pending 队列头部最多取出 count-len(keys) 个 key。
func takePending(sess *session, keys []string, count int) []string {
	taken := 0
	for taken < len(sess.pending) && len(keys) < count {
		keys = append(keys, sess.pending[taken])
		taken++
	}
	if taken > 0 {
		sess.pending = append(sess.pending[:0], sess.pending[taken:]...)
	}
	return keys
}

// cleanup 删除空闲超时的会话。只读原子字段，不等待正在扫描的会话。
func (s *Scanner) cleanup(now time.Time) {
	s.sessions.Range(func(k, v any) bool {
		if sess := v.(*session); sess.idleFor(now) > s.ttl {
			s.closeSession(k.(string), sess)
		}
		return true
	})
}

// closeSession 标记会话已关闭并移出登记表。关闭标记保证已经持有会话指针的
// 并发 Page 拿到的是 404 而不是继续在已结束的会话上扫描。
func (s *Scanner) closeSession(id string, sess *session) {
	sess.closed.Store(true)
	s.sessions.CompareAndDelete(id, sess)
}

// newSessionID 生成随机会话 ID；随机源不可用时退化为纳秒时间戳。
func newSessionID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return hex.EncodeToString(buf[:])
}
