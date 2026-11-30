package scanner

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zbg-pro/dbx-redis/internal/topology"
)

// ---------- 测试替身 ----------

// scanReply 是假 NodeScanner 的一轮应答：下一游标与命中 key。
type scanReply struct {
	cursor uint64
	keys   []string
}

// fakeScanner 按调用次序返回预设批次，并记录每次 SCAN 的入参。
// 调用次数超出预设时重复最后一批，便于"永远扫不完"的场景。
type fakeScanner struct {
	mu      sync.Mutex
	replies []scanReply
	calls   int
	cursors []uint64
	matches []string
	counts  []int64
}

func (f *fakeScanner) Scan(_ context.Context, cursor uint64, match string, count int64) ([]string, uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.cursors = append(f.cursors, cursor)
	f.matches = append(f.matches, match)
	f.counts = append(f.counts, count)
	idx := f.calls - 1
	if idx >= len(f.replies) {
		idx = len(f.replies) - 1
	}
	r := f.replies[idx]
	return r.keys, r.cursor, nil
}

func (f *fakeScanner) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// funcScanner 用函数实现单轮扫描，便于写"第 N 轮才命中"的稀疏场景。
type funcScanner struct {
	mu   sync.Mutex
	call int
	fn   func(call int) ([]string, uint64, error)
}

func (f *funcScanner) Scan(_ context.Context, _ uint64, _ string, _ int64) ([]string, uint64, error) {
	f.mu.Lock()
	f.call++
	call := f.call
	f.mu.Unlock()
	return f.fn(call)
}

// errorScanner 每轮都返回错误。
type errorScanner struct {
	err error
}

func (e *errorScanner) Scan(context.Context, uint64, string, int64) ([]string, uint64, error) {
	return nil, 0, e.err
}

// ---------- 辅助函数 ----------

func nodes(ports ...int) []topology.Node {
	out := make([]topology.Node, 0, len(ports))
	for _, port := range ports {
		out = append(out, topology.Node{Host: "10.0.0.1", Port: port})
	}
	return out
}

func clientsFor(pairs ...any) map[string]NodeScanner {
	out := make(map[string]NodeScanner, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		node := pairs[i].(topology.Node)
		// nil 客户端表示节点连接未建立，需保留为 nil 而不是断言失败。
		client, _ := pairs[i+1].(NodeScanner)
		out[NodeKey(node)] = client
	}
	return out
}

func sorted(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func assertKeys(t *testing.T, got, want []string) {
	t.Helper()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("keys 不符：got %v, want %v", got, want)
	}
}

// ---------- 用例 ----------

func TestPageScansAllNodesUntilDone(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001, 7002, 7003)
	sid := sc.Start(ns, "", "")

	a := &fakeScanner{replies: []scanReply{
		{cursor: 17, keys: []string{"a1", "a2"}},
		{cursor: 0, keys: []string{"a3"}},
	}}
	b := &fakeScanner{replies: []scanReply{
		{cursor: 23, keys: []string{"b1"}},
		{cursor: 0, keys: []string{"b2"}},
	}}
	c := &fakeScanner{replies: []scanReply{
		{cursor: 5, keys: []string{"c1"}},
		{cursor: 0, keys: nil},
	}}

	res, err := sc.Page(sid, clientsFor(ns[0], a, ns[1], b, ns[2], c), "", 50, 0, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	assertKeys(t, res.Keys, []string{"a1", "a2", "a3", "b1", "b2", "c1"})
	if !res.Done {
		t.Fatalf("全部节点扫完且 pending 为空，done 应为 true")
	}
	if len(res.Errors) != 0 {
		t.Fatalf("不应有节点错误：%v", res.Errors)
	}
	if res.ScannedRounds != 6 {
		t.Fatalf("scannedRounds = %d, want 6", res.ScannedRounds)
	}

	// 会话完成后应被清理。
	if _, err := sc.Page(sid, clientsFor(ns[0], a, ns[1], b, ns[2], c), "", 50, 0, 0); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("完成后再次 Page 应返回 ErrSessionNotFound，got %v", err)
	}
}

func TestPageKeepsScanningSparsePattern(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "pnl:netflow:*", "c1")

	fs := &funcScanner{fn: func(call int) ([]string, uint64, error) {
		switch call {
		case 1:
			return nil, 1, nil
		case 2:
			return nil, 2, nil
		case 3:
			return nil, 3, nil
		case 4:
			return []string{"pnl:netflow:20261130:1"}, 4, nil
		default:
			return nil, 0, nil
		}
	}}

	res, err := sc.Page(sid, clientsFor(ns[0], fs), "c1", 5, 10, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	assertKeys(t, res.Keys, []string{"pnl:netflow:20261130:1"})
	if !res.Done {
		t.Fatalf("游标已归零且 pending 为空，done 应为 true")
	}
	if res.ScannedRounds < 4 {
		t.Fatalf("sparse pattern 应至少扫描 4 轮，got %d", res.ScannedRounds)
	}
}

func TestPageStopsWhenCountReached(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "", "c1")

	fs := &fakeScanner{replies: []scanReply{{cursor: 99, keys: []string{"k1", "k2"}}}}

	res, err := sc.Page(sid, clientsFor(ns[0], fs), "c1", 2, 10, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	assertKeys(t, res.Keys, []string{"k1", "k2"})
	if res.Done {
		t.Fatalf("节点未扫完，done 应为 false")
	}
	if res.ScannedRounds != 1 {
		t.Fatalf("凑满 count 应立即停，scannedRounds = %d, want 1", res.ScannedRounds)
	}
}

func TestPageStopsWhenRoundBudgetExhausted(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "", "c1")

	fs := &funcScanner{fn: func(call int) ([]string, uint64, error) {
		return nil, uint64(call), nil
	}}

	res, err := sc.Page(sid, clientsFor(ns[0], fs), "c1", 50, 3, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	if len(res.Keys) != 0 {
		t.Fatalf("没有命中时 keys 应为空，got %v", res.Keys)
	}
	if res.Done {
		t.Fatalf("预算耗尽时 done 应为 false")
	}
	if res.ScannedRounds != 3 {
		t.Fatalf("scannedRounds = %d, want 3", res.ScannedRounds)
	}
}

func TestPageDedupesAcrossNodesAndBatches(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001, 7002)
	sid := sc.Start(ns, "", "")

	a := &fakeScanner{replies: []scanReply{
		{cursor: 9, keys: []string{"dup", "x"}},
		{cursor: 0, keys: []string{"x"}},
	}}
	b := &fakeScanner{replies: []scanReply{
		{cursor: 0, keys: []string{"dup", "y"}},
	}}

	res, err := sc.Page(sid, clientsFor(ns[0], a, ns[1], b), "", 50, 0, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	assertKeys(t, sorted(res.Keys), []string{"dup", "x", "y"})
	if !res.Done {
		t.Fatalf("done 应为 true")
	}
}

func TestPageRecordsNodeErrorAndMarksDone(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001, 7002)
	sid := sc.Start(ns, "", "")

	ok := &fakeScanner{replies: []scanReply{{cursor: 0, keys: []string{"ok1"}}}}
	broken := &errorScanner{err: errors.New("ECONNREFUSED 10.0.0.1:7002")}

	res, err := sc.Page(sid, clientsFor(ns[0], ok, ns[1], broken), "", 50, 0, 0)
	if err != nil {
		t.Fatalf("节点错误不应作为 Page 错误返回：%v", err)
	}
	assertKeys(t, res.Keys, []string{"ok1"})
	if len(res.Errors) != 1 {
		t.Fatalf("应记录 1 条节点错误，got %v", res.Errors)
	}
	if res.Errors[0].Node != "10.0.0.1:7002" {
		t.Fatalf("错误应带节点标识，got %q", res.Errors[0].Node)
	}
	if !strings.Contains(res.Errors[0].Message, "ECONNREFUSED") {
		t.Fatalf("错误信息应保留底层原因，got %q", res.Errors[0].Message)
	}
	if !res.Done {
		t.Fatalf("报错节点应标记完成，done 应为 true")
	}
}

func TestPageRecordsUnreachableClientAsError(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "", "")

	res, err := sc.Page(sid, clientsFor(ns[0], NodeScanner(nil)), "", 50, 0, 0)
	if err != nil {
		t.Fatalf("客户端缺失不应作为 Page 错误返回：%v", err)
	}
	if len(res.Errors) != 1 {
		t.Fatalf("应记录 1 条节点错误，got %v", res.Errors)
	}
	if msg := res.Errors[0].Message; !strings.Contains(msg, "不可达") && !strings.Contains(msg, "未建立连接") {
		t.Fatalf("错误信息应说明客户端不可用，got %q", msg)
	}
	if !res.Done {
		t.Fatalf("不可达节点应标记完成，done 应为 true")
	}
}

func TestPageExpiredSessionReturnsNotFound(t *testing.T) {
	clock := time.Unix(1000, 0)
	sc := NewScanner(WithNow(func() time.Time { return clock }))
	ns := nodes(7001)
	sid := sc.Start(ns, "", "")

	clock = clock.Add(11 * time.Minute)
	_, err := sc.Page(sid, clientsFor(ns[0], &fakeScanner{replies: []scanReply{{cursor: 0}}}), "", 50, 0, 0)
	if !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("过期会话应返回 ErrSessionNotFound，got %v", err)
	}
	if !strings.Contains(err.Error(), "过期") {
		t.Fatalf("错误信息应为中文提示，got %q", err.Error())
	}
}

func TestPageRespectsCustomTTL(t *testing.T) {
	clock := time.Unix(1000, 0)
	sc := NewScanner(WithNow(func() time.Time { return clock }), WithTTL(2*time.Second))
	ns := nodes(7001)
	sid := sc.Start(ns, "", "")

	clock = clock.Add(3 * time.Second)
	if _, err := sc.Page(sid, clientsFor(ns[0], &fakeScanner{replies: []scanReply{{cursor: 0}}}), "", 50, 0, 0); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("自定义 TTL 过期后应返回 ErrSessionNotFound，got %v", err)
	}
}

func TestPagePassesPatternToEveryNode(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "pnl:*", "")

	fs := &fakeScanner{replies: []scanReply{{cursor: 0}}}
	if _, err := sc.Page(sid, clientsFor(ns[0], fs), "", 50, 0, 0); err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if len(fs.matches) != 1 || fs.matches[0] != "pnl:*" {
		t.Fatalf("pattern 应透传给 SCAN，got %v", fs.matches)
	}
}

func TestPageRejectsMissingNode(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001, 7002)
	sid := sc.Start(ns, "", "c1")

	_, err := sc.Page(sid, clientsFor(ns[0], &fakeScanner{replies: []scanReply{{cursor: 0}}}), "c1", 50, 0, 0)
	if !errors.Is(err, ErrSessionConflict) {
		t.Fatalf("节点集合不一致应返回 ErrSessionConflict，got %v", err)
	}
	if !strings.Contains(err.Error(), "拓扑") && !strings.Contains(err.Error(), "会话") {
		t.Fatalf("错误信息应为中文提示，got %q", err.Error())
	}
}

func TestPageRejectsExpandedTopology(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001, 7002)
	sid := sc.Start(ns[:1], "", "c1")

	// 拓扑新增了 7002，会话只包含 7001：不能静默少扫一个主节点。
	clients := clientsFor(
		ns[0], &fakeScanner{replies: []scanReply{{cursor: 0, keys: []string{"a"}}}},
		ns[1], &fakeScanner{replies: []scanReply{{cursor: 0, keys: []string{"b"}}}},
	)
	_, err := sc.Page(sid, clients, "c1", 50, 0, 0)
	if !errors.Is(err, ErrSessionConflict) {
		t.Fatalf("拓扑新增节点应返回 ErrSessionConflict，got %v", err)
	}
	if !strings.Contains(err.Error(), "拓扑") && !strings.Contains(err.Error(), "会话") {
		t.Fatalf("错误信息应为中文提示，got %q", err.Error())
	}
}

func TestPageFallsBackWhenCountNonPositive(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "", "c1")

	fs := &fakeScanner{replies: []scanReply{
		{cursor: 0, keys: []string{"k1", "k2", "k3"}},
	}}
	res, err := sc.Page(sid, clientsFor(ns[0], fs), "c1", 0, 0, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	if len(res.Keys) != 3 {
		t.Fatalf("count=0 应回落到默认页大小并返回全部命中，got %v", res.Keys)
	}
	if !res.Done {
		t.Fatalf("节点扫完且 pending 为空，done 应为 true")
	}
	if res.ScannedRounds != 1 {
		t.Fatalf("count=0 不应阻止扫描，scannedRounds = %d, want 1", res.ScannedRounds)
	}
}

func TestPageFallsBackWhenCountNegative(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "", "c1")

	fs := &fakeScanner{replies: []scanReply{{cursor: 0, keys: []string{"k1"}}}}
	res, err := sc.Page(sid, clientsFor(ns[0], fs), "c1", -5, 0, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	assertKeys(t, res.Keys, []string{"k1"})
	if !res.Done {
		t.Fatalf("负数 count 不应阻止扫描，done 应为 true")
	}
}

func TestPageRejectsForeignConnID(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "", "c1")

	_, err := sc.Page(sid, clientsFor(ns[0], &fakeScanner{replies: []scanReply{{cursor: 0}}}), "c2", 50, 0, 0)
	if !errors.Is(err, ErrSessionConflict) {
		t.Fatalf("connId 不一致应返回 ErrSessionConflict，got %v", err)
	}
}

func TestStartReplacesSessionForSameConnID(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	first := sc.Start(ns, "", "c1")
	second := sc.Start(ns, "", "c1")
	if first == second {
		t.Fatalf("同 connId 重复 Start 应生成新会话")
	}
	if _, err := sc.Page(first, clientsFor(ns[0], &fakeScanner{replies: []scanReply{{cursor: 0}}}), "c1", 50, 0, 0); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("旧会话应失效，got %v", err)
	}
}

func TestSeenLimitTriggersDedupeLimited(t *testing.T) {
	sc := NewScanner(WithSeenLimit(2))
	ns := nodes(7001)
	sid := sc.Start(ns, "", "c1")

	fs := &fakeScanner{replies: []scanReply{{cursor: 0, keys: []string{"a", "b", "c"}}}}
	res, err := sc.Page(sid, clientsFor(ns[0], fs), "c1", 50, 0, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	if !res.DedupeLimited {
		t.Fatalf("seen 超限后应标记 DedupeLimited")
	}
	assertKeys(t, sorted(res.Keys), []string{"a", "b", "c"})
}

func TestPendingQueuePaginatesLargeBatch(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "pnl:netflow:*", "c1")

	fs := &fakeScanner{replies: []scanReply{
		// 单轮一次性返回 10 个匹配，模拟 COUNT=5000 的实际行为。
		{cursor: 7, keys: []string{"k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9"}},
		{cursor: 0},
	}}
	clients := clientsFor(ns[0], fs)

	p1, err := sc.Page(sid, clients, "c1", 3, 10, 5000)
	if err != nil {
		t.Fatalf("第 1 页错误：%v", err)
	}
	assertKeys(t, p1.Keys, []string{"k0", "k1", "k2"})
	if p1.Done {
		t.Fatalf("pending 仍有剩余，第 1 页 done 应为 false")
	}

	p2, err := sc.Page(sid, clients, "c1", 3, 10, 5000)
	if err != nil {
		t.Fatalf("第 2 页错误：%v", err)
	}
	assertKeys(t, p2.Keys, []string{"k3", "k4", "k5"})

	p3, err := sc.Page(sid, clients, "c1", 3, 10, 5000)
	if err != nil {
		t.Fatalf("第 3 页错误：%v", err)
	}
	assertKeys(t, p3.Keys, []string{"k6", "k7", "k8"})

	p4, err := sc.Page(sid, clients, "c1", 3, 10, 5000)
	if err != nil {
		t.Fatalf("第 4 页错误：%v", err)
	}
	assertKeys(t, p4.Keys, []string{"k9"})
	if !p4.Done {
		t.Fatalf("节点扫完且 pending 清空后 done 应为 true")
	}
}

func TestPageDefaultsScanCountAndRounds(t *testing.T) {
	sc := NewScanner()
	ns := nodes(7001)
	sid := sc.Start(ns, "", "")

	fs := &fakeScanner{replies: []scanReply{{cursor: 1}}}
	res, err := sc.Page(sid, clientsFor(ns[0], fs), "", 1000, 0, 0)
	if err != nil {
		t.Fatalf("Page 返回错误：%v", err)
	}
	if res.ScannedRounds != DefaultMaxRounds {
		t.Fatalf("maxRounds 默认值应为 %d，got %d", DefaultMaxRounds, res.ScannedRounds)
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if len(fs.counts) != DefaultMaxRounds {
		t.Fatalf("SCAN 调用次数 = %d, want %d", len(fs.counts), DefaultMaxRounds)
	}
	for _, c := range fs.counts {
		if c != DefaultScanCount {
			t.Fatalf("scanCount 默认值应为 %d，got %d", DefaultScanCount, c)
		}
	}
}

func TestDefaultPageCountIsSane(t *testing.T) {
	if DefaultPageCount <= 0 {
		t.Fatalf("DefaultPageCount 必须为正，got %d", DefaultPageCount)
	}
}

func TestNodeKeyUsesHostPort(t *testing.T) {
	if got := NodeKey(topology.Node{Host: "10.0.0.1", Port: 7001}); got != "10.0.0.1:7001" {
		t.Fatalf("NodeKey = %q, want 10.0.0.1:7001", got)
	}
}
