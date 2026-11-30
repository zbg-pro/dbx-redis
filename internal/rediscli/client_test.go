package rediscli

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/zbg-pro/dbx-redis/internal/config"
	"github.com/zbg-pro/dbx-redis/internal/topology"
)

func TestDiagnoseFailure(t *testing.T) {
	tlsConn := config.Connection{TLS: true, Host: "127.0.0.1", Port: 1}
	cases := []struct {
		name string
		conn config.Connection
		err  error
		want []string
	}{
		{
			name: "hostname 与证书 SAN 不匹配",
			conn: tlsConn,
			err:  errors.New("tls: failed to verify certificate: x509: certificate is valid for redis.internal, not 10.80.2.1"),
			want: []string{"跳过 hostname 校验", "no-verify-hostname"},
		},
		{
			name: "证书缺少 IP SAN",
			conn: tlsConn,
			err:  errors.New("x509: cannot validate certificate for 10.80.2.1 because it doesn't contain any IP SANs"),
			want: []string{"跳过 hostname 校验", "no-verify-hostname"},
		},
		{
			name: "CN-only 证书无 SAN（真实集群现象）",
			conn: tlsConn,
			err:  errors.New("tls: failed to verify certificate: x509: certificate relies on legacy Common Name field, use SANs instead"),
			want: []string{"跳过 hostname 校验", "no-verify-hostname"},
		},
		{
			name: "证书链不可信",
			conn: tlsConn,
			err:  errors.New("tls: failed to verify certificate: x509: certificate signed by unknown authority"),
			want: []string{"证书链", "CA"},
		},
		{
			name: "网络超时",
			conn: tlsConn,
			err:  errors.New("dial tcp 10.80.2.9:7001: i/o timeout"),
			want: []string{"网络", "VPN"},
		},
		{
			name: "密码错误",
			conn: tlsConn,
			err:  errors.New("WRONGPASS invalid username-password pair or user is disabled"),
			want: []string{"密码"},
		},
		{
			name: "未认证",
			conn: config.Connection{},
			err:  errors.New("NOAUTH Authentication required"),
			want: []string{"密码"},
		},
		{
			name: "非 TLS 未知错误保留原文",
			conn: config.Connection{},
			err:  errors.New("boom"),
			want: []string{"boom", "连接失败"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := DiagnoseFailure(tc.conn, tc.err)
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Fatalf("诊断信息缺少 %q：\n%s", want, got)
				}
			}
		})
	}
}

func TestDiagnoseFailureNil(t *testing.T) {
	if got := DiagnoseFailure(config.Connection{}, nil); got != "" {
		t.Fatalf("nil 错误应返回空字符串，实际: %q", got)
	}
}

// stubClient 只实现 Close，其余方法由内嵌的 nil 接口兜底；注册表测试只关心缓存与关闭。
type stubClient struct {
	redis.UniversalClient
	closed atomic.Int32
}

func (s *stubClient) Close() error {
	s.closed.Add(1)
	return nil
}

func TestRegistryCachesByIDAndCloses(t *testing.T) {
	var created []*stubClient
	reg := &Registry{
		newClient: func(context.Context, config.Connection) (redis.UniversalClient, error) {
			c := &stubClient{}
			created = append(created, c)
			return c, nil
		},
	}

	base := config.Connection{ID: "conn-1", Host: "10.0.0.1", Port: 7001, Cluster: true}
	first, err := reg.Get(context.Background(), base)
	if err != nil {
		t.Fatalf("首次 Get 失败: %v", err)
	}
	again, err := reg.Get(context.Background(), base)
	if err != nil {
		t.Fatalf("第二次 Get 失败: %v", err)
	}
	if first != again {
		t.Fatal("同一 ID 且配置未变时应复用缓存客户端")
	}
	if len(created) != 1 {
		t.Fatalf("工厂应只调用 1 次，实际 %d 次", len(created))
	}

	// 同 ID 但主机变化：应重建并关闭旧客户端。
	changed := base
	changed.Host = "10.0.0.2"
	third, err := reg.Get(context.Background(), changed)
	if err != nil {
		t.Fatalf("配置变化后 Get 失败: %v", err)
	}
	if third == first {
		t.Fatal("配置变化后应返回新客户端")
	}
	if len(created) != 2 {
		t.Fatalf("工厂应调用 2 次，实际 %d 次", len(created))
	}
	if got := created[0].closed.Load(); got != 1 {
		t.Fatalf("旧客户端应被关闭 1 次，实际 %d 次", got)
	}

	reg.CloseAll()
	if got := created[1].closed.Load(); got != 1 {
		t.Fatalf("CloseAll 应关闭新客户端，实际关闭 %d 次", got)
	}
	// 再次 CloseAll 不应 panic，也不应重复关闭（缓存已清空）。
	reg.CloseAll()
	if got := created[1].closed.Load(); got != 1 {
		t.Fatalf("重复 CloseAll 不应重复关闭，实际 %d 次", got)
	}
}

func TestRegistryDoesNotCacheFactoryError(t *testing.T) {
	var calls atomic.Int32
	reg := &Registry{
		newClient: func(context.Context, config.Connection) (redis.UniversalClient, error) {
			calls.Add(1)
			return nil, errors.New("连接失败")
		},
	}
	for i := 0; i < 2; i++ {
		if _, err := reg.Get(context.Background(), config.Connection{ID: "bad"}); err == nil {
			t.Fatal("工厂报错时 Get 应返回错误")
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("失败结果不应缓存，工厂应调用 2 次，实际 %d 次", calls.Load())
	}
}

func TestSlotsToRanges(t *testing.T) {
	slots := []redis.ClusterSlot{
		{
			Start: 0,
			End:   5460,
			Nodes: []redis.ClusterNode{
				{Addr: "10.0.0.1:7001", ID: "master-1"},
				{Addr: "10.0.0.4:7004", ID: "replica-1"},
			},
		},
		{
			Start: 10923,
			End:   16383,
			Nodes: []redis.ClusterNode{
				{Addr: "[fd00::3]:7003", ID: "master-3"},
			},
		},
		{
			// 主节点地址非法：整行跳过，不能把从节点误当成主节点。
			Start: 5461,
			End:   10922,
			Nodes: []redis.ClusterNode{
				{Addr: "broken-address", ID: "bad-master"},
				{Addr: "10.0.0.9:7009", ID: "replica-9"},
			},
		},
	}

	ranges, err := slotsToRanges(slots)
	if err != nil {
		t.Fatalf("转换失败: %v", err)
	}
	if len(ranges) != 2 {
		t.Fatalf("应得到 2 段有效区间，实际 %d: %+v", len(ranges), ranges)
	}
	if ranges[0].Master.Host != "10.0.0.1" || ranges[0].Master.Port != 7001 || ranges[0].Master.ID != "master-1" {
		t.Fatalf("master 解析错误: %+v", ranges[0].Master)
	}
	if len(ranges[0].Replicas) != 1 || ranges[0].Replicas[0].Port != 7004 {
		t.Fatalf("replica 解析错误: %+v", ranges[0].Replicas)
	}
	if ranges[1].Master.Host != "fd00::3" || ranges[1].Master.Port != 7003 {
		t.Fatalf("IPv6 master 解析错误: %+v", ranges[1].Master)
	}
}

// 编译期确认 PingAndTopology 的返回类型符合 Task 8 的消费方式。
var _ func(context.Context, config.Connection) ([]topology.SlotRange, error) = PingAndTopology
