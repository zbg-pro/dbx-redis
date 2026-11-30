package rediscli

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/zbg-pro/dbx-redis/internal/config"
	"github.com/zbg-pro/dbx-redis/internal/topology"
)

const (
	// dialTimeout 是建立 TCP/TLS 连接的单次超时。
	dialTimeout = 5 * time.Second
	// probeTimeout 是诊断阶段额外发起 TLS 握手的超时。
	probeTimeout = 5 * time.Second
	// maxRetries 压低 go-redis 默认重试次数，避免连接失败时界面长时间无响应。
	maxRetries = 1
)

// NewClient 按配置创建单机或集群客户端，并立即 PING 验证连通性。
// 失败时返回已翻译成中文的错误，且不会泄漏底层连接。
func NewClient(ctx context.Context, c config.Connection) (redis.UniversalClient, error) {
	tlsCfg, err := BuildTLSConfig(c)
	if err != nil {
		return nil, err
	}

	addr := net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	var client redis.UniversalClient
	if c.Cluster {
		client = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:       []string{addr},
			Password:    c.Password,
			TLSConfig:   tlsCfg,
			DialTimeout: dialTimeout,
			MaxRetries:  maxRetries,
		})
	} else {
		client = redis.NewClient(&redis.Options{
			Addr:        addr,
			Password:    c.Password,
			DB:          c.DB,
			TLSConfig:   tlsCfg,
			DialTimeout: dialTimeout,
			MaxRetries:  maxRetries,
		})
	}

	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, errors.New(DiagnoseFailure(c, err))
	}
	return client, nil
}

// cachedClient 是注册表中的一个缓存条目；fingerprint 用于识别同 ID 下配置变更。
type cachedClient struct {
	client      redis.UniversalClient
	fingerprint string
}

// Registry 按连接 ID 缓存客户端，支持配置变更后自动重建与统一关闭。
// 零值即可使用。
type Registry struct {
	mu        sync.Mutex
	clients   map[string]cachedClient
	newClient func(context.Context, config.Connection) (redis.UniversalClient, error)
}

// NewRegistry 创建一个空的连接注册表。
func NewRegistry() *Registry {
	return &Registry{}
}

// Get 返回连接对应的客户端：缓存命中时直接复用；同一 ID 的配置发生变化时
// 关闭旧客户端并重建。Get 返回的客户端由 Registry 统一管理，调用方不要自行关闭。
func (r *Registry) Get(ctx context.Context, c config.Connection) (redis.UniversalClient, error) {
	key, fingerprint := cacheIdentity(c)

	r.mu.Lock()
	if entry, ok := r.clients[key]; ok && entry.fingerprint == fingerprint {
		client := entry.client
		r.mu.Unlock()
		return client, nil
	}
	factory := r.newClient
	r.mu.Unlock()

	if factory == nil {
		factory = NewClient
	}
	client, err := factory(ctx, c)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	if r.clients == nil {
		r.clients = make(map[string]cachedClient)
	}
	// 并发 Get 时可能已有别的协程先建好，复用它并关闭本次多余连接。
	if entry, ok := r.clients[key]; ok && entry.fingerprint == fingerprint {
		r.mu.Unlock()
		_ = client.Close()
		return entry.client, nil
	}
	old, replaced := r.clients[key]
	r.clients[key] = cachedClient{client: client, fingerprint: fingerprint}
	r.mu.Unlock()

	if replaced {
		_ = old.client.Close()
	}
	return client, nil
}

// CloseAll 关闭并清空所有缓存客户端；可重复调用。
func (r *Registry) CloseAll() {
	r.mu.Lock()
	clients := r.clients
	r.clients = nil
	r.mu.Unlock()

	for _, entry := range clients {
		_ = entry.client.Close()
	}
}

// cacheIdentity 计算缓存键与配置指纹：有 ID 时按 ID 缓存，
// 无 ID 的临时连接按配置参数缓存，保证 CloseAll 仍能回收。
func cacheIdentity(c config.Connection) (key, fingerprint string) {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d\x00%s\x00%t\x00%s\x00%s\x00%t\x00%t\x00%d",
		c.ID, c.Host, c.Port, c.Password, c.TLS, c.CACertPath, c.CAPem, c.SkipHostnameVerify, c.Cluster, c.DB)))
	fingerprint = hex.EncodeToString(sum[:])
	if c.ID != "" {
		return c.ID, fingerprint
	}
	return "adhoc:" + fingerprint, fingerprint
}

// PingAndTopology 连接并 PING 成功后返回集群拓扑；
// 单机连接按约定返回空切片（单机没有 CLUSTER SLOTS）。
func PingAndTopology(ctx context.Context, c config.Connection) ([]topology.SlotRange, error) {
	client, err := NewClient(ctx, c)
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Close() }()

	ranges, err := Topology(ctx, client)
	if err != nil {
		return nil, errors.New(DiagnoseFailure(c, err))
	}
	return ranges, nil
}

// Topology 读取已建立客户端的槽位拓扑：集群客户端执行 CLUSTER SLOTS，
// 单机客户端按约定返回空切片。复用 Registry 缓存的客户端可避免每页扫描
// 都重新建连。
func Topology(ctx context.Context, client redis.UniversalClient) ([]topology.SlotRange, error) {
	cluster, ok := client.(*redis.ClusterClient)
	if !ok {
		return []topology.SlotRange{}, nil
	}

	slots, err := cluster.ClusterSlots(ctx).Result()
	if err != nil {
		return nil, err
	}
	return slotsToRanges(slots)
}

// slotsToRanges 把 go-redis 的 CLUSTER SLOTS 结果转成 topology 的通用形态，
// 复用 topology.ParseClusterSlots 的校验与排序逻辑。
func slotsToRanges(slots []redis.ClusterSlot) ([]topology.SlotRange, error) {
	rows := make([]any, 0, len(slots))
	for _, slot := range slots {
		row := []any{slot.Start, slot.End}
		valid := true
		for i, node := range slot.Nodes {
			host, port, ok := splitAddr(node.Addr)
			if !ok {
				// 主节点地址必须可用；从节点地址异常则跳过该节点。
				if i == 0 {
					valid = false
					break
				}
				continue
			}
			row = append(row, []any{host, port, node.ID})
		}
		if !valid {
			continue
		}
		rows = append(rows, row)
	}
	return topology.ParseClusterSlots(rows)
}

// splitAddr 拆分 Redis 节点的 "host:port"（兼容 IPv6）。
func splitAddr(addr string) (string, int, bool) {
	host, portText, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return "", 0, false
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port <= 0 || port > 65535 {
		return "", 0, false
	}
	return host, port, true
}

// DiagnoseFailure 把连接错误映射成可执行的中文提示。
// 已知错误直接按关键字给出建议；启用 TLS 的未知错误会再探测一次入口握手，
// 用真实的 TLS 错误替代上层可能含糊的报错。
func DiagnoseFailure(c config.Connection, err error) string {
	if err == nil {
		return ""
	}
	if hint := explainError(err.Error()); hint != "" {
		return hint
	}

	if c.TLS {
		if probeErr := probeTLS(c); probeErr != nil {
			if hint := explainError(probeErr.Error()); hint != "" {
				return hint
			}
			return fmt.Sprintf("TLS 连接失败：%v\n请检查网络（VPN）、CA 证书路径与服务器证书是否有效。", probeErr)
		}
		return fmt.Sprintf("%v\n入口 TLS 可达，请依次检查：① 密码是否正确；② 是否应勾选「集群模式」；"+
			"③ 集群内部节点是 IP 时证书通常不含 IP SAN，需勾选「跳过 hostname 校验」（等价 redis-cli --no-verify-hostname）。", err)
	}
	return fmt.Sprintf("连接失败：%v\n请检查主机/端口、密码与网络（VPN）是否可达。", err)
}

// explainError 按错误关键字给出中文建议；未命中返回空字符串。
func explainError(raw string) string {
	lower := strings.ToLower(raw)
	switch {
	case containsAny(lower,
		"certificate is valid for",
		"certificate is not valid for",
		"not valid for any names",
		"doesn't contain any ip sans",
		"does not contain any ip sans",
		"relies on legacy common name field"):
		return fmt.Sprintf("TLS 证书 hostname 校验失败：证书不包含当前访问地址的 SAN。\n"+
			"请在连接配置中勾选「跳过 hostname 校验」（等价 redis-cli --no-verify-hostname），CA 链验证仍会保留。\n原始错误：%s", raw)
	case containsAny(lower,
		"unknown authority",
		"unable to verify",
		"certificate signed by",
		"failed to verify certificate",
		"x509:"):
		return fmt.Sprintf("TLS 证书链验证失败：请检查 CA 证书（caCertPath/caPem）是否与服务器同一张 CA，以及证书是否过期。\n原始错误：%s", raw)
	case containsAny(lower, "wrongpass", "noauth", "invalid password", "invalid username-password", "authentication required"):
		return fmt.Sprintf("认证失败：请检查连接密码是否正确。\n原始错误：%s", raw)
	case containsAny(lower, "i/o timeout", "context deadline exceeded", "timeout", "no such host",
		"network is unreachable", "connection refused", "connection reset"):
		return fmt.Sprintf("无法连接：请检查主机/端口是否正确，以及是否在公司网络/VPN 内。\n原始错误：%s", raw)
	}
	return ""
}

// probeTLS 用与正式连接一致的 TLS 配置探测入口，返回真实握手错误。
func probeTLS(c config.Connection) error {
	tlsCfg, err := BuildTLSConfig(c)
	if err != nil {
		return err
	}
	dialer := &net.Dialer{Timeout: probeTimeout}
	conn, err := tls.DialWithDialer(dialer, "tcp", net.JoinHostPort(c.Host, strconv.Itoa(c.Port)), tlsCfg)
	if err != nil {
		return err
	}
	return conn.Close()
}

func containsAny(text string, needles ...string) bool {
	for _, needle := range needles {
		if strings.Contains(text, needle) {
			return true
		}
	}
	return false
}
