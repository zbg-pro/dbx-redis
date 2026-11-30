// Package rediscli 负责按连接配置构建单机/集群 Redis 客户端、
// 缓存活动连接，并把连接失败翻译成可执行的中文提示。
package rediscli

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/zbg-pro/dbx-redis/internal/config"
)

// BuildTLSConfig 按连接配置构建 TLS 配置：
//   - TLS 未开启：返回 (nil, nil)；
//   - CA 来源优先 CACertPath，其次内联 CAPem；
//   - SkipHostnameVerify=true 时设置 InsecureSkipVerify 并挂上自定义
//     VerifyConnection，手动校验 CA 链但传入空 DNSName——
//     等价 redis-cli --no-verify-hostname 的语义。
func BuildTLSConfig(c config.Connection) (*tls.Config, error) {
	if !c.TLS {
		return nil, nil
	}

	pool, err := loadCAPool(c)
	if err != nil {
		return nil, err
	}

	cfg := &tls.Config{RootCAs: pool}
	if c.SkipHostnameVerify {
		// InsecureSkipVerify 关闭 Go 默认的“链 + hostname”整体校验；
		// VerifyConnection 再把链校验补回来，只放过 hostname 这一项。
		cfg.InsecureSkipVerify = true
		cfg.VerifyConnection = func(state tls.ConnectionState) error {
			return verifyChain(pool, state)
		}
	}
	return cfg, nil
}

// loadCAPool 读取并解析 CA 证书，返回信任池。
func loadCAPool(c config.Connection) (*x509.CertPool, error) {
	var (
		pemData []byte
		source  string
	)
	switch {
	case strings.TrimSpace(c.CACertPath) != "":
		data, err := os.ReadFile(c.CACertPath)
		if err != nil {
			return nil, fmt.Errorf("读取 CA 证书 %s 失败: %w", c.CACertPath, err)
		}
		pemData = data
		source = c.CACertPath
	case strings.TrimSpace(c.CAPem) != "":
		pemData = []byte(c.CAPem)
		source = "内联 caPem"
	default:
		return nil, errors.New("TLS 已开启但未配置 CA 证书（caCertPath 或 caPem 至少填写一项）")
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("CA 证书解析失败：%s 中未找到有效的 PEM 证书", source)
	}
	return pool, nil
}

// verifyChain 只验证 CA 链（含有效期与用途），不校验 hostname。
// 叶子证书之下的证书作为中间证书加入，适配“根 CA → 中间 CA → 服务器证书”的链路。
func verifyChain(pool *x509.CertPool, state tls.ConnectionState) error {
	if len(state.PeerCertificates) == 0 {
		return errors.New("TLS 对端未提供证书")
	}

	opts := x509.VerifyOptions{
		Roots:         pool,
		Intermediates: x509.NewCertPool(),
		// DNSName 留空：只验链，不验 hostname。
	}
	for _, cert := range state.PeerCertificates[1:] {
		opts.Intermediates.AddCert(cert)
	}
	if _, err := state.PeerCertificates[0].Verify(opts); err != nil {
		return fmt.Errorf("证书链校验失败: %w", err)
	}
	return nil
}
