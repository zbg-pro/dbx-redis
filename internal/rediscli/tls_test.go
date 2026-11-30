package rediscli

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zbg-pro/dbx-redis/internal/config"
)

// testCA 是一张自签 CA 及其密钥。
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T, commonName string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成 CA 私钥失败: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("签发 CA 失败: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("解析 CA 失败: %v", err)
	}
	return &testCA{cert: cert, key: key, pem: pemEncode(cert.Raw)}
}

// newTestCert 用 issuer 签发一张叶子证书；dnsNames 与 ips 决定 SAN。
func newTestCert(t *testing.T, issuer *testCA, commonName string, dnsNames []string, ips []net.IP) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成叶子私钥失败: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     dnsNames,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, issuer.cert, &key.PublicKey, issuer.key)
	if err != nil {
		t.Fatalf("签发叶子证书失败: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("解析叶子证书失败: %v", err)
	}
	return cert
}

func pemEncode(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestBuildTLSConfigDisabled(t *testing.T) {
	cfg, err := BuildTLSConfig(config.Connection{TLS: false})
	if err != nil {
		t.Fatalf("未开启 TLS 不应报错: %v", err)
	}
	if cfg != nil {
		t.Fatalf("未开启 TLS 应返回 nil 配置，实际 %+v", cfg)
	}
}

func TestBuildTLSConfigRequiresCA(t *testing.T) {
	_, err := BuildTLSConfig(config.Connection{TLS: true, SkipHostnameVerify: true})
	if err == nil {
		t.Fatal("TLS 开启但无 CA 应报错")
	}
	if !strings.Contains(err.Error(), "CA") {
		t.Fatalf("错误信息应提示 CA，实际: %v", err)
	}
}

func TestBuildTLSConfigInvalidPEM(t *testing.T) {
	_, err := BuildTLSConfig(config.Connection{TLS: true, CAPem: "not a certificate"})
	if err == nil {
		t.Fatal("非法 PEM 应报错")
	}
	if !strings.Contains(err.Error(), "CA") {
		t.Fatalf("错误信息应提示 CA，实际: %v", err)
	}
}

func TestBuildTLSConfigFromPath(t *testing.T) {
	ca := newTestCA(t, "redis-test-ca")
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, ca.pem, 0o600); err != nil {
		t.Fatalf("写入 CA 文件失败: %v", err)
	}

	cfg, err := BuildTLSConfig(config.Connection{TLS: true, CACertPath: path})
	if err != nil {
		t.Fatalf("从文件读取 CA 失败: %v", err)
	}
	if cfg.RootCAs == nil {
		t.Fatal("RootCAs 不应为空")
	}
	if cfg.InsecureSkipVerify {
		t.Fatal("未勾选跳过 hostname 时不应 InsecureSkipVerify")
	}
	if cfg.VerifyConnection != nil {
		t.Fatal("未勾选跳过 hostname 时不应设置自定义 VerifyConnection")
	}
}

// TestBuildTLSConfigFlagInvariant 锁定 Review Focus 1：只要跳过 hostname，
// 就必须用 VerifyConnection 手动做 CA 链验证；绝不允许“只跳过、不验证”。
func TestBuildTLSConfigFlagInvariant(t *testing.T) {
	ca := newTestCA(t, "redis-test-ca")
	cases := []struct {
		name     string
		ca       config.Connection
		skip     bool
		wantSkip bool
	}{
		{name: "内联 CA 且跳过 hostname", ca: config.Connection{CAPem: string(ca.pem)}, skip: true, wantSkip: true},
		{name: "内联 CA 且校验证书", ca: config.Connection{CAPem: string(ca.pem)}, skip: false, wantSkip: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.ca
			c.TLS = true
			c.SkipHostnameVerify = tc.skip
			cfg, err := BuildTLSConfig(c)
			if err != nil {
				t.Fatalf("构建 TLS 配置失败: %v", err)
			}
			if cfg.InsecureSkipVerify != tc.wantSkip {
				t.Fatalf("InsecureSkipVerify=%v, 期望 %v", cfg.InsecureSkipVerify, tc.wantSkip)
			}
			if tc.wantSkip && cfg.VerifyConnection == nil {
				t.Fatal("跳过 hostname 时必须设置 VerifyConnection 以保留链验证")
			}
			if !tc.wantSkip && cfg.VerifyConnection != nil {
				t.Fatal("校验证书时不应设置自定义 VerifyConnection")
			}
			// 安全不变量：启用 InsecureSkipVerify 时必须有 VerifyConnection 兜住链验证。
			if cfg.InsecureSkipVerify && cfg.VerifyConnection == nil {
				t.Fatal("InsecureSkipVerify 与 VerifyConnection 不能同时缺失链验证")
			}
		})
	}
}

// TestVerifyConnectionSkipsOnlyHostname 验证跳过 hostname 时链验证仍然生效。
func TestVerifyConnectionSkipsOnlyHostname(t *testing.T) {
	ca := newTestCA(t, "redis-test-ca")
	leaf := newTestCert(t, ca, "redis.internal", []string{"redis.internal"}, nil)

	cfg, err := BuildTLSConfig(config.Connection{TLS: true, CAPem: string(ca.pem), SkipHostnameVerify: true})
	if err != nil {
		t.Fatalf("构建 TLS 配置失败: %v", err)
	}

	// 证书 SAN 是 redis.internal，连接地址是 10.0.0.5：跳过 hostname 才能通过。
	state := tls.ConnectionState{
		ServerName:       "10.0.0.5",
		PeerCertificates: []*x509.Certificate{leaf},
	}
	if err := cfg.VerifyConnection(state); err != nil {
		t.Fatalf("跳过 hostname 时链验证应通过，实际: %v", err)
	}

	// 换一张无关 CA 后，同一张叶子证书必须失败（错误 CA 不能连上）。
	otherCA := newTestCA(t, "other-ca")
	wrongCfg, err := BuildTLSConfig(config.Connection{TLS: true, CAPem: string(otherCA.pem), SkipHostnameVerify: true})
	if err != nil {
		t.Fatalf("构建错误 CA 的 TLS 配置失败: %v", err)
	}
	if err := wrongCfg.VerifyConnection(state); err == nil {
		t.Fatal("CA 不匹配时 VerifyConnection 必须报错")
	}
}

// newSignedCA 用 issuer 签发一张中间 CA。
func newSignedCA(t *testing.T, issuer *testCA, commonName string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成中间 CA 私钥失败: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, issuer.cert, &key.PublicKey, issuer.key)
	if err != nil {
		t.Fatalf("签发中间 CA 失败: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("解析中间 CA 失败: %v", err)
	}
	return &testCA{cert: cert, key: key, pem: pemEncode(der)}
}

// TestVerifyConnectionUsesIntermediates 验证 VerifyConnection 会把链上的中间
// 证书加入 Intermediates，否则真实集群（根 CA → 中间 CA → 叶子）会校验失败。
func TestVerifyConnectionUsesIntermediates(t *testing.T) {
	root := newTestCA(t, "root-ca")
	interCA := newSignedCA(t, root, "intermediate-ca")
	leaf := newTestCert(t, interCA, "redis.internal", []string{"redis.internal"}, nil)

	cfg, err := BuildTLSConfig(config.Connection{TLS: true, CAPem: string(root.pem), SkipHostnameVerify: true})
	if err != nil {
		t.Fatalf("构建 TLS 配置失败: %v", err)
	}

	withIntermediate := tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{leaf, interCA.cert},
	}
	if err := cfg.VerifyConnection(withIntermediate); err != nil {
		t.Fatalf("带中间证书时链验证应通过，实际: %v", err)
	}

	withoutIntermediate := tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{leaf},
	}
	if err := cfg.VerifyConnection(withoutIntermediate); err == nil {
		t.Fatal("缺少中间证书时链验证必须失败")
	}
}
