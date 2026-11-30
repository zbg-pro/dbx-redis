// Package config 负责插件连接配置的权威存储（DBX_PLUGIN_DATA_DIR/connections.json）。
package config

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Connection 是一条 Redis 连接配置，字段与前端连接对象一一对应。
type Connection struct {
	ID                 string `json:"id"`
	Name               string `json:"name"`
	Host               string `json:"host"`
	Port               int    `json:"port"`
	Password           string `json:"password,omitempty"`
	TLS                bool   `json:"tls"`
	CACertPath         string `json:"caCertPath,omitempty"`
	CAPem              string `json:"caPem,omitempty"`
	SkipHostnameVerify bool   `json:"skipHostnameVerify"`
	Cluster            bool   `json:"cluster"`
	DB                 int    `json:"db"`
}

// Store 读写 connections.json；进程内用互斥锁串行化，避免并发覆盖。
type Store struct {
	path string
	mu   sync.Mutex
}

// NewStore 以 connections.json 的完整路径创建 Store。
func NewStore(path string) *Store {
	return &Store{path: path}
}

// Load 返回全部连接；文件不存在或为空时返回空切片（而非 nil）。
func (s *Store) Load() ([]Connection, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.load()
}

// Save 按 ID upsert；ID 为空时生成 UUID。无效配置返回错误且不落盘。
func (s *Store) Save(c Connection) (Connection, error) {
	if err := Validate(c); err != nil {
		return Connection{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	conns, err := s.load()
	if err != nil {
		return Connection{}, err
	}
	if c.ID == "" {
		id, err := newID()
		if err != nil {
			return Connection{}, err
		}
		c.ID = id
	}

	replaced := false
	for i := range conns {
		if conns[i].ID == c.ID {
			conns[i] = c
			replaced = true
			break
		}
	}
	if !replaced {
		conns = append(conns, c)
	}
	if err := s.persist(conns); err != nil {
		return Connection{}, err
	}
	return c, nil
}

// Delete 按 ID 删除连接；返回是否确实删除了一条。
func (s *Store) Delete(id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	conns, err := s.load()
	if err != nil {
		return false, err
	}

	kept := make([]Connection, 0, len(conns))
	found := false
	for _, c := range conns {
		if c.ID == id {
			found = true
			continue
		}
		kept = append(kept, c)
	}
	if !found {
		return false, nil
	}
	if err := s.persist(kept); err != nil {
		return false, err
	}
	return true, nil
}

// Validate 校验连接配置：名称与主机非空、端口 1-65535、集群模式 db 必须为 0。
func Validate(c Connection) error {
	if strings.TrimSpace(c.Name) == "" {
		return errors.New("连接名称不能为空")
	}
	if strings.TrimSpace(c.Host) == "" {
		return errors.New("主机地址不能为空")
	}
	if c.Port < 1 || c.Port > 65535 {
		return fmt.Errorf("端口必须在 1-65535 之间，当前为 %d", c.Port)
	}
	if c.Cluster && c.DB != 0 {
		return errors.New("集群模式不支持选择数据库，db 必须为 0")
	}
	return nil
}

// Sanitize 把连接转成可输出的 map：去掉 password，仅给出 hasPassword。
func Sanitize(c Connection) map[string]any {
	return map[string]any{
		"id":                 c.ID,
		"name":               c.Name,
		"host":               c.Host,
		"port":               c.Port,
		"hasPassword":        c.Password != "",
		"tls":                c.TLS,
		"caCertPath":         c.CACertPath,
		"caPem":              c.CAPem,
		"skipHostnameVerify": c.SkipHostnameVerify,
		"cluster":            c.Cluster,
		"db":                 c.DB,
	}
}

func (s *Store) load() ([]Connection, error) {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return []Connection{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("读取连接配置 %s 失败: %w", s.path, err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return []Connection{}, nil
	}

	var conns []Connection
	if err := json.Unmarshal(data, &conns); err != nil {
		return nil, fmt.Errorf("解析连接配置 %s 失败: %w", s.path, err)
	}
	if conns == nil {
		conns = []Connection{}
	}
	return conns, nil
}

func (s *Store) persist(conns []Connection) error {
	data, err := json.MarshalIndent(conns, "", "  ")
	if err != nil {
		return fmt.Errorf("编码连接配置失败: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建配置目录 %s 失败: %w", dir, err)
	}
	if err := os.WriteFile(s.path, data, 0o600); err != nil {
		return fmt.Errorf("写入连接配置 %s 失败: %w", s.path, err)
	}
	return nil
}

// newID 用 crypto/rand 生成 UUID v4，不引入第三方依赖。
func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("生成连接 ID 失败: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant RFC 4122
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32], nil
}
