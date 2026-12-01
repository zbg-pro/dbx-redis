// Command sidecar 是 dbx-redis 插件的 Go 后端：stdio JSONL 协议，
// 把前端 RPC 分发到 config/rediscli/scanner/values/audit 各内部包。
package main

import (
	"log"
	"path/filepath"

	dbxpluginsdk "github.com/t8y2/dbx/plugins/sdk/go/dbx-plugin-sdk"

	"github.com/zbg-pro/dbx-redis/internal/audit"
	"github.com/zbg-pro/dbx-redis/internal/config"
	"github.com/zbg-pro/dbx-redis/internal/rediscli"
	"github.com/zbg-pro/dbx-redis/internal/scanner"
)

const (
	pluginID      = "pro.zbg.dbx-redis"
	pluginVersion = "0.1.0"
)

// metadata 返回宿主握手用的插件标识（测试也复用，保证与入口一致）。
func metadata() dbxpluginsdk.Metadata {
	return dbxpluginsdk.Metadata{ID: pluginID, Version: pluginVersion}
}

func main() {
	// 宿主通过 DBX_PLUGIN_DATA_DIR 指定持久化目录；配置与审计都落在这里。
	dir, err := dbxpluginsdk.EnsureDataDir()
	if err != nil {
		log.Fatalf("无法初始化插件数据目录: %v", err)
	}

	registry := rediscli.NewRegistry()
	defer registry.CloseAll()

	handler := NewHandler(
		config.NewStore(filepath.Join(dir, "connections.json")),
		scanner.NewScanner(),
		audit.NewWriter(filepath.Join(dir, "audit.log")),
		registry,
	)

	server := dbxpluginsdk.NewServer(metadata(), handler)
	if err := server.Serve(); err != nil {
		log.Fatalf("sidecar 运行失败: %v", err)
	}
}
