// Package audit 以 JSONL 追加写的方式记录写操作留痕：
// 一行一条 JSON，自动补充 UTC 时间，便于事后审计与问题回溯。
package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Writer 把留痕追加到同一个 JSONL 文件；并发调用由互斥锁串行化。
type Writer struct {
	path string
	mu   sync.Mutex
}

// NewWriter 以审计文件完整路径创建 Writer。
func NewWriter(path string) *Writer {
	return &Writer{path: path}
}

// Record 追加一条留痕。time 默认为当前 UTC 时间（ISO8601 毫秒，与 Web 版一致），
// entry 里显式给出的 time 优先。目录不存在时按 0700 创建，文件以追加方式写入。
func (w *Writer) Record(ctx context.Context, entry map[string]any) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	row := make(map[string]any, len(entry)+1)
	row["time"] = time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	for k, v := range entry {
		row[k] = v
	}

	data, err := json.Marshal(row)
	if err != nil {
		return fmt.Errorf("审计记录序列化失败: %w", err)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(w.path), 0o700); err != nil {
		return fmt.Errorf("创建审计目录失败: %w", err)
	}
	file, err := os.OpenFile(w.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("打开审计文件失败: %w", err)
	}
	if _, err := file.Write(append(data, '\n')); err != nil {
		_ = file.Close()
		return fmt.Errorf("写入审计文件失败: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("关闭审计文件失败: %w", err)
	}
	return nil
}
