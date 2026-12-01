package audit

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// readRows 读取 JSONL 文件并按行解析，供断言行数与字段。
func readRows(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取审计文件失败：%v", err)
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil
	}
	lines := strings.Split(trimmed, "\n")
	rows := make([]map[string]any, 0, len(lines))
	for i, line := range lines {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("第 %d 行不是合法 JSON：%v（%q）", i+1, err, line)
		}
		rows = append(rows, row)
	}
	return rows
}

func TestWriterRecordWritesJSONLWithTime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	w := NewWriter(path)
	ctx := context.Background()

	if err := w.Record(ctx, map[string]any{"command": "setString", "key": "it-k"}); err != nil {
		t.Fatalf("Record 失败：%v", err)
	}

	rows := readRows(t, path)
	if len(rows) != 1 {
		t.Fatalf("行数 = %d，want 1", len(rows))
	}
	if rows[0]["command"] != "setString" {
		t.Fatalf("command = %v，want setString", rows[0]["command"])
	}
	rawTime, ok := rows[0]["time"].(string)
	if !ok || rawTime == "" {
		t.Fatalf("time = %v，want 非空字符串", rows[0]["time"])
	}
	if _, err := time.Parse(time.RFC3339, rawTime); err != nil {
		t.Fatalf("time %q 不是 RFC3339：%v", rawTime, err)
	}
}

func TestWriterRecordAppendsLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	w := NewWriter(path)
	ctx := context.Background()

	if err := w.Record(ctx, map[string]any{"command": "hset"}); err != nil {
		t.Fatalf("第一条 Record 失败：%v", err)
	}
	if err := w.Record(ctx, map[string]any{"command": "hdel"}); err != nil {
		t.Fatalf("第二条 Record 失败：%v", err)
	}

	rows := readRows(t, path)
	if len(rows) != 2 {
		t.Fatalf("行数 = %d，want 2", len(rows))
	}
	if rows[0]["command"] != "hset" || rows[1]["command"] != "hdel" {
		t.Fatalf("追加顺序错误：%v / %v", rows[0]["command"], rows[1]["command"])
	}
}

func TestWriterRecordFailsWhenDirectoryUnwritable(t *testing.T) {
	// Windows 没有 POSIX 目录权限语义（Chmod 只切只读属性，不影响目录内新建文件），跳过。
	if runtime.GOOS == "windows" {
		t.Skip("Windows 无法用目录权限模拟不可写，跳过")
	}
	if os.Geteuid() == 0 {
		t.Skip("root 无视目录权限，跳过")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("chmod 失败：%v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	w := NewWriter(filepath.Join(dir, "audit.log"))
	if err := w.Record(context.Background(), map[string]any{"command": "setString"}); err == nil {
		t.Fatal("目录不可写时 Record 应返回错误")
	}
}

func TestWriterRecordCreatesNestedDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "deeper", "audit.log")
	w := NewWriter(path)

	if err := w.Record(context.Background(), map[string]any{"command": "persist"}); err != nil {
		t.Fatalf("Record 失败：%v", err)
	}
	dirInfo, err := os.Stat(filepath.Dir(path))
	if err != nil {
		t.Fatalf("目录未创建：%v", err)
	}
	if !dirInfo.IsDir() {
		t.Fatalf("%s 不是目录", filepath.Dir(path))
	}
	fileInfo, err := os.Stat(path)
	if err != nil {
		t.Fatalf("审计文件未创建：%v", err)
	}
	// Windows 以只读属性模拟权限，Mode().Perm() 恒为 0666/0777，跳过 POSIX 位断言。
	if runtime.GOOS != "windows" {
		if got := dirInfo.Mode().Perm(); got != 0o700 {
			t.Fatalf("审计目录权限 = %o，want 700", got)
		}
		if got := fileInfo.Mode().Perm(); got != 0o600 {
			t.Fatalf("审计文件权限 = %o，want 600", got)
		}
	}
	if rows := readRows(t, path); len(rows) != 1 {
		t.Fatalf("行数 = %d，want 1", len(rows))
	}
}
