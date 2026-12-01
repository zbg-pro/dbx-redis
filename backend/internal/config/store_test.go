package config

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// skipOnWindowsForPerm 判断是否应跳过 POSIX 权限位断言：
// Windows 只用只读属性模拟权限，os.Stat().Mode().Perm() 恒为 0666/0777。
func skipOnWindowsForPerm(t *testing.T) bool {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Log("Windows 以属性模拟权限，无法断言 POSIX 位，跳过权限断言")
		return true
	}
	return false
}

func newTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "data", "connections.json")
	return NewStore(path), path
}

func TestSaveGeneratesIDAndWritesFile(t *testing.T) {
	store, path := newTestStore(t)

	saved, err := store.Save(Connection{Name: "local", Host: "127.0.0.1", Port: 6379})
	if err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if saved.ID == "" {
		t.Fatal("Save() did not generate an ID")
	}
	if len(saved.ID) != 36 || saved.ID[8] != '-' || saved.ID[13] != '-' || saved.ID[18] != '-' || saved.ID[23] != '-' {
		t.Fatalf("Save() ID = %q, want UUID form", saved.ID)
	}
	if saved.Name != "local" || saved.Host != "127.0.0.1" || saved.Port != 6379 {
		t.Fatalf("Save() returned %+v, want the submitted fields preserved", saved)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	dirInfo, err := os.Stat(filepath.Dir(path))
	if err != nil {
		t.Fatalf("stat %s: %v", filepath.Dir(path), err)
	}
	if !skipOnWindowsForPerm(t) {
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("file mode = %04o, want 0600", perm)
		}
		if perm := dirInfo.Mode().Perm(); perm != 0o700 {
			t.Fatalf("dir mode = %04o, want 0700", perm)
		}
	}
}

func TestSaveRejectsInvalidConnection(t *testing.T) {
	store, path := newTestStore(t)

	if _, err := store.Save(Connection{Host: "127.0.0.1", Port: 6379}); err == nil {
		t.Fatal("Save() with empty name: want error, got nil")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("file %s should not exist after rejected save, stat err = %v", path, err)
	}
}

func TestLoadMissingFileReturnsEmpty(t *testing.T) {
	store, _ := newTestStore(t)

	got, err := store.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got == nil {
		t.Fatal("Load() = nil, want empty slice")
	}
	if len(got) != 0 {
		t.Fatalf("Load() = %+v, want empty", got)
	}
}

func TestLoadEmptyFileReturnsEmpty(t *testing.T) {
	store, path := newTestStore(t)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := store.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("Load() = %+v, want empty", got)
	}
}

func TestLoadReturnsAllConnections(t *testing.T) {
	store, _ := newTestStore(t)

	first, err := store.Save(Connection{Name: "a", Host: "10.0.0.1", Port: 6379, DB: 2})
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Save(Connection{Name: "b", Host: "10.0.0.2", Port: 6380, TLS: true, Cluster: true})
	if err != nil {
		t.Fatal(err)
	}

	got, err := store.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("Load() returned %d connections, want 2", len(got))
	}
	byID := map[string]Connection{}
	for _, c := range got {
		byID[c.ID] = c
	}
	if byID[first.ID].Host != "10.0.0.1" || byID[first.ID].DB != 2 {
		t.Fatalf("first connection round-trip = %+v", byID[first.ID])
	}
	if !byID[second.ID].TLS || !byID[second.ID].Cluster {
		t.Fatalf("second connection round-trip = %+v", byID[second.ID])
	}
}

func TestSaveUpsertsByID(t *testing.T) {
	store, _ := newTestStore(t)

	saved, err := store.Save(Connection{Name: "before", Host: "10.0.0.1", Port: 6379})
	if err != nil {
		t.Fatal(err)
	}
	saved.Name = "after"
	saved.Port = 6380
	updated, err := store.Save(saved)
	if err != nil {
		t.Fatal(err)
	}
	if updated.ID != saved.ID {
		t.Fatalf("Save() ID = %q, want %q", updated.ID, saved.ID)
	}

	got, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("Load() returned %d connections, want 1", len(got))
	}
	if got[0].Name != "after" || got[0].Port != 6380 {
		t.Fatalf("Load() = %+v, want upserted values", got[0])
	}
}

func TestDeleteRemovesConnection(t *testing.T) {
	store, _ := newTestStore(t)

	saved, err := store.Save(Connection{Name: "a", Host: "10.0.0.1", Port: 6379})
	if err != nil {
		t.Fatal(err)
	}

	removed, err := store.Delete(saved.ID)
	if err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if !removed {
		t.Fatal("Delete() = false, want true")
	}

	got, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("Load() after Delete() = %+v, want empty", got)
	}
}

func TestDeleteMissingReturnsFalse(t *testing.T) {
	store, _ := newTestStore(t)

	removed, err := store.Delete("no-such-id")
	if err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if removed {
		t.Fatal("Delete() = true for missing id, want false")
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		conn    Connection
		wantErr bool
	}{
		{
			name: "valid minimal",
			conn: Connection{Name: "a", Host: "127.0.0.1", Port: 6379},
		},
		{
			name: "valid port bounds",
			conn: Connection{Name: "a", Host: "127.0.0.1", Port: 1},
		},
		{
			name: "valid port upper bound",
			conn: Connection{Name: "a", Host: "127.0.0.1", Port: 65535},
		},
		{
			name: "valid cluster with db 0",
			conn: Connection{Name: "a", Host: "127.0.0.1", Port: 6379, Cluster: true},
		},
		{
			name:    "missing name",
			conn:    Connection{Host: "127.0.0.1", Port: 6379},
			wantErr: true,
		},
		{
			name:    "missing host",
			conn:    Connection{Name: "a", Port: 6379},
			wantErr: true,
		},
		{
			name:    "port zero",
			conn:    Connection{Name: "a", Host: "127.0.0.1", Port: 0},
			wantErr: true,
		},
		{
			name:    "port too large",
			conn:    Connection{Name: "a", Host: "127.0.0.1", Port: 70000},
			wantErr: true,
		},
		{
			name:    "cluster with non-zero db",
			conn:    Connection{Name: "a", Host: "127.0.0.1", Port: 6379, Cluster: true, DB: 1},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Validate(tt.conn)
			if tt.wantErr && err == nil {
				t.Fatal("Validate() = nil, want error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

func TestSanitize(t *testing.T) {
	conn := Connection{
		ID:                 "id-1",
		Name:               "prod",
		Host:               "10.0.0.1",
		Port:               6379,
		Password:           "s3cret",
		TLS:                true,
		CACertPath:         "/tmp/ca.pem",
		CAPem:              "-----BEGIN CERTIFICATE-----",
		SkipHostnameVerify: true,
		DB:                 3,
	}

	got := Sanitize(conn)

	if _, ok := got["password"]; ok {
		t.Fatal("Sanitize() leaked password")
	}
	if has, ok := got["hasPassword"].(bool); !ok || !has {
		t.Fatalf("Sanitize() hasPassword = %v (present %v), want true", got["hasPassword"], ok)
	}
	if got["id"] != "id-1" || got["name"] != "prod" || got["host"] != "10.0.0.1" {
		t.Fatalf("Sanitize() identity fields = %v", got)
	}
	if got["port"] != 6379 || got["db"] != 3 {
		t.Fatalf("Sanitize() numeric fields = %v", got)
	}
	if got["tls"] != true || got["skipHostnameVerify"] != true {
		t.Fatalf("Sanitize() bool fields = %v", got)
	}
	if got["caCertPath"] != "/tmp/ca.pem" || got["caPem"] != "-----BEGIN CERTIFICATE-----" {
		t.Fatalf("Sanitize() CA fields = %v", got)
	}

	empty := Sanitize(Connection{Name: "no-pass", Host: "127.0.0.1", Port: 6379})
	if has := empty["hasPassword"].(bool); has {
		t.Fatalf("Sanitize() hasPassword = true for empty password")
	}
}
