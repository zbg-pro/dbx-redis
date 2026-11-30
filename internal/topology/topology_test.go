package topology

import (
	"encoding/json"
	"testing"
)

// sampleSlots 返回一个乱序的三主集群 CLUSTER SLOTS 结构，
// 与真实 JSON 反序列化形态一致：外层 []any，槽位为 float64/int。
func sampleSlots() []any {
	return []any{
		[]any{5461, 10922, []any{"10.80.5.37", 7004, "id37"}, []any{"10.80.5.34", 7005, "id34"}},
		[]any{10923, 16383, []any{"10.80.5.38", 7008, "id38"}},
		[]any{0, 5460, []any{"10.80.5.36", 7006, "id36"}, []any{"10.80.5.33", 7003, "id33"}},
	}
}

func TestParseClusterSlots(t *testing.T) {
	ranges, err := ParseClusterSlots(sampleSlots())
	if err != nil {
		t.Fatalf("ParseClusterSlots() error = %v", err)
	}
	if len(ranges) != 3 {
		t.Fatalf("len(ranges) = %d, want 3", len(ranges))
	}

	want := []SlotRange{
		{
			Start: 0, End: 5460,
			Master:   Node{Host: "10.80.5.36", Port: 7006, ID: "id36"},
			Replicas: []Node{{Host: "10.80.5.33", Port: 7003, ID: "id33"}},
		},
		{
			Start: 5461, End: 10922,
			Master:   Node{Host: "10.80.5.37", Port: 7004, ID: "id37"},
			Replicas: []Node{{Host: "10.80.5.34", Port: 7005, ID: "id34"}},
		},
		{
			Start: 10923, End: 16383,
			Master:   Node{Host: "10.80.5.38", Port: 7008, ID: "id38"},
			Replicas: nil,
		},
	}

	for i := range want {
		if ranges[i].Start != want[i].Start || ranges[i].End != want[i].End {
			t.Errorf("ranges[%d] = [%d,%d], want [%d,%d]", i,
				ranges[i].Start, ranges[i].End, want[i].Start, want[i].End)
		}
		if ranges[i].Master != want[i].Master {
			t.Errorf("ranges[%d].Master = %+v, want %+v", i, ranges[i].Master, want[i].Master)
		}
		if len(ranges[i].Replicas) != len(want[i].Replicas) {
			t.Fatalf("len(ranges[%d].Replicas) = %d, want %d", i,
				len(ranges[i].Replicas), len(want[i].Replicas))
		}
		for j := range want[i].Replicas {
			if ranges[i].Replicas[j] != want[i].Replicas[j] {
				t.Errorf("ranges[%d].Replicas[%d] = %+v, want %+v", i, j,
					ranges[i].Replicas[j], want[i].Replicas[j])
			}
		}
	}
}

// TestParseClusterSlotsFromJSON 覆盖真实链路：编码后再反序列化成 []any，
// 此时整数都是 float64，host/id 是 string。
func TestParseClusterSlotsFromJSON(t *testing.T) {
	raw := `[[0,5460,["10.80.5.36",7006,"id36"],["10.80.5.33",7003,"id33"]],` +
		`[5461,10922,["10.80.5.37",7004,"id37"]]]`
	var reply []any
	if err := json.Unmarshal([]byte(raw), &reply); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}

	ranges, err := ParseClusterSlots(reply)
	if err != nil {
		t.Fatalf("ParseClusterSlots() error = %v", err)
	}
	if len(ranges) != 2 {
		t.Fatalf("len(ranges) = %d, want 2", len(ranges))
	}
	if got := ranges[0].Master; got != (Node{Host: "10.80.5.36", Port: 7006, ID: "id36"}) {
		t.Errorf("ranges[0].Master = %+v", got)
	}
	if got := ranges[1].Master; got != (Node{Host: "10.80.5.37", Port: 7004, ID: "id37"}) {
		t.Errorf("ranges[1].Master = %+v", got)
	}
}

func TestParseClusterSlotsTolerant(t *testing.T) {
	reply := []any{
		"not-a-row",
		[]any{0, 100},
		[]any{0, 5460, "not-a-node"},
		[]any{0, 5460, []any{"10.0.0.1", "7006", 42}, []any{"10.0.0.2", float64(7003)}},
	}
	ranges, err := ParseClusterSlots(reply)
	if err != nil {
		t.Fatalf("ParseClusterSlots() error = %v", err)
	}
	if len(ranges) != 1 {
		t.Fatalf("len(ranges) = %d, want 1 (畸形行应被跳过)", len(ranges))
	}
	got := ranges[0]
	if got.Master != (Node{Host: "10.0.0.1", Port: 7006, ID: "42"}) {
		t.Errorf("Master = %+v", got.Master)
	}
	if len(got.Replicas) != 1 || got.Replicas[0] != (Node{Host: "10.0.0.2", Port: 7003}) {
		t.Errorf("Replicas = %+v", got.Replicas)
	}
}

func TestParseClusterSlotsInvalidBounds(t *testing.T) {
	_, err := ParseClusterSlots([]any{
		[]any{5460, 0, []any{"10.0.0.1", 7006}},
	})
	if err == nil {
		t.Fatal("ParseClusterSlots() error = nil, want error for start > end")
	}
}

func TestParseClusterSlotsEmpty(t *testing.T) {
	for _, reply := range [][]any{nil, {}} {
		ranges, err := ParseClusterSlots(reply)
		if err != nil {
			t.Fatalf("ParseClusterSlots(%v) error = %v", reply, err)
		}
		if len(ranges) != 0 {
			t.Fatalf("len(ranges) = %d, want 0", len(ranges))
		}
	}
}

func TestFindSlotOwner(t *testing.T) {
	ranges, err := ParseClusterSlots(sampleSlots())
	if err != nil {
		t.Fatalf("ParseClusterSlots() error = %v", err)
	}

	tests := []struct {
		slot int
		want *Node
	}{
		{0, &Node{Host: "10.80.5.36", Port: 7006, ID: "id36"}},
		{5460, &Node{Host: "10.80.5.36", Port: 7006, ID: "id36"}},
		{5461, &Node{Host: "10.80.5.37", Port: 7004, ID: "id37"}},
		{10922, &Node{Host: "10.80.5.37", Port: 7004, ID: "id37"}},
		{10923, &Node{Host: "10.80.5.38", Port: 7008, ID: "id38"}},
		{16383, &Node{Host: "10.80.5.38", Port: 7008, ID: "id38"}},
		{16384, nil},
		{-1, nil},
	}

	for _, tt := range tests {
		got := FindSlotOwner(ranges, tt.slot)
		if tt.want == nil {
			if got != nil {
				t.Errorf("FindSlotOwner(%d) = %+v, want nil", tt.slot, got)
			}
			continue
		}
		if got == nil || *got != *tt.want {
			t.Errorf("FindSlotOwner(%d) = %+v, want %+v", tt.slot, got, tt.want)
		}
	}

	if got := FindSlotOwner(nil, 0); got != nil {
		t.Errorf("FindSlotOwner(nil, 0) = %+v, want nil", got)
	}
}

func TestKeySlot(t *testing.T) {
	tests := []struct {
		key  string
		want int
	}{
		{"foo", 12182},
		{"bar", 5061},
		{"123456789", 12739},
	}
	for _, tt := range tests {
		if got := KeySlot(tt.key); got != tt.want {
			t.Errorf("KeySlot(%q) = %d, want %d", tt.key, got, tt.want)
		}
	}
}

func TestKeySlotHashTag(t *testing.T) {
	tests := []struct {
		key  string
		same string // 二者应落在同一 slot
	}{
		{"{user1000}.following", "user1000"},
		{"{user1000}.followers", "user1000"},
		// 第一个 { 后紧跟 } 视为空 tag，使用整串。
		{"foo{}{bar}", "foo{}{bar}"},
		// 只认第一个 { 与其后第一个 } 之间的内容。
		{"foo{{bar}}zap", "{bar"},
		// 没有闭合 } 时使用整串。
		{"foo{bar", "foo{bar"},
		// 没有 { 时使用整串。
		{"no-tag", "no-tag"},
	}
	for _, tt := range tests {
		if got, want := KeySlot(tt.key), KeySlot(tt.same); got != want {
			t.Errorf("KeySlot(%q) = %d, want same slot as %q (%d)", tt.key, got, tt.same, want)
		}
	}
}

func TestKeySlotRange(t *testing.T) {
	keys := []string{"", "a", "foo", "hello", "中文", "{x}", "a{b}c"}
	for _, key := range keys {
		if slot := KeySlot(key); slot < 0 || slot >= 16384 {
			t.Errorf("KeySlot(%q) = %d, out of range", key, slot)
		}
	}
}
