package codec

import (
	"strings"
	"testing"
)

func TestDecodeStringTextValues(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{"ascii", "hello"},
		{"chinese", "净流入 +12.5"},
		{"empty", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := DecodeString(tt.raw)
			if d.Encoding != "utf8" {
				t.Fatalf("Encoding = %q, want utf8", d.Encoding)
			}
			if d.Text == nil || *d.Text != tt.raw {
				t.Fatalf("Text = %v, want %q", d.Text, tt.raw)
			}
			if d.Hex != nil {
				t.Fatalf("Hex = %v, want nil", *d.Hex)
			}
			if !d.Editable {
				t.Fatal("Editable = false, want true")
			}
			if d.Truncated {
				t.Fatal("Truncated = true, want false")
			}
		})
	}
}

func TestDecodeStringBinary(t *testing.T) {
	d := DecodeString(string([]byte{0x0a, 0xff, 0x08, 0x01}))
	if d.Encoding != "hex" {
		t.Fatalf("Encoding = %q, want hex", d.Encoding)
	}
	if d.Text != nil {
		t.Fatalf("Text = %q, want nil", *d.Text)
	}
	if d.Hex == nil || *d.Hex != "0aff0801" {
		t.Fatalf("Hex = %v, want 0aff0801", d.Hex)
	}
	if d.Editable {
		t.Fatal("Editable = true, want false")
	}
	if d.Truncated {
		t.Fatal("Truncated = true, want false")
	}
}

func TestDecodeStringNonTextFallbacks(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		hex  string
	}{
		{"nul control char", "a\x00b", "610062"},
		{"incomplete multibyte", "\xe4\xb8", "e4b8"},
		{"lone continuation byte", "\x80", "80"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := DecodeString(tt.raw)
			if d.Encoding != "hex" {
				t.Fatalf("Encoding = %q, want hex", d.Encoding)
			}
			if d.Text != nil {
				t.Fatalf("Text = %q, want nil", *d.Text)
			}
			if d.Hex == nil || *d.Hex != tt.hex {
				t.Fatalf("Hex = %v, want %s", d.Hex, tt.hex)
			}
			if d.Editable {
				t.Fatal("Editable = true, want false")
			}
		})
	}
}

func TestTruncateWithinLimit(t *testing.T) {
	tests := []struct {
		raw      string
		maxBytes int
	}{
		{"12345", 5},
		{"12345", 10},
		{"", 0},
		{"中文", DefaultMaxBytes},
	}

	for _, tt := range tests {
		got, truncated := Truncate(tt.raw, tt.maxBytes)
		if got != tt.raw {
			t.Fatalf("Truncate(%q, %d) = %q, want %q", tt.raw, tt.maxBytes, got, tt.raw)
		}
		if truncated {
			t.Fatalf("Truncate(%q, %d) truncated = true, want false", tt.raw, tt.maxBytes)
		}
	}
}

func TestTruncateOverlong(t *testing.T) {
	raw := strings.Repeat("a", 100)
	got, truncated := Truncate(raw, 10)
	if !truncated {
		t.Fatal("Truncated = false, want true")
	}
	if got != strings.Repeat("a", 10) {
		t.Fatalf("Truncate() = %q, want 10 bytes", got)
	}
}

func TestTruncateKeepsRuneBoundary(t *testing.T) {
	// "中文字符" 共 12 字节，第 4 字节落在"中"与"文"之间，需回退到 3 字节。
	got, truncated := Truncate("中文字符", 4)
	if !truncated {
		t.Fatal("Truncated = false, want true")
	}
	if got != "中" {
		t.Fatalf("Truncate() = %q, want %q", got, "中")
	}
	if len(got) != 3 {
		t.Fatalf("Truncate() length = %d, want 3", len(got))
	}
}

func TestTruncateZeroMaxBytes(t *testing.T) {
	// 上限为 0 或负数时退化为空结果，而不是 panic。
	for _, maxBytes := range []int{0, -1} {
		got, truncated := Truncate("abc", maxBytes)
		if got != "" {
			t.Fatalf("Truncate(\"abc\", %d) = %q, want empty", maxBytes, got)
		}
		if !truncated {
			t.Fatalf("Truncate(\"abc\", %d) truncated = false, want true", maxBytes)
		}
	}
}

func TestTryFormatJSON(t *testing.T) {
	// 与 Web 版 JSON.stringify(value, null, 2) 输出一致，且保留原始键顺序。
	want := "{\n  \"b\": 1,\n  \"a\": [\n    2,\n    3\n  ]\n}"
	got := TryFormatJSON(`{"b":1,"a":[2,3]}`)
	if got == nil {
		t.Fatal("TryFormatJSON() = nil, want formatted JSON")
	}
	if *got != want {
		t.Fatalf("TryFormatJSON() = %q, want %q", *got, want)
	}
}

func TestTryFormatJSONRejectsInvalid(t *testing.T) {
	tests := []struct {
		name string
		text string
	}{
		{"not json", "not-json"},
		{"broken object", `{"a":}`},
		{"empty", ""},
		{"whitespace only", "  \n\t "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := TryFormatJSON(tt.text); got != nil {
				t.Fatalf("TryFormatJSON(%q) = %q, want nil", tt.text, *got)
			}
		})
	}
}
