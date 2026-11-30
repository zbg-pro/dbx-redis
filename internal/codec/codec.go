// Package codec 把 Redis 的原始字节值转换成前端可展示、可编辑的形式：
// 合法 UTF-8 文本按原文展示且可编辑，二进制退化为 hex 且只读。
package codec

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// DefaultMaxBytes 是单个值回传前端的默认截断阈值（64KB，与 Web 版一致）。
const DefaultMaxBytes = 65536

// Decoded 是一个值的展示结果；Text 与 Hex 互斥，只有一个非 nil。
type Decoded struct {
	Encoding  string  `json:"encoding"`
	Text      *string `json:"text"`
	Hex       *string `json:"hex"`
	Editable  bool    `json:"editable"`
	Truncated bool    `json:"truncated"`
}

// DecodeString 判定值是文本还是二进制：合法 UTF-8 且不含 NUL 视为文本，
// 其余按 hex 只读展示。它本身不做截断，Truncated 恒为 false，由调用方按需置位。
func DecodeString(raw string) Decoded {
	if utf8.ValidString(raw) && !strings.ContainsRune(raw, 0) {
		text := raw
		return Decoded{Encoding: "utf8", Text: &text, Editable: true}
	}
	h := hex.EncodeToString([]byte(raw))
	return Decoded{Encoding: "hex", Hex: &h, Editable: false}
}

// Truncate 按字节截断 raw 并报告是否发生截断；截断点落在多字节字符中间时
// 回退到字符起始边界，避免把 UTF-8 字符切成半个。
func Truncate(raw string, maxBytes int) (string, bool) {
	if maxBytes < 0 {
		maxBytes = 0
	}
	if len(raw) <= maxBytes {
		return raw, false
	}
	end := maxBytes
	for end > 0 && raw[end]&0xC0 == 0x80 {
		end--
	}
	return raw[:end], true
}

// TryFormatJSON 在 text 是合法 JSON 时返回两空格缩进的文本，非法或空白返回 nil。
// 使用 json.Indent 保留原始键顺序与字符，输出与 Web 版 JSON.stringify(v, null, 2) 对齐。
func TryFormatJSON(text string) *string {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return nil
	}
	var buf bytes.Buffer
	if err := json.Indent(&buf, []byte(trimmed), "", "  "); err != nil {
		return nil
	}
	formatted := buf.String()
	return &formatted
}
