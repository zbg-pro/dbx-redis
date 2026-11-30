// Package topology 解析 Redis Cluster 的 CLUSTER SLOTS 拓扑，
// 并在客户端侧计算 key 所属槽位、查找槽位归属的主节点，
// 行为与 Redis Cluster 的 CRC16-XMODEM 规则一致。
package topology

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// SlotCount 是 Redis Cluster 的槽位总数。
const SlotCount = 16384

// Node 是集群中的一个节点。
type Node struct {
	Host string `json:"host"`
	Port int    `json:"port"`
	ID   string `json:"id"`
}

// SlotRange 是一段槽位区间及其主从节点。
type SlotRange struct {
	Start    int    `json:"start"`
	End      int    `json:"end"`
	Master   Node   `json:"master"`
	Replicas []Node `json:"replicas"`
}

// ParseClusterSlots 把 CLUSTER SLOTS 的应答（JSON 反序列化后的 []any，
// 元素形如 [start, end, master, replica...]）解析为按起始槽位升序的区间列表。
//
// 畸形行会被跳过而不是整体失败：非数组、字段不足、节点无法识别的行都忽略。
// 只有行本身结构完整但槽位区间非法（start > end 或越界）时才返回 error，
// 因为这代表服务端数据异常。空应答返回空列表。
func ParseClusterSlots(reply []any) ([]SlotRange, error) {
	ranges := make([]SlotRange, 0, len(reply))
	for _, row := range reply {
		items, ok := row.([]any)
		if !ok || len(items) < 3 {
			continue
		}
		start, ok := toInt(items[0])
		if !ok {
			continue
		}
		end, ok := toInt(items[1])
		if !ok {
			continue
		}
		master, ok := parseNode(items[2])
		if !ok {
			continue
		}
		if start < 0 || end >= SlotCount || start > end {
			return nil, fmt.Errorf("topology: invalid slot range [%d,%d]", start, end)
		}

		r := SlotRange{Start: start, End: end, Master: master}
		for _, raw := range items[3:] {
			if replica, ok := parseNode(raw); ok {
				r.Replicas = append(r.Replicas, replica)
			}
		}
		ranges = append(ranges, r)
	}

	sort.Slice(ranges, func(i, j int) bool {
		return ranges[i].Start < ranges[j].Start
	})
	return ranges, nil
}

// FindSlotOwner 返回覆盖 slot 的区间的主节点副本；未命中（含 slot 越界或
// ranges 为空）返回 nil。
func FindSlotOwner(ranges []SlotRange, slot int) *Node {
	for i := range ranges {
		if slot >= ranges[i].Start && slot <= ranges[i].End {
			master := ranges[i].Master
			return &master
		}
	}
	return nil
}

// KeySlot 返回 key 在集群中所属的槽位（0..16383）。
// 若 key 含有效的 {hash tag}（第一个 { 与其后第一个 } 之间非空），
// 槽位按 tag 计算，使同 tag 的 key 落在同一槽位。
func KeySlot(key string) int {
	return int(crc16([]byte(hashTag(key))) % SlotCount)
}

// hashTag 抽取 key 的 hash tag：没有 {、没有闭合 }、或 {} 为空时返回整串。
func hashTag(key string) string {
	start := strings.IndexByte(key, '{')
	if start < 0 {
		return key
	}
	end := strings.IndexByte(key[start+1:], '}')
	if end <= 0 {
		return key
	}
	return key[start+1 : start+1+end]
}

// crc16 计算 CRC16-XMODEM（多项式 0x1021，初值 0），与 Redis Cluster 一致。
func crc16(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// parseNode 解析 [host, port, id?] 形式的节点；host/port 缺失或无法解析时失败。
func parseNode(raw any) (Node, bool) {
	items, ok := raw.([]any)
	if !ok || len(items) < 2 {
		return Node{}, false
	}
	host, ok := toText(items[0])
	if !ok || host == "" {
		return Node{}, false
	}
	port, ok := toInt(items[1])
	if !ok {
		return Node{}, false
	}
	node := Node{Host: host, Port: port}
	if len(items) >= 3 {
		if id, ok := toText(items[2]); ok {
			node.ID = id
		}
	}
	return node, true
}

// toText 把 JSON 反序列化可能产生的文本形态统一成 string。
func toText(v any) (string, bool) {
	switch v := v.(type) {
	case nil:
		return "", false
	case string:
		return v, true
	case []byte:
		return string(v), true
	default:
		return fmt.Sprint(v), true
	}
}

// toInt 尽力把 JSON 反序列化可能产生的数字形态（float64、json.Number、
// int 家族、数字字符串）转换成 int。
func toInt(v any) (int, bool) {
	switch v := v.(type) {
	case int:
		return v, true
	case int8:
		return int(v), true
	case int16:
		return int(v), true
	case int32:
		return int(v), true
	case int64:
		return int(v), true
	case uint:
		return int(v), true
	case uint8:
		return int(v), true
	case uint16:
		return int(v), true
	case uint32:
		return int(v), true
	case uint64:
		return int(v), true
	case float32:
		return int(v), true
	case float64:
		return int(v), true
	case json.Number:
		n, err := v.Int64()
		if err != nil {
			return 0, false
		}
		return int(n), true
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}
