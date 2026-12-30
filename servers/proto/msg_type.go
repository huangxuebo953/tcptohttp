package proto

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

const (
	Ping = 0 // 服务端心跳
	Auth = 1 // 客户端认证/绑定 cid

	Success = 100 // 通过
	Failed  = 101 // 失败

	Inquire  = 200 // 业务推送（按需扩展 201、202...）
	Charge   = 201 // 查询
	Decharge = 202
)

type BasisMessage struct {
	ReqID     string `json:"ReqID,omitempty"`
	TargetID  int    `json:"TargetID,omitempty"`
	Type      int    `json:"Type"`
	Success   bool   `json:"Success,omitempty"`
	Describe  string `json:"Describe"`
	Router    string `json:"Router"`
	Content   string `json:"Content"`
	Timestamp int64  `json:"Timestamp,omitempty"`
	Sign      string `json:"Sign,omitempty"`
}

const (
	MsgAccessAddDevice = 301
	MsgAccessDelDevice = 302
	MsgAccessHoliday   = 303
)

type AccessCallPayload struct {
	EhomeID    string `json:"ehome_id,omitempty"`
	EhomeKey   string `json:"ehome_key,omitempty"`
	DevName    string `json:"dev_name,omitempty"`
	UUID       string `json:"uuid,omitempty"`
	Root       string `json:"root,omitempty"`
	TplURL     string `json:"tpl_url,omitempty"`
	Method     string `json:"method,omitempty"`
	WeekPlanID string `json:"week_plan_id,omitempty"`
}

type basisMessageAlias BasisMessage

func (m *BasisMessage) UnmarshalJSON(data []byte) error {
	var raw struct {
		ReqID     string          `json:"ReqID"`
		TargetID  any             `json:"TargetID"`
		Type      int             `json:"Type"`
		Success   bool            `json:"Success"`
		Describe  string          `json:"Describe"`
		Content   json.RawMessage `json:"Content"`
		Timestamp int64           `json:"Timestamp"`
		Sign      string          `json:"Sign"`

		// 兼容小写外层字段（如发包侧带 target_id / msg_type / content）
		TargetIDLow any             `json:"target_id"`
		MsgType     int             `json:"msg_type"`
		DescLow     string          `json:"describe"`
		ContLow     json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	m.ReqID = strings.TrimSpace(raw.ReqID)

	m.TargetID = anyToInt(raw.TargetID)
	if m.TargetID == 0 {
		m.TargetID = anyToInt(raw.TargetIDLow)
	}

	m.Type = raw.Type
	if m.Type == 0 && raw.MsgType != 0 {
		m.Type = raw.MsgType
	}
	m.Success = raw.Success
	m.Describe = raw.Describe
	if m.Describe == "" {
		m.Describe = raw.DescLow
	}
	m.Timestamp = raw.Timestamp
	m.Sign = raw.Sign

	contentRaw := raw.Content
	if len(bytes.TrimSpace(contentRaw)) == 0 {
		contentRaw = raw.ContLow
	}
	m.Content = normalizeContentToJSONString(contentRaw)
	return nil
}

func (m BasisMessage) MarshalJSON() ([]byte, error) {
	return json.Marshal(basisMessageAlias(m))
}

func (m *BasisMessage) DecodeAccessPayload() (*AccessCallPayload, error) {
	var p AccessCallPayload
	if err := json.Unmarshal([]byte(m.Content), &p); err != nil {
		return nil, err
	}
	return &p, nil
}

func anyToInt(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		return int(x)
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0
		}
		if n, err := strconv.Atoi(s); err == nil {
			return n
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return int(f)
		}
		return 0
	default:
		return 0
	}
}

// normalizeContentToJSONString 保证输出要么是 ""，要么是合法 JSON 文本字符串。
func normalizeContentToJSONString(raw json.RawMessage) string {
	b := bytes.TrimSpace(raw)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		return ""
	}

	// 若本身是 JSON 字符串且内部包着合法 JSON（含最多 3 层转义），解出内层 JSON
	cur := b
	for i := 0; i < 3 && len(cur) > 0 && cur[0] == '"'; i++ {
		var s string
		if err := json.Unmarshal(cur, &s); err != nil {
			break
		}
		inner := bytes.TrimSpace([]byte(s))
		if len(inner) == 0 {
			return ""
		}
		if json.Valid(inner) {
			cur = inner
		} else {
			break
		}
	}

	if json.Valid(cur) {
		var compact bytes.Buffer
		if err := json.Compact(&compact, cur); err == nil {
			return compact.String()
		}
		return string(cur)
	}

	// 兜底：非合法 JSON 文本时编码为 JSON 字符串，保证 Content 仍是合法 JSON
	encoded, err := json.Marshal(string(b))
	if err != nil {
		return ""
	}
	return string(encoded)
}
