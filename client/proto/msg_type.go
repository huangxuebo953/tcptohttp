package proto

import (
	"bytes"
	"encoding/json"
	"strconv"
)

const (
	Ping = 0 // 服务端心跳
	Auth = 1 // 客户端认证/绑定 cid

	Success = 100 // 通过
	Failed  = 101 // 失败

	Inquire  = 200 // 业务推送（按需扩展 201、202...）
	Charge   = 201 // 查询
	Decharge = 202

	// 门禁设备信息头
	MsgAccessAddDevice = 301
	MsgAccessDelDevice = 302
	MsgAccessHoliday   = 303
)

type BasisMessage struct {
	ReqID     string `json:"ReqID,omitempty"`
	Type      int    `json:"Type"`
	Success   bool   `json:"Success,omitempty"`
	Describe  string `json:"Describe"`
	Content   string `json:"Content"`
	Timestamp int64  `json:"Timestamp,omitempty"`
	Sign      string `json:"Sign,omitempty"`
}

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
		Type      int             `json:"Type"`
		Success   bool            `json:"Success"`
		Describe  string          `json:"Describe"`
		Content   json.RawMessage `json:"Content"`
		Timestamp int64           `json:"Timestamp"`
		Sign      string          `json:"Sign"`

		TargetID any             `json:"target_id"`
		MsgType  int             `json:"msg_type"`
		DescLow  string          `json:"describe"`
		ContLow  json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	m.ReqID = raw.ReqID
	if m.ReqID == "" {
		m.ReqID = anyToReqID(raw.TargetID)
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
	m.Content = normalizeContentToString(contentRaw)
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

func anyToReqID(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatInt(int64(x), 10)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	default:
		return ""
	}
}

func normalizeContentToString(raw json.RawMessage) string {
	b := bytes.TrimSpace(raw)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		return ""
	}
	for i := 0; i < 3 && len(b) > 0 && b[0] == '"'; i++ {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			break
		}
		b = bytes.TrimSpace([]byte(s))
	}
	if len(b) > 0 && (b[0] == '{' || b[0] == '[') {
		var compact bytes.Buffer
		if err := json.Compact(&compact, b); err == nil {
			return compact.String()
		}
	}
	return string(b)
}
