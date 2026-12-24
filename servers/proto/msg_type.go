package proto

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
	Type      int    `json:"Type"`
	Success   bool   `json:"Success,omitempty"`
	Describe  string `json:"Describe"`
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
