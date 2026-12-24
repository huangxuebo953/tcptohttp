package proto

const (
	Ping = 0 // 服务端心跳
	Auth = 1 // 客户端认证/绑定 cid

	Success = 100 // 通过
	Failed  = 101 // 失败

	Inquire  = 200 // 业务推送（按需扩展 201、202...）
	Charge   = 201 // 查询
	Decharge = 202
	Records  = 203 // 消费记录

	//*************门禁设备信息头********************//
	AddAcDevice = 300
	DelAcDevice = 301
	AddAcFace   = 302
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
