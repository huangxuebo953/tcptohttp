package controller

import (
	"HttpToTcp/proto"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gofrs/uuid"
)

const accessReplyTimeout = 35 * time.Second

// AccessManager 对齐 ClientManager 现有的发包与 ReqID 等待原语
type AccessManager interface {
	RegisterWaiter(targetID int, reqID string) chan proto.BasisMessage
	CancelWaiter(targetID int, reqID string)
	SendToClientWithReqID(targetID int, reqID string, msgType int, success bool, describe, content string) error
	WaitReply(targetID int, reqID string, timeout time.Duration) (proto.BasisMessage, error)
}

type Access struct {
	manager AccessManager
}

func NewAccess(manager AccessManager) *Access {
	return &Access{manager: manager}
}

// AccessPushReq 统一对齐现有 PushReq，设备信息放在 content (JSON 字符串) 里
type AccessPushReq struct {
	TargetID int    `json:"target_id" form:"target_id" binding:"required"`
	MsgType  int    `json:"msg_type" form:"msg_type"`
	Success  *bool  `json:"success" form:"success"`
	Describe string `json:"describe" form:"describe"`
	Content  string `json:"content" form:"content" binding:"required"`
}

type addDeviceContent struct {
	EhomeID  string `json:"ehome_id"`
	EhomeKey string `json:"ehome_key"`
	DevName  string `json:"dev_name"`
}

type delDeviceContent struct {
	UUID string `json:"uuid"`
}

func (a *Access) ListDevice(c *gin.Context) {
	var req AccessPushReq
	if err := c.ShouldBind(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: " + err.Error()})
		return
	}

	raw := strings.TrimSpace(req.Content)
	if raw == "" || !json.Valid([]byte(raw)) {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 必须是合法的 JSON"})
		return
	}

	msgType := req.MsgType
	if msgType == 0 {
		msgType = proto.MsgAccessAddDevice // 有专用常量就换成对应枚举
	}

	ForwardClientHTTP(c, a.manager, req.TargetID, msgType, http.MethodPost, "/access/device/list", raw)
}

func (a *Access) AddDevice(c *gin.Context) {
	var req AccessPushReq
	if err := c.ShouldBind(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: " + err.Error()})
		return
	}

	var dev addDeviceContent
	if err := json.Unmarshal([]byte(strings.TrimSpace(req.Content)), &dev); err != nil ||
		strings.TrimSpace(dev.EhomeID) == "" || strings.TrimSpace(dev.EhomeKey) == "" || strings.TrimSpace(dev.DevName) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 缺少合法的 ehome_id、ehome_key、dev_name"})
		return
	}

	normalized, _ := json.Marshal(dev)
	msgType := req.MsgType
	if msgType == 0 {
		msgType = proto.MsgAccessAddDevice
	}

	ForwardClientHTTP(c, a.manager, req.TargetID, msgType, http.MethodPost, "/access/device/add", string(normalized))
}

func (a *Access) DelDevice(c *gin.Context) {
	var req AccessPushReq
	if err := c.ShouldBind(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: " + err.Error()})
		return
	}

	var dev delDeviceContent
	if err := json.Unmarshal([]byte(strings.TrimSpace(req.Content)), &dev); err != nil ||
		strings.TrimSpace(dev.UUID) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 缺少合法的 uuid"})
		return
	}

	normalized, _ := json.Marshal(dev)
	msgType := req.MsgType
	if msgType == 0 {
		msgType = proto.MsgAccessDelDevice
	}

	ForwardClientHTTP(c, a.manager, req.TargetID, msgType, http.MethodPost, "/access/device/del", string(normalized))
}

type saveUserContent struct {
	EmployeeNo string `json:"employee_no"`
	Name       string `json:"name"`
	UUID       string `json:"uuid"`
}

type saveFaceContent struct {
	EmployeeNo string `json:"employee_no"`
	UUID       string `json:"uuid"`
	FileName   string `json:"file_name,omitempty"`
	ImageURL   string `json:"image_url,omitempty"`
	ImageB64   string `json:"image_base64,omitempty"`
}

type delUserContent struct {
	EmployeeNo  string   `json:"employee_no"`
	EmployeeNos []string `json:"employee_nos"`
	UUID        string   `json:"uuid"`
}

func (a *Access) ListUser(c *gin.Context) {
	var req AccessPushReq
	if err := c.ShouldBind(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: " + err.Error()})
		return
	}

	raw := strings.TrimSpace(req.Content)
	if raw == "" || !json.Valid([]byte(raw)) {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 必须是合法的 JSON"})
		return
	}

	msgType := req.MsgType
	if msgType == 0 {
		msgType = proto.MsgAccessAddDevice // 有专用常量就换成对应枚举
	}

	ForwardClientHTTP(c, a.manager, req.TargetID, msgType, http.MethodPost, "/access/user/list", raw)
}

func (a *Access) DelUser(c *gin.Context) {
	var req AccessPushReq
	if err := c.ShouldBind(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: " + err.Error()})
		return
	}

	var in delUserContent
	if err := json.Unmarshal([]byte(strings.TrimSpace(req.Content)), &in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 不是合法的 JSON"})
		return
	}

	uuidVal := strings.TrimSpace(in.UUID)
	if uuidVal == "" {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 缺少 uuid"})
		return
	}

	nos := make([]string, 0, len(in.EmployeeNos)+1)
	if no := strings.TrimSpace(in.EmployeeNo); no != "" {
		nos = append(nos, no)
	}
	for _, no := range in.EmployeeNos {
		if s := strings.TrimSpace(no); s != "" {
			nos = append(nos, s)
		}
	}
	if len(nos) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 缺少 employee_no 或 employee_nos"})
		return
	}

	normalized, _ := json.Marshal(delUserContent{
		EmployeeNo:  nos[0],
		EmployeeNos: nos,
		UUID:        uuidVal,
	})

	msgType := req.MsgType
	if msgType == 0 {
		msgType = proto.MsgAccessAddDevice
	}

	ForwardClientHTTP(c, a.manager, req.TargetID, msgType, http.MethodPost, "/access/user/del", string(normalized))
}

func (a *Access) SaveUser(c *gin.Context) {
	var req AccessPushReq
	if err := c.ShouldBind(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: " + err.Error()})
		return
	}

	var user saveUserContent
	if err := json.Unmarshal([]byte(strings.TrimSpace(req.Content)), &user); err != nil ||
		strings.TrimSpace(user.EmployeeNo) == "" ||
		strings.TrimSpace(user.Name) == "" ||
		strings.TrimSpace(user.UUID) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 缺少合法的 employee_no、name、uuid"})
		return
	}

	user.EmployeeNo = strings.TrimSpace(user.EmployeeNo)
	user.Name = strings.TrimSpace(user.Name)
	user.UUID = strings.TrimSpace(user.UUID)

	normalized, _ := json.Marshal(user)
	msgType := req.MsgType
	if msgType == 0 {
		msgType = proto.MsgAccessAddDevice // 若 proto 已定义独立常量，可替换为对应 MsgType
	}

	ForwardClientHTTP(c, a.manager, req.TargetID, msgType, http.MethodPost, "/access/user/save", string(normalized))
}

func (a *Access) SaveFace(c *gin.Context) {
	var req AccessPushReq
	if err := c.ShouldBind(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: " + err.Error()})
		return
	}

	var face saveFaceContent
	if err := json.Unmarshal([]byte(strings.TrimSpace(req.Content)), &face); err != nil ||
		strings.TrimSpace(face.EmployeeNo) == "" ||
		strings.TrimSpace(face.UUID) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 缺少合法的 employee_no、uuid"})
		return
	}

	face.EmployeeNo = strings.TrimSpace(face.EmployeeNo)
	face.UUID = strings.TrimSpace(face.UUID)
	face.FileName = strings.TrimSpace(face.FileName)
	face.ImageURL = strings.TrimSpace(face.ImageURL)
	face.ImageB64 = strings.TrimSpace(face.ImageB64)

	if face.ImageURL == "" && face.ImageB64 == "" {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "content 缺少 image_url 或 image_base64"})
		return
	}
	if face.ImageURL != "" && !strings.HasPrefix(face.ImageURL, "http://") && !strings.HasPrefix(face.ImageURL, "https://") {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "image_url 必须以 http:// 或 https:// 开头"})
		return
	}

	normalized, _ := json.Marshal(face)
	msgType := req.MsgType
	if msgType == 0 {
		msgType = proto.MsgAccessAddDevice // 若 proto 已定义独立常量，可替换为对应 MsgType
	}

	ForwardClientHTTP(c, a.manager, req.TargetID, msgType, http.MethodPost, "/access/face/save", string(normalized))
}

func (a *Access) dispatch(c *gin.Context, targetID int, msgType int, success bool, describe string, content string) {
	if a.manager == nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"code": 500,
			"msg":  "客户端管理器未初始化",
		})
		return
	}

	reqID := uuid.Must(uuid.NewV4()).String()
	_ = a.manager.RegisterWaiter(targetID, reqID)
	defer a.manager.CancelWaiter(targetID, reqID)

	if err := a.manager.SendToClientWithReqID(targetID, reqID, msgType, success, describe, content); err != nil {
		status := http.StatusServiceUnavailable
		code := 503
		msgLower := strings.ToLower(err.Error())
		if !strings.Contains(msgLower, "not online") && !strings.Contains(msgLower, "offline") && !strings.Contains(msgLower, "closed") {
			status = http.StatusInternalServerError
			code = 500
		}
		c.JSON(status, gin.H{
			"code":   code,
			"msg":    err.Error(),
			"req_id": reqID,
		})
		return
	}

	resp, err := a.manager.WaitReply(targetID, reqID, accessReplyTimeout)
	if err != nil {
		c.JSON(http.StatusGatewayTimeout, gin.H{
			"code":   504,
			"msg":    fmt.Sprintf("等待客户端回执超时: %v", err),
			"req_id": reqID,
		})
		return
	}

	code := 200
	if !resp.Success {
		code = 500
	}

	desc := resp.Describe
	if desc == "" {
		if resp.Success {
			desc = "ok"
		} else {
			desc = "客户端执行失败"
		}
	}

	body := gin.H{
		"code":   code,
		"msg":    desc,
		"req_id": resp.ReqID,
	}

	if resp.Content != "" {
		var parsed any
		if json.Unmarshal([]byte(resp.Content), &parsed) == nil {
			body["data"] = parsed
		} else {
			body["data"] = resp.Content
		}
	}

	c.JSON(http.StatusOK, body)
}
