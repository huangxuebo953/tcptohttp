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

const forwardReplyTimeout = 35 * time.Second

type ForwardManager interface {
	RegisterWaiter(targetID int, reqID string) chan proto.BasisMessage
	CancelWaiter(targetID int, reqID string)
	SendToClientWithReqID(targetID int, reqID string, msgType int, success bool, describe, content string) error
	WaitReply(targetID int, reqID string, timeout time.Duration) (proto.BasisMessage, error)
}

type ForwardHTTPMessage struct {
	Method string            `json:"method"`
	Path   string            `json:"path"`
	Query  map[string]string `json:"query,omitempty"`
	Body   string            `json:"body,omitempty"`
}

func ForwardClientHTTP(
	c *gin.Context,
	manager ForwardManager,
	targetID int,
	msgType int,
	method string,
	path string,
	body string,
) {
	if manager == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"code": 500, "msg": "客户端管理器未初始化"})
		return
	}

	payload, err := json.Marshal(ForwardHTTPMessage{
		Method: strings.ToUpper(strings.TrimSpace(method)),
		Path:   strings.TrimSpace(path),
		Body:   body,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"code": 500, "msg": "序列化请求失败: " + err.Error()})
		return
	}

	reqID := uuid.Must(uuid.NewV4()).String()
	_ = manager.RegisterWaiter(targetID, reqID)
	defer manager.CancelWaiter(targetID, reqID)

	// Describe 传 "http"，客户端 isHTTPMessage 会直接命中 HTTPRouter
	if err := manager.SendToClientWithReqID(targetID, reqID, msgType, true, "http", string(payload)); err != nil {
		status := http.StatusServiceUnavailable
		code := 503
		msgLower := strings.ToLower(err.Error())
		if !strings.Contains(msgLower, "not online") && !strings.Contains(msgLower, "offline") && !strings.Contains(msgLower, "closed") {
			status = http.StatusInternalServerError
			code = 500
		}
		c.JSON(status, gin.H{"code": code, "msg": err.Error(), "req_id": reqID})
		return
	}

	resp, err := manager.WaitReply(targetID, reqID, forwardReplyTimeout)

	fmt.Println("desc", resp)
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
	out := gin.H{
		"code":   code,
		"msg":    desc,
		"req_id": resp.ReqID,
	}
	if resp.Content != "" {
		var parsed any
		if json.Unmarshal([]byte(resp.Content), &parsed) == nil {
			out["data"] = parsed
		} else {
			out["data"] = resp.Content
		}
	}
	c.JSON(http.StatusOK, out)
}
