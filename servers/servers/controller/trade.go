package controller

import (
	"HttpToTcp/proto"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
)

type MessageSender interface {
	RegisterWaiter(targetID int, reqID string) chan proto.BasisMessage
	CancelWaiter(targetID int, reqID string)
	SendToClientWithReqID(targetID int, reqID string, msgType int, success bool, describe, content string) error
	WaitReply(targetID int, reqID string, timeout time.Duration) (proto.BasisMessage, error)
}

type Trade struct {
	Sender MessageSender
	reqSeq atomic.Uint64
}

type PushReq struct {
	TargetID int    `json:"target_id" form:"target_id" binding:"required"`
	MsgType  int    `json:"msg_type" form:"msg_type"`
	Success  *bool  `json:"success" form:"success"`
	Describe string `json:"describe" form:"describe"`
	Content  string `json:"content" form:"content" binding:"required"`
}

func NewTrade(sender MessageSender) *Trade {
	return &Trade{Sender: sender}
}

func (t *Trade) nextReqID() string {
	return strconv.FormatUint(t.reqSeq.Add(1), 10)
}

func (a *Trade) Inquire(c *gin.Context) {
	fmt.Println("Inquire!!!")
	var msg proto.BasisMessage
	if err := c.ShouldBindJSON(&msg); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: " + err.Error()})
		return
	}

	if strings.TrimSpace(msg.Content) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "参数错误: Content/content 不能为空"})
		return
	}
	msgType := msg.Type
	if msgType == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"code": 400, "msg": "错误的消息类型: "})
	}

	raw := strings.TrimSpace(msg.Content)

	ForwardClientHTTP(c, a.Sender, msg.TargetID, msgType, http.MethodPost, "/dealing/user/inquire", raw)
}

func (t *Trade) Personal(c *gin.Context) {
	type PushReq struct {
		TargetID int    `json:"target_id" form:"target_id" binding:"required"`
		MsgType  int    `json:"msg_type" form:"msg_type"`
		Success  *bool  `json:"success" form:"success"`
		Describe string `json:"describe" form:"describe"`
		Content  string `json:"content" form:"content" binding:"required"`
	}

	var req PushReq
	if err := c.ShouldBind(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if t.Sender == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "tcp sender not initialized"})
		return
	}

	msgType := req.MsgType
	if msgType == 0 {
		msgType = proto.Inquire
	}

	success := true
	if req.Success != nil {
		success = *req.Success
	}

	reqID := t.nextReqID()
	t.Sender.RegisterWaiter(req.TargetID, reqID)

	if err := t.Sender.SendToClientWithReqID(req.TargetID, reqID, msgType, success, req.Describe, req.Content); err != nil {
		t.Sender.CancelWaiter(req.TargetID, reqID)
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}

	reply, err := t.Sender.WaitReply(req.TargetID, reqID, 5*time.Second)
	if err != nil {
		c.JSON(http.StatusGatewayTimeout, gin.H{
			"code":    504,
			"message": "wait client reply failed",
			"error":   err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":    200,
		"message": "ok",
		"data":    reply,
	})
}
