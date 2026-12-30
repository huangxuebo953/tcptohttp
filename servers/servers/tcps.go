package servers

import (
	"HttpToTcp/proto"
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	security "HttpToTcp/utils"

	"github.com/gofrs/uuid"
)

type ClientManager struct {
	mu         sync.RWMutex
	clients    map[*Client]bool
	cidPool    map[int]*Client                    // 已认证连接池：cid -> *Client，保证同一 cid 唯一
	pending    map[string]chan proto.BasisMessage // "cid:reqID" -> 等待回执的通道
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client
	signer     *security.Signer
}

type Client struct {
	id        int
	uuid      uuid.UUID
	conn      net.Conn
	reader    *bufio.Reader // 复用同一个 Reader，避免丢缓冲
	initMsg   string        // 首包（通常为 Auth）
	send      chan []byte
	manager   *ClientManager
	done      chan struct{}
	closeOnce sync.Once
}

func Init(addr string) *ClientManager {
	m := &ClientManager{
		broadcast:  make(chan []byte, 256),
		register:   make(chan *Client, 128),
		unregister: make(chan *Client, 128),
		clients:    make(map[*Client]bool),
		cidPool:    make(map[int]*Client),
		pending:    make(map[string]chan proto.BasisMessage),
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		fmt.Println("Listen tcp server failed, err:", err)
		return m
	}
	fmt.Println("running TCP server addr:", addr)

	go m.Start()
	go func() {
		defer listener.Close()
		for {
			conn, err := listener.Accept()
			if err != nil {
				fmt.Println("Listen.Accept failed, err:", err)
				continue
			}
			go m.handleConn(conn)
		}
	}()
	return m
}

func (m *ClientManager) handleConn(conn net.Conn) {
	// 1. 首包超时，挡住只建连不发包的扫描器
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	// 2. 用现有协议解码读取第一帧（按你 client/proto 的实际函数名替换）
	reader := bufio.NewReader(conn)
	msgStr, err := proto.Decode(reader)
	if err != nil {
		_ = conn.Close()
		return
	}

	fmt.Println("新客户端请求登录:", msgStr)

	_ = conn.SetReadDeadline(time.Time{})
	client := &Client{
		uuid:    uuid.Must(uuid.NewV4()),
		conn:    conn,
		reader:  reader,
		initMsg: msgStr,
		send:    make(chan []byte, 256),
		done:    make(chan struct{}),
		manager: m,
	}
	m.register <- client
	go client.Read()
	go client.Write()
	// go client.Ping()
}

func (m *ClientManager) SetSigner(s *security.Signer) {
	m.mu.Lock()
	m.signer = s
	m.mu.Unlock()
}

func (m *ClientManager) getSigner() *security.Signer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.signer
}

func (m *ClientManager) Start() {
	for {
		select {
		case conn := <-m.register:
			m.mu.Lock()
			m.clients[conn] = true
			count := len(m.clients)
			m.mu.Unlock()
			fmt.Println("TCP已接入->", conn.uuid, "client info", count)

		case conn := <-m.unregister:
			m.mu.Lock()
			delete(m.clients, conn)
			if conn.id > 0 {
				if cur, ok := m.cidPool[conn.id]; ok && cur == conn {
					delete(m.cidPool, conn.id)
				}
			}
			count := len(m.clients)
			poolCount := len(m.cidPool)
			m.mu.Unlock()
			fmt.Printf("Disconnected %s (cid=%d), Client quantity %d, cidPool %d\n", conn.uuid, conn.id, count, poolCount)
		}
	}
}

func parseAuthID(content string) int {
	s := strings.TrimSpace(content)
	if id, err := strconv.Atoi(s); err == nil {
		return id
	}
	var obj struct {
		Cid int `json:"cid"`
	}
	if json.Unmarshal([]byte(s), &obj) == nil && obj.Cid > 0 {
		return obj.Cid
	}
	return 0
}

// 读取消息
func (c *Client) Read() {
	defer c.conn.Close()

	reader := c.reader
	if reader == nil {
		reader = bufio.NewReader(c.conn)
	}

	handleRaw := func(raw string) bool {
		fmt.Println("收到客户端的原始数据:", raw)

		var msg proto.BasisMessage
		if err := json.Unmarshal([]byte(raw), &msg); err != nil {
			c.failAndUnregister("json_unmarshal_failed", err)
			return false
		}
		if s := c.manager.getSigner(); s != nil {
			if err := s.Verify(msg); err != nil {
				c.failAndUnregister("sign_verify_failed", err)
				return false
			}
		}

		switch msg.Type {
		case proto.Auth:
			if !c.handleAuth(msg.Content) {
				fmt.Println("登录失败", c.id)
				return false
			}
			fmt.Printf("登录成功 uuid=%s cid=%d\n", c.uuid, c.id)
		case proto.Charge:
			if !c.resolveReply(msg, "充值回调") {
				status := "失败"
				if msg.Success {
					status = "成功"
				}
				fmt.Printf("客户端 cid=%d 业务处理%s: %s\n", c.id, status, msg.Content)
			}
		default:
			if !c.resolveReply(msg, "回执") {
				fmt.Println("未定义请求")
			}
		}
		return true
	}

	if c.initMsg != "" {
		first := c.initMsg
		c.initMsg = ""
		if !handleRaw(first) {
			return
		}
	}

	for {
		raw, err := proto.Decode(reader)
		if err != nil {
			reason := "decode_failed"
			if err == io.EOF {
				reason = "io.EOF"
			}
			c.failAndUnregister(reason, err)
			return
		}
		if !handleRaw(raw) {
			return
		}
	}
}

func (c *Client) resolveReply(msg proto.BasisMessage, label string) bool {
	if c.manager == nil || !c.manager.ResolveReply(c.id, msg) {
		return false
	}
	fmt.Printf("收到客户端 cid=%d %s [ReqID=%s, Type=%d, Success=%v]: %s\n",
		c.id, label, msg.ReqID, msg.Type, msg.Success, msg.Content)
	return true
}

func (c *Client) handleAuth(content string) bool {
	cid := parseAuthID(content)
	if cid <= 0 {
		_ = c.sendMessage("", proto.Failed, false, "auth_failed", "invalid cid")
		c.failAndUnregister("invalid_cid", nil)
		return false
	}
	if !c.manager.bindCID(c, cid) {
		_ = c.sendMessage("", proto.Failed, false, "auth_failed", "bind cid failed")
		c.failAndUnregister("bind_cid_failed", nil)
		return false
	}
	_ = c.sendMessage("", proto.Success, true, "auth_ok", fmt.Sprintf("verified id=%d", c.id))
	return true
}

func (c *Client) Write() {
	defer c.conn.Close()
	for {
		select {
		case <-c.done:
			return
		case message, ok := <-c.send:
			if !ok {
				return
			}
			_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
			if _, err := c.conn.Write(message); err != nil {
				c.failAndUnregister("write_failed", err)
				return
			}
		}
	}
}

func (c *Client) Ping() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			if err := c.sendMessage("", proto.Ping, true, "ping", "keeping connect"); err != nil {
				c.failAndUnregister("ping_failed", err)
				return
			}
		}
	}
}

func (c *Client) failAndUnregister(reason string, err error) {
	c.closeOnce.Do(func() {
		if err != nil {
			fmt.Printf("客户端 %s (id=%d) 断开 [%s]: %v\n", c.uuid, c.id, reason, err)
		} else {
			fmt.Printf("客户端 %s (id=%d) 断开 [%s]\n", c.uuid, c.id, reason)
		}
		close(c.done)
		_ = c.conn.Close()
		if c.manager != nil {
			c.manager.unregister <- c
		}
	})
}

func (manager *ClientManager) buildMessageFrame(reqID string, msgType int, success bool, describe, content string) ([]byte, error) {
	msg := proto.BasisMessage{
		ReqID:    reqID,
		Type:     msgType,
		Success:  success,
		Describe: describe,
		Content:  content,
	}
	if s := manager.getSigner(); s != nil {
		if err := s.Sign(&msg); err != nil {
			return nil, err
		}
	}

	rawJSON, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	encoded, err := proto.Encode(string(rawJSON))
	if err != nil {
		return nil, err
	}
	return []byte(encoded), nil
}

func (c *Client) enqueueFrame(frame []byte, timeout time.Duration) error {
	select {
	case <-c.done:
		return fmt.Errorf("client %s closed", c.uuid)
	case c.send <- frame:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("send timeout for client %s", c.uuid)
	}
}

func (c *Client) sendMessage(reqID string, msgType int, success bool, describe, content string) error {
	frame, err := c.manager.buildMessageFrame(reqID, msgType, success, describe, content)
	if err != nil {
		return err
	}
	return c.enqueueFrame(frame, 2*time.Second)
}

func (manager *ClientManager) SendToClient(targetID int, msgType int, success bool, describe, content string) error {
	return manager.SendToClientWithReqID(targetID, "", msgType, success, describe, content)
}

func (manager *ClientManager) SendToClientWithReqID(targetID int, reqID string, msgType int, success bool, model, content string) error {
	frame, err := manager.buildMessageFrame(reqID, msgType, success, model, content)
	if err != nil {
		return err
	}

	manager.mu.RLock()
	target, ok := manager.cidPool[targetID]
	manager.mu.RUnlock()

	if !ok || target == nil {
		return fmt.Errorf("client cid %d not online", targetID)
	}
	return target.enqueueFrame(frame, 2*time.Second)
}

// bindCID 将客户端绑定到 cid；同一连接重复认证放行，新连接则顶替旧连接
func (m *ClientManager) bindCID(c *Client, cid int) bool {
	if m == nil || c == nil || cid <= 0 {
		return false
	}

	m.mu.Lock()
	existing, ok := m.cidPool[cid]
	if ok && existing != nil && existing == c {
		m.mu.Unlock()
		return true
	}

	if c.id > 0 && c.id != cid {
		if cur, ok := m.cidPool[c.id]; ok && cur == c {
			delete(m.cidPool, c.id)
		}
	}

	c.id = cid
	m.cidPool[cid] = c
	m.mu.Unlock()

	if ok && existing != nil && existing != c {
		fmt.Printf("CID %d 重复登录(可能是客户端掉线导致)，新连接 %s 顶替旧连接 %s\n", cid, c.uuid, existing.uuid)
		existing.failAndUnregister("replaced_by_new_conn", fmt.Errorf("cid %d reconnected", cid))
	}
	return true
}

func pendingKey(cid int, reqID string) string {
	return fmt.Sprintf("%d:%s", cid, strings.TrimSpace(reqID))
}

// RegisterWaiter 在发送请求前注册等待通道
func (m *ClientManager) RegisterWaiter(targetID int, reqID string) chan proto.BasisMessage {
	ch := make(chan proto.BasisMessage, 1)
	reqID = strings.TrimSpace(reqID)
	if m == nil || targetID <= 0 || reqID == "" {
		return ch
	}
	key := pendingKey(targetID, reqID)
	m.mu.Lock()
	m.pending[key] = ch
	m.mu.Unlock()
	return ch
}

// CancelWaiter 取消或清理未命中的等待通道
func (m *ClientManager) CancelWaiter(targetID int, reqID string) {
	reqID = strings.TrimSpace(reqID)
	if m == nil || targetID <= 0 || reqID == "" {
		return
	}
	key := pendingKey(targetID, reqID)
	m.mu.Lock()
	delete(m.pending, key)
	m.mu.Unlock()
}

// WaitReply 等待指定 cid 与 reqID 的客户端回包
func (m *ClientManager) WaitReply(targetID int, reqID string, timeout time.Duration) (proto.BasisMessage, error) {
	if m == nil {
		return proto.BasisMessage{}, fmt.Errorf("client manager is nil")
	}
	reqID = strings.TrimSpace(reqID)
	if reqID == "" {
		return proto.BasisMessage{}, fmt.Errorf("empty reqID")
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	// 确保通道已注册，退出时必定清理，防止超时后 map 残留泄漏
	ch := m.RegisterWaiter(targetID, reqID)
	defer m.CancelWaiter(targetID, reqID)

	select {
	case reply := <-ch:
		return reply, nil
	case <-time.After(timeout):
		return proto.BasisMessage{}, fmt.Errorf("wait reply timeout for cid=%d reqID=%s", targetID, reqID)
	}
}

// ResolveReply 根据 msg.ReqID 匹配并唤醒正在等待的 HTTP 请求
func (m *ClientManager) ResolveReply(cid int, msg proto.BasisMessage) bool {
	if m == nil || cid <= 0 {
		return false
	}
	reqID := strings.TrimSpace(msg.ReqID)
	if reqID == "" {
		return false
	}
	key := pendingKey(cid, reqID)

	m.mu.Lock()
	ch, ok := m.pending[key]
	if ok {
		delete(m.pending, key)
	}
	m.mu.Unlock()

	if !ok || ch == nil {
		return false
	}

	select {
	case ch <- msg:
	default:
	}
	return true
}
