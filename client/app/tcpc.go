package app

import (
	"HttpToTcp/proto"
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	security "HttpToTcp/utils"
)

type Config struct {
	TCPAddress     string
	Secret         string
	MaxSkew        time.Duration
	AuthCID        int
	WorkerCount    int
	JobQueueSize   int
	WriteQueueSize int
	ReconnectDelay time.Duration
	Router         *Router
	Deps           Deps
}

type clientSession struct {
	conn    net.Conn
	signer  *security.Signer
	writeCh chan []byte
	done    chan struct{}
	once    sync.Once
}

func Run(cfg Config, signer *security.Signer) {
	cfg.Router.Register(DefaultRoutes(cfg.Deps)...)

	log.Printf("TCP 状态: DISCONNECTED (target=%s)", cfg.TCPAddress)

	for {
		if err := runOnce(cfg, signer); err != nil {
			log.Printf("TCP 状态: DISCONNECTED | 会话结束: %v，%s 后重连", err, cfg.ReconnectDelay)
		} else {
			log.Printf("TCP 状态: DISCONNECTED | %s 后重连", cfg.ReconnectDelay)
		}
		time.Sleep(cfg.ReconnectDelay)
	}
}

func newSession(conn net.Conn, signer *security.Signer, writeQueueSize int) *clientSession {
	s := &clientSession{
		conn:    conn,
		signer:  signer,
		writeCh: make(chan []byte, writeQueueSize),
		done:    make(chan struct{}),
	}
	go s.writeLoop()
	return s
}

func (s *clientSession) close() {
	s.once.Do(func() {
		close(s.done)
		_ = s.conn.Close()
	})
}

func (s *clientSession) enqueue(frame []byte) {
	select {
	case <-s.done:
	case s.writeCh <- frame:
	}
}

func (s *clientSession) writeLoop() {
	defer s.close()
	for {
		select {
		case <-s.done:
			return
		case frame := <-s.writeCh:
			_ = s.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
			if _, err := s.conn.Write(frame); err != nil {
				log.Printf("发送数据失败: %v", err)
				return
			}
		}
	}
}

func buildSignedFrame(signer *security.Signer, msg proto.BasisMessage) ([]byte, error) {
	if err := signer.Sign(&msg); err != nil {
		return nil, fmt.Errorf("签名失败: %w", err)
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("序列化失败: %w", err)
	}
	encoded, err := proto.Encode(string(raw))
	if err != nil {
		return nil, fmt.Errorf("编码数据失败: %w", err)
	}
	return []byte(encoded), nil
}

func readVerifiedFrame(reader *bufio.Reader, signer *security.Signer) (proto.BasisMessage, string, error) {
	raw, err := proto.Decode(reader)
	if err != nil {
		return proto.BasisMessage{}, "", err
	}

	var msg proto.BasisMessage
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		return proto.BasisMessage{}, raw, fmt.Errorf("反序列化失败: %w", err)
	}

	if err := signer.Verify(msg); err != nil {
		return proto.BasisMessage{}, raw, fmt.Errorf("验签失败: %w", err)
	}

	return msg, raw, nil
}

func sendReplyFrame(sess *clientSession, signer *security.Signer, reply proto.BasisMessage) {
	if sess == nil || reply.ReqID == "" {
		return
	}
	frame, err := buildSignedFrame(signer, reply)
	if err != nil {
		log.Printf("构造回执失败 [ReqID=%s]: %v", reply.ReqID, err)
		return
	}
	sess.enqueue(frame)
}

func runOnce(cfg Config, signer *security.Signer) error {
	conn, err := net.DialTimeout("tcp", cfg.TCPAddress, 3*time.Second)
	if err != nil {
		return fmt.Errorf("连接失败: %w", err)
	}

	sess := newSession(conn, signer, cfg.WriteQueueSize)
	defer sess.close()

	authFrame, err := buildSignedFrame(signer, proto.BasisMessage{
		Type:    proto.Auth,
		Content: fmt.Sprintf(`{"cid":%d}`, cfg.AuthCID),
	})
	if err != nil {
		return err
	}
	sess.enqueue(authFrame)

	reader := bufio.NewReaderSize(conn, 64*1024)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	replyMsg, firstReply, err := readVerifiedFrame(reader, signer)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("服务端在认证阶段断开连接")
		}
		return fmt.Errorf("处理认证回执失败: %w (raw=%s)", err, firstReply)
	}
	if !replyMsg.Success {
		return fmt.Errorf("认证未通过 [Type=%d]: %s", replyMsg.Type, replyMsg.Content)
	}
	_ = conn.SetReadDeadline(time.Time{})

	log.Printf("TCP 状态: CONNECTED (addr=%s, cid=%d)", cfg.TCPAddress, cfg.AuthCID)

	sem := make(chan struct{}, cfg.WorkerCount)

	for {
		msg, raw, err := readVerifiedFrame(reader, signer)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return errors.New("服务端已断开连接")
			}
			return fmt.Errorf("读取或验签失败: %w (raw=%s)", err, raw)
		}

		if msg.Type == proto.Ping {
			continue
		}

		select {
		case sem <- struct{}{}:
		case <-sess.done:
			return errors.New("会话已关闭")
		}

		go func(m proto.BasisMessage, s *clientSession) {
			defer func() { <-sem }()

			start := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			shortReqID := m.ReqID
			if len(shortReqID) > 8 {
				shortReqID = shortReqID[:8]
			}

			args := summarizeContent(m.Content)
			log.Printf("-> [%s] type=%d desc=%s args=%s", shortReqID, m.Type, m.Describe, args)

			reply, matched := cfg.Router.Dispatch(ctx, m)
			cost := time.Since(start).Round(time.Millisecond)
			if !matched {
				desc := strings.TrimSpace(m.Describe)
				if m.Type == 200 || m.Type == 201 || desc == "充值" || strings.TrimSpace(m.ReqID) == "" {
					return
				}
				missReply := proto.BasisMessage{
					ReqID:    m.ReqID,
					Type:     m.Type,
					Success:  false,
					Describe: "route not matched",
					Content:  fmt.Sprintf(`{"code":404,"msg":"TCP客户端 ->客户端没有匹配到对应的路由!","type":%d,"describe":%q}`, m.Type, m.Describe),
				}
				sendReplyFrame(s, signer, missReply)
				return
			}

			status := "OK"
			if !reply.Success {
				status = "FAIL!"
			}
			log.Printf("<- [%s] %s type=%d desc=%s (%s)", shortReqID, status, m.Type, m.Describe, cost)

			sendReplyFrame(s, signer, reply)
		}(msg, sess)
	}
}

func summarizeContent(raw string) string {
	compact := strings.Join(strings.Fields(raw), " ")
	const maxLen = 160
	if len(compact) <= maxLen {
		return compact
	}
	return compact[:maxLen] + "...(truncated)"
}
