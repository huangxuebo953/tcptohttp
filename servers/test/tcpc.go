package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"time"

	"HttpToTcp/proto"
	security "HttpToTcp/utils"
)

const (
	tcpAddress      = "127.0.0.1:1045"
	externalAPIURL  = "http://127.0.0.1:8080/api/person/query"
	tcpSecret       = "your-shared-secret"
	maxSkewSeconds  = 60
	authCID         = 34
	apiReqTimeout   = 8500 * time.Millisecond // 10s 链路预算下留出 ~1.5s 给网络/签名/回传
	clientHTTPTimeo = 9 * time.Second
)

var httpClient = &http.Client{
	Timeout: clientHTTPTimeo,
	Transport: &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
	},
}

type clientSession struct {
	conn    net.Conn
	signer  *security.Signer
	writeCh chan []byte
	done    chan struct{}
	once    sync.Once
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
	buf := make([]byte, 0, 16*1024)

	for {
		select {
		case <-s.done:
			return
		case frame, ok := <-s.writeCh:
			if !ok {
				return
			}
			buf = buf[:0]
			buf = append(buf, frame...)

			// 合并队列中已积压的帧，减少多次 conn.Write 系统调用
		drain:
			for len(buf) < 64*1024 {
				select {
				case next, ok := <-s.writeCh:
					if !ok {
						break drain
					}
					buf = append(buf, next...)
				default:
					break drain
				}
			}

			_ = s.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
			if _, err := s.conn.Write(buf); err != nil {
				fmt.Printf("发送数据失败: %v\n", err)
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

func sendSyncFrame(conn net.Conn, signer *security.Signer, msg proto.BasisMessage) error {
	frame, err := buildSignedFrame(signer, msg)
	if err != nil {
		return err
	}
	_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	_, err = conn.Write(frame)
	return err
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

func queryPerson(ctx context.Context, content string) (string, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, apiReqTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, externalAPIURL, strings.NewReader(content))
	if err != nil {
		return fmt.Sprintf(`{"error":"build request failed: %v"}`, err), false
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Sprintf(`{"error":"external api failed: %v"}`, err), false
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Sprintf(`{"error":"read body failed: %v"}`, err), false
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		var compact bytes.Buffer
		_ = json.Compact(&compact, body)
		msg := compact.String()
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		return fmt.Sprintf(`{"error":"unexpected status %d","detail":%q}`, resp.StatusCode, msg), false
	}

	return string(body), true
}

func startInquireWorkers(workerCount int, jobs <-chan proto.BasisMessage, getSession func() *clientSession) {
	for i := 0; i < workerCount; i++ {
		go func() {
			for msg := range jobs {
				sess := getSession()
				if sess == nil {
					continue
				}
				select {
				case <-sess.done:
					continue
				default:
				}

				resultContent, ok := queryPerson(context.Background(), msg.Content)
				ack := proto.BasisMessage{
					ReqID:    msg.ReqID,
					Type:     proto.Inquire,
					Success:  ok,
					Describe: msg.Describe,
					Content:  resultContent,
				}
				frame, err := buildSignedFrame(sess.signer, ack)
				if err != nil {
					fmt.Printf("构造查询回执失败 [ReqID=%s]: %v\n", msg.ReqID, err)
					continue
				}
				sess.enqueue(frame)
			}
		}()
	}
}

func runOnce(address string, signer *security.Signer, jobs chan<- proto.BasisMessage, setSession func(*clientSession)) error {
	conn, err := net.DialTimeout("tcp", address, 3*time.Second)
	if err != nil {
		return fmt.Errorf("连接失败: %w", err)
	}

	sess := &clientSession{
		conn:    conn,
		signer:  signer,
		writeCh: make(chan []byte, 1024),
		done:    make(chan struct{}),
	}
	defer func() {
		setSession(nil)
		sess.close()
	}()

	go sess.writeLoop()

	// 1. 发送带签名的认证消息
	authMsg := proto.BasisMessage{
		Type:     proto.Auth,
		Describe: "登录验证",
		Content:  fmt.Sprintf(`{"cid":%d}`, authCID),
	}
	if err := sendSyncFrame(conn, signer, authMsg); err != nil {
		return fmt.Errorf("发送认证失败: %w", err)
	}

	reader := bufio.NewReaderSize(conn, 64*1024)

	// 2. 等待认证回执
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
	setSession(sess)
	fmt.Printf("已连接并认证成功 (cid=%d)\n", authCID)

	// 3. 纯读循环：解码、验签并投递任务，不阻塞在外部接口调用上
	for {
		msg, raw, err := readVerifiedFrame(reader, signer)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return errors.New("服务端已断开连接")
			}
			return fmt.Errorf("读取或验签失败: %w (raw=%s)", err, raw)
		}

		switch msg.Type {
		case proto.Ping:
		case proto.Inquire:
			select {
			case jobs <- msg:
			case <-sess.done:
				return errors.New("会话已关闭")
			}
		case proto.Charge:
			fmt.Printf("收到服务端充值消息 [ReqID=%s]: %s\n", msg.ReqID, msg.Content)
		default:
		}
	}
}

func main() {
	signer := security.NewSigner(tcpSecret, maxSkewSeconds*time.Second, true)

	var (
		mu      sync.RWMutex
		current *clientSession
	)
	setSession := func(s *clientSession) {
		mu.Lock()
		current = s
		mu.Unlock()
	}
	getSession := func() *clientSession {
		mu.RLock()
		defer mu.RUnlock()
		return current
	}

	workerCount := max(16, runtime.NumCPU()*4)
	jobs := make(chan proto.BasisMessage, 2048)
	startInquireWorkers(workerCount, jobs, getSession)

	for {
		if err := runOnce(tcpAddress, signer, jobs, setSession); err != nil {
			fmt.Printf("会话结束: %v，准备重连...\n", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}
