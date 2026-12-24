package app

import (
	"HttpToTcp/proto"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	externalAPIURL  = "http://zxqyzx.yoozhi.cn:7000/api/v1/dealings/info?pid=23000976"
	apiReqTimeout   = 8500 * time.Millisecond // 10s 预算下留 ~1.5s 给网络/签名/回传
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

func queryInquireData(msg proto.BasisMessage) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), apiReqTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, externalAPIURL, strings.NewReader(msg.Content))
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
		detail := compact.String()
		if detail == "" {
			detail = http.StatusText(resp.StatusCode)
		}
		return fmt.Sprintf(`{"error":"unexpected status %d","detail":%q}`, resp.StatusCode, detail), false
	}

	return string(body), true
}

// runInquireWorkers 启动固定数量的 worker 协程并发处理查询任务并回传回执
func runInquireWorkers(
	workerCount int,
	jobs <-chan proto.BasisMessage,
	getSession func() *clientSession,
	queryFn func(msg proto.BasisMessage) (string, bool),
) {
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

				content, ok := queryFn(msg)
				ack := proto.BasisMessage{
					ReqID:    msg.ReqID,
					Type:     proto.Inquire,
					Success:  ok,
					Describe: msg.Describe,
					Content:  content,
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
