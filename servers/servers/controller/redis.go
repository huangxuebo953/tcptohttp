package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"HttpToTcp/proto"

	"github.com/redis/go-redis/v9"
)

type StreamPayload struct {
	TargetID int `json:"target_id"`
	proto.BasisMessage
}

// StreamSender 供 StreamListener 使用，避免与 Trade 的同步等待接口冲突
type StreamSender interface {
	SendToClient(targetID int, msgType int, success bool, describe, content string) error
	SendToClientWithReqID(targetID int, reqID string, msgType int, success bool, describe, content string) error
}

type StreamListener struct {
	rdb          *redis.Client
	sender       StreamSender
	stream       string
	group        string
	consumer     string
	pollInterval time.Duration
}

type StreamConfig struct {
	Stream   string
	Group    string
	Consumer string
}

func NewStreamListener(rdb *redis.Client, sender StreamSender, cfg StreamConfig) *StreamListener {
	consumer := cfg.Consumer
	if consumer == "" {
		consumer = fmt.Sprintf("worker-%d", time.Now().UnixNano())
	}

	return &StreamListener{
		rdb:          rdb,
		sender:       sender,
		stream:       cfg.Stream,
		group:        cfg.Group,
		consumer:     consumer,
		pollInterval: 2 * time.Second,
	}
}

// StartAsync 在后台协程异步启动监听，传入 ctx 用于优雅停止
func (l *StreamListener) StartAsync(ctx context.Context) {
	if l == nil || l.rdb == nil {
		fmt.Println("StreamListener 启动失败：rdb 为空")
		return
	}

	go func() {
		fmt.Printf("Redis Stream 监听器已启动 [stream=%s, group=%s, consumer=%s]\n",
			l.stream, l.group, l.consumer)

		for {
			select {
			case <-ctx.Done():
				fmt.Println("收到停止信号，退出 Redis Stream 监听")
				return
			default:
			}

			if err := l.readStream(ctx); err != nil {
				if ctx.Err() != nil {
					return
				}
				fmt.Println("读取 Redis Stream 异常:", err)
				time.Sleep(l.pollInterval)
			}
		}
	}()
}

func (l *StreamListener) readStream(ctx context.Context) error {
	if err := l.rdb.XGroupCreateMkStream(ctx, l.stream, l.group, "0").Err(); err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}

	readCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()

	// '>' 表示只读取该消费者组尚未分发的新消息
	streams, err := l.rdb.XReadGroup(readCtx, &redis.XReadGroupArgs{
		Group:    l.group,
		Consumer: l.consumer,
		Streams:  []string{l.stream, ">"},
		Count:    10,
		Block:    3 * time.Second,
	}).Result()

	if err == redis.Nil {
		return nil
	}
	if err != nil {
		return err
	}

	for _, st := range streams {
		for _, msg := range st.Messages {
			if err := l.handleMessage(ctx, msg); err != nil {
				fmt.Printf("处理 Stream 消息失败 [id=%s]: %v\n", msg.ID, err)
				continue
			}
			// 处理成功后确认消息，避免重复消费
			if ackErr := l.rdb.XAck(ctx, l.stream, l.group, msg.ID).Err(); ackErr != nil {
				fmt.Printf("XAck 失败 [id=%s]: %v\n", msg.ID, ackErr)
			}
		}
	}

	return nil
}

func (l *StreamListener) handleMessage(ctx context.Context, msg redis.XMessage) error {
	_ = ctx

	rawVal, ok := msg.Values["data"]
	if !ok {
		return fmt.Errorf("缺少字段 data, values=%v", msg.Values)
	}

	rawStr, ok := rawVal.(string)
	if !ok {
		return fmt.Errorf("字段 data 非字符串: %T", rawVal)
	}

	var payload StreamPayload
	if err := json.Unmarshal([]byte(rawStr), &payload); err != nil {
		return fmt.Errorf("反序列化 data 失败: %w", err)
	}

	msgType := payload.Type
	if msgType == 0 {
		msgType = proto.Charge
	}

	success := payload.Success
	if payload.Type == 0 && !payload.Success {
		success = true
	}

	fmt.Printf("收到 Stream 消息 [id=%s]: target_id=%d, req_id=%s, type=%d, success=%v, describe=%s, content=%s\n",
		msg.ID, payload.TargetID, payload.ReqID, msgType, success, payload.Describe, payload.Content)

	if l.sender != nil && payload.TargetID > 0 {
		var sendErr error
		if strings.TrimSpace(payload.ReqID) != "" {
			sendErr = l.sender.SendToClientWithReqID(
				payload.TargetID,
				payload.ReqID,
				msgType,
				success,
				payload.Describe,
				payload.Content,
			)
		} else {
			sendErr = l.sender.SendToClient(
				payload.TargetID,
				msgType,
				success,
				payload.Describe,
				payload.Content,
			)
		}
		if sendErr != nil {
			return fmt.Errorf("推送 TCP 客户端失败: %w", sendErr)
		}
	}

	return nil
}
