package main

import (
	"HttpToTcp/servers"
	"HttpToTcp/servers/controller"
	security "HttpToTcp/utils"
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/redis/go-redis/v9"
)

func main() {
	envPath := flag.String("env", "", "path to .env file")
	tcpAddrFlag := flag.String("tcp-addr", "", "override TCP listen address, e.g. 127.0.0.1:8888")
	httpAddrFlag := flag.String("http-addr", "", "override HTTP listen address, e.g. 127.0.0.1:8081")
	redisAddrFlag := flag.String("redis-addr", "", "override Redis address, e.g. 127.0.0.1:6379")
	flag.Parse()

	cfg := LoadConfig(*envPath)
	if v := strings.TrimSpace(*tcpAddrFlag); v != "" {
		cfg.TCPAddr = v
	}
	if v := strings.TrimSpace(*httpAddrFlag); v != "" {
		cfg.HTTPAddr = v
	}
	if v := strings.TrimSpace(*redisAddrFlag); v != "" {
		cfg.RedisAddr = v
	}
	if cfg.LoadedEnvFilePath != "" {
		fmt.Println("已加载 env:", cfg.LoadedEnvFilePath)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. 启动 TCP 服务端并挂载签名器（只初始化一次）
	manager := servers.Init(cfg.TCPAddr)
	if manager == nil {
		fmt.Println("TCP 服务端初始化失败")
		return
	}
	manager.SetSigner(security.NewSigner(cfg.Secret, cfg.MaxSkew(), cfg.SignerEnabled))

	// 2. 初始化 Redis 并异步启动 Stream 监听控制器
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		fmt.Println("连接 Redis 失败:", err)
		return
	}
	defer rdb.Close()

	streamListener := controller.NewStreamListener(rdb, manager, controller.StreamConfig{
		Stream:   cfg.StreamName,
		Group:    cfg.StreamGroup,
		Consumer: cfg.StreamConsumer,
	})
	streamListener.StartAsync(ctx)

	// 3. 启动 HTTP 服务
	router := servers.NewRouter(manager)
	go func() {
		fmt.Println("running http server on:", cfg.HTTPAddr)
		if err := router.Run(cfg.HTTPAddr); err != nil && err != http.ErrServerClosed {
			fmt.Println("http server failed, err:", err)
		}
	}()

	// 4. 阻塞等待退出信号
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("收到退出信号，准备关闭服务...")
	cancel()
}
