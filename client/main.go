package main

import (
	"HttpToTcp/app"
	"HttpToTcp/app/access"
	"HttpToTcp/app/async"
	"HttpToTcp/app/dealing"
	"HttpToTcp/proto"
	security "HttpToTcp/utils"
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type rechargeStoreAdapter struct {
	store *dealing.SQLiteRechargeStore
}

func (a rechargeStoreAdapter) RecoverStaleProcessing(ctx context.Context, leaseTTL time.Duration) error {
	return a.store.RecoverStaleProcessing(ctx, leaseTTL)
}

func (a rechargeStoreAdapter) ClaimPending(ctx context.Context, limit int, leaseTTL time.Duration) ([]async.OrderRecord, error) {
	orders, err := a.store.ClaimPending(ctx, limit, leaseTTL)
	if err != nil {
		return nil, err
	}
	out := make([]async.OrderRecord, 0, len(orders))
	for _, o := range orders {
		out = append(out, async.OrderRecord{
			OrderNo:    o.OrderNo,
			UserID:     o.UserID,
			Amount:     o.Amount,
			Channel:    o.Channel,
			RawPayload: o.RawPayload,
			CreatedAt:  o.CreatedAt,
			RetryCount: o.RetryCount,
		})
	}
	return out, nil
}

func (a rechargeStoreAdapter) MarkSynced(ctx context.Context, orderNo string) error {
	return a.store.MarkSynced(ctx, orderNo)
}

func (a rechargeStoreAdapter) MarkRetry(ctx context.Context, orderNo string, retryCount int, nextRetry time.Time, lastErr string) error {
	return a.store.MarkRetry(ctx, orderNo, retryCount, nextRetry, lastErr)
}

func (a rechargeStoreAdapter) MarkFailed(ctx context.Context, orderNo string, retryCount int, lastErr string) error {
	return a.store.MarkFailed(ctx, orderNo, retryCount, lastErr)
}

func main() {
	envPath := flag.String("env", "", "path to .env file")
	configPath := flag.String("config", "", "path to config.json")
	baseURL := flag.String("base-url", "", "Hikvision gateway base URL")
	dataDir := flag.String("data-dir", "./data", "directory for local sqlite database")
	callbackURL := flag.String("callback-url", "", "external canteen recharge callback HTTP URL")
	flag.Parse()

	log.SetOutput(os.Stdout)
	log.SetFlags(log.Ldate | log.Ltime)

	loadDotEnv(*envPath)

	fileCfg, loadedPath, err := loadFileConfig(*configPath)
	if err != nil {
		log.Fatalf("读取配置文件失败 (%s): %v", loadedPath, err)
	}
	applyEnvOverrides(&fileCfg)

	effectiveBaseURL := fileCfg.BaseURL
	if *baseURL != "" {
		effectiveBaseURL = *baseURL
	}

	hk := access.NewDigestClient(effectiveBaseURL, fileCfg.Username, fileCfg.Password)
	if fileCfg.DevPasswd != "" {
		hk.DevPasswd = fileCfg.DevPasswd
	}

	rechargeStore, err := dealing.NewSQLiteRechargeStore(filepath.Join(*dataDir, "async_data.db"))
	if err != nil {
		log.Fatalf("初始化充值 SQLite 失败: %v", err)
	}
	defer rechargeStore.Close()

	orderCtrl := dealing.NewRechargeTCPController(rechargeStore, fileCfg.WriteQueueSize)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	effectiveCallbackURL := strings.TrimSpace(*callbackURL)
	if effectiveCallbackURL == "" {
		effectiveCallbackURL = strings.TrimSpace(fileCfg.RechargeCallbackURL)
	}
	if effectiveCallbackURL == "" {
		effectiveCallbackURL = strings.TrimSpace(os.Getenv("RECHARGE_CALLBACK_URL"))
	}

	var orderProc *async.Processor
	if effectiveCallbackURL != "" {
		orderProc = async.NewProcessor(rechargeStoreAdapter{store: rechargeStore}, async.Config{
			Endpoint:  effectiveCallbackURL,
			Timeout:   5 * time.Second,
			BatchSize: 30,
		})
		if err := orderProc.Start(ctx); err != nil {
			log.Printf("启动异步充值处理器失败: %v", err)
		} else {
			orderCtrl.SetOnSaved(orderProc.Wake)
		}
	} else {
		log.Printf("未配置 RECHARGE_CALLBACK_URL，跳过启动异步充值处理器")
	}

	cfg := app.Config{
		TCPAddress:     fileCfg.TCPAddress,
		Secret:         fileCfg.Secret,
		MaxSkew:        fileCfg.maxSkew(),
		AuthCID:        fileCfg.AuthCID,
		WorkerCount:    fileCfg.WorkerCount,
		JobQueueSize:   fileCfg.JobQueueSize,
		WriteQueueSize: fileCfg.WriteQueueSize,
		ReconnectDelay: fileCfg.reconnectDelay(),
		Router:         app.NewRouter(),
		Deps: app.Deps{
			Inquire: func(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
				return "", false, "", nil
			},
			ListDevice: hk.DeviceListHandler,
			AddDevice:  hk.AddDeviceHandler,
			DelDevice:  hk.DelDeviceHandler,
			ListUser:   hk.ListUserHandler,
			SaveUser:   hk.SaveUserHandler,
			SaveFace:   hk.SaveFaceHandler,
			DelUser:    hk.DelUserHandler,
			Recharge:   orderCtrl.SaveOrders,
		},
	}

	signer := security.NewSigner(cfg.Secret, cfg.MaxSkew, true)

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		app.Run(cfg, signer)
	}()

	select {
	case <-ctx.Done():
		log.Printf("收到退出信号，正在停止客户端...")
		_ = orderCtrl.Close()
		if orderProc != nil {
			orderProc.Close()
		}
		select {
		case <-runDone:
		case <-time.After(3 * time.Second):
			log.Printf("等待 app.Run 退出超时，强制退出")
			os.Exit(1)
		}
	case <-runDone:
		_ = orderCtrl.Close()
		if orderProc != nil {
			orderProc.Close()
		}
	}
}
