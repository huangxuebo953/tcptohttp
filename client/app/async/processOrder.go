package async

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

type OrderRecord struct {
	OrderNo    string
	UserID     string
	Amount     int64
	Channel    string
	RawPayload string
	CreatedAt  time.Time
	RetryCount int
}

type OrderStore interface {
	RecoverStaleProcessing(ctx context.Context, leaseTTL time.Duration) error
	ClaimPending(ctx context.Context, limit int, leaseTTL time.Duration) ([]OrderRecord, error)
	MarkSynced(ctx context.Context, orderNo string) error
	MarkRetry(ctx context.Context, orderNo string, retryCount int, nextRetry time.Time, lastErr string) error
	MarkFailed(ctx context.Context, orderNo string, retryCount int, lastErr string) error
}

type Config struct {
	Endpoint     string
	Timeout      time.Duration
	BatchSize    int
	PollInterval time.Duration
	LeaseTTL     time.Duration
	MaxRetries   int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	AuthToken    string
}

type Processor struct {
	store  OrderStore
	client *http.Client
	cfg    Config
	wakeCh chan struct{}

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

func NewProcessor(store OrderStore, cfg Config) *Processor {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 30
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 60 * time.Second
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 8
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 2 * time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Minute
	}

	return &Processor{
		store:  store,
		client: &http.Client{Timeout: cfg.Timeout},
		cfg:    cfg,
		wakeCh: make(chan struct{}, 1),
	}
}

func (p *Processor) Wake() {
	if p == nil {
		return
	}
	select {
	case p.wakeCh <- struct{}{}:
	default:
	}
}

func (p *Processor) Start(parent context.Context) error {
	if strings.TrimSpace(p.cfg.Endpoint) == "" {
		return fmt.Errorf("async recharge endpoint is empty")
	}

	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})

	p.mu.Lock()
	p.cancel = cancel
	p.done = done
	p.mu.Unlock()

	go func() {
		defer close(done)
		p.run(ctx)
	}()
	return nil
}

func (p *Processor) Close() {
	p.mu.Lock()
	cancel := p.cancel
	done := p.done
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (p *Processor) run(ctx context.Context) {
	fmt.Println("读取新订单")
	_ = p.store.RecoverStaleProcessing(ctx, p.cfg.LeaseTTL)

	for {
		drained, err := p.drainOnce(ctx)
		if err != nil && ctx.Err() != nil {
			return
		}
		if drained >= p.cfg.BatchSize {
			continue
		}

		timer := time.NewTimer(p.cfg.PollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-p.wakeCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (p *Processor) drainOnce(ctx context.Context) (int, error) {
	orders, err := p.store.ClaimPending(ctx, p.cfg.BatchSize, p.cfg.LeaseTTL)
	if err != nil {
		return 0, err
	}
	if len(orders) == 0 {
		return 0, nil
	}

	for _, ord := range orders {
		if ctx.Err() != nil {
			_ = p.store.MarkRetry(ctx, ord.OrderNo, ord.RetryCount, time.Now(), "shutdown before sync")
			return len(orders), ctx.Err()
		}

		if err := p.pushHTTP(ctx, ord); err != nil {
			nextRetry := p.calcBackoff(ord.RetryCount + 1)
			if ord.RetryCount+1 >= p.cfg.MaxRetries {
				_ = p.store.MarkFailed(ctx, ord.OrderNo, ord.RetryCount+1, err.Error())
			} else {
				_ = p.store.MarkRetry(ctx, ord.OrderNo, ord.RetryCount+1, time.Now().Add(nextRetry), err.Error())
			}
			continue
		}
		_ = p.store.MarkSynced(ctx, ord.OrderNo)
	}
	return len(orders), nil
}

func (p *Processor) pushHTTP(ctx context.Context, ord OrderRecord) error {
	fmt.Println("开始推送")
	payload := map[string]any{
		"order_no":   ord.OrderNo,
		"user_id":    ord.UserID,
		"amount":     ord.Amount,
		"channel":    ord.Channel,
		"created_at": ord.CreatedAt.Unix(),
		"raw":        json.RawMessage(fallbackJSON(ord.RawPayload)),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.cfg.Endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", ord.OrderNo)
	if p.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+p.cfg.AuthToken)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (p *Processor) calcBackoff(attempt int) time.Duration {
	d := p.cfg.BaseBackoff
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= p.cfg.MaxBackoff {
			return p.cfg.MaxBackoff
		}
	}
	if d > p.cfg.MaxBackoff {
		return p.cfg.MaxBackoff
	}
	return d
}

func fallbackJSON(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "{}"
	}
	return s
}
