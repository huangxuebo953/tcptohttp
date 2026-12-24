package dealing

import (
	"HttpToTcp/proto"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

type OrderNotifier interface {
	Wake()
}

type notifierFunc func()

func (f notifierFunc) Wake() {
	if f != nil {
		f()
	}
}

type RechargeOrder struct {
	OrderNo    string
	UserID     string
	Amount     int64
	Channel    string
	RawPayload string
	CreatedAt  time.Time
	RetryCount int
}

type rechargeTask struct {
	msg   proto.BasisMessage
	order RechargeOrder
}

type RechargeTCPController struct {
	store    *SQLiteRechargeStore
	queue    chan rechargeTask
	done     chan struct{}
	cancel   context.CancelFunc
	notifier OrderNotifier
}

func NewRechargeTCPController(store *SQLiteRechargeStore, queueSize int) *RechargeTCPController {
	if queueSize <= 0 {
		queueSize = 256
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &RechargeTCPController{
		store:  store,
		queue:  make(chan rechargeTask, queueSize),
		done:   make(chan struct{}),
		cancel: cancel,
	}
	go c.worker(ctx)
	return c
}

func (c *RechargeTCPController) SetNotifier(n OrderNotifier) {
	c.notifier = n
}

func (c *RechargeTCPController) SetOnSaved(fn func()) {
	if fn == nil {
		c.notifier = nil
		return
	}
	c.notifier = notifierFunc(fn)
}

func (c *RechargeTCPController) notifySaved() {
	if c.notifier != nil {
		c.notifier.Wake()
	}
}

func (c *RechargeTCPController) Close() error {
	c.cancel()
	<-c.done
	return nil
}

func (c *RechargeTCPController) saveAndNotify(order RechargeOrder) (bool, error) {
	inserted, err := c.store.SaveIfAbsent(order)
	if err != nil {
		return false, err
	}
	if inserted {
		c.notifySaved()
	}
	return inserted, nil
}

func (c *RechargeTCPController) worker(ctx context.Context) {
	defer close(c.done)
	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case task := <-c.queue:
					_, _ = c.saveAndNotify(task.order)
				default:
					return
				}
			}
		case task := <-c.queue:
			_, _ = c.saveAndNotify(task.order)
		}
	}
}

func (c *RechargeTCPController) SaveOrders(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
	raw := strings.TrimSpace(msg.Content)
	if raw == "" {
		return "", false, "empty recharge payload", fmt.Errorf("empty recharge payload")
	}

	payload := unwrapTCPBody(raw)

	var env struct {
		ID        any    `json:"id"`
		OrderNo   string `json:"order_no"`
		OrderID   string `json:"orderid"`
		UserID    any    `json:"user_id"`
		StudentID any    `json:"student_id"`
		Price     any    `json:"price"`
		Amount    any    `json:"amount"`
		From      string `json:"from"`
		Channel   string `json:"channel"`
		DealTime  int64  `json:"dealtime"`
		CreatedAt int64  `json:"created_at"`
	}
	if err := json.Unmarshal([]byte(payload), &env); err != nil {
		return "", false, "invalid recharge payload", err
	}

	orderNo := firstNonEmpty(
		env.OrderID,
		env.OrderNo,
		anyToString(env.ID),
	)
	if orderNo == "" {
		return "", false, "missing order_no", fmt.Errorf("missing order_no")
	}

	userID := firstNonEmpty(
		anyToString(env.StudentID),
		anyToString(env.UserID),
	)

	amount := parseAmountCents(env.Price)
	if amount == 0 {
		amount = parseAmountCents(env.Amount)
	}

	channel := firstNonEmpty(env.Channel, env.From)

	ts := env.DealTime
	if ts <= 0 {
		ts = env.CreatedAt
	}
	createdAt := time.Now()
	if ts > 0 {
		createdAt = time.Unix(ts, 0)
	}

	order := RechargeOrder{
		OrderNo:    orderNo,
		UserID:     userID,
		Amount:     amount,
		Channel:    channel,
		RawPayload: payload,
		CreatedAt:  createdAt,
	}

	inserted, err := c.saveAndNotify(order)
	if err != nil {
		return "", false, "recharge save failed", err
	}
	if !inserted {
		return `{"code":200,"msg":"duplicate"}`, true, "", nil
	}
	return `{"code":200,"msg":"saved"}`, true, "", nil
}

func unwrapTCPBody(s string) string {
	s = strings.TrimSpace(s)
	var outer struct {
		Content string `json:"content"`
		Data    string `json:"data"`
	}
	if strings.HasPrefix(s, "{") && json.Unmarshal([]byte(s), &outer) == nil {
		if strings.TrimSpace(outer.Content) != "" {
			return strings.TrimSpace(outer.Content)
		}
		if strings.TrimSpace(outer.Data) != "" {
			return unwrapTCPBody(outer.Data)
		}
	}
	return s
}

func anyToString(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case float64:
		if x == math.Trunc(x) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	default:
		return strings.TrimSpace(fmt.Sprint(x))
	}
}

func parseAmountCents(v any) int64 {
	if v == nil {
		return 0
	}
	switch x := v.(type) {
	case float64:
		return int64(math.Round(x * 100))
	case int:
		return int64(x) * 100
	case int64:
		return x * 100
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return 0
		}
		return int64(math.Round(f * 100))
	default:
		return 0
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
