package plugins

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	DefaultLoginPath        = "/api/system/auth/login"
	DefaultAccountPagePath  = "/api/account/page"
	DefaultBatchOperatePath = "/api/account/batch/increase/decrease"
	DefaultIncreaseModeID   = "2092418083401146369"
	DefaultDecreaseModeID   = "2091003456235008000"
)

type OperateKind int

const (
	OperateIncrease OperateKind = iota + 1 // 加款/充值
	OperateDecrease                        // 减款/消费
)

type Config struct {
	BaseURL        string
	Username       string
	Password       string
	RememberMe     bool
	Timeout        time.Duration
	LoginPath      string
	AccountPath    string
	OperatePath    string
	IncreaseModeID string
	DecreaseModeID string
	HTTPClient     *http.Client
	Logger         func(format string, args ...any)
}

type OperateInput struct {
	StudentPID  string // 学号或卡号
	AmountMoney string // 金额
	OrderNo     string // 订单号
	TradingMode int    // 默认 0
	Kind        OperateKind
}

type OperateResult struct {
	AccountID string
	Code      int
	Msg       string
	RawBody   []byte
}

type Client struct {
	cfg        Config
	httpClient *http.Client

	mu         sync.RWMutex
	token      string
	refreshing bool
	refreshCh  chan struct{}
}

var (
	defaultClientMu sync.Mutex
	defaultClient   *Client
	defaultClientEq string
)

// DefaultClient 在插件内部复用进程级单例 Client、token 缓存与 HTTP 连接池。
func DefaultClient() (*Client, error) {
	defaultClientMu.Lock()
	defer defaultClientMu.Unlock()

	if defaultClient != nil {
		return defaultClient, nil
	}

	baseURL := strings.TrimSpace(os.Getenv("YHCV3_BASE_URL"))
	username := strings.TrimSpace(os.Getenv("YHCV3_USERNAME"))
	password := strings.TrimSpace(os.Getenv("YHCV3_PASSWORD"))
	if baseURL == "" || username == "" || password == "" {
		defaultClientEq = "missing YHCV3_BASE_URL, YHCV3_USERNAME, or YHCV3_PASSWORD"
		return nil, fmt.Errorf("yhcv3 default client init failed: %s", defaultClientEq)
	}

	timeout := 10 * time.Second
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 20,
		IdleConnTimeout:     90 * time.Second,
	}
	httpClient := &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}

	incMode := strings.TrimSpace(os.Getenv("YHCV3_INCREASE_MODE_ID"))
	if incMode == "" {
		incMode = DefaultIncreaseModeID
	}
	decMode := strings.TrimSpace(os.Getenv("YHCV3_DECREASE_MODE_ID"))
	if decMode == "" {
		decMode = DefaultDecreaseModeID
	}

	defaultClient = NewClient(Config{
		BaseURL:        baseURL,
		Username:       username,
		Password:       password,
		RememberMe:     true,
		Timeout:        timeout,
		IncreaseModeID: incMode,
		DecreaseModeID: decMode,
		HTTPClient:     httpClient,
		Logger: func(format string, args ...any) {
			fmt.Printf("[yhcv3] "+format+"\n", args...)
		},
	})
	return defaultClient, nil
}

func (c *Client) Name() string {
	return "yhcv3"
}

func NewClient(cfg Config) *Client {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.LoginPath == "" {
		cfg.LoginPath = DefaultLoginPath
	}
	if cfg.AccountPath == "" {
		cfg.AccountPath = DefaultAccountPagePath
	}
	if cfg.OperatePath == "" {
		cfg.OperatePath = DefaultBatchOperatePath
	}
	if cfg.IncreaseModeID == "" {
		cfg.IncreaseModeID = DefaultIncreaseModeID
	}
	if cfg.DecreaseModeID == "" {
		cfg.DecreaseModeID = DefaultDecreaseModeID
	}
	if cfg.Logger == nil {
		cfg.Logger = func(string, ...any) {}
	}

	hc := cfg.HTTPClient
	if hc == nil {
		transport := &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 20,
			IdleConnTimeout:     90 * time.Second,
		}
		hc = &http.Client{
			Timeout:   cfg.Timeout,
			Transport: transport,
		}
	}

	return &Client{
		cfg:        cfg,
		httpClient: hc,
	}
}

func (c *Client) LookupAccountID(ctx context.Context, pid string) (AccountInfo, error) {
	var reqBody struct {
		Pid string `json:"pid"`
	}
	if err := json.Unmarshal([]byte(pid), &reqBody); err != nil {
		return AccountInfo{}, fmt.Errorf("parse inquiry payload: %w", err)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type query struct {
		PageNo   int    `json:"pageNo"`
		PageSize int    `json:"pageSize"`
		No       string `json:"no,omitempty"`
		CardNo   string `json:"cardNo,omitempty"`
	}
	type res struct {
		user map[string]any
		err  error
	}

	queries := []query{
		{PageNo: 1, PageSize: 20, No: reqBody.Pid},
		{PageNo: 1, PageSize: 20, CardNo: reqBody.Pid},
	}
	ch := make(chan res, len(queries))

	for _, q := range queries {
		go func(payload query) {
			respBody, status, err := c.postJSON(ctx, c.cfg.AccountPath, payload, true)
			if err != nil {
				ch <- res{err: err}
				return
			}
			if status >= http.StatusBadRequest {
				ch <- res{err: fmt.Errorf("account page status %d: %s", status, string(respBody))}
				return
			}

			dec := json.NewDecoder(bytes.NewReader(respBody))
			dec.UseNumber()

			var parsed struct {
				Data struct {
					List []map[string]any `json:"list"`
				} `json:"data"`
			}
			if err := dec.Decode(&parsed); err != nil {
				ch <- res{err: err}
				return
			}

			if len(parsed.Data.List) == 0 {
				ch <- res{err: fmt.Errorf("account not found")}
				return
			}
			ch <- res{user: parsed.Data.List[0]}
		}(q)
	}

	str := func(m map[string]any, keys ...string) string {
		for _, k := range keys {
			if v, ok := m[k]; ok && v != nil {
				if s := strings.TrimSpace(fmt.Sprint(v)); s != "" {
					return s
				}
			}
		}
		return ""
	}

	var lastErr error
	for range queries {
		r := <-ch
		if r.err != nil {
			lastErr = r.err
			continue
		}
		info := AccountInfo{
			ID:         str(r.user, "id", "accountId", "account_id"),
			Name:       str(r.user, "name", "userName", "holderName"),
			No:         str(r.user, "no"),
			CardNo:     str(r.user, "cardNo", "card_no"),
			CashAmount: str(r.user, "cashAmount", "amount"),
		}
		if info.ID != "" || info.Name != "" || info.No != "" || info.CardNo != "" {
			cancel()
			return info, nil
		}
		lastErr = fmt.Errorf("account fields empty")
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("account not found")
	}
	return AccountInfo{}, fmt.Errorf("lookup account failed for pid=%s: %w", reqBody.Pid, lastErr)
}

func (c *Client) OperateAccount(ctx context.Context, in OperateInput) (*OperateResult, error) {
	var modeID string
	switch in.Kind {
	case OperateIncrease:
		modeID = c.cfg.IncreaseModeID
	case OperateDecrease:
		modeID = c.cfg.DecreaseModeID
	default:
		return nil, fmt.Errorf("unsupported operate kind: %d", in.Kind)
	}

	account, err := c.LookupAccountID(ctx, in.StudentPID)
	if err != nil {
		return nil, fmt.Errorf("pre-check account failed: %w", err)
	}

	payload := struct {
		AccountIds                 []string `json:"accountIds"`
		TransactionModeConfigValue string   `json:"transactionModeConfigValue"`
		AmountMoney                string   `json:"amountMoney"`
		TradingMode                int      `json:"tradingMode"`
		OrderNo                    string   `json:"orderNo"`
	}{
		AccountIds:                 []string{account.ID},
		TransactionModeConfigValue: modeID,
		AmountMoney:                in.AmountMoney,
		TradingMode:                in.TradingMode,
		OrderNo:                    in.OrderNo,
	}

	body, status, err := c.postJSON(ctx, c.cfg.OperatePath, payload, true)
	if err != nil {
		return nil, err
	}
	c.cfg.Logger("[yhcv3] status=%d order=%s body=%s", status, in.OrderNo, string(body))

	var resp struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return &OperateResult{AccountID: account.ID, RawBody: body}, fmt.Errorf("decode operate response: %w", err)
	}
	if status >= http.StatusBadRequest || resp.Code != 0 {
		return &OperateResult{
			AccountID: account.ID,
			Code:      resp.Code,
			Msg:       resp.Msg,
			RawBody:   body,
		}, fmt.Errorf("operate failed (http=%d, code=%d): %s", status, resp.Code, resp.Msg)
	}

	return &OperateResult{
		AccountID: account.ID,
		Code:      resp.Code,
		Msg:       resp.Msg,
		RawBody:   body,
	}, nil
}

func (c *Client) getToken(ctx context.Context) (string, error) {
	c.mu.RLock()
	tok := c.token
	c.mu.RUnlock()
	if tok != "" {
		return tok, nil
	}
	return c.refreshToken(ctx, "")
}

// refreshToken 单飞刷新 token：若 staleToken 非空，只有当前缓存仍等于 staleToken 时才触发登录；
// 其他并发协程会等待同一轮刷新完成并复用新 token，避免 401 惊群。
func (c *Client) refreshToken(ctx context.Context, staleToken string) (string, error) {
	for {
		c.mu.Lock()
		if staleToken == "" && c.token != "" {
			tok := c.token
			c.mu.Unlock()
			return tok, nil
		}
		if staleToken != "" && c.token != "" && c.token != staleToken {
			tok := c.token
			c.mu.Unlock()
			return tok, nil
		}
		if c.refreshing {
			ch := c.refreshCh
			c.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}

		c.refreshing = true
		ch := make(chan struct{})
		c.refreshCh = ch
		c.mu.Unlock()

		tok, err := c.doLogin(ctx)

		c.mu.Lock()
		if err == nil && tok != "" {
			c.token = tok
		}
		c.refreshing = false
		c.refreshCh = nil
		close(ch)
		c.mu.Unlock()

		if err != nil {
			return "", err
		}
		return tok, nil
	}
}

func (c *Client) doLogin(ctx context.Context) (string, error) {
	raw, err := json.Marshal(struct {
		Username   string `json:"username"`
		Password   string `json:"password"`
		RememberMe bool   `json:"rememberMe"`
	}{
		Username:   c.cfg.Username,
		Password:   c.cfg.Password,
		RememberMe: c.cfg.RememberMe,
	})
	if err != nil {
		return "", err
	}

	url := strings.TrimRight(c.cfg.BaseURL, "/") + c.cfg.LoginPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return "", fmt.Errorf("login http status %d: %s", resp.StatusCode, string(body))
	}

	var parsed struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", err
	}

	var tok string
	if v, ok := parsed.Data["accessToken"].(string); ok && v != "" {
		tok = v
	} else if v, ok := parsed.Data["token"].(string); ok && v != "" {
		tok = v
	}
	if tok == "" {
		return "", fmt.Errorf("login response missing token")
	}
	return tok, nil
}

func (c *Client) postJSON(ctx context.Context, path string, payload any, retryOn401 bool) ([]byte, int, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}

	tok, err := c.getToken(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("get token: %w", err)
	}

	body, status, err := c.doPost(ctx, path, raw, tok)
	if err != nil {
		return nil, status, err
	}
	if status == http.StatusUnauthorized && retryOn401 {
		tok, err = c.refreshToken(ctx, tok)
		if err != nil {
			return nil, status, fmt.Errorf("refresh token after 401: %w", err)
		}
		return c.doPost(ctx, path, raw, tok)
	}
	return body, status, nil
}

func (c *Client) doPost(ctx context.Context, path string, raw []byte, token string) ([]byte, int, error) {
	url := strings.TrimRight(c.cfg.BaseURL, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	return body, resp.StatusCode, err
}
