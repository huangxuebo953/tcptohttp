package main

import (
	"HttpToTcp/app/access"
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type FileConfig struct {
	BaseURL             string `json:"base_url"`
	Username            string `json:"username"`
	Password            string `json:"password"`
	DevPasswd           string `json:"dev_passwd"`
	TCPAddress          string `json:"tcp_address"`
	Secret              string `json:"secret"`
	MaxSkewSeconds      int    `json:"max_skew_seconds"`
	AuthCID             int    `json:"auth_cid"`
	WorkerCount         int    `json:"worker_count"`
	JobQueueSize        int    `json:"job_queue_size"`
	WriteQueueSize      int    `json:"write_queue_size"`
	ReconnectDelayMs    int    `json:"reconnect_delay_ms"`
	NoTUI               bool   `json:"no_tui"`
	RechargeCallbackURL string `json:"recharge_callback_url"`
}

func defaultFileConfig() FileConfig {
	return FileConfig{
		BaseURL:          access.DefaultBaseURL,
		Username:         access.DefaultUsername,
		Password:         access.DefaultPassword,
		DevPasswd:        access.DefaultDevPasswd,
		TCPAddress:       "101.42.4.89:8888",
		Secret:           "your-shared-secret",
		MaxSkewSeconds:   60,
		AuthCID:          34,
		WorkerCount:      max(16, runtime.NumCPU()*4),
		JobQueueSize:     2048,
		WriteQueueSize:   1024,
		ReconnectDelayMs: 500,
	}
}

func resolveConfigPath(explicit string) string {
	if explicit != "" {
		return explicit
	}
	if _, err := os.Stat("config.json"); err == nil {
		return "config.json"
	}
	if exe, err := os.Executable(); err == nil {
		p := filepath.Join(filepath.Dir(exe), "config.json")
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

func loadFileConfig(explicit string) (FileConfig, string, error) {
	cfg := defaultFileConfig()
	path := resolveConfigPath(explicit)
	if path == "" {
		return cfg, "", nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, path, err
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, path, err
	}
	if cfg.WorkerCount <= 0 {
		cfg.WorkerCount = max(16, runtime.NumCPU()*4)
	}
	if cfg.MaxSkewSeconds <= 0 {
		cfg.MaxSkewSeconds = 60
	}
	if cfg.JobQueueSize <= 0 {
		cfg.JobQueueSize = 2048
	}
	if cfg.WriteQueueSize <= 0 {
		cfg.WriteQueueSize = 1024
	}
	if cfg.ReconnectDelayMs <= 0 {
		cfg.ReconnectDelayMs = 500
	}
	return cfg, path, nil
}

func (c FileConfig) maxSkew() time.Duration {
	return time.Duration(c.MaxSkewSeconds) * time.Second
}

func (c FileConfig) reconnectDelay() time.Duration {
	return time.Duration(c.ReconnectDelayMs) * time.Millisecond
}

func loadDotEnv(explicit string) {
	candidates := []string{}
	if explicit != "" {
		candidates = append(candidates, explicit)
	} else {
		candidates = append(candidates, ".env")
		if exe, err := os.Executable(); err == nil {
			candidates = append(candidates, filepath.Join(filepath.Dir(exe), ".env"))
		}
	}

	for _, p := range candidates {
		f, err := os.Open(p)
		if err != nil {
			continue
		}

		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			line = strings.TrimPrefix(line, "export ")
			k, v, ok := strings.Cut(line, "=")
			if !ok {
				continue
			}
			k = strings.TrimSpace(k)
			v = strings.TrimSpace(v)
			if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
				v = v[1 : len(v)-1]
			}
			if _, exists := os.LookupEnv(k); !exists {
				_ = os.Setenv(k, v)
			}
		}
		_ = f.Close()
		return
	}
}

func parseBoolEnv(v string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes":
		return true, true
	case "0", "false", "no":
		return false, true
	default:
		return false, false
	}
}

func applyEnvOverrides(cfg *FileConfig) {
	if v, ok := os.LookupEnv("CLIENT_BASE_URL"); ok && v != "" {
		cfg.BaseURL = v
	}
	if v, ok := os.LookupEnv("CLIENT_USERNAME"); ok && v != "" {
		cfg.Username = v
	}
	if v, ok := os.LookupEnv("CLIENT_PASSWORD"); ok && v != "" {
		cfg.Password = v
	}
	if v, ok := os.LookupEnv("CLIENT_DEV_PASSWD"); ok && v != "" {
		cfg.DevPasswd = v
	}
	if v, ok := os.LookupEnv("CLIENT_TCP_ADDRESS"); ok && v != "" {
		cfg.TCPAddress = v
	}
	if v, ok := os.LookupEnv("CLIENT_SECRET"); ok && v != "" {
		cfg.Secret = v
	}
	if v, ok := os.LookupEnv("CLIENT_MAX_SKEW_SECONDS"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.MaxSkewSeconds = n
		}
	}
	if v, ok := os.LookupEnv("CLIENT_AUTH_CID"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.AuthCID = n
		}
	}
	if v, ok := os.LookupEnv("CLIENT_WORKER_COUNT"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.WorkerCount = n
		}
	}
	if v, ok := os.LookupEnv("CLIENT_JOB_QUEUE_SIZE"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.JobQueueSize = n
		}
	}
	if v, ok := os.LookupEnv("CLIENT_WRITE_QUEUE_SIZE"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.WriteQueueSize = n
		}
	}
	if v, ok := os.LookupEnv("CLIENT_RECONNECT_DELAY_MS"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.ReconnectDelayMs = n
		}
	}
	if v, ok := os.LookupEnv("CLIENT_NO_TUI"); ok {
		if b, valid := parseBoolEnv(v); valid {
			cfg.NoTUI = b
		}
	}

	if v := strings.TrimSpace(os.Getenv("RECHARGE_CALLBACK_URL")); v != "" {
		cfg.RechargeCallbackURL = v
	}
}
