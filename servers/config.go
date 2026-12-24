package main

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultHTTPAddr       = "127.0.0.1:8081"
	defaultTCPAddr        = "127.0.0.1:8888"
	defaultRedisAddr      = "127.0.0.1:6379"
	defaultStreamName     = "tcp:push:stream"
	defaultStreamGroup    = "tcp_push_group"
	defaultStreamConsumer = "consumer-1"
)

type ServerConfig struct {
	HTTPAddr          string
	TCPAddr           string
	Secret            string
	MaxSkewSeconds    int
	SignerEnabled     bool
	RedisAddr         string
	RedisPassword     string
	RedisDB           int
	StreamName        string
	StreamGroup       string
	StreamConsumer    string
	LoadedEnvFilePath string
}

func DefaultConfig() ServerConfig {
	return ServerConfig{
		HTTPAddr:       defaultHTTPAddr,
		TCPAddr:        defaultTCPAddr,
		Secret:         "change-me",
		MaxSkewSeconds: 60,
		SignerEnabled:  true,
		RedisAddr:      defaultRedisAddr,
		RedisDB:        5,
		StreamName:     defaultStreamName,
		StreamGroup:    defaultStreamGroup,
		StreamConsumer: defaultStreamConsumer,
	}
}

func (c ServerConfig) MaxSkew() time.Duration {
	if c.MaxSkewSeconds <= 0 {
		return 60 * time.Second
	}
	return time.Duration(c.MaxSkewSeconds) * time.Second
}

// LoadDotEnv 加载 .env 文件；已存在的系统环境变量不会被覆盖。
func LoadDotEnv(explicitPath string) string {
	candidates := make([]string, 0, 4)
	if p := strings.TrimSpace(explicitPath); p != "" {
		candidates = append(candidates, p)
	} else {
		candidates = append(candidates, ".env", "servers/.env", "../.env")
	}

	for _, path := range candidates {
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		func() {
			defer f.Close()
			scanner := bufio.NewScanner(f)
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				line = strings.TrimPrefix(line, "export ")
				eq := strings.IndexByte(line, '=')
				if eq <= 0 {
					return
				}
				key := strings.TrimSpace(line[:eq])
				val := stripEnvQuotes(strings.TrimSpace(line[eq+1:]))
				if _, exists := os.LookupEnv(key); !exists {
					_ = os.Setenv(key, val)
				}
			}
		}()
		return path
	}
	return ""
}

func LoadConfig(envPath string) ServerConfig {
	cfg := DefaultConfig()
	cfg.LoadedEnvFilePath = LoadDotEnv(envPath)

	cfg.HTTPAddr = resolveAddr(cfg.HTTPAddr, "SERVER_HTTP_ADDR", "SERVER_HTTP_HOST", "SERVER_HTTP_PORT", "127.0.0.1", "8081")
	cfg.TCPAddr = resolveAddr(cfg.TCPAddr, "SERVER_TCP_ADDR", "SERVER_TCP_HOST", "SERVER_TCP_PORT", "127.0.0.1", "8888")

	if v := strings.TrimSpace(os.Getenv("SERVER_SECRET")); v != "" {
		cfg.Secret = v
	}
	if v := strings.TrimSpace(os.Getenv("SERVER_MAX_SKEW_SECONDS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.MaxSkewSeconds = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("SERVER_SIGNER_ENABLED")); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.SignerEnabled = b
		}
	}

	cfg.RedisAddr = resolveAddr(cfg.RedisAddr, "REDIS_ADDR", "REDIS_HOST", "REDIS_PORT", "127.0.0.1", "6379")
	if v, ok := os.LookupEnv("REDIS_PASSWORD"); ok {
		cfg.RedisPassword = v
	}
	if v := strings.TrimSpace(os.Getenv("REDIS_DB")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			cfg.RedisDB = n
		}
	}

	if v := strings.TrimSpace(os.Getenv("REDIS_STREAM")); v != "" {
		cfg.StreamName = v
	}
	if v := strings.TrimSpace(os.Getenv("REDIS_GROUP")); v != "" {
		cfg.StreamGroup = v
	}
	if v := strings.TrimSpace(os.Getenv("REDIS_CONSUMER")); v != "" {
		cfg.StreamConsumer = v
	}

	normalizeConfig(&cfg)
	return cfg
}

func resolveAddr(current, addrEnv, hostEnv, portEnv, defHost, defPort string) string {
	if v := strings.TrimSpace(os.Getenv(addrEnv)); v != "" {
		return v
	}
	host := strings.TrimSpace(os.Getenv(hostEnv))
	port := strings.TrimSpace(os.Getenv(portEnv))
	if host == "" && port == "" {
		return current
	}
	curHost, curPort := splitHostPortLoose(current, defHost, defPort)
	if host != "" {
		curHost = host
	}
	if port != "" {
		curPort = strings.TrimPrefix(port, ":")
	}
	return curHost + ":" + curPort
}

func normalizeConfig(cfg *ServerConfig) {
	cfg.HTTPAddr = normalizeListenAddr(cfg.HTTPAddr, defaultHTTPAddr)
	cfg.TCPAddr = normalizeListenAddr(cfg.TCPAddr, defaultTCPAddr)
	cfg.RedisAddr = strings.TrimSpace(cfg.RedisAddr)

	if strings.TrimSpace(cfg.StreamName) == "" {
		cfg.StreamName = defaultStreamName
	}
	if strings.TrimSpace(cfg.StreamGroup) == "" {
		cfg.StreamGroup = defaultStreamGroup
	}
	if strings.TrimSpace(cfg.StreamConsumer) == "" {
		cfg.StreamConsumer = defaultStreamConsumer
	}
}

func normalizeListenAddr(addr, fallback string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return fallback
	}
	if strings.HasPrefix(addr, ":") {
		return "0.0.0.0" + addr
	}
	return addr
}

func stripEnvQuotes(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

func splitHostPortLoose(addr, defHost, defPort string) (string, string) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return defHost, defPort
	}
	if strings.HasPrefix(addr, ":") {
		return defHost, strings.TrimPrefix(addr, ":")
	}
	idx := strings.LastIndex(addr, ":")
	if idx < 0 {
		return addr, defPort
	}
	host := addr[:idx]
	port := addr[idx+1:]
	if host == "" {
		host = defHost
	}
	if port == "" {
		port = defPort
	}
	return host, port
}
