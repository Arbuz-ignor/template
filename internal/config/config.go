package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type PositionPolling struct {
	CheckInterval  time.Duration
	StaleAfter     time.Duration
	RequestTimeout time.Duration
	PushGRPCAddr   string
	Workers        int
	QueueSize      int
}

type Broker struct {
	Addresses     []string
	Timeout       time.Duration
	EventsTopic   string
	CommandsTopic string
	DLQTopic      string
	Group         string
}

type Config struct {
	GRPCAddr              string
	Broker                Broker
	HTTPAddr              string
	HTTPReadTimeout       time.Duration
	HTTPReadHeaderTimeout time.Duration
	HTTPWriteTimeout      time.Duration
	HTTPIdleTimeout       time.Duration
	LogLevel              slog.Level
	ShutdownTimeout       time.Duration
	DatabaseURL           string
	DatabaseMaxConns      int32
	DatabaseMinConns      int32
	DatabaseMaxLifetime   time.Duration
	DatabaseConnectTime   time.Duration
	DatabaseQueryTime     time.Duration
	Positions             PositionPolling
}

func Load() (Config, error) {
	return load(os.Getenv)
}

func load(getenv func(string) string) (Config, error) {
	var c Config
	var err error
	if c.HTTPAddr, err = required(getenv, "HTTP_ADDR"); err != nil {
		return c, err
	}
	if c.GRPCAddr, err = required(getenv, "GRPC_ADDR"); err != nil {
		return c, err
	}
	for _, field := range []struct {
		name string
		out  *time.Duration
	}{
		{"HTTP_READ_TIMEOUT", &c.HTTPReadTimeout},
		{"HTTP_READ_HEADER_TIMEOUT", &c.HTTPReadHeaderTimeout},
		{"HTTP_WRITE_TIMEOUT", &c.HTTPWriteTimeout},
		{"HTTP_IDLE_TIMEOUT", &c.HTTPIdleTimeout},
		{"SHUTDOWN_TIMEOUT", &c.ShutdownTimeout},
		{"DATABASE_MAX_CONN_LIFETIME", &c.DatabaseMaxLifetime},
		{"DATABASE_CONNECT_TIMEOUT", &c.DatabaseConnectTime},
		{"DATABASE_QUERY_TIMEOUT", &c.DatabaseQueryTime},
	} {
		if *field.out, err = duration(getenv, field.name); err != nil {
			return c, err
		}
	}
	level, err := required(getenv, "LOG_LEVEL")
	if err != nil {
		return c, err
	}
	if err := c.LogLevel.UnmarshalText([]byte(strings.ToUpper(level))); err != nil {
		return c, fmt.Errorf("LOG_LEVEL: %w", err)
	}
	if c.DatabaseURL, err = required(getenv, "DATABASE_URL"); err != nil {
		return c, err
	}
	if c.DatabaseMaxConns, err = positiveInt(getenv, "DATABASE_MAX_CONNS"); err != nil {
		return c, err
	}
	if c.DatabaseMinConns, err = positiveInt(getenv, "DATABASE_MIN_CONNS"); err != nil {
		return c, err
	}
	if c.DatabaseMinConns > c.DatabaseMaxConns {
		return c, fmt.Errorf("DATABASE_MIN_CONNS must not exceed DATABASE_MAX_CONNS")
	}
	if c.Positions, err = loadPositionPolling(getenv); err != nil {
		return c, err
	}
	c.Broker, err = loadBroker(getenv)
	return c, err
}

func required(getenv func(string) string, name string) (string, error) {
	value := strings.TrimSpace(getenv(name))
	if value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	return value, nil
}

func duration(getenv func(string) string, name string) (time.Duration, error) {
	value, err := required(getenv, name)
	if err != nil {
		return 0, err
	}
	d, err := time.ParseDuration(value)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration (for example 5s)", name)
	}
	return d, nil
}

func positiveInt(getenv func(string) string, name string) (int32, error) {
	value, err := required(getenv, name)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(value, 10, 32)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return int32(n), nil
}

func loadPositionPolling(getenv func(string) string) (PositionPolling, error) {
	var cfg PositionPolling
	var err error
	if cfg.PushGRPCAddr, err = required(getenv, "PUSH_GRPC_ADDR"); err != nil {
		return cfg, err
	}
	defaults := map[string]string{
		"POSITION_CHECK_INTERVAL": "30s",
		"POSITION_STALE_AFTER":    "60s",
		"POSITION_WORKERS":        "4",
		"POSITION_QUEUE_SIZE":     "100",
		"PUSH_REQUEST_TIMEOUT":    "1s",
	}
	value := func(name string) string {
		if raw := getenv(name); strings.TrimSpace(raw) != "" {
			return raw
		}
		return defaults[name]
	}
	if cfg.CheckInterval, err = duration(value, "POSITION_CHECK_INTERVAL"); err != nil {
		return cfg, err
	}
	if cfg.StaleAfter, err = duration(value, "POSITION_STALE_AFTER"); err != nil {
		return cfg, err
	}
	if cfg.RequestTimeout, err = duration(value, "PUSH_REQUEST_TIMEOUT"); err != nil {
		return cfg, err
	}
	workers, err := positiveInt(value, "POSITION_WORKERS")
	if err != nil {
		return cfg, err
	}
	size, err := positiveInt(value, "POSITION_QUEUE_SIZE")
	cfg.Workers = int(workers)
	cfg.QueueSize = int(size)
	return cfg, err
}
