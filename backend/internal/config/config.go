// Package config reads settings from KAFSCOPE_* environment variables.
package config

import (
	"fmt"
	"log/slog"
	"net"
)

type Config struct {
	// Addr is the host:port the server listens on.
	Addr     string
	LogLevel slog.Level
}

// Load builds the configuration. getenv is os.Getenv outside of tests.
func Load(getenv func(string) string) (Config, error) {
	// Local only by default: there is no login yet.
	cfg := Config{Addr: "127.0.0.1:8080", LogLevel: slog.LevelInfo}

	if v := getenv("KAFSCOPE_ADDR"); v != "" {
		if _, _, err := net.SplitHostPort(v); err != nil {
			return Config{}, fmt.Errorf("KAFSCOPE_ADDR must look like 127.0.0.1:8080, got %q", v)
		}
		cfg.Addr = v
	}
	if v := getenv("KAFSCOPE_LOG_LEVEL"); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			return Config{}, fmt.Errorf("KAFSCOPE_LOG_LEVEL must be debug, info, warn or error, got %q", v)
		}
	}
	return cfg, nil
}
