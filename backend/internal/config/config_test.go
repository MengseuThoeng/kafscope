package config

import (
	"log/slog"
	"testing"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestDefaultsAreLocalOnly(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != "127.0.0.1:8080" || cfg.LogLevel != slog.LevelInfo {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestReadsEnvironment(t *testing.T) {
	cfg, err := Load(env(map[string]string{"KAFSCOPE_ADDR": ":9000", "KAFSCOPE_LOG_LEVEL": "debug"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":9000" || cfg.LogLevel != slog.LevelDebug {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestRejectsBadValues(t *testing.T) {
	for k, v := range map[string]string{"KAFSCOPE_ADDR": "8080", "KAFSCOPE_LOG_LEVEL": "loud"} {
		if _, err := Load(env(map[string]string{k: v})); err == nil {
			t.Errorf("%s=%s: expected an error", k, v)
		}
	}
}
