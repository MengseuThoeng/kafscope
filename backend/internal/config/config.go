// Package config reads settings from KAFSCOPE_* environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

const (
	maxEnvClusters = 100
	maxEnvConnect  = 20
)

type Config struct {
	// Addr is the host:port the server listens on.
	Addr     string
	LogLevel slog.Level
	// DataDir holds the database and, unless SecretKey is set, the encryption key.
	DataDir string
	// SecretKey encrypts saved passwords. When empty, a key file is generated.
	SecretKey string
	// AllowedHosts are extra host names the UI may be opened with.
	AllowedHosts []string
	// AdminUsername and AdminPassword are for the first user, if there is none.
	AdminUsername string
	AdminPassword string
	// AuditKeep is how long entries of the audit log are kept.
	AuditKeep time.Duration
	Clusters  []cluster.Cluster
}

// Load builds the configuration. getenv is os.Getenv outside of tests.
func Load(getenv func(string) string) (Config, error) {
	// Local only by default: login is off until someone sets it up.
	cfg := Config{
		Addr:          "127.0.0.1:8080",
		LogLevel:      slog.LevelInfo,
		DataDir:       getenv("KAFSCOPE_DATA_DIR"),
		SecretKey:     getenv("KAFSCOPE_SECRET_KEY"),
		AdminUsername: strings.TrimSpace(getenv("KAFSCOPE_ADMIN_USERNAME")),
		AdminPassword: getenv("KAFSCOPE_ADMIN_PASSWORD"),
	}
	if (cfg.AdminUsername == "") != (cfg.AdminPassword == "") {
		return Config{}, errors.New("set both KAFSCOPE_ADMIN_USERNAME and KAFSCOPE_ADMIN_PASSWORD, or neither")
	}
	days := 365
	if v := getenv("KAFSCOPE_AUDIT_DAYS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 36500 {
			return Config{}, fmt.Errorf("KAFSCOPE_AUDIT_DAYS must be a number of days from 1 to 36500, got %q", v)
		}
		days = n
	}
	cfg.AuditKeep = time.Duration(days) * 24 * time.Hour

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
	if cfg.SecretKey != "" && len(cfg.SecretKey) < 16 {
		return Config{}, errors.New("KAFSCOPE_SECRET_KEY must have at least 16 characters")
	}
	if cfg.DataDir == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return Config{}, fmt.Errorf("set KAFSCOPE_DATA_DIR: %w", err)
		}
		cfg.DataDir = filepath.Join(dir, "kafscope")
	}
	for h := range strings.SplitSeq(getenv("KAFSCOPE_ALLOWED_HOSTS"), ",") {
		if h = strings.TrimSpace(h); h != "" {
			cfg.AllowedHosts = append(cfg.AllowedHosts, h)
		}
	}

	var err error
	cfg.Clusters, err = loadClusters(getenv)
	return cfg, err
}

func loadClusters(getenv func(string) string) ([]cluster.Cluster, error) {
	var clusters []cluster.Cluster
	seen := map[string]bool{}
	for i := range maxEnvClusters {
		prefix := fmt.Sprintf("KAFSCOPE_CLUSTERS_%d_", i)
		get := func(k string) string { return strings.TrimSpace(getenv(prefix + k)) }
		if get("NAME") == "" && get("BOOTSTRAP_SERVERS") == "" {
			continue
		}
		c, err := loadCluster(get)
		if err != nil {
			return nil, fmt.Errorf("%s*: %w", prefix, err)
		}
		if seen[c.ID] {
			return nil, fmt.Errorf("%sNAME: %q is too similar to another cluster name", prefix, c.Name)
		}
		seen[c.ID] = true
		clusters = append(clusters, c)
	}
	return clusters, nil
}

var notSlug = regexp.MustCompile(`[^\p{L}\p{N}]+`)

func loadCluster(get func(string) string) (cluster.Cluster, error) {
	var errs []error
	flag := func(k string) bool {
		v := get(k)
		if v == "" {
			return false
		}
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s must be true or false, got %q", k, v))
		}
		return b
	}
	file := func(k string) string {
		if get(k) == "" {
			return ""
		}
		b, err := os.ReadFile(get(k))
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", k, err))
		}
		return string(b)
	}

	name := get("NAME")
	c := cluster.Cluster{
		// Built from the name so that bookmarked links keep working.
		ID:               "env-" + strings.Trim(notSlug.ReplaceAllString(strings.ToLower(name), "-"), "-"),
		Name:             name,
		BootstrapServers: strings.Split(get("BOOTSTRAP_SERVERS"), ","),
		ReadOnly:         flag("READ_ONLY"),
		Color:            cluster.Color(get("COLOR")),
		TLS: cluster.TLS{
			Enabled:    flag("TLS_ENABLED"),
			SkipVerify: flag("TLS_SKIP_VERIFY"),
			CACert:     file("TLS_CA_FILE"),
			ClientCert: file("TLS_CERT_FILE"),
			ClientKey:  file("TLS_KEY_FILE"),
		},
		SASL: cluster.SASL{
			Mechanism: cluster.Mechanism(strings.ToUpper(get("SASL_MECHANISM"))),
			Username:  get("SASL_USERNAME"),
			Password:  get("SASL_PASSWORD"),
		},
		SchemaRegistry: cluster.SchemaRegistry{
			URL:      get("SCHEMA_REGISTRY_URL"),
			Username: get("SCHEMA_REGISTRY_USERNAME"),
			Password: get("SCHEMA_REGISTRY_PASSWORD"),
		},
		Managed: true,
	}
	for i := range maxEnvConnect {
		prefix := fmt.Sprintf("CONNECT_%d_", i)
		if get(prefix+"URL") != "" {
			c.Connect = append(c.Connect, cluster.Connect{
				Name: get(prefix + "NAME"), URL: get(prefix + "URL"),
				Username: get(prefix + "USERNAME"), Password: get(prefix + "PASSWORD"),
			})
		}
	}
	if len(errs) > 0 {
		return c, errors.Join(errs...)
	}
	c.Normalize()
	return c, c.Validate()
}
