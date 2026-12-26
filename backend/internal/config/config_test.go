package config

import (
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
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

func TestClustersFromEnvironment(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"KAFSCOPE_CLUSTERS_0_NAME":              "Local Dev",
		"KAFSCOPE_CLUSTERS_0_BOOTSTRAP_SERVERS": "a:9092, b:9092",
		// A gap in the numbers is fine.
		"KAFSCOPE_CLUSTERS_2_NAME":                "Prod",
		"KAFSCOPE_CLUSTERS_2_BOOTSTRAP_SERVERS":   "c:9092",
		"KAFSCOPE_CLUSTERS_2_READ_ONLY":           "true",
		"KAFSCOPE_CLUSTERS_2_COLOR":               "Red",
		"KAFSCOPE_CLUSTERS_2_SASL_MECHANISM":      "scram-sha-512",
		"KAFSCOPE_CLUSTERS_2_SASL_USERNAME":       "u",
		"KAFSCOPE_CLUSTERS_2_SASL_PASSWORD":       "p",
		"KAFSCOPE_CLUSTERS_2_SCHEMA_REGISTRY_URL": "https://sr/",
		"KAFSCOPE_CLUSTERS_2_CONNECT_0_URL":       "https://connect:8083/",
		"KAFSCOPE_CLUSTERS_2_CONNECT_3_NAME":      "Sinks",
		"KAFSCOPE_CLUSTERS_2_CONNECT_3_URL":       "http://sinks",
		"KAFSCOPE_CLUSTERS_2_CONNECT_3_USERNAME":  "u",
		"KAFSCOPE_CLUSTERS_2_CONNECT_3_PASSWORD":  "p",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Clusters) != 2 {
		t.Fatalf("got %d clusters", len(cfg.Clusters))
	}
	local, prod := cfg.Clusters[0], cfg.Clusters[1]
	if local.ID != "env-local-dev" || len(local.BootstrapServers) != 2 || !local.Managed {
		t.Errorf("unexpected cluster: %+v", local)
	}
	if !prod.ReadOnly || prod.Color != "red" || prod.SASL.Mechanism != "SCRAM-SHA-512" || prod.SchemaRegistry.URL != "https://sr" {
		t.Errorf("unexpected cluster: %+v", prod)
	}
	want := []cluster.Connect{{Name: "connect", URL: "https://connect:8083"}, {Name: "Sinks", URL: "http://sinks", Username: "u", Password: "p"}}
	if !slices.Equal(prod.Connect, want) {
		t.Errorf("got %+v", prod.Connect)
	}
}

func TestRejectsBadClusters(t *testing.T) {
	for name, m := range map[string]map[string]string{
		"no servers":   {"KAFSCOPE_CLUSTERS_0_NAME": "x"},
		"bad flag":     {"KAFSCOPE_CLUSTERS_0_NAME": "x", "KAFSCOPE_CLUSTERS_0_BOOTSTRAP_SERVERS": "a:1", "KAFSCOPE_CLUSTERS_0_READ_ONLY": "yep"},
		"bad color":    {"KAFSCOPE_CLUSTERS_0_NAME": "x", "KAFSCOPE_CLUSTERS_0_BOOTSTRAP_SERVERS": "a:1", "KAFSCOPE_CLUSTERS_0_COLOR": "pink"},
		"missing file": {"KAFSCOPE_CLUSTERS_0_NAME": "x", "KAFSCOPE_CLUSTERS_0_BOOTSTRAP_SERVERS": "a:1", "KAFSCOPE_CLUSTERS_0_TLS_CA_FILE": "/nope"},
		"same name": {
			"KAFSCOPE_CLUSTERS_0_NAME": "x", "KAFSCOPE_CLUSTERS_0_BOOTSTRAP_SERVERS": "a:1",
			"KAFSCOPE_CLUSTERS_1_NAME": "X", "KAFSCOPE_CLUSTERS_1_BOOTSTRAP_SERVERS": "a:1",
		},
		"short key": {"KAFSCOPE_SECRET_KEY": "short"},
	} {
		if _, err := Load(env(m)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestAdminAndAudit(t *testing.T) {
	cfg, err := Load(env(map[string]string{"KAFSCOPE_ADMIN_USERNAME": " ann ", "KAFSCOPE_ADMIN_PASSWORD": "p", "KAFSCOPE_AUDIT_DAYS": "30", "KAFSCOPE_LAG_DAYS": "0"}))
	if err != nil || cfg.AdminUsername != "ann" || cfg.AdminPassword != "p" || cfg.AuditKeep.Hours() != 720 || cfg.LagKeep != 0 {
		t.Errorf("got %+v, %v", cfg, err)
	}
	for _, m := range []map[string]string{
		{"KAFSCOPE_ADMIN_USERNAME": "ann"}, {"KAFSCOPE_ADMIN_PASSWORD": "hunter2"},
		{"KAFSCOPE_AUDIT_DAYS": "0"}, {"KAFSCOPE_AUDIT_DAYS": "x"}, {"KAFSCOPE_LAG_DAYS": "-1"},
	} {
		if _, err := Load(env(m)); err == nil || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%v: got %v", m, err)
		}
	}
}

func TestSingleSignOn(t *testing.T) {
	load := func(vars map[string]string) (Config, error) {
		vars["KAFSCOPE_DATA_DIR"] = "x"
		return Load(func(k string) string { return vars[k] })
	}
	cfg, err := load(map[string]string{
		"KAFSCOPE_OIDC_ISSUER": "https://id.example.com", "KAFSCOPE_OIDC_CLIENT_ID": "k", "KAFSCOPE_URL": "https://kafka.example.com/",
		"KAFSCOPE_OIDC_ADMIN_GROUPS": "platform, sre ,", "KAFSCOPE_OIDC_SCOPES": "email groups",
	})
	if err != nil || cfg.SSO == nil || !slices.Equal(cfg.SSO.Groups["admin"], []string{"platform", "sre"}) || cfg.SSO.URL != "https://kafka.example.com" ||
		!slices.Contains(cfg.AllowedHosts, "kafka.example.com") || !slices.Contains(cfg.SSO.Scopes, "openid") {
		t.Errorf("got %+v, %v", cfg, err)
	}
	for _, vars := range []map[string]string{
		{"KAFSCOPE_OIDC_CLIENT_ID": "k"},
		{"KAFSCOPE_OIDC_ISSUER": "https://id.example.com", "KAFSCOPE_OIDC_CLIENT_ID": "k"},
	} {
		if _, err := load(vars); err == nil || !strings.Contains(err.Error(), "KAFSCOPE_") {
			t.Errorf("%v: got %v", vars, err)
		}
	}
	if cfg, err := load(map[string]string{}); err != nil || cfg.SSO != nil {
		t.Errorf("got %+v, %v", cfg.SSO, err)
	}
}
