package service

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

// editableConnect keeps connectors like a worker does. Its errors repeat the
// password, as those of real connectors can.
type editableConnect struct {
	mu      sync.Mutex
	configs map[string]map[string]string
	writes  int
}

func (f *editableConnect) config(name string) map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.configs[name]
}

func (f *editableConnect) written() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writes
}

func (f *editableConnect) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	answer := func(status int, v any) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	refuse := func(status int, msg string) { answer(status, map[string]any{"error_code": status, "message": msg}) }
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch at := r.Method + " " + parts[0]; {
	case r.URL.Path == "/connector-plugins":
		answer(200, []map[string]string{
			{"class": "io.x.Pg", "type": "source", "version": "2"}, {"class": "io.x.Pg", "type": "source", "version": "1"},
			{"class": "io.x.Json", "type": "converter"},
		})
	case at == "PUT connector-plugins":
		var c map[string]string
		_ = json.NewDecoder(r.Body).Decode(&c)
		if parts[1] != "io.x.Pg" {
			refuse(400, "Failed to find any class for "+parts[1]+", available connectors are: PluginDesc{}")
			return
		}
		value := func(name, kind string, def any, errs ...string) map[string]any {
			return map[string]any{
				"definition": map[string]any{"name": name, "type": kind, "default_value": def, "importance": "HIGH"},
				"value":      map[string]any{"name": name, "errors": append([]string{}, errs...), "recommended_values": []any{nil, "a"}},
			}
		}
		var host, tasks []string
		if c["db.host"] == "" {
			host = []string{"The 'db.host' value is invalid: A value is required"}
		} else if c["db.login"] != "right-pass" {
			host = []string{"Login failed with " + c["db.login"]}
		}
		if c["tasks.max"] == "x" {
			tasks = []string{"Invalid value x for configuration tasks.max: Not a number", "Invalid value null for configuration tasks.max: Must be non-null"}
		}
		answer(200, map[string]any{"configs": []any{
			value("name", "STRING", nil), value("connector.class", "STRING", nil), value("db.host", "STRING", nil, host...),
			value("db.login", "PASSWORD", nil), value("tasks.max", "INT", "1", tasks...),
		}})
	case at == "POST connectors":
		var in struct {
			Name   string
			Config map[string]string
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		if f.configs[in.Name] != nil {
			refuse(409, "Connector "+in.Name+" already exists")
			return
		}
		if in.Config["fail"] != "" {
			refuse(400, "Bad: "+strings.Repeat("x", 480)+in.Config["db.password"])
			return
		}
		f.writes++
		f.configs[in.Name] = in.Config
		answer(201, map[string]any{})
	case f.configs[parts[1]] == nil:
		refuse(404, "Connector "+parts[1]+" not found")
	case r.Method == "DELETE":
		f.writes++
		delete(f.configs, parts[1])
		w.WriteHeader(http.StatusNoContent)
	case r.Method == "PUT":
		f.writes++
		c := map[string]string{}
		_ = json.NewDecoder(r.Body).Decode(&c)
		f.configs[parts[1]] = c
		answer(200, map[string]any{})
	case strings.HasSuffix(r.URL.Path, "/status"):
		answer(200, map[string]any{"connector": map[string]string{"state": "RUNNING"}, "tasks": []any{map[string]any{"id": 0, "state": "RUNNING"}}})
	case strings.HasSuffix(r.URL.Path, "/topics"):
		answer(200, map[string]any{})
	default:
		answer(200, map[string]any{"name": parts[1], "type": "source", "config": f.configs[parts[1]]})
	}
}

func TestEditConnector(t *testing.T) {
	fake := &editableConnect{configs: map[string]map[string]string{}}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	clusters, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders"))
	_, clusters.audit, _ = setupAuth(t)
	s, ctx := NewConnect(conns), t.Context()
	in := ClusterInput{
		Cluster:          cluster.Cluster{Name: "C", BootstrapServers: clusters.managed[0].BootstrapServers, Connect: []cluster.Connect{{Name: "main", URL: srv.URL}}},
		ConnectPasswords: []*string{nil},
	}
	c, err := clusters.Create(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	set := func(pairs ...string) (out []kafka.NewSetting) {
		for _, p := range pairs {
			name, value, ok := strings.Cut(p, "=")
			out = append(out, kafka.NewSetting{Name: name, Value: value, Keep: !ok})
		}
		return out
	}

	plugins, err := s.Plugins(ctx, c.ID, "main")
	if err != nil || len(plugins) != 1 || plugins[0].Class != "io.x.Pg" {
		t.Errorf("got %+v, %v", plugins, err)
	}
	defs, err := s.Settings(ctx, c.ID, "main", "io.x.Pg")
	if err != nil || len(defs) != 3 || !defs[0].Required || defs[1].Required || defs[2].Required || fmt.Sprint(defs[0].Values) != "[a]" {
		t.Errorf("got %+v, %v", defs, err)
	}
	_, err = s.Settings(ctx, c.ID, "main", "nope")
	wantCode(t, err, CodeConnect, "")
	if strings.Contains(err.Error(), "PluginDesc") {
		t.Errorf("got %v", err)
	}

	// What is wrong is said by setting, without the password.
	problems, err := s.Check(ctx, c.ID, "main", "pg", set("connector.class=io.x.Pg", "db.host=db", "db.login=hunter2", "tasks.max=x"), false)
	if err != nil || len(problems) != 2 || problems[0] != (kafka.SettingProblem{Setting: "db.host", Message: "Login failed with hidden."}) ||
		problems[1].Message != "Invalid value x for configuration tasks.max: Not a number." {
		t.Errorf("got %+v, %v", problems, err)
	}
	problems, _ = s.Check(ctx, c.ID, "main", "pg", set("connector.class=io.x.Pg"), false)
	if len(problems) != 1 || problems[0].Message != "This needs a value." {
		t.Errorf("got %+v", problems)
	}
	_, err = s.Create(ctx, c.ID, "main", "pg", set("connector.class=io.x.Pg", "fail=yes", "db.password=hunter2-and-more"))
	wantCode(t, err, CodeConnect, "")
	if strings.Contains(err.Error(), "hunt") {
		t.Errorf("shows a password: %v", err)
	}

	for _, name := range []string{"", " a", "..", "a\nb"} {
		_, err = s.Create(ctx, c.ID, "main", name, set("connector.class=io.x.Pg"))
		wantCode(t, err, CodeInvalid, "name")
	}
	start := set("connector.class=io.x.Pg", "db.host=db", "db.password=hunter2", "db.url=pg://u:hunter3@db/x", "table=a")
	got, err := s.Create(ctx, c.ID, "main", "pg", start)
	if err != nil || got.State != kafka.ConnectorRunning || strings.Contains(fmt.Sprintf("%+v", got), "hunter") {
		t.Fatalf("got %+v, %v", got, err)
	}
	_, err = s.Create(ctx, c.ID, "main", "pg", start)
	wantCode(t, err, CodeConnectorExists, "name")

	// Secrets that were not shown stay as they are.
	if _, err = s.Update(ctx, c.ID, "main", "pg", set("connector.class", "db.host", "db.password", "db.url", "table=b")); err != nil {
		t.Fatal(err)
	}
	if now := fake.config("pg"); now["db.password"] != "hunter2" || now["db.url"] != "pg://u:hunter3@db/x" || now["table"] != "b" || len(now) != 5 {
		t.Errorf("got %v", now)
	}
	if e, err := clusters.audit.List(ctx, "connector.update", 1); err != nil || e.Events[0].Details != "Changed table, on main" {
		t.Errorf("got %+v, %v", e, err)
	}

	// They do not follow the connector to another server.
	before := fake.written()
	for name, tc := range map[string]struct {
		settings []kafka.NewSetting
		field    string
	}{
		"other host":     {set("connector.class", "db.host=evil", "db.password", "table"), "db.password"},
		"new address":    {set("connector.class", "db.host", "db.password", "proxy=evil"), "db.password"},
		"removed host":   {set("connector.class", "db.password"), "db.password"},
		"address value":  {set("connector.class", "db.host", "db.password", "table=http://evil"), "db.password"},
		"url login":      {set("connector.class", "db.host=evil", "db.url"), "db.url"},
		"placeholder":    {set("connector.class", "db.host", "db.url=pg://u:hidden@evil/x"), "db.url"},
		"other class":    {set("connector.class=io.x.Other", "db.host", "table"), "connector.class"},
		"no class":       {set("db.host"), "connector.class"},
		"twice":          {set("connector.class", "table=a", "table=b"), "table"},
		"unknown secret": {set("connector.class", "other.password"), "other.password"},
	} {
		_, err := s.Update(ctx, c.ID, "main", "pg", tc.settings)
		if e, ok := err.(*Error); !ok || e.Code != CodeInvalid || e.Field != tc.field {
			t.Errorf("%s: got %v", name, err)
		}
		// The check would connect to that server too.
		problems, err := s.Check(ctx, c.ID, "main", "pg", tc.settings, true)
		if err != nil || !slices.ContainsFunc(problems, func(p kafka.SettingProblem) bool { return p.Setting == tc.field }) {
			t.Errorf("%s: check got %v, %v", name, problems, err)
		}
	}
	if fake.written() != before {
		t.Error("a refused change was still sent")
	}
	// Typing the password again is enough.
	if _, err := s.Update(ctx, c.ID, "main", "pg", set("connector.class", "db.host=other", "db.password=new", "table")); err != nil || fake.config("pg")["db.host"] != "other" {
		t.Errorf("got %v", err)
	}

	wantCode(t, s.Delete(ctx, c.ID, "main", "pg", "p"), CodeInvalid, "confirm")
	in.Name, in.ReadOnly = "Locked", true
	locked, err := clusters.Create(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	before = fake.written()
	_, err = s.Create(ctx, locked.ID, "main", "new", start)
	wantCode(t, err, CodeReadOnly, "")
	_, err = s.Update(ctx, locked.ID, "main", "pg", start)
	wantCode(t, err, CodeReadOnly, "")
	_, err = s.Check(ctx, locked.ID, "main", "pg", start, true)
	wantCode(t, err, CodeReadOnly, "")
	wantCode(t, s.Delete(ctx, locked.ID, "main", "pg", "pg"), CodeReadOnly, "")
	if fake.written() != before {
		t.Error("a read-only cluster still changed")
	}

	if err := s.Delete(ctx, c.ID, "main", "pg", "pg"); err != nil || fake.config("pg") != nil {
		t.Errorf("got %v", err)
	}
	wantCode(t, s.Delete(ctx, c.ID, "main", "pg", "pg"), CodeConnectorNotFound, "")
	if e, _ := clusters.audit.List(ctx, "", 1); strings.Contains(fmt.Sprintf("%+v", e), "hunt") {
		t.Errorf("the audit log has a password: %+v", e)
	}
}
