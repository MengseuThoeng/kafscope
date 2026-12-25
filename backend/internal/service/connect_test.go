package service

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

// fakeConnect answers like a Kafka Connect worker with two connectors. It
// returns the changes it was asked for.
func fakeConnect(t *testing.T) (address string, changes func() string) {
	t.Helper()
	var (
		mu    sync.Mutex
		asked []string
		state = map[string]string{"orders/sink 1": "RUNNING", "users": "RUNNING"}
		task  = map[string]string{"orders/sink 1": "FAILED", "users": "RUNNING"}
	)
	info := map[string]string{
		"orders/sink 1": `{"name":"orders/sink 1","type":"sink","config":{"connector.class":"io.example.JdbcSink","topics":"orders",
			"connection.url":"jdbc:postgresql://u:hunter2@db/x?password=hunter2&ssl=true","connection.password":"hunter2","aws.secret.access.key":"hunter2","old.url":"jdbc:oracle:thin:me/hunter2@//db:1521/x",
			"key.converter":"StringConverter","vault.token":"${file:/secrets:token}","empty.password":"","nothing":null}}`,
		"users": `{"name":"users","type":"source","config":{"connector.class":"io.example.FileSource"}}`,
	}
	status := func(name string) string {
		tasks := fmt.Sprintf(`{"id":1,"state":"RUNNING","worker_id":"w:1"},{"id":0,"state":%q,"worker_id":"w:1","trace":"java.lang.Boom: jdbc://u:hunter2@db\n\tat x"}`, task[name])
		if state[name] == "STOPPED" {
			tasks = ""
		}
		return fmt.Sprintf(`{"name":%q,"connector":{"state":%q,"worker_id":"w:1"},"tasks":[%s],"type":"sink"}`, name, state[name], tasks)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if user, password, _ := r.BasicAuth(); user != "me" || password != "right" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/" {
			_, _ = io.WriteString(w, `{"version":"4.4.0"}`)
			return
		}
		if r.URL.Path == "/connectors" {
			var parts []string
			for name := range info {
				parts = append(parts, fmt.Sprintf(`%q:{"info":%s,"status":%s}`, name, info[name], status(name)))
			}
			_, _ = io.WriteString(w, "{"+strings.Join(parts, ",")+"}")
			return
		}
		escaped, action, _ := strings.Cut(strings.TrimPrefix(r.URL.EscapedPath(), "/connectors/"), "/")
		name := strings.NewReplacer("%2F", "/", "%20", " ").Replace(escaped)
		if info[name] == "" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error_code":404,"message":"Connector not found"}`)
			return
		}
		if r.Method != http.MethodGet {
			asked = append(asked, strings.TrimSuffix(r.Method+" "+name+" "+action+"?"+r.URL.RawQuery, "?"))
		}
		switch r.Method + " " + action {
		case "GET ":
			_, _ = io.WriteString(w, info[name])
		case "GET status":
			_, _ = io.WriteString(w, status(name))
		case "GET topics":
			_ = json.NewEncoder(w).Encode(map[string]any{name: map[string]any{"topics": []string{"b", "a"}}})
		case "PUT pause":
			state[name], task[name] = "PAUSED", "PAUSED"
		case "PUT stop":
			state[name] = "STOPPED"
		case "PUT resume":
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"error_code":409,"message":"rebalance"}`)
		case "POST restart", "POST tasks/0/restart":
			task[name] = "RUNNING"
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, status(name))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error_code":404,"message":"HTTP 404 Not Found"}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() string {
		mu.Lock()
		defer mu.Unlock()
		out := strings.Join(asked, "\n")
		asked = nil
		return out
	}
}

func TestConnect(t *testing.T) {
	address, changes := fakeConnect(t)
	clusters, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders"))
	s, ctx := NewConnect(conns), t.Context()
	password, wrong := "right", "wrong"
	in := ClusterInput{
		Cluster: cluster.Cluster{Name: "C", BootstrapServers: clusters.managed[0].BootstrapServers, Connect: []cluster.Connect{
			{Name: "main", URL: address, Username: "me"}, {Name: "locked", URL: address, Username: "me"}, {Name: "down", URL: "http://127.0.0.1:1"},
		}},
		ConnectPasswords: []*string{&password, &wrong, nil},
	}
	c, err := clusters.Create(ctx, in)
	if err != nil {
		t.Fatal(err)
	}

	// What does not work is said, and does not hide the rest.
	p, err := s.List(ctx, c.ID, ConnectorQuery{Sort: "state"})
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 2 || p.Failed != 1 || p.Connectors[0].Name != "orders/sink 1" || p.Connectors[0].Connect != "main" || p.Connectors[0].Type != "sink" {
		t.Errorf("got %+v", p)
	}
	if len(p.Problems) != 2 || !strings.Contains(p.Problems[0], "(locked) rejected the login") || !strings.Contains(p.Problems[1], "Can't connect to Kafka Connect (down)") {
		t.Errorf("got %q", p.Problems)
	}
	if p, _ := s.List(ctx, c.ID, ConnectorQuery{Search: "filesource"}); p.Total != 1 || p.Failed != 0 {
		t.Errorf("search by class: %+v", p)
	}

	got, err := s.Get(ctx, c.ID, "main", "orders/sink 1")
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got.Topics) != "[a b]" || got.Group != "connect-orders/sink 1" || got.Tasks[0].ID != 0 || got.Tasks[0].State != kafka.ConnectorFailed {
		t.Errorf("got %+v", got)
	}
	if strings.Contains(fmt.Sprintf("%+v", got), "hunter2") {
		t.Errorf("shows a password: %+v", got)
	}
	settings := map[string]kafka.ConnectorConfig{}
	for _, c := range got.Config {
		settings[c.Name] = c
	}
	for name, want := range map[string]kafka.ConnectorConfig{
		"connection.url":        {Value: "jdbc:postgresql://u:hidden@db/x?password=hidden&ssl=true", Hidden: true},
		"old.url":               {Value: "jdbc:oracle:thin:me/hidden@//db:1521/x", Hidden: true},
		"connection.password":   {Hidden: true},
		"aws.secret.access.key": {Hidden: true},
		"key.converter":         {Value: "StringConverter"},
		"vault.token":           {Value: "${file:/secrets:token}"},
		"empty.password":        {},
		"nothing":               {},
	} {
		want.Name = name
		if settings[name] != want {
			t.Errorf("got %+v, want %+v", settings[name], want)
		}
	}

	for _, tc := range []struct {
		action kafka.ConnectorAction
		want   string
		state  kafka.ConnectorState
	}{
		{kafka.RestartFailed, "POST orders/sink 1 restart?includeTasks=true&onlyFailed=true", kafka.ConnectorRunning},
		{kafka.RestartConnector, "POST orders/sink 1 restart?includeTasks=true&onlyFailed=false", kafka.ConnectorRunning},
		{kafka.PauseConnector, "PUT orders/sink 1 pause", kafka.ConnectorPaused},
		{kafka.StopConnector, "PUT orders/sink 1 stop", kafka.ConnectorStopped},
	} {
		c, err := s.Change(ctx, c.ID, "main", "orders/sink 1", tc.action)
		if asked := changes(); err != nil || c.State != tc.state || c.Failed() || asked != tc.want {
			t.Errorf("%s: got %q, %+v, %v", tc.action, asked, c, err)
		}
	}
	if _, err := s.RestartTask(ctx, c.ID, "main", "users", 0); err != nil || changes() != "POST users tasks/0/restart" {
		t.Errorf("restart task: %v", err)
	}
	// The list does not show an old state after a change.
	if p, _ := s.List(ctx, c.ID, ConnectorQuery{}); p.Failed != 0 || p.Connectors[0].State != kafka.ConnectorStopped {
		t.Errorf("got %+v", p)
	}

	_, err = s.Change(ctx, c.ID, "main", "users", kafka.ResumeConnector)
	wantCode(t, err, CodeConnect, "")
	if !strings.Contains(err.Error(), "Try again in a few seconds") {
		t.Errorf("got %v", err)
	}
	_, err = s.Change(ctx, c.ID, "main", "users", "explode")
	wantCode(t, err, CodeInvalid, "")
	_, err = s.RestartTask(ctx, c.ID, "main", "users", 7)
	wantCode(t, err, CodeConnect, "")
	for _, name := range []string{"nope", "..", ""} {
		_, err = s.Get(ctx, c.ID, "main", name)
		wantCode(t, err, CodeConnectorNotFound, "")
	}
	_, err = s.Get(ctx, c.ID, "nope", "users")
	wantCode(t, err, CodeConnectorNotFound, "")

	changes()
	in.Name, in.ReadOnly = "Locked", true
	locked, err := clusters.Create(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Change(ctx, locked.ID, "main", "users", kafka.PauseConnector)
	wantCode(t, err, CodeReadOnly, "")
	_, err = s.RestartTask(ctx, locked.ID, "main", "users", 0)
	wantCode(t, err, CodeReadOnly, "")
	if asked := changes(); asked != "" {
		t.Errorf("a read-only cluster still changed: %s", asked)
	}

	// Without Kafka Connect the list is empty.
	if p, err := s.List(ctx, "env-fake", ConnectorQuery{}); err != nil || p.Total != 0 || len(p.Problems) != 0 {
		t.Errorf("got %+v, %v", p, err)
	}
}
