package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

func TestClusterLifecycle(t *testing.T) {
	st, err := store.Open(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	h := New(Options{
		Auth: newAuth(t, st),
		UI:   http.NotFoundHandler(),
		Clusters: service.NewClusters(nil, st, func(_ context.Context, c cluster.Cluster) (kafka.Status, error) {
			if c.BootstrapServers[0] == "down:1" {
				return kafka.Status{}, &kafka.ConnectError{Message: "It is down."}
			}
			return kafka.Status{ClusterID: "k", Brokers: 3}, nil
		}, nil),
	})
	// call also makes sure that no response ever holds a secret.
	call := func(method, path, body string, status int) string {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newRequest(method, "/api/v1/clusters"+path, strings.NewReader(body)))
		if rec.Code != status {
			t.Fatalf("%s %s: want %d, got %d %s", method, path, status, rec.Code, rec.Body)
		}
		if strings.Contains(rec.Body.String(), "hunter2") {
			t.Fatalf("%s %s: leaks the password: %s", method, path, rec.Body)
		}
		return rec.Body.String()
	}
	wantIn := func(body, part string) {
		t.Helper()
		if !strings.Contains(body, part) {
			t.Fatalf("want %s in %s", part, body)
		}
	}

	if got := strings.TrimSpace(call("GET", "", "", 200)); got != "[]" {
		t.Fatalf("an empty list should be [], got %s", got)
	}

	created := call("POST", "", `{"name":"Prod","bootstrapServers":["a:1"],"sasl":{"mechanism":"PLAIN","username":"u","password":"hunter2"},"schemaRegistry":{"url":"http://127.0.0.1:1","username":"u","password":"hunter2"},"connect":[{"url":"http://127.0.0.1:2","username":"u","password":"hunter2"}]}`, 201)
	wantIn(created, `"schemaRegistry":{"url":"http://127.0.0.1:1","username":"u","hasPassword":true}`)
	wantIn(created, `"connect":[{"name":"127.0.0.1","url":"http://127.0.0.1:2","username":"u","hasPassword":true}]`)
	var c clusterResponse
	if err := json.Unmarshal([]byte(created), &c); err != nil {
		t.Fatal(err)
	}

	wantIn(call("GET", "", "", 200), `"name":"Prod"`)
	keep := `{"name":"Renamed","bootstrapServers":["a:1"],"sasl":{"mechanism":"PLAIN","username":"u"}}`
	wantIn(call("PUT", "/"+c.ID, keep, 200), `"hasPassword":true`)
	wantIn(call("GET", "/"+c.ID, "", 200), `"name":"Renamed"`)
	wantIn(call("GET", "/"+c.ID+"/status", "", 200), `"brokers":3,"warnings":[],"schemaRegistry":false`)

	wantIn(call("POST", "/test", `{"bootstrapServers":["a:1"],"schemaRegistry":{"url":"http://127.0.0.1:1"}}`, 200), "Can't connect to the Schema Registry")
	wantIn(call("POST", "/test", `{"bootstrapServers":["a:1"],"connect":[{"name":"Sinks","url":"http://127.0.0.1:1"}]}`, 200), "Can't connect to Kafka Connect (Sinks)")
	wantIn(call("POST", "/test", `{"bootstrapServers":["down:1"]}`, 502), "It is down.")
	wantIn(call("POST", "", `{"name":"x","bootstrapServers":["a"]}`, 400), `"field":"bootstrapServers"`)
	wantIn(call("POST", "", `{"name":"renamed","bootstrapServers":["a:1"]}`, 409), `"field":"name"`)
	wantIn(call("POST", "", `{"password":"hunter2"}`, 400), "invalid_input")

	call("DELETE", "/"+c.ID, "", 204)
	wantIn(call("GET", "/"+c.ID, "", 404), "cluster_not_found")
}
