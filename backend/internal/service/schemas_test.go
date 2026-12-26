package service

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/schema"
)

// fakeRegistry keeps schemas in memory. A schema breaks an earlier one if the
// earlier one holds the text "breaks <this one>".
type fakeRegistry struct {
	mu       sync.Mutex
	subjects map[string][]string // "" marks a deleted version
	rules    map[string]string   // the default under ""
	extra    map[string]any      // other settings of every subject
	compared []string
	writes   int
}

func (f *fakeRegistry) serve(t *testing.T) string {
	mux := http.NewServeMux()
	handle := func(pattern string, h func(subject string, r *http.Request, body map[string]any) (int, any)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			f.mu.Lock()
			defer f.mu.Unlock()
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			status, v := h(r.PathValue("subject"), r, body)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(v)
		})
	}
	type obj = map[string]any
	missing := obj{"error_code": 40401, "message": "Subject not found"}
	versions := func(subject string) []int {
		out := []int{}
		for i, text := range f.subjects[subject] {
			if text != "" {
				out = append(out, i+1)
			}
		}
		return out
	}
	entry := func(subject string, version int) obj {
		return obj{"subject": subject, "version": version, "id": 100 + version, "schema": f.subjects[subject][version-1], "schemaType": "JSON"}
	}
	invalid := func(body obj) bool { return !json.Valid([]byte(body["schema"].(string))) }
	bad := obj{"error_code": 42201, "message": "Invalid schema: line 1"}

	handle("GET /subjects", func(string, *http.Request, map[string]any) (int, any) {
		out := []string{}
		for s := range f.subjects {
			if len(versions(s)) > 0 {
				out = append(out, s)
			}
		}
		return 200, out
	})
	handle("GET /subjects/{subject}/versions", func(s string, _ *http.Request, _ map[string]any) (int, any) {
		if v := versions(s); len(v) > 0 {
			return 200, v
		}
		return 404, missing
	})
	handle("GET /subjects/{subject}/versions/{version}", func(s string, r *http.Request, _ map[string]any) (int, any) {
		all := versions(s)
		v, _ := strconv.Atoi(r.PathValue("version"))
		if r.PathValue("version") == "latest" && len(all) > 0 {
			v = all[len(all)-1]
		}
		if !slices.Contains(all, v) {
			return 404, obj{"error_code": 40402, "message": "Version not found"}
		}
		return 200, entry(s, v)
	})
	handle("POST /subjects/{subject}", func(s string, _ *http.Request, body map[string]any) (int, any) {
		if invalid(body) {
			return 422, bad
		}
		if i := slices.Index(f.subjects[s], body["schema"].(string)); i >= 0 {
			return 200, entry(s, i+1)
		}
		return 404, obj{"error_code": 40403, "message": "Schema not found"}
	})
	handle("POST /subjects/{subject}/versions", func(s string, _ *http.Request, body map[string]any) (int, any) {
		if invalid(body) {
			return 422, bad
		}
		f.writes++
		text := body["schema"].(string)
		if !slices.Contains(f.subjects[s], text) {
			f.subjects[s] = append(f.subjects[s], text)
		}
		return 200, obj{"id": 100 + len(f.subjects[s])}
	})
	handle("POST /compatibility/subjects/{subject}/versions/{version}", func(s string, r *http.Request, body map[string]any) (int, any) {
		f.compared = append(f.compared, r.PathValue("version"))
		v, _ := strconv.Atoi(r.PathValue("version"))
		if strings.Contains(f.subjects[s][v-1], "breaks "+strings.Trim(body["schema"].(string), `"`)) {
			return 200, obj{"is_compatible": false, "messages": []string{"amount"}}
		}
		return 200, obj{"is_compatible": true}
	})
	config := func(s string, _ *http.Request, _ map[string]any) (int, any) {
		if f.rules[s] == "" {
			return 404, obj{"error_code": 40408, "message": "No rule"}
		}
		out := obj{"compatibilityLevel": f.rules[s]}
		if s != "" {
			for k, v := range f.extra {
				out[k] = v
			}
		}
		return 200, out
	}
	setConfig := func(s string, _ *http.Request, body map[string]any) (int, any) {
		f.writes++
		f.rules[s] = body["compatibility"].(string)
		return 200, body
	}
	handle("GET /config", config)
	handle("GET /config/{subject}", config)
	handle("PUT /config", setConfig)
	handle("PUT /config/{subject}", setConfig)
	handle("DELETE /config/{subject}", func(s string, _ *http.Request, _ map[string]any) (int, any) {
		delete(f.rules, s)
		return 200, obj{"compatibility": f.rules[""]}
	})
	handle("DELETE /subjects/{subject}", func(s string, r *http.Request, _ map[string]any) (int, any) {
		if s == "used" {
			return 422, obj{"error_code": 42206, "message": "One or more references exist"}
		}
		if r.URL.Query().Has("permanent") {
			t.Error("deleted permanently")
		}
		v := versions(s)
		delete(f.subjects, s)
		return 200, v
	})
	handle("DELETE /subjects/{subject}/versions/{version}", func(s string, r *http.Request, _ map[string]any) (int, any) {
		v, _ := strconv.Atoi(r.PathValue("version"))
		if !slices.Contains(versions(s), v) {
			return 404, obj{"error_code": 40402, "message": "Version not found"}
		}
		f.subjects[s][v-1] = ""
		return 200, v
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server.URL
}

func setupSchemas(t *testing.T) (*Schemas, *fakeRegistry, *Clusters, *Audit) {
	clusters, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders"))
	f := &fakeRegistry{
		subjects: map[string][]string{"orders-value": {`"one"`, `"two"`, `"three"`}, "a/b-key": {`"x"`}, "used": {`"y"`}},
		rules:    map[string]string{"": "BACKWARD"},
	}
	clusters.managed[0].SchemaRegistry = cluster.SchemaRegistry{URL: f.serve(t)}
	_, audit, _ := setupAuth(t)
	clusters.audit = audit
	return NewSchemas(conns), f, clusters, audit
}

func jsonSchema(text string) kafka.NewSchema {
	return kafka.NewSchema{Kind: schema.JSON, Text: text}
}

func TestReadsSchemas(t *testing.T) {
	s, _, _, _ := setupSchemas(t)
	ctx, id := t.Context(), "env-fake"
	p, err := s.List(ctx, id, SchemaQuery{PageSize: 2})
	if err != nil || p.Total != 3 || len(p.Schemas) != 2 || p.Schemas[1].Subject != "orders-value" || p.Schemas[1].Version != 3 || p.Compatibility != "BACKWARD" {
		t.Errorf("got %+v, %v", p, err)
	}
	p, err = s.List(ctx, id, SchemaQuery{Search: "A/B"})
	if err != nil || p.Total != 1 || p.Schemas[0].Subject != "a/b-key" || p.Schemas[0].Kind != schema.JSON {
		t.Errorf("got %+v, %v", p, err)
	}
	p, err = s.List(ctx, id, SchemaQuery{Descending: true, Page: 9})
	if err != nil || p.Page != 1 || p.Schemas[0].Subject != "used" {
		t.Errorf("got %+v, %v", p, err)
	}
	d, err := s.Get(ctx, id, "orders-value")
	if err != nil || !slices.Equal(d.Versions, []int{1, 2, 3}) || d.Topic != "orders" || d.Compatibility != (kafka.Compatibility{Level: "BACKWARD"}) {
		t.Errorf("got %+v, %v", d, err)
	}
	// There is no topic a/b.
	if d, err = s.Get(ctx, id, "a/b-key"); err != nil || d.Topic != "" {
		t.Errorf("got %+v, %v", d, err)
	}
	if v, err := s.Version(ctx, id, "orders-value", 2); err != nil || v.Text != `"two"` || v.ID != 102 {
		t.Errorf("got %+v, %v", v, err)
	}
	_, err = s.Version(ctx, id, "orders-value", 9)
	wantCode(t, err, CodeSchemaNotFound, "")
	_, err = s.Get(ctx, id, "nope")
	wantCode(t, err, CodeSchemaNotFound, "")
	_, err = s.Get(ctx, id, "..")
	wantCode(t, err, CodeInvalid, "subject")
}

func TestChecksSchemas(t *testing.T) {
	s, f, _, _ := setupSchemas(t)
	ctx, id := t.Context(), "env-fake"
	f.subjects["orders-value"][0] = `"breaks four"`
	check := func(text string) kafka.SchemaCheck {
		t.Helper()
		c, err := s.Check(ctx, id, "orders-value", jsonSchema(text))
		if err != nil {
			t.Error(err)
		}
		return c
	}
	// The rule only looks at the latest version.
	if c := check(`"four"`); !slices.Equal(c.Compared, []int{3}) || len(c.Conflicts) > 0 || c.Level != "BACKWARD" {
		t.Errorf("got %+v", c)
	}
	f.rules["orders-value"] = "BACKWARD_TRANSITIVE"
	if c := check(`"four"`); !slices.Equal(c.Compared, []int{1, 2, 3}) || len(c.Conflicts) != 1 || c.Conflicts[0].Version != 1 ||
		!strings.HasPrefix(c.Conflicts[0].Reasons[0], `"amount" is new`) {
		t.Errorf("got %+v", c)
	}
	if c := check(`"two"`); c.SameAs != 2 || len(c.Compared) > 0 {
		t.Errorf("got %+v", c)
	}
	f.rules["orders-value"], f.compared = "NONE", nil
	if c := check(`"four"`); len(c.Compared) > 0 || len(f.compared) > 0 {
		t.Errorf("got %+v, asked for %v", c, f.compared)
	}
	_, err := s.Check(ctx, id, "orders-value", jsonSchema("{\n\"a\": oops"))
	wantCode(t, err, CodeInvalid, "schema")
	if !strings.Contains(err.Error(), "line 2 is not valid JSON") {
		t.Error(err)
	}
	// There is nothing to compare a new one with.
	if _, err := s.Check(ctx, id, "new", jsonSchema(`{}`)); err != nil {
		t.Error(err)
	}
	for kind, text := range map[schema.Kind]string{schema.JSON: "{oops", schema.Avro: `{"type":"nothing"}`, schema.Protobuf: "message {"} {
		_, err := s.Check(ctx, id, "new", kafka.NewSchema{Kind: kind, Text: text})
		wantCode(t, err, CodeInvalid, "schema")
	}
	if f.writes > 0 {
		t.Error("a check changed something")
	}
}

func TestChangesSchemas(t *testing.T) {
	s, f, clusters, audit := setupSchemas(t)
	ctx, id := t.Context(), "env-fake"
	if _, err := s.List(ctx, id, SchemaQuery{}); err != nil {
		t.Fatal(err)
	}
	if v, err := s.Add(ctx, id, "new", jsonSchema(`"n"`), true); err != nil || v.Version != 1 {
		t.Errorf("got %+v, %v", v, err)
	}
	// The list shows it at once.
	if p, err := s.List(ctx, id, SchemaQuery{}); err != nil || p.Total != 4 {
		t.Errorf("got %+v, %v", p, err)
	}
	if v, err := s.Add(ctx, id, "orders-value", jsonSchema(`"four"`), false); err != nil || v.Version != 4 || v.ID != 104 {
		t.Errorf("got %+v, %v", v, err)
	}
	_, err := s.Add(ctx, id, "orders-value", jsonSchema(`"five"`), true)
	wantCode(t, err, CodeSchemaExists, "subject")
	_, err = s.Add(ctx, id, "order-value", jsonSchema(`"five"`), false)
	wantCode(t, err, CodeSchemaNotFound, "")
	_, err = s.Add(ctx, id, "orders-value", jsonSchema("{oops"), false)
	wantCode(t, err, CodeInvalid, "schema")
	for field, n := range map[string]kafka.NewSchema{
		"type":       {Kind: "xml", Text: "x"},
		"schema":     jsonSchema(" "),
		"references": {Kind: schema.JSON, Text: "{}", References: []kafka.SchemaReference{{Name: "a", Subject: "b"}}},
	} {
		_, err = s.Add(ctx, id, "orders-value", n, false)
		wantCode(t, err, CodeInvalid, field)
	}

	rule, err := s.SetCompatibility(ctx, id, "orders-value", "FULL")
	if err != nil || rule != (kafka.Compatibility{Level: "FULL", Own: true}) {
		t.Errorf("got %+v, %v", rule, err)
	}
	if rule, err = s.SetCompatibility(ctx, id, "orders-value", ""); err != nil || rule != (kafka.Compatibility{Level: "BACKWARD"}) {
		t.Errorf("got %+v, %v", rule, err)
	}
	f.rules["orders-value"], f.extra = "FULL", map[string]any{"alias": "x"}
	_, err = s.SetCompatibility(ctx, id, "orders-value", "")
	wantCode(t, err, CodeRegistry, "")
	if rule, err = s.SetCompatibility(ctx, id, "", "NONE"); err != nil || rule.Level != "NONE" || f.rules[""] != "NONE" {
		t.Errorf("got %+v, %v", rule, err)
	}
	_, err = s.SetCompatibility(ctx, id, "", "")
	wantCode(t, err, CodeInvalid, "level")
	_, err = s.SetCompatibility(ctx, id, "orders-value", "SOME")
	wantCode(t, err, CodeInvalid, "level")
	_, err = s.SetCompatibility(ctx, id, "nope", "FULL")
	wantCode(t, err, CodeSchemaNotFound, "")

	wantCode(t, s.Delete(ctx, id, "orders-value", 0, "orders"), CodeInvalid, "confirm")
	wantCode(t, s.Delete(ctx, id, "orders-value", 9, "orders-value"), CodeSchemaNotFound, "")
	wantCode(t, s.Delete(ctx, id, "used", 0, "used"), CodeRegistry, "")
	if err := s.Delete(ctx, id, "orders-value", 2, "orders-value"); err != nil {
		t.Error(err)
	}
	if d, err := s.Get(ctx, id, "orders-value"); err != nil || !slices.Equal(d.Versions, []int{1, 3, 4}) {
		t.Errorf("got %+v, %v", d, err)
	}
	if err := s.Delete(ctx, id, "a/b-key", 0, "a/b-key"); err != nil || f.subjects["a/b-key"] != nil {
		t.Errorf("got %v", err)
	}
	log, _, err := audit.store.Events(ctx, "schema.", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, e := range log {
		lines = append(lines, e.Action+" "+e.Target+": "+e.Details)
	}
	for _, want := range []string{
		"schema.add orders-value: Version 4 with schema ID 104", "schema.compatibility orders-value: From BACKWARD to FULL",
		"schema.compatibility Default for all schemas: From BACKWARD to NONE", "schema.delete orders-value: Version 2", "schema.delete a/b-key: All versions",
	} {
		if !slices.Contains(lines, want) {
			t.Errorf("missing %q in %q", want, lines)
		}
	}

	f.writes = 0
	viewer := WithActor(ctx, account.User{Name: "v", Role: account.Viewer})
	_, err = s.Add(viewer, id, "x", jsonSchema("{}"), true)
	wantCode(t, err, CodeNotAllowed, "")
	clusters.managed[0].ReadOnly = true
	_, err = s.Add(ctx, id, "x", jsonSchema("{}"), true)
	wantCode(t, err, CodeReadOnly, "")
	_, err = s.SetCompatibility(ctx, id, "", "FULL")
	wantCode(t, err, CodeReadOnly, "")
	wantCode(t, s.Delete(ctx, id, "orders-value", 0, "orders-value"), CodeReadOnly, "")
	if f.writes > 0 || f.subjects["orders-value"] == nil {
		t.Error("a read-only cluster was changed")
	}
}

func TestNoRegistry(t *testing.T) {
	_, conns, _ := setupKafka(t)
	_, err := NewSchemas(conns).List(t.Context(), "env-fake", SchemaQuery{})
	wantCode(t, err, CodeNoRegistry, "")
}
