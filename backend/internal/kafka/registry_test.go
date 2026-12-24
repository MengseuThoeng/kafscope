package kafka

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

// fakeRegistry has an Avro order as schema 1, an Avro text as 2, a JSON schema
// as 3 and a broken one as 4. It counts lookups of schemas.
func fakeRegistry(t *testing.T) (cluster.SchemaRegistry, *atomic.Int32) {
	t.Helper()
	var lookups atomic.Int32
	reply := func(w http.ResponseWriter, status int, v any) {
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/schemas/types", func(w http.ResponseWriter, _ *http.Request) { reply(w, 200, []string{"AVRO"}) })
	mux.HandleFunc("GET /api/schemas/ids/{id}", func(w http.ResponseWriter, r *http.Request) {
		lookups.Add(1)
		switch r.PathValue("id") {
		case "1":
			reply(w, 200, map[string]any{
				"schema":     `{"type":"record","name":"Order","fields":[{"name":"status","type":"string"},{"name":"customer","type":"Customer"}]}`,
				"references": []any{map[string]any{"name": "Customer", "subject": "customer", "version": 3}},
			})
		case "2":
			reply(w, 200, map[string]any{"schema": `"string"`})
		case "3":
			reply(w, 200, map[string]any{"schema": `{}`, "schemaType": "JSON"})
		case "4":
			reply(w, 200, map[string]any{"schema": `{"type":"nothing"}`})
		default:
			reply(w, 404, map[string]any{"error_code": 40403, "message": "Schema not found"})
		}
	})
	mux.HandleFunc("GET /api/subjects/customer/versions/3", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, 200, map[string]any{"subject": "customer", "version": 3, "id": 9, "schema": `{"type":"record","name":"Customer","fields":[{"name":"id","type":"int"}]}`})
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, _ := r.BasicAuth(); user != "sam" || password != "secret" {
			reply(w, 401, map[string]any{"error_code": 401, "message": "Unauthorized"})
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return cluster.SchemaRegistry{URL: server.URL + "/api", Username: "sam", Password: "secret"}, &lookups
}

func withSchema(id uint32, data string) []byte {
	return append(binary.BigEndian.AppendUint32([]byte{0}, id), data...)
}

func TestDecodedMessages(t *testing.T) {
	sr, lookups := fakeRegistry(t)
	c := fake(t, kfake.SeedTopics(1, "orders"))
	c.SchemaRegistry = sr
	p := NewPool()
	t.Cleanup(p.Close)
	cl, err := p.Get(c)
	if err != nil {
		t.Fatal(err)
	}
	send := func(key, value []byte) {
		t.Helper()
		if err := cl.kgo.ProduceSync(t.Context(), &kgo.Record{Topic: "orders", Key: key, Value: value}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	paid := withSchema(1, "\x08paid\x0e")
	send(withSchema(2, "\x0eorder-5"), paid)
	send(nil, withSchema(1, "\x08lost\x10"))
	send([]byte("k"), withSchema(3, `{"status":"paid"}`))
	send(nil, withSchema(1, "\xff"))
	send(nil, withSchema(4, "x"))
	send(nil, withSchema(77, "x"))
	send(nil, []byte{0, 1})

	browse := func(search, where string, full bool) []Message {
		t.Helper()
		conditions, err := ParseWhere(where)
		if err != nil {
			t.Fatal(err)
		}
		r, err := cl.Browse(t.Context(), "orders", BrowseQuery{From: FromOldest, Search: search, Where: conditions, Limit: 100, Full: full})
		if err != nil {
			t.Fatal(err)
		}
		return r.Messages
	}
	all := browse("", "", false)
	first := all[0]
	if string(first.Key.Decoded.Text) != "order-5" || string(first.Value.Decoded.Text) != `{"status":"paid","customer":{"id":7}}` || first.Value.Decoded.Kind != "avro" {
		t.Errorf("got %s, %s", first.Key.Decoded.Text, first.Value.Decoded.Text)
	}
	if string(first.Value.Bytes) != string(paid) {
		t.Error("the original must stay as it is")
	}
	for i, want := range map[int]string{3: "does not fit schema 1", 4: "can't use schema 4", 5: "Schema 77 is not in"} {
		if d := all[i].Value.Decoded; d.Text != nil || !strings.Contains(d.Problem, want) {
			t.Errorf("message %d: got %+v", i, d)
		}
	}
	if all[6].Value.Decoded != nil {
		t.Error("short data has no schema")
	}
	if n := lookups.Load(); n != 5 {
		t.Errorf("each schema should be read once, got %d lookups", n)
	}

	for query, want := range map[[2]string]int{
		{"", "status = paid"}: 2, {"", "customer.id > 7"}: 1, {"", "key = order-5"}: 1, {"PAID", ""}: 2, {`"id":8`, ""}: 1,
	} {
		for _, full := range []bool{false, true} {
			if got := browse(query[0], query[1], full); len(got) != want {
				t.Errorf("%q: got %d messages", query, len(got))
			}
		}
	}
	if m, err := cl.Message(t.Context(), "orders", 0, 0); err != nil || m.Value.Decoded == nil {
		t.Errorf("got %+v, %v", m, err)
	}

	// Binary data must not cause a request for each message.
	before := lookups.Load()
	var records []*kgo.Record
	for i := range 500 {
		records = append(records, &kgo.Record{Topic: "orders", Value: withSchema(uint32(1000+i), "x")})
	}
	if err := cl.kgo.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	browse("nothing", "", false)
	if n := lookups.Load() - before; n > maxLookups {
		t.Errorf("got %d lookups", n)
	}
}

func TestTailDecodes(t *testing.T) {
	sr, _ := fakeRegistry(t)
	c := fake(t, kfake.SeedTopics(1, "orders"))
	c.SchemaRegistry = sr
	p := NewPool()
	t.Cleanup(p.Close)
	cl, err := p.Get(c)
	if err != nil {
		t.Fatal(err)
	}
	conditions, _ := ParseWhere("status = paid")
	stop := fmt.Errorf("stop")
	var got []Message
	err = cl.Tail(t.Context(), "orders", TailQuery{Where: conditions}, func(b TailBatch) error {
		if got = append(got, b.Messages...); len(got) > 0 {
			return stop
		}
		for _, v := range []string{"\x08lost\x10", "\x08paid\x0e"} {
			if err := cl.kgo.ProduceSync(t.Context(), &kgo.Record{Topic: "orders", Value: withSchema(1, v)}).FirstErr(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != stop || len(got) != 1 || got[0].Offset != 1 || got[0].Value.Decoded == nil {
		t.Errorf("got %+v, %v", got, err)
	}
}

func TestCheckRegistry(t *testing.T) {
	good, _ := fakeRegistry(t)
	var stolen atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _, ok := r.BasicAuth()
		stolen.Store(ok)
	}))
	defer other.Close()
	redirect := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusFound))
	defer redirect.Close()
	page := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "<html>") }))
	defer page.Close()
	gone := httptest.NewServer(nil)
	gone.Close()

	for name, tc := range map[string]struct {
		change func(*cluster.SchemaRegistry)
		want   string
	}{
		"works":          {func(*cluster.SchemaRegistry) {}, ""},
		"none":           {func(r *cluster.SchemaRegistry) { r.URL = "" }, ""},
		"wrong password": {func(r *cluster.SchemaRegistry) { r.Password = "x" }, "rejected the login"},
		"wrong path":     {func(r *cluster.SchemaRegistry) { r.URL += "/v9" }, "Check the path"},
		"down":           {func(r *cluster.SchemaRegistry) { r.URL = gone.URL }, "nothing is listening"},
		"other server":   {func(r *cluster.SchemaRegistry) { r.URL = page.URL }, "Something else answered"},
		"redirect":       {func(r *cluster.SchemaRegistry) { r.URL = redirect.URL }, "status 302"},
	} {
		r := good
		tc.change(&r)
		got := CheckRegistry(t.Context(), cluster.Cluster{SchemaRegistry: r})
		if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) || strings.Contains(got, "secret") {
			t.Errorf("%s: got %q", name, got)
		}
	}
	if stolen.Load() {
		t.Error("a redirect must not take the password along")
	}
}

func TestRegistryThatIsDown(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	r, err := newRegistry(cluster.Cluster{SchemaRegistry: cluster.SchemaRegistry{URL: server.URL}})
	if err != nil {
		t.Fatal(err)
	}
	d := decoder{registry: r}
	for id := range uint32(10) {
		if out := d.decode(t.Context(), withSchema(id, "x")); !strings.Contains(out.Problem, "status 400") {
			t.Errorf("got %+v", out)
		}
	}
	if n := requests.Load(); n != 1 {
		t.Errorf("it should be asked once, got %d requests", n)
	}
}
