package api

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

type event struct{ id, name, data string }

// readEvents parses a Server-Sent Events stream.
func readEvents(t *testing.T, resp *http.Response) <-chan event {
	events := make(chan event, 10)
	go func() {
		defer close(events)
		var e event
		lines := bufio.NewScanner(resp.Body)
		for lines.Scan() {
			name, value, _ := strings.Cut(lines.Text(), ": ")
			switch name {
			case "id":
				e.id = value
			case "event":
				e.name = value
			case "data":
				e.data = value
			case "":
				if e.name != "" {
					events <- e
				}
				e = event{}
			}
		}
	}()
	return events
}

func next(t *testing.T, events <-chan event) event {
	t.Helper()
	select {
	case e := <-events:
		return e
	case <-time.After(5 * time.Second):
		t.Fatal("no event came")
		return event{}
	}
}

func TestTailStream(t *testing.T) {
	k, err := kfake.NewCluster(kfake.SeedTopics(2, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Close)
	st, err := store.Open(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	clusters := service.NewClusters([]cluster.Cluster{{ID: "k", Name: "K", BootstrapServers: k.ListenAddrs()}}, st, kafka.Check, nil)
	pool := kafka.NewPool()
	t.Cleanup(pool.Close)
	conns := service.NewConnections(clusters, pool)
	server := httptest.NewServer(New(Options{Auth: newAuth(t, st), UI: http.NotFoundHandler(), Clusters: clusters, Messages: service.NewMessages(conns)}))
	// Cleanups run in reverse, so open streams end before the server closes.
	t.Cleanup(server.Close)

	open := func(path, lastID string) *http.Response {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		req, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/api/v1/clusters/k/topics/"+path, nil)
		if lastID != "" {
			req.Header.Set("Last-Event-ID", lastID)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(k.ListenAddrs()...), kgo.DefaultProduceTopic("orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	produce := func(value string) {
		if err := producer.ProduceSync(t.Context(), kgo.StringRecord(value)).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	resp := open("orders/messages/live?search=hit", "")
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("got %s", ct)
	}
	events := readEvents(t, resp)
	if e := next(t, events); e.name != "ready" || e.data != `{"unavailable":[]}` || e.id == "" {
		t.Fatalf("got %+v", e)
	}
	produce("miss")
	produce("hit 1")
	e := next(t, events)
	if e.name != "messages" || !strings.Contains(e.data, `"text":"hit 1"`) || !strings.HasSuffix(e.data, `"skipped":0}`) {
		t.Fatalf("got %+v", e)
	}
	resp.Body.Close()

	// The browser reconnects with the ID of the last event and misses nothing.
	produce("hit 2")
	events = readEvents(t, open("orders/messages/live?search=hit", e.id))
	next(t, events) // ready
	if e := next(t, events); !strings.Contains(e.data, `"text":"hit 2"`) {
		t.Errorf("got %+v", e)
	}

	for path, want := range map[string]string{
		"nope/messages/live":               `"code":"topic_not_found"`,
		"orders/messages/live?partition=x": `"field":"partition"`,
	} {
		resp := open(path, "")
		var body strings.Builder
		_, _ = bufio.NewReader(resp.Body).WriteTo(&body)
		if resp.StatusCode < 400 || !strings.Contains(body.String(), want) {
			t.Errorf("%s: got %d %s", path, resp.StatusCode, body.String())
		}
	}
}
