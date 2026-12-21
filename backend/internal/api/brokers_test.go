package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

func TestBrokerEndpoints(t *testing.T) {
	k, err := kfake.NewCluster(kfake.NumBrokers(2), kfake.SeedTopics(3, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	st, err := store.Open(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	pool := kafka.NewPool()
	defer pool.Close()
	clusters := service.NewClusters([]cluster.Cluster{{ID: "k", Name: "K", BootstrapServers: k.ListenAddrs()}}, st, kafka.Check)
	h := New(Options{
		UI: http.NotFoundHandler(), Clusters: clusters,
		Brokers: service.NewBrokers(service.NewConnections(clusters, pool)),
	})
	for _, tc := range []struct {
		path, want string
		status     int
	}{
		{"k/overview", `"health":"healthy","topics":1,"internalTopics":0,"partitions":3,"offlinePartitions":0,"underReplicated":0,"problems":[]`, 200},
		{"k/brokers", `"online":true`, 200},
		{"k/brokers/0/configs", `[`, 200},
		{"k/brokers/99/configs", "broker_not_found", 404},
		{"k/brokers/x/configs", "invalid_input", 400},
		{"nope/overview", "cluster_not_found", 404},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newRequest("GET", "/api/v1/clusters/"+tc.path, nil))
		if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.want) {
			t.Errorf("%s: got %d %s", tc.path, rec.Code, rec.Body)
		}
	}
}
