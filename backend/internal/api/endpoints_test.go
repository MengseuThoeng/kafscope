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

func TestClusterEndpoints(t *testing.T) {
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
	clusters := service.NewClusters([]cluster.Cluster{{ID: "k", Name: "K", BootstrapServers: k.ListenAddrs(), Connect: []cluster.Connect{{Name: "main", URL: "http://127.0.0.1:1"}}}}, st, kafka.Check, nil)
	conns := service.NewConnections(clusters, pool)
	h := New(Options{
		Auth: newAuth(t, st),
		UI:   http.NotFoundHandler(), Clusters: clusters,
		Brokers: service.NewBrokers(conns), Topics: service.NewTopics(conns), Messages: service.NewMessages(conns),
		Groups: service.NewGroups(conns), Connect: service.NewConnect(conns), Schemas: service.NewSchemas(conns), ACLs: service.NewACLs(conns),
	})
	for _, tc := range []struct {
		method, path, body, want string
		status                   int
	}{
		{"GET", "k/overview", "", `"health":"healthy","topics":1,"internalTopics":0,"partitions":3,"offlinePartitions":0,"underReplicated":0,"problems":[]`, 200},
		{"GET", "k/brokers", "", `"online":true`, 200},
		{"GET", "k/brokers/0/configs", "", `[`, 200},
		{"GET", "k/brokers/99/configs", "", "broker_not_found", 404},
		{"GET", "k/brokers/x/configs", "", "invalid_input", 400},
		{"GET", "nope/overview", "", "cluster_not_found", 404},
		{"GET", "k/topics?search=ord&sort=-size", "", `"name":"orders","internal":false,"partitions":3`, 200},
		{"POST", "k/topics", `{"name":"a.b","partitions":2,"replication":1}`, `"name":"a.b"`, 201},
		{"POST", "k/topics", `{"name":"c","partitions":-1}`, `"field":"partitions"`, 400},
		{"GET", "k/topics/a.b", "", `"partitionList":[{"id":0`, 200},
		{"PATCH", "k/topics/a.b/configs", `{"set":{"retention.ms":"5000"}}`, "", 204},
		{"GET", "k/topics/a.b/configs", "", `"value":"5000"`, 200},
		{"GET", "k/topics/a.b/messages?from=oldest&limit=5", "", `{"messages":[],"stopped":"end","scanned":0,"next":null,"unavailable":[]}`, 200},
		{"GET", "k/topics/a.b/messages?limit=5000", "", `"field":"limit"`, 400},
		{"GET", "k/topics/a.b/messages?partition=x", "", `"field":"partition"`, 400},
		{"GET", "k/topics/a.b/messages/0/3", "", "message_not_found", 404},
		{"GET", "k/topics/a.b/messages/0/x", "", "invalid_input", 400},
		{"POST", "k/topics/a.b/messages", `{"partition":1,"key":{"text":"k"},"value":{"base64":"/w=="},"headers":[{"key":"h","value":null}]}`, `{"partition":1,"offset":0,"timestamp":`, 201},
		{"POST", "k/topics/a.b/messages", `{"key":null,"value":{"text":"x"}}`, `"offset":`, 201},
		{"GET", "k/topics/a.b/messages/1/0", "", `"key":{"text":"k","size":1,"truncated":false},"value":{"base64":"/w==","size":1,"truncated":false},"headers":[{"key":"h","value":null}]`, 200},
		{"GET", "k/topics/a.b/messages?where=key+%3D+k", "", `"messages":[{"partition":1,"offset":0,`, 200},
		{"GET", "k/topics/a.b/messages?where=key", "", `"field":"where"`, 400},
		{"GET", "k/topics/a.b/messages/live?where=key", "", `"field":"where"`, 400},
		{"GET", "k/topics/a.b/messages/export?format=csv&where=key+%3D+k", "", "k,base64:/w==,", 200},
		{"GET", "k/topics/a.b/messages/export?format=json&limit=5000&where=key+%3D+none", "", "[]", 200},
		{"GET", "k/topics/a.b/messages/export?format=xml", "", `"field":"format"`, 400},
		{"GET", "k/topics/a.b/messages/export?format=csv&limit=10001", "", `"field":"limit"`, 400},
		{"GET", "k/topics/nope/messages/export?format=csv", "", "topic_not_found", 404},
		{"POST", "k/topics/a.b/messages", `{"partition":7,"value":null}`, `"field":"partition"`, 400},
		{"POST", "k/topics/a.b/messages", `{"headers":[{"key":"","value":null}]}`, `"field":"headers.0.key"`, 400},
		{"POST", "k/topics/a.b/messages", `{"value":{"base64":"%%%"}}`, "invalid_input", 400},
		{"POST", "k/topics/a.b/partitions", `{"total":2}`, `"field":"total"`, 400},
		{"POST", "k/topics/a.b/partitions", `{"total":10001}`, `"field":"total"`, 400},
		{"POST", "k/topics/a.b/partitions", `{"total":4}`, "", 204},
		{"GET", "k/topics/a.b", "", `"partitions":4`, 200},
		{"POST", "k/topics/a.b/messages", `{"partition":3,"value":{"text":"x"}}`, `{"partition":3,"offset":0`, 201},
		{"POST", "k/topics/nope/partitions", `{"total":4}`, "topic_not_found", 404},
		{"POST", "k/topics/nope/messages", `{"value":null}`, "topic_not_found", 404},
		{"POST", "k/topics", `{"name":"a.b.DLT","partitions":1}`, "", 201},
		{"POST", "k/topics/a.b.DLT/messages", `{"key":{"text":"dead"},"value":{"base64":"AP8="},"headers":[{"key":"id","value":{"text":"7"}},{"key":"kafka_dlt-original-topic","value":{"text":"a.b"}},{"key":"kafka_dlt-original-partition","value":{"base64":"AAAAAg=="}},{"key":"kafka_dlt-exception-message","value":{"text":"boom"}}]}`, "", 201},
		{"GET", "k/topics/a.b.DLT/messages", "", `"failure":{"topic":"a.b","partition":2,"offset":null,"error":"boom","exception":"","consumer":""}`, 200},
		{"POST", "k/topics/a.b.DLT/messages/resend/preview", `{"messages":[{"partition":0,"offset":0},{"partition":0,"offset":9}]}`, `{"targets":[{"topic":"a.b","messages":1}],"notSent":[{"partition":0,"offset":9,"reason":"It no longer`, 200},
		{"POST", "k/topics/a.b.DLT/messages/resend", `{"messages":[{"partition":0,"offset":0}],"to":"nope"}`, `"field":"to"`, 400},
		{"POST", "k/topics/a.b.DLT/messages/resend", `{"messages":[]}`, `"field":"messages"`, 400},
		{"POST", "k/topics/a.b.DLT/messages/resend", `{"messages":[{"partition":0,"offset":0}]}`, `{"targets":[{"topic":"a.b","messages":1}],"notSent":[],"removedHeaders":["kafka_dlt-exception-message"`, 200},
		{"GET", "k/topics/a.b/messages?where=key+%3D+dead", "", `"value":{"base64":"AP8=","size":2,"truncated":false},"headers":[{"key":"id","value":{"text":"7","size":1,"truncated":false}}]}`, 200},
		{"POST", "k/topics/a.b/purge", `{"confirm":"a.b"}`, `{"removed":4}`, 200},
		{"GET", "k/groups", "", `{"groups":[],"total":0,"page":1,"pageSize":50}`, 200},
		{"GET", "k/groups/nope", "", "group_not_found", 404},
		{"POST", "k/groups/nope/reset/preview", `{"to":"latest"}`, "group_not_found", 404},
		{"POST", "k/groups/nope/reset/preview", `{"to":"later"}`, `"field":"to"`, 400},
		{"POST", "k/groups/nope/reset", `{"to":"latest","confirm":"x"}`, `"field":"confirm"`, 400},
		{"DELETE", "k/groups/nope", `{"confirm":"nope"}`, "group_not_found", 404},
		{"GET", "k/connectors?sort=state", "", `{"connectors":[],"total":0,"failed":0,"page":1,"pageSize":50,"problems":["Can't connect to Kafka Connect (main)`, 200},
		{"GET", "k/connectors/nope/a%2Fb", "", "connector_not_found", 404},
		{"GET", "k/connectors/main/a%2Fb", "", "connect_error", 502},
		{"POST", "k/connectors/main/a/explode", "", "invalid_input", 400},
		{"POST", "k/connectors/main/a/tasks/x/restart", "", "invalid_input", 400},
		{"DELETE", "k/topics/a.b", `{}`, `"field":"confirm"`, 400},
		{"DELETE", "k/topics/a.b", `{"confirm":"a.b"}`, "", 204},
		{"GET", "k/topics/a.b", "", "topic_not_found", 404},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newRequest(tc.method, "/api/v1/clusters/"+tc.path, strings.NewReader(tc.body)))
		if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.want) {
			t.Errorf("%s %s: got %d %s", tc.method, tc.path, rec.Code, rec.Body)
		}
	}
}
