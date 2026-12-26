package kafka

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

// startKafka runs a real broker with three listeners: 9092 without login, 9094
// with a login, and 9095 that advertises an address nobody can reach. It
// returns a function that gives the address of a listener.
func startKafka(t *testing.T) func(port string) string {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker")
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)

	addr := func(ctx context.Context, ctr testcontainers.Container, port string) (string, error) {
		host, err := ctr.Host(ctx)
		if err != nil {
			return "", err
		}
		p, err := ctr.MappedPort(ctx, port+"/tcp")
		if err != nil {
			return "", err
		}
		return net.JoinHostPort(host, p.Port()), nil
	}

	// Kafka has to advertise the port Docker picked, which is only known once
	// the container runs. So the container waits for its start script.
	start := func(ctx context.Context, ctr testcontainers.Container) error {
		open, err := addr(ctx, ctr, "9092")
		if err != nil {
			return err
		}
		login, err := addr(ctx, ctr, "9094")
		if err != nil {
			return err
		}
		script := fmt.Sprintf("export KAFKA_ADVERTISED_LISTENERS=OPEN://%s,LOGIN://%s,WRONG://broker.invalid:9095,BROKER://localhost:9096\nexec /etc/kafka/docker/run\n", open, login)
		return ctr.CopyToContainer(ctx, []byte(script), "/tmp/start.sh", 0o755)
	}

	ctr, err := testcontainers.Run(t.Context(), "apache/kafka:4.4.0",
		testcontainers.WithExposedPorts("9092/tcp", "9094/tcp", "9095/tcp"),
		testcontainers.WithEntrypoint("sh", "-c", "while [ ! -s /tmp/start.sh ]; do sleep 0.1; done; exec bash /tmp/start.sh"),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                        "1",
			"KAFKA_PROCESS_ROLES":                  "broker,controller",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":       "1@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES":      "CONTROLLER",
			"KAFKA_LISTENERS":                      "OPEN://:9092,CONTROLLER://:9093,LOGIN://:9094,WRONG://:9095,BROKER://:9096",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "OPEN:PLAINTEXT,CONTROLLER:PLAINTEXT,LOGIN:SASL_PLAINTEXT,WRONG:PLAINTEXT,BROKER:PLAINTEXT",
			// The broker talks to itself here: the addresses for tests point at
			// the host, which the container may not reach.
			"KAFKA_INTER_BROKER_LISTENER_NAME":                 "BROKER",
			"KAFKA_SASL_ENABLED_MECHANISMS":                    "PLAIN",
			"KAFKA_LISTENER_NAME_LOGIN_PLAIN_SASL_JAAS_CONFIG": `org.apache.kafka.common.security.plain.PlainLoginModule required user_admin="right";`,
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":           "1",
			"KAFKA_AUTHORIZER_CLASS_NAME":                      "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
			"KAFKA_SUPER_USERS":                                "User:ANONYMOUS;User:admin",
			// A single broker can't hold the usual three copies.
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":                    "1",
			"KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR": "1",
			"KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR":            "1",
			"KAFKA_SHARE_COORDINATOR_STATE_TOPIC_NUM_PARTITIONS":     "1",
			// Kafka creates these with 50 partitions on first use, which takes
			// long on a small CI machine.
			"KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS": "1",
		}),
		testcontainers.WithAdditionalLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{start},
		}),
		testcontainers.WithWaitStrategyAndDeadline(90*time.Second, wait.ForLog("Kafka Server started")),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	return func(port string) string {
		a, err := addr(t.Context(), ctr, port)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
}

// TestRealKafka runs all tests that need a real broker against the same one.
func TestRealKafka(t *testing.T) {
	t.Parallel()
	server := startKafka(t)
	t.Run("check", func(t *testing.T) { testCheck(t, server) })
	t.Run("snapshot", func(t *testing.T) { testSnapshot(t, server) })
	t.Run("topics", func(t *testing.T) { testTopics(t, server) })
	t.Run("messages", func(t *testing.T) { testMessages(t, server) })
	t.Run("groups", func(t *testing.T) { testGroups(t, server) })
	t.Run("share groups", func(t *testing.T) { testShareGroups(t, server) })
	t.Run("produce", func(t *testing.T) { testProduce(t, server) })
	t.Run("acls", func(t *testing.T) { testACLs(t, server) })
}

func testACLs(t *testing.T, server func(string) string) {
	t.Parallel()
	p := NewPool()
	defer p.Close()
	cl, err := p.Get(cluster.Cluster{BootstrapServers: []string{server("9092")}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	read := ACL{Principal: "User:app", Host: "*", Resource: "TOPIC", Name: "ord", Pattern: "PREFIXED", Operation: "READ", Allow: true}
	literal, write, group, admin := read, read, read, read
	literal.Pattern = "LITERAL"
	write.Operation = "WRITE"
	group.Resource, group.Host, group.Allow = "GROUP", "10.0.0.7", false
	admin.Resource, admin.Name, admin.Pattern, admin.Operation = "CLUSTER", "kafka-cluster", "LITERAL", "ALTER_CONFIGS"
	all := []ACL{read, literal, write, group, admin}
	for range 2 { // the second time they exist
		if err := cl.AddACLs(ctx, all); err != nil {
			t.Fatal(err)
		}
	}
	wait := func(want ...ACL) {
		t.Helper()
		var got []ACL
		for range 50 {
			if got, err = cl.ACLs(ctx); err != nil {
				t.Fatal(err)
			}
			if len(got) == len(want) && !slices.ContainsFunc(want, func(a ACL) bool { return !slices.Contains(got, a) }) {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("got %+v, want %+v", got, want)
	}
	wait(all...)
	if n, err := cl.DeleteACLs(ctx, []ACL{read, group}); err != nil || n != 2 {
		t.Errorf("got %d, %v", n, err)
	}
	wait(literal, write, admin)
	if n, err := cl.DeleteACLs(ctx, []ACL{read, literal, write, admin}); err != nil || n != 3 {
		t.Errorf("got %d, %v", n, err)
	}
	wait()
}

func testCheck(t *testing.T, server func(string) string) {
	at := func(port string) cluster.Cluster {
		return cluster.Cluster{BootstrapServers: []string{server(port)}}
	}

	t.Run("no login", func(t *testing.T) {
		t.Parallel()
		s, err := Check(t.Context(), at("9092"))
		if err != nil || s.Brokers != 1 || s.ClusterID == "" || len(s.Warnings) != 0 {
			t.Fatalf("got %+v, %v", s, err)
		}
		c := at("9092")
		c.TLS.Enabled = true
		wantError(t, c, "Can't connect")
	})
	t.Run("login", func(t *testing.T) {
		t.Parallel()
		c := at("9094")
		c.SASL = cluster.SASL{Mechanism: cluster.Plain, Username: "admin", Password: "right"}
		if _, err := Check(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		c.SASL.Password = "wrong"
		wantError(t, c, "rejected the login")
		c.SASL.Mechanism = cluster.ScramSHA256
		wantError(t, c, "does not accept SCRAM-SHA-256")
		c.SASL = cluster.SASL{}
		wantError(t, c, "needs TLS or a login")
	})
	t.Run("advertised address can't be reached", func(t *testing.T) {
		t.Parallel()
		wantError(t, at("9095"), "broker 1 tells clients to use broker.invalid:9095")
	})
}

func testSnapshot(t *testing.T, server func(string) string) {
	t.Parallel()
	p := NewPool()
	defer p.Close()
	cl, err := p.Get(cluster.Cluster{BootstrapServers: []string{server("9092")}})
	if err != nil {
		t.Fatal(err)
	}

	s, err := cl.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if s.Controller != 1 || len(s.Brokers) != 1 || s.Brokers[0].Size == nil || s.Brokers[0].Version == "" {
		t.Fatalf("got %+v", s)
	}

	configs, err := cl.BrokerConfigs(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]Config{}
	for _, c := range configs {
		byName[c.Name] = c
	}
	if c := byName["process.roles"]; c.Value == nil || *c.Value != "broker,controller" || c.Source != SourceStatic {
		t.Errorf("got %+v", c)
	}
	if c := byName["log.retention.hours"]; c.Source != SourceDefault && c.Source != SourceStatic {
		t.Errorf("got %+v", c)
	}
	if c := byName["ssl.keystore.password"]; !c.Sensitive || c.Value != nil {
		t.Errorf("a password should stay hidden, got %+v", c)
	}
}

// eventually waits for a change, because a broker applies it after confirming it.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 100 {
		if ok() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s did not happen", what)
}

func testTopics(t *testing.T, server func(string) string) {
	t.Parallel()
	p := NewPool()
	defer p.Close()
	cl, err := p.Get(cluster.Cluster{BootstrapServers: []string{server("9092")}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	err = cl.CreateTopic(ctx, NewTopic{Name: "orders", Partitions: 3, Replication: -1, Configs: map[string]string{"retention.ms": "3600000"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := cl.CreateTopic(ctx, NewTopic{Name: "orders", Partitions: 1, Replication: 1}); !errors.Is(err, kerr.TopicAlreadyExists) {
		t.Errorf("got %v", err)
	}
	if err := cl.CreateTopic(ctx, NewTopic{Name: "wide", Partitions: 1, Replication: 3}); !errors.Is(err, kerr.InvalidReplicationFactor) {
		t.Errorf("got %v", err)
	}

	for i := range 10 {
		r := &kgo.Record{Topic: "orders", Partition: int32(i % 3), Value: []byte("x")}
		if err := cl.kgo.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	messages := func() (n int64) {
		t.Helper()
		d, err := cl.Topic(ctx, "orders")
		if err != nil {
			t.Fatal(err)
		}
		if len(d.PartitionList) != 3 || d.Size == nil {
			t.Fatalf("got %+v", d)
		}
		for _, p := range d.PartitionList {
			n += *p.End - *p.Start
		}
		return n
	}
	if n := messages(); n != 10 {
		t.Errorf("got %d messages", n)
	}

	config := func(name string) Config {
		t.Helper()
		configs, err := cl.TopicConfigs(ctx, "orders")
		if err != nil {
			t.Fatal(err)
		}
		return configs[slices.IndexFunc(configs, func(c Config) bool { return c.Name == name })]
	}
	if c := config("retention.ms"); *c.Value != "3600000" || c.Source != SourceTopic {
		t.Errorf("got %+v", c)
	}
	if err := cl.AlterTopicConfigs(ctx, "orders", map[string]string{"cleanup.policy": "compact"}, []string{"retention.ms"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the change of the settings", func() bool {
		a, b := config("retention.ms"), config("cleanup.policy")
		return a.Source != SourceTopic && *b.Value == "compact" && b.Default != nil && *b.Default == "delete"
	})
	err = cl.AlterTopicConfigs(ctx, "orders", map[string]string{"retention.ms": "soon"}, nil)
	if !errors.Is(err, kerr.InvalidConfig) || !strings.Contains(Explain(err), "retention.ms") {
		t.Errorf("got %v", err)
	}

	if _, err := cl.PurgeTopic(ctx, "orders"); !errors.Is(err, kerr.PolicyViolation) {
		t.Errorf("a compacted topic can't be purged, got %v", err)
	}
	if err := cl.AlterTopicConfigs(ctx, "orders", nil, []string{"cleanup.policy"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reset", func() bool { return config("cleanup.policy").Source != SourceTopic })
	if n, err := cl.PurgeTopic(ctx, "orders"); n != 10 || err != nil {
		t.Errorf("got %d, %v", n, err)
	}
	if n := messages(); n != 0 {
		t.Errorf("%d messages are left", n)
	}

	send := func(partition int32) Sent {
		t.Helper()
		sent, err := cl.Produce(ctx, "orders", Outgoing{Partition: &partition})
		if err != nil {
			t.Fatal(err)
		}
		return sent
	}
	send(0) // from here on the producer knows the topic with 3 partitions
	if err := cl.SetPartitions(ctx, "orders", 2); !errors.Is(err, kerr.InvalidPartitions) {
		t.Errorf("got %v", err)
	}
	if err := cl.SetPartitions(ctx, "orders", 5); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the new partitions", func() bool {
		d, err := cl.Topic(ctx, "orders")
		return err == nil && len(d.PartitionList) == 5 && d.Offline == 0 && d.PartitionList[4].End != nil
	})
	if sent := send(4); sent.Partition != 4 || sent.Offset != 0 {
		t.Errorf("got %+v", sent)
	}

	if err := cl.DeleteTopic(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the deletion", func() bool {
		ok, err := cl.TopicExists(ctx, "orders")
		return !ok && err == nil
	})
	if _, err := cl.Topic(ctx, "orders"); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Errorf("got %v", err)
	}
}

// Control records and aborted messages use offsets that no reader ever sees.
func testMessages(t *testing.T, server func(string) string) {
	t.Parallel()
	c := cluster.Cluster{BootstrapServers: []string{server("9092")}}
	p := NewPool()
	defer p.Close()
	cl, err := p.Get(c)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if err := cl.CreateTopic(ctx, NewTopic{Name: "tx", Partitions: 1, Replication: 1}); err != nil {
		t.Fatal(err)
	}
	producer, err := kgo.NewClient(append(clientOptions(c), kgo.TransactionalID("test"), kgo.DefaultProduceTopic("tx"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	// A broker under load may report a new topic a moment late.
	until(t, func() error {
		if ok, err := cl.TopicExists(ctx, "tx"); !ok {
			return fmt.Errorf("topic tx not visible: %v", err)
		}
		return nil
	})
	// A live tail started now sees what is committed, and nothing aborted.
	tailed := make(chan string, 10)
	stopped := make(chan error, 1)
	tailCtx, stopTail := context.WithCancel(ctx)
	defer stopTail()
	ready := make(chan struct{})
	go func() {
		stopped <- cl.Tail(tailCtx, "tx", TailQuery{}, func(b TailBatch) error {
			if b.Unavailable != nil && len(b.Messages) == 0 {
				select {
				case <-ready:
				default:
					close(ready)
				}
			}
			for _, m := range b.Messages {
				tailed <- string(m.Value.Bytes)
			}
			return nil
		})
	}()
	select {
	case <-ready:
	case err := <-stopped:
		t.Fatalf("live tail stopped: %v", err)
	}
	for i, commit := range []bool{true, false, true, false} {
		if err := producer.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, kgo.StringRecord(fmt.Sprint(i))).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if err := producer.EndTransaction(ctx, kgo.TransactionEndTry(commit)); err != nil {
			t.Fatal(err)
		}
	}

	for _, want := range []string{"0", "2"} {
		select {
		case got := <-tailed:
			if got != want {
				t.Errorf("live tail got %s, want %s", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("live tail did not get %s", want)
		}
	}
	for _, from := range []BrowseFrom{FromNewest, FromOldest} {
		start := time.Now()
		r, err := cl.Browse(ctx, "tx", BrowseQuery{From: from, Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Messages) != 2 || r.Stopped != StopEnd || r.Next != nil {
			t.Errorf("got %+v", r)
		}
		if took := time.Since(start); took > 3*time.Second {
			t.Errorf("reading past control records took %s", took)
		}
	}
	if m, err := cl.Message(ctx, "tx", 0, 4); m == nil || err != nil || string(m.Value.Bytes) != "2" {
		t.Errorf("got %+v, %v", m, err)
	}
	for _, offset := range []int64{1, 2, 7, 8, 99} {
		if m, err := cl.Message(ctx, "tx", 0, offset); m != nil || err != nil {
			t.Errorf("offset %d should hold no message, got %+v, %v", offset, m, err)
		}
	}
}

func testGroups(t *testing.T, server func(string) string) {
	t.Parallel()
	c := cluster.Cluster{BootstrapServers: []string{server("9092")}}
	p := NewPool()
	defer p.Close()
	cl, err := p.Get(c)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if err := cl.CreateTopic(ctx, NewTopic{Name: "jobs", Partitions: 2, Replication: 1}); err != nil {
		t.Fatal(err)
	}
	producer, err := kgo.NewClient(append(clientOptions(c), kgo.DefaultProduceTopic("jobs"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	for i := range 10 {
		producer.Produce(ctx, &kgo.Record{Key: fmt.Append(nil, i), Value: []byte("job")}, nil)
	}
	if err := producer.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	// One group of each protocol reads everything.
	consumers := map[string]*kgo.Client{}
	for name, opts := range map[string][]kgo.Opt{
		"classic-app": nil,
		"next-app":    {kgo.ServerSideBalancer(), kgo.Balancers(kgo.RangeBalancer())},
	} {
		consumer, err := kgo.NewClient(append(clientOptions(c), append(opts, kgo.ConsumerGroup(name),
			kgo.ConsumeTopics("jobs"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)...)
		if err != nil {
			t.Fatal(err)
		}
		defer consumer.Close()
		consumers[name] = consumer
		for read := 0; read < 10; read += consumer.PollFetches(ctx).NumRecords() {
			if ctx.Err() != nil {
				t.Fatalf("%s did not read everything", name)
			}
		}
		if err := consumer.CommitUncommittedOffsets(ctx); err != nil {
			t.Fatal(err)
		}
	}

	for name, kind := range map[string]string{"classic-app": "classic", "next-app": "consumer"} {
		until(t, func() error {
			g, err := cl.Group(ctx, name)
			if err != nil {
				return err
			}
			if total, known := g.Lag(); g.Type != kind || g.State != "Stable" || len(g.Members) != 1 || total != 0 || !known {
				return fmt.Errorf("%s is %s %s with %d members and lag %d", name, g.Type, g.State, len(g.Members), total)
			}
			if a := g.Members[0].Assigned; len(a) != 1 || len(a[0].Partitions) != 2 {
				return fmt.Errorf("%s assigned %+v", name, a)
			}
			return nil
		})
	}

	// Kafka refuses changes while the consumer runs, and takes them once it left.
	changes, err := cl.PlanReset(ctx, "next-app", Reset{To: ResetEarliest})
	if err != nil {
		t.Fatal(err)
	}
	if err := cl.CommitOffsets(ctx, "next-app", changes); err == nil {
		t.Error("an active group took new offsets")
	}
	consumers["next-app"].Close()
	until(t, func() error {
		if g, err := cl.Group(ctx, "next-app"); err != nil || !g.Empty() {
			return fmt.Errorf("state %s, %v", g.State, err)
		}
		return nil
	})
	if err := cl.CommitOffsets(ctx, "next-app", changes); err != nil {
		t.Fatal(err)
	}
	if g, _ := cl.Group(ctx, "next-app"); func() int64 { n, _ := g.Lag(); return n }() != 10 {
		t.Errorf("lag after reset: %+v", g.Offsets)
	}
	if err := cl.DeleteGroup(ctx, "next-app"); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Group(ctx, "next-app"); !errors.Is(err, kerr.GroupIDNotFound) {
		t.Errorf("deleted group: %v", err)
	}
}

func testShareGroups(t *testing.T, server func(string) string) {
	t.Parallel()
	c := cluster.Cluster{BootstrapServers: []string{server("9092")}}
	p := NewPool()
	defer p.Close()
	cl, err := p.Get(c)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for name, configs := range map[string]map[string]string{"queue": nil, "dlq.queue": {"errors.deadletterqueue.group.enable": "true"}} {
		if err := cl.CreateTopic(ctx, NewTopic{Name: name, Partitions: 1, Replication: 1, Configs: configs}); err != nil {
			t.Fatal(err)
		}
	}
	workers := Group{Name: "workers", Type: "share"}
	if err := cl.AlterGroupConfigs(ctx, "workers", map[string]string{
		"share.auto.offset.reset": "earliest", "errors.deadletterqueue.topic.name": "dlq.queue",
	}, nil); err != nil {
		t.Fatal(err)
	}
	until(t, func() error {
		configs, err := cl.GroupConfigs(ctx, workers)
		if err != nil {
			return err
		}
		for _, conf := range configs {
			if !workers.HasSetting(conf.Name) {
				t.Errorf("%s is not for share groups", conf.Name)
			}
			if conf.Name == "share.auto.offset.reset" && conf.Source == SourceGroup && *conf.Value == "earliest" && conf.Default != nil && *conf.Default == "latest" {
				return nil
			}
		}
		return fmt.Errorf("got %+v", configs)
	})
	if err := cl.AlterGroupConfigs(ctx, "workers", map[string]string{"share.auto.offset.reset": "sometimes"}, nil); !errors.Is(err, kerr.InvalidConfig) {
		t.Errorf("got %v", err)
	}

	for topic, want := range map[string]string{"dlq.queue": "", "queue": "has to start with dlq.", "dlq.nope": "does not exist"} {
		if got, err := cl.DeadLetterProblem(ctx, topic); err != nil || (got == "") != (want == "") || !strings.Contains(got, want) {
			t.Errorf("%s: got %q, %v", topic, got, err)
		}
	}
	producer, err := kgo.NewClient(append(clientOptions(c), kgo.DefaultProduceTopic("queue"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	for i := range 10 {
		producer.Produce(ctx, &kgo.Record{Key: fmt.Append(nil, i), Value: []byte("job")}, nil)
	}
	if err := producer.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	// Two consumers on one partition. One accepts everything except offset 3.
	join := func() *kgo.Client {
		consumer, err := kgo.NewClient(append(clientOptions(c), kgo.ShareGroup("workers"), kgo.ConsumeTopics("queue"))...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(consumer.Close)
		return consumer
	}
	first := join()
	for read := 0; read < 10; {
		if ctx.Err() != nil {
			t.Fatal("the share group did not read everything")
		}
		first.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			read++
			status := kgo.AckAccept
			if r.Offset == 3 {
				status = kgo.AckReject
			}
			r.Ack(status)
		})
	}
	if err := first.FlushAcks(ctx); err != nil {
		t.Fatal(err)
	}
	second := join()
	go second.PollFetches(ctx)
	until(t, func() error {
		groups, err := cl.Groups(ctx)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(groups, func(g Group) bool { return g.Name == "workers" })
		if i < 0 {
			return errors.New("the share group is not in the list")
		}
		g := groups[i]
		total, known := g.Lag()
		if g.Err != nil || !g.Share() || g.State != "Stable" || len(g.Members) != 2 || !known || total != 0 || len(g.Offsets) != 1 {
			return fmt.Errorf("got %+v, lag %d", g, total)
		}
		for _, m := range g.Members {
			if len(m.Assigned) != 1 || m.Assigned[0].Topic != "queue" {
				return fmt.Errorf("assigned %+v", m)
			}
		}
		if o := g.Offsets[0]; o.Committed == nil || *o.Committed < 3 || o.End == nil || *o.End != 10 {
			return fmt.Errorf("start %d, end %d", *o.Committed, *o.End)
		}
		return nil
	})

	changes, err := cl.PlanReset(ctx, "workers", Reset{To: ResetOffset, Offset: 6})
	if err != nil || len(changes) != 1 || *changes[0].Current < 3 || changes[0].New != 6 {
		t.Fatalf("got %+v, %v", changes, err)
	}
	if err := cl.CommitOffsets(ctx, "workers", changes); !errors.Is(err, kerr.NonEmptyGroup) {
		t.Errorf("an active group took new offsets: %v", err)
	}
	first.Close()
	second.Close()
	until(t, func() error {
		if g, err := cl.Group(ctx, "workers"); err != nil || !g.Empty() {
			return fmt.Errorf("state %s, %v", g.State, err)
		}
		return nil
	})
	if err := cl.CommitOffsets(ctx, "workers", changes); err != nil {
		t.Fatal(err)
	}
	if g, err := cl.Group(ctx, "workers"); err != nil || len(g.Offsets) != 1 || *g.Offsets[0].Lag != 4 {
		t.Errorf("after the reset: %+v, %v", g, err)
	}

	// Messages that a consumer has but did not confirm still count as lag.
	third := join()
	if n := third.PollFetches(ctx).NumRecords(); n != 4 {
		t.Errorf("read %d messages after the reset", n)
	}
	if g, err := cl.Group(ctx, "workers"); err != nil || len(g.Offsets) != 1 || *g.Offsets[0].Lag != 4 {
		t.Errorf("while reading: %+v, %v", g, err)
	}
	third.Close()
	until(t, func() error {
		if g, err := cl.Group(ctx, "workers"); err != nil || !g.Empty() {
			return fmt.Errorf("state %s, %v", g.State, err)
		}
		return nil
	})

	// The rejected message is a dead letter without its content.
	until(t, func() error {
		letters, err := cl.ReadAt(ctx, "dlq.queue", []Position{{Partition: 0, Offset: 0}})
		if err != nil || len(letters) != 1 {
			return fmt.Errorf("got %+v, %v", letters, err)
		}
		m := letters[0]
		if f := m.Failure; f == nil || f.Topic != "queue" || f.Offset == nil || *f.Offset != 3 || f.Consumer != "workers" || f.Error == "" || !m.WithoutContent() {
			return fmt.Errorf("got %+v", f)
		}
		return nil
	})

	if err := cl.DeleteGroup(ctx, "workers"); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Group(ctx, "workers"); !errors.Is(err, kerr.GroupIDNotFound) {
		t.Errorf("deleted group: %v", err)
	}
}

// until retries f for up to 15 seconds and fails with its last error.
func until(t *testing.T, f func() error) {
	t.Helper()
	var err error
	for range 150 {
		if err = f(); err == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal(err)
}

func testProduce(t *testing.T, server func(string) string) {
	t.Parallel()
	p := NewPool()
	defer p.Close()
	cl, err := p.Get(cluster.Cluster{BootstrapServers: []string{server("9092")}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	err = cl.CreateTopic(ctx, NewTopic{Name: "users", Partitions: 3, Replication: 1,
		Configs: map[string]string{"cleanup.policy": "compact", "max.message.bytes": "2000"}})
	if err != nil {
		t.Fatal(err)
	}
	until(t, func() error {
		_, err := cl.Produce(ctx, "users", Outgoing{Key: []byte("u1"), Value: []byte("Ana")})
		return err
	})
	if _, err := cl.Produce(ctx, "users", Outgoing{Value: []byte("no key")}); !errors.Is(err, kerr.InvalidRecord) {
		t.Errorf("compacted topic without a key: %v", err)
	}
	// The first offset commit creates __consumer_offsets.
	offsets := kadm.Offsets{}
	offsets.Add(kadm.Offset{Topic: "users", Partition: 0, At: 0, LeaderEpoch: -1})
	if err := cl.adm.CommitAllOffsets(ctx, "produce-test", offsets); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Produce(ctx, "__consumer_offsets", Outgoing{Value: []byte("x")}); !errors.Is(err, ErrInternalTopic) {
		t.Errorf("internal topic: %v", err)
	}
	// Random bytes, because the producer compresses.
	big := make([]byte, 5000)
	_, _ = crand.Read(big)
	if _, err := cl.Produce(ctx, "users", Outgoing{Key: []byte("u2"), Value: big}); !errors.Is(err, kerr.MessageTooLarge) {
		t.Errorf("too large: %v", err)
	}

	// Together they are one batch, which Kafka refuses, but only two are at fault.
	targets, _, err := cl.Targets(ctx, []string{"users"})
	if err != nil {
		t.Fatal(err)
	}
	zero := int32(0)
	message := func(key, value []byte) Directed {
		return Directed{targets["users"], Outgoing{Partition: &zero, Key: key, Value: value}}
	}
	errs, err := cl.ProduceAll(ctx, []Directed{
		message([]byte("a"), []byte("1")), message(nil, []byte("2")), message([]byte("b"), big), message([]byte("c"), big[:1500]), message([]byte("d"), big[:1500]),
	})
	if err != nil || errs[0] != nil || !errors.Is(errs[1], kerr.InvalidRecord) || !errors.Is(errs[2], kerr.MessageTooLarge) || errs[3] != nil || errs[4] != nil {
		t.Errorf("sending many: %v, %v", errs, err)
	}
	end, err := cl.adm.ListEndOffsets(ctx, "users")
	if err != nil {
		t.Fatal(err)
	}
	last, _ := end.Lookup("users", 0)
	stored, err := cl.ReadAt(ctx, "users", []Position{{0, last.Offset - 1}, {0, last.Offset}, {0, last.Offset - 3}})
	if err != nil || len(stored) != 2 || string(stored[0].Key) != "a" || string(stored[1].Key) != "d" {
		t.Errorf("read back %d, %v", len(stored), err)
	}
}
