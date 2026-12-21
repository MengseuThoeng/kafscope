package kafka

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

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
		script := fmt.Sprintf("export KAFKA_ADVERTISED_LISTENERS=OPEN://%s,LOGIN://%s,WRONG://broker.invalid:9095\nexec /etc/kafka/docker/run\n", open, login)
		return ctr.CopyToContainer(ctx, []byte(script), "/tmp/start.sh", 0o755)
	}

	ctr, err := testcontainers.Run(t.Context(), "apache/kafka:4.4.0",
		testcontainers.WithExposedPorts("9092/tcp", "9094/tcp", "9095/tcp"),
		testcontainers.WithEntrypoint("sh", "-c", "while [ ! -s /tmp/start.sh ]; do sleep 0.1; done; exec bash /tmp/start.sh"),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                                    "1",
			"KAFKA_PROCESS_ROLES":                              "broker,controller",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                   "1@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                  "CONTROLLER",
			"KAFKA_LISTENERS":                                  "OPEN://:9092,CONTROLLER://:9093,LOGIN://:9094,WRONG://:9095",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":             "OPEN:PLAINTEXT,CONTROLLER:PLAINTEXT,LOGIN:SASL_PLAINTEXT,WRONG:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":                 "OPEN",
			"KAFKA_SASL_ENABLED_MECHANISMS":                    "PLAIN",
			"KAFKA_LISTENER_NAME_LOGIN_PLAIN_SASL_JAAS_CONFIG": `org.apache.kafka.common.security.plain.PlainLoginModule required user_admin="right";`,
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":           "1",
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

func TestCheckRealKafka(t *testing.T) {
	t.Parallel()
	server := startKafka(t)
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

func TestSnapshotRealKafka(t *testing.T) {
	t.Parallel()
	server := startKafka(t)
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
