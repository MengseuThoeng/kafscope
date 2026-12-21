package kafka

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

func fake(t *testing.T, opts ...kfake.Opt) cluster.Cluster {
	t.Helper()
	k, err := kfake.NewCluster(append(opts, kfake.NumBrokers(2))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Close)
	return cluster.Cluster{BootstrapServers: k.ListenAddrs()}
}

// closedPort returns an address where nothing listens.
func closedPort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// selfSigned returns a certificate for 127.0.0.1 and its PEM text.
func selfSigned(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key},
		string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func wantStatus(t *testing.T, c cluster.Cluster) Status {
	t.Helper()
	s, err := Check(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	if s.Brokers != 2 || s.ClusterID == "" {
		t.Fatalf("got %+v", s)
	}
	return s
}

func wantError(t *testing.T, c cluster.Cluster, text string) {
	t.Helper()
	_, err := Check(t.Context(), c)
	if err == nil || !strings.Contains(err.Error(), text) {
		t.Fatalf("want error with %q, got %v", text, err)
	}
}

func TestCheckPlaintext(t *testing.T) {
	t.Parallel()
	c := fake(t)
	if s := wantStatus(t, c); len(s.Warnings) != 0 {
		t.Fatalf("unexpected warnings: %q", s.Warnings)
	}
}

func TestCheckServersThatAreDown(t *testing.T) {
	t.Parallel()
	c := fake(t)
	c.BootstrapServers = append([]string{closedPort(t)}, c.BootstrapServers...)
	s := wantStatus(t, c)
	if len(s.Warnings) != 1 || !strings.Contains(s.Warnings[0], "refused") {
		t.Fatalf("got warnings %q", s.Warnings)
	}

	wantError(t, cluster.Cluster{BootstrapServers: []string{closedPort(t)}}, "refused")
	wantError(t, cluster.Cluster{BootstrapServers: []string{"nope.invalid:9092"}}, "host name can't be found")
}

func TestCheckLogin(t *testing.T) {
	t.Parallel()
	for _, m := range []cluster.Mechanism{cluster.Plain, cluster.ScramSHA256, cluster.ScramSHA512} {
		t.Run(string(m), func(t *testing.T) {
			t.Parallel()
			c := fake(t, kfake.EnableSASL(), kfake.Superuser(string(m), "admin", "right"))
			c.SASL = cluster.SASL{Mechanism: m, Username: "admin", Password: "right"}
			wantStatus(t, c)
			c.SASL.Password = "wrong"
			wantError(t, c, "rejected the login")
		})
	}
}

func TestCheckTLS(t *testing.T) {
	t.Parallel()
	cert, ca := selfSigned(t)
	c := fake(t, kfake.TLS(&tls.Config{Certificates: []tls.Certificate{cert}}))
	wantError(t, c, "needs TLS")
	c.TLS.Enabled = true
	wantError(t, c, "unknown authority")
	c.TLS.CACert = ca
	wantStatus(t, c)
	c.TLS = cluster.TLS{Enabled: true, SkipVerify: true}
	wantStatus(t, c)
}

func TestCheckDoesNotWaitForSilentServers(t *testing.T) {
	t.Parallel()
	c := fake(t)
	// 192.0.2.0/24 is reserved for documentation, so nothing answers there.
	c.BootstrapServers = append(c.BootstrapServers, "192.0.2.1:9092")
	start := time.Now()
	s := wantStatus(t, c)
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("took %s", took)
	}
	if len(s.Warnings) != 1 || !strings.Contains(s.Warnings[0], "192.0.2.1:9092") {
		t.Errorf("got warnings %q", s.Warnings)
	}
}
