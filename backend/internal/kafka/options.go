// Package kafka is the only place that talks to Kafka.
package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

// clientOptions turns a cluster into the options every client needs.
func clientOptions(c cluster.Cluster) ([]kgo.Opt, error) {
	opts := []kgo.Opt{kgo.ClientID("kafscope"), kgo.SeedBrokers(c.BootstrapServers...), kgo.DialTimeout(dialTimeout)}
	tlsCfg, err := tlsConfig(c.TLS)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		opts = append(opts, kgo.DialTLSConfig(tlsCfg))
	}
	if m := saslMechanism(c.SASL); m != nil {
		opts = append(opts, kgo.SASL(m))
	}
	return opts, nil
}

// tlsConfig returns nil when TLS is off.
func tlsConfig(t cluster.TLS) (*tls.Config, error) {
	if !t.Enabled {
		return nil, nil
	}
	cfg := &tls.Config{InsecureSkipVerify: t.SkipVerify} // the user's explicit choice
	if t.CACert != "" {
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM([]byte(t.CACert)) {
			return nil, errors.New("the CA certificate is not valid PEM")
		}
	}
	if t.ClientCert != "" {
		pair, err := tls.X509KeyPair([]byte(t.ClientCert), []byte(t.ClientKey))
		if err != nil {
			return nil, errors.New("the client certificate and key are not a valid PEM pair")
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

func saslMechanism(s cluster.SASL) sasl.Mechanism {
	switch s.Mechanism {
	case cluster.Plain:
		return plain.Auth{User: s.Username, Pass: s.Password}.AsMechanism()
	case cluster.ScramSHA256:
		return scram.Auth{User: s.Username, Pass: s.Password}.AsSha256Mechanism()
	case cluster.ScramSHA512:
		return scram.Auth{User: s.Username, Pass: s.Password}.AsSha512Mechanism()
	}
	return nil
}
