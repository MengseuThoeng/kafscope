package kafka

import (
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

// httpClient is for servers next to a cluster, such as its Schema Registry.
func httpClient(c cluster.Cluster, timeout time.Duration) (*http.Client, error) {
	// They often have a certificate from the same authority as Kafka, or a
	// public one, so both work.
	tlsCfg, err := tlsConfig(c.TLS)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil && tlsCfg.RootCAs != nil {
		if all, err := x509.SystemCertPool(); err == nil {
			all.AppendCertsFromPEM([]byte(c.TLS.CACert))
			tlsCfg.RootCAs = all
		}
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, TLSClientConfig: tlsCfg, IdleConnTimeout: time.Minute},
		// A redirect could take the password to another server.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// unreachable says for the user why there is no connection to such a server.
func unreachable(what, address string, err error) string {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	msg := fmt.Sprintf("Can't connect to %s at %s: %s.", what, address, reason(err))
	if u, err := url.Parse(address); err == nil && isLoopback(u.Hostname()) && inContainer() {
		msg += fmt.Sprintf(" Kafscope runs in a container, where %s is the container itself. For a server on your computer, try host.docker.internal.", u.Hostname())
	}
	return msg
}
