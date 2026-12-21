package kafka

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

const (
	dialTimeout  = 5 * time.Second
	checkTimeout = 15 * time.Second
)

// Status describes a cluster that answered.
type Status struct {
	ClusterID string
	Brokers   int
	// Warnings are problems that leave the cluster partly usable.
	Warnings []string
}

// Check connects with a short-lived client and reports what is wrong, if
// anything. It tests each step on its own because a Kafka client retries in the
// background and hides which step failed. Errors are always a *ConnectError.
func Check(ctx context.Context, c cluster.Cluster) (Status, error) {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()

	tlsCfg, err := tlsConfig(c.TLS)
	if err != nil {
		return Status{}, &ConnectError{Message: "These TLS settings can't be used: " + err.Error() + ".", Err: err}
	}

	// 1. Can any bootstrap server be reached?
	dialErrs := each(c.BootstrapServers, func(addr string) error { return dial(ctx, addr, tlsCfg) })
	var up, down []string
	var firstErr error
	for i, addr := range c.BootstrapServers {
		if dialErrs[i] == nil {
			up = append(up, addr)
			continue
		}
		down = append(down, addr)
		if firstErr == nil {
			firstErr = dialErrs[i]
		}
	}
	if len(up) == 0 {
		return Status{}, explainDial(down, firstErr)
	}

	// 2. Does it speak Kafka and accept the login?
	c.BootstrapServers = up
	opts, err := clientOptions(c)
	if err != nil {
		return Status{}, &ConnectError{Message: "These settings can't be used: " + err.Error() + ".", Err: err}
	}
	cl, err := kgo.NewClient(append(opts, kgo.RequestRetries(0))...)
	if err != nil {
		return Status{}, &ConnectError{Message: "These settings can't be used: " + err.Error() + ".", Err: err}
	}
	defer cl.Close()
	meta, err := kadm.NewClient(cl).BrokerMetadata(ctx)
	if err != nil {
		return Status{}, explainRequest(c, up[0], err)
	}

	// 3. Can the addresses that the brokers advertise be reached?
	brokerErrs := each(meta.Brokers, func(b kadm.BrokerDetail) error {
		ctx, cancel := context.WithTimeout(ctx, dialTimeout)
		defer cancel()
		_, err := cl.Broker(int(b.NodeID)).Request(ctx, kmsg.NewPtrApiVersionsRequest())
		return err
	})
	status := Status{ClusterID: meta.Cluster, Brokers: len(meta.Brokers)}
	unreachable := 0
	for i, b := range meta.Brokers {
		if brokerErrs[i] == nil {
			continue
		}
		unreachable++
		status.Warnings = append(status.Warnings, explainAdvertised(up[0], b, brokerErrs[i]))
	}
	if unreachable > 0 && unreachable == len(meta.Brokers) {
		return Status{}, &ConnectError{Message: status.Warnings[0], Err: brokerErrs[0]}
	}
	if len(down) > 0 {
		status.Warnings = append(status.Warnings, fmt.Sprintf("Can't connect to %s: %s.", strings.Join(down, ", "), reason(firstErr)))
	}
	return status, nil
}

// each runs f for all items at once and returns the errors in order.
func each[T any](items []T, f func(T) error) []error {
	errs := make([]error, len(items))
	var wg sync.WaitGroup
	for i, item := range items {
		wg.Go(func() { errs[i] = f(item) })
	}
	wg.Wait()
	return errs
}

func dial(ctx context.Context, addr string, tlsCfg *tls.Config) error {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	var conn net.Conn
	var err error
	if tlsCfg != nil {
		conn, err = (&tls.Dialer{Config: tlsCfg}).DialContext(ctx, "tcp", addr)
	} else {
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}

// inContainer decides whether to explain that localhost is the container.
var inContainer = sync.OnceValue(func() bool {
	return slices.ContainsFunc([]string{"/.dockerenv", "/run/.containerenv"}, func(f string) bool {
		_, err := os.Stat(f)
		return err == nil
	})
})

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return strings.EqualFold(host, "localhost") || (ip != nil && ip.IsLoopback())
}

func brokerAddr(b kadm.BrokerDetail) string {
	return net.JoinHostPort(b.Host, strconv.Itoa(int(b.Port)))
}
