package kafka

import (
	"context"
	"crypto/tls"
	"net"
	"sync"
	"time"
)

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// netDialer connects with TLS if tlsCfg is set.
func netDialer(tlsCfg *tls.Config) dialFunc {
	if tlsCfg != nil {
		return (&tls.Dialer{Config: tlsCfg}).DialContext
	}
	return (&net.Dialer{}).DialContext
}

const (
	quickDialTimeout = time.Second
	probeInterval    = 2 * time.Second
)

// skipDialer keeps one dead server from slowing down a whole cluster. The Kafka
// client tries every configured server again and again, and would wait for the
// full timeout each time.
//
// A server that does not answer quickly is marked as down. Dialing it then fails
// at once, while a check in the background finds out when it is back.
type skipDialer struct {
	dial    dialFunc
	mu      sync.Mutex
	servers map[string]*serverState
}

type serverState struct {
	downErr   error // nil while the server is usable
	probing   bool
	lastProbe time.Time
	// slow is set if the server works but needs more than the quick timeout.
	slow bool
}

func newSkipDialer(dial dialFunc) *skipDialer {
	return &skipDialer{dial: dial, servers: map[string]*serverState{}}
}

func (d *skipDialer) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	d.mu.Lock()
	s := d.servers[addr]
	if s == nil {
		s = &serverState{}
		d.servers[addr] = s
	}
	if s.downErr != nil {
		d.startProbe(s, network, addr)
		defer d.mu.Unlock()
		return nil, s.downErr
	}
	timeout := quickDialTimeout
	if s.slow {
		timeout = dialTimeout
	}
	d.mu.Unlock()

	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := d.dial(dialCtx, network, addr)
	// If the caller gave up, the server is not to blame.
	if err != nil && ctx.Err() == nil {
		d.mu.Lock()
		s.downErr = err
		d.startProbe(s, network, addr)
		d.mu.Unlock()
	}
	return conn, err
}

// startProbe checks a server in the background. The caller holds the lock.
func (d *skipDialer) startProbe(s *serverState, network, addr string) {
	if s.probing || time.Since(s.lastProbe) < probeInterval {
		return
	}
	s.probing, s.lastProbe = true, time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
		defer cancel()
		start := time.Now()
		conn, err := d.dial(ctx, network, addr)
		if err == nil {
			_ = conn.Close()
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		s.probing, s.downErr = false, err
		s.slow = err == nil && time.Since(start) > quickDialTimeout/2
	}()
}
