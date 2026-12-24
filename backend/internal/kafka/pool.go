package kafka

import (
	"reflect"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

// Pool keeps one shared client per cluster. Clients connect on first use.
type Pool struct {
	mu      sync.Mutex
	clients map[string]pooled
	closed  bool
}

type pooled struct {
	cluster cluster.Cluster
	client  *Client
}

// Client runs requests against one cluster. It is safe for concurrent use.
type Client struct {
	kgo *kgo.Client
	adm *kadm.Client
	// opts make more clients with the same settings.
	opts []kgo.Opt
	// registry is nil if the cluster has no Schema Registry.
	registry *registry
	// connect holds the Kafka Connect clusters by name.
	connect map[string]*connectServer

	mu     sync.Mutex
	prod   *kgo.Client // started by producer
	closed bool
}

func (c *Client) close() {
	c.kgo.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.prod != nil {
		c.prod.Close()
	}
}

// separate returns a new client with its own connections. Close it after use.
func (c *Client) separate() (*Client, error) {
	cl, err := kgo.NewClient(c.opts...)
	if err != nil {
		return nil, err
	}
	return &Client{kgo: cl, adm: kadm.NewClient(cl), opts: c.opts}, nil
}

func NewPool() *Pool { return &Pool{clients: map[string]pooled{}} }

// Get returns the client for c. If the settings of c changed since the last
// call, the old client is closed and replaced.
func (p *Pool) Get(c cluster.Cluster) (*Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, kgo.ErrClientClosed
	}
	old, ok := p.clients[c.ID]
	if ok && reflect.DeepEqual(old.cluster, c) {
		return old.client, nil
	}

	tlsCfg, err := tlsConfig(c.TLS)
	if err != nil {
		return nil, err
	}
	schemas, err := newRegistry(c)
	if err != nil {
		return nil, err
	}
	connect, err := newConnect(c)
	if err != nil {
		return nil, err
	}
	dialer := newSkipDialer(netDialer(tlsCfg))
	opts := append(clientOptions(c),
		kgo.Dialer(dialer.Dial),
		// The client reuses topic metadata for 5 seconds by default. That would
		// hide changes, and Kafscope has its own cache where it needs one.
		kgo.MetadataMinAge(100*time.Millisecond),
	)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	if ok {
		old.client.close()
	}
	client := &Client{kgo: cl, adm: kadm.NewClient(cl), opts: opts, registry: schemas, connect: connect}
	p.clients[c.ID] = pooled{c, client}
	return client, nil
}

// Drop closes the client of a cluster that was edited or removed.
func (p *Pool) Drop(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if old, ok := p.clients[id]; ok {
		old.client.close()
		delete(p.clients, id)
	}
}

// Close closes all clients. Later calls to Get fail.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for id, c := range p.clients {
		c.client.close()
		delete(p.clients, id)
	}
}
