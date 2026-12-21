package service

import (
	"context"
	"sync"
	"time"
)

// cache keeps results for a short time. Callers that ask for the same key at
// the same time share one load. Errors are not kept.
type cache[V any] struct {
	ttl     time.Duration
	timeout time.Duration
	mu      sync.Mutex
	entries map[string]*cacheEntry[V]
}

type cacheEntry[V any] struct {
	done    chan struct{} // closed when the fields below are set
	value   V
	err     error
	expires time.Time
}

func newCache[V any](ttl, timeout time.Duration) *cache[V] {
	return &cache[V]{ttl: ttl, timeout: timeout, entries: map[string]*cacheEntry[V]{}}
}

func (c *cache[V]) get(ctx context.Context, key string, load func(context.Context) (V, error)) (V, error) {
	c.mu.Lock()
	e := c.entries[key]
	if e == nil || e.stale() {
		e = &cacheEntry[V]{done: make(chan struct{})}
		c.entries[key] = e
		// Not tied to this caller, because others may wait for it too.
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.timeout)
		go func() {
			defer cancel()
			e.value, e.err = load(loadCtx)
			e.expires = time.Now().Add(c.ttl)
			close(e.done)
		}()
	}
	c.mu.Unlock()

	select {
	case <-e.done:
		return e.value, e.err
	case <-ctx.Done():
		var zero V
		return zero, ctx.Err()
	}
}

func (e *cacheEntry[V]) stale() bool {
	select {
	case <-e.done:
		return e.err != nil || time.Now().After(e.expires)
	default:
		return false // still loading
	}
}

func (c *cache[V]) drop(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
}
