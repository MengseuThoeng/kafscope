package kafka

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// server answers after a delay that the test can change.
type server struct{ delay atomic.Int64 }

func (s *server) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	select {
	case <-time.After(time.Duration(s.delay.Load())):
		c, _ := net.Pipe()
		return c, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestSkipDialer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &server{}
		d := newSkipDialer(s.dial)
		dial := func() (time.Duration, error) {
			start := time.Now()
			_, err := d.Dial(t.Context(), "tcp", "a:1")
			return time.Since(start), err
		}

		s.delay.Store(int64(time.Hour))
		if took, err := dial(); err == nil || took > time.Second {
			t.Fatalf("a silent server should fail quickly, got %s, %v", took, err)
		}
		if took, err := dial(); err == nil || took != 0 {
			t.Fatalf("a server that is down should be skipped, got %s, %v", took, err)
		}

		s.delay.Store(0)
		time.Sleep(10 * time.Second)
		_, _ = dial() // starts the check that finds it
		synctest.Wait()
		if _, err := dial(); err != nil {
			t.Fatalf("a server that is back should be used, got %v", err)
		}
	})
}

func TestSkipDialerAcceptsSlowServers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &server{}
		s.delay.Store(int64(3 * time.Second))
		d := newSkipDialer(s.dial)
		if _, err := d.Dial(t.Context(), "tcp", "a:1"); err == nil {
			t.Fatal("the first try should time out")
		}
		time.Sleep(4 * time.Second)
		if _, err := d.Dial(t.Context(), "tcp", "a:1"); err != nil {
			t.Fatalf("got %v", err)
		}
	})
}

func TestSkipDialerIgnoresCallersThatGiveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &server{}
		s.delay.Store(int64(500 * time.Millisecond))
		d := newSkipDialer(s.dial)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if _, err := d.Dial(ctx, "tcp", "a:1"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		if _, err := d.Dial(t.Context(), "tcp", "a:1"); err != nil {
			t.Fatalf("got %v", err)
		}
	})
}
