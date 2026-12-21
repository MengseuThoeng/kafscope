package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCache[int32](5*time.Second, time.Minute)
		var loads atomic.Int32
		var fail atomic.Bool
		get := func() (int32, error) {
			return c.get(t.Context(), "k", func(context.Context) (int32, error) {
				time.Sleep(time.Second)
				if fail.Load() {
					return 0, errors.New("down")
				}
				return loads.Add(1), nil
			})
		}
		want := func(n int32) {
			t.Helper()
			if got, err := get(); err != nil || got != n {
				t.Fatalf("want %d, got %d, %v", n, got, err)
			}
		}

		var wg sync.WaitGroup
		for range 5 {
			wg.Go(func() { _, _ = get() })
		}
		wg.Wait()
		want(1) // shared by all five

		time.Sleep(6 * time.Second)
		want(2) // expired
		c.drop("k")
		want(3)

		c.drop("k")
		fail.Store(true)
		if _, err := get(); err == nil {
			t.Fatal("expected an error")
		}
		fail.Store(false)
		want(4) // the error was not kept
	})
}

func TestCacheCallerCanGiveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCache[int](time.Minute, time.Minute)
		load := func(context.Context) (int, error) { time.Sleep(10 * time.Second); return 7, nil }
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := c.get(ctx, "k", load); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		if v, err := c.get(t.Context(), "k", load); v != 7 || err != nil {
			t.Fatalf("the load should go on, got %d, %v", v, err)
		}
	})
}
