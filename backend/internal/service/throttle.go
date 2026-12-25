package service

import (
	"sync"
	"time"
)

const (
	freeAttempts = 5
	firstWait    = 30 * time.Second
	longestWait  = 15 * time.Minute
	forgetAfter  = time.Hour
	maxThrottled = 10_000
)

// throttle slows down guessing passwords.
type throttle struct {
	mu   sync.Mutex
	seen map[string]*attempts
}

type attempts struct {
	count int
	last  time.Time
	until time.Time
}

// try counts an attempt, and returns how long to wait instead if there were too
// many. It counts before the password is checked, so that many attempts at the
// same time don't all get through.
func (t *throttle) try(key string, now time.Time) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	a := t.seen[key]
	if a == nil || now.Sub(a.last) > forgetAfter {
		t.makeRoom(now)
		a = &attempts{}
		t.seen[key] = a
	}
	if now.Before(a.until) {
		return a.until.Sub(now)
	}
	a.count++
	a.last = now
	if over := a.count - freeAttempts; over >= 0 {
		a.until = now.Add(min(firstWait<<min(over, 10), longestWait))
	}
	return 0
}

func (t *throttle) makeRoom(now time.Time) {
	if len(t.seen) < maxThrottled {
		return
	}
	for k, a := range t.seen {
		if now.Sub(a.last) > forgetAfter {
			delete(t.seen, k)
		}
	}
	for k := range t.seen {
		if len(t.seen) < maxThrottled {
			return
		}
		delete(t.seen, k)
	}
}

// clear forgets the attempts after a correct password.
func (t *throttle) clear(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.seen, key)
}
