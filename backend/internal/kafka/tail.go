package kafka

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

const (
	// tailWaitMillis is how long Kafka holds a request open for new messages.
	tailWaitMillis = 500
	// MaxTailBatch is the most messages sent at once.
	MaxTailBatch = 500
	// tailInterval is the least time between two batches. Together with
	// MaxTailBatch it limits what a browser gets to 2,000 messages a second.
	tailInterval = 250 * time.Millisecond
	// maxBehind is how far a partition may fall behind before the tail skips
	// ahead to its newest messages.
	maxBehind = 1000
	// metadataEvery is how often leaders and new partitions are looked up.
	metadataEvery = 5 * time.Second
)

type TailQuery struct {
	// Partition is nil for all.
	Partition *int32
	Search    string
	Where     []Condition
	// Positions continue an earlier tail, by partition. Others start at their
	// end, or at their start if they were added since.
	Positions map[int32]int64
}

// TailBatch is what arrived since the last one.
type TailBatch struct {
	// Messages are sorted by time, oldest first.
	Messages []Message
	// Skipped counts messages left out to keep up. They were not searched.
	Skipped int64
	// Positions say where each partition continues.
	Positions map[int32]int64
	// Unavailable partitions can't be read right now. It is only set when it
	// changes.
	Unavailable *[]int32
}

// Tail follows new messages until ctx ends. It calls send once it is ready,
// with nothing in the batch, and then whenever there is news. It returns the
// error of send, or one that stops it, such as the topic being deleted.
//
// Each leader is read in its own loop, so that an idle broker, which holds
// its request open, can't delay messages from a busy one.
//
// It uses connections of its own, because its requests wait for new messages,
// and others would have to wait behind them.
func (c *Client) Tail(ctx context.Context, topic string, q TailQuery, send func(TailBatch) error) error {
	own, err := c.separate()
	if err != nil {
		return err
	}
	defer own.kgo.Close()
	t := &tail{c: own, topic: topic, q: q, positions: map[int32]int64{}, match: newMatcher(q.Search, q.Where), decoder: c.decoder()}
	for p, o := range q.Positions {
		t.positions[p] = o
	}
	if err := t.refresh(ctx, true); err != nil {
		return err
	}
	if err := send(TailBatch{Messages: []Message{}, Positions: t.copyPositions(), Unavailable: &t.unavailable}); err != nil {
		return err
	}
	failed := 0
	for {
		err := t.follow(ctx, send)
		if errors.Is(err, errStopped) || ctx.Err() != nil {
			return cmp.Or(ctx.Err(), t.sendErr)
		}
		if err != nil {
			// A leader moved or a broker went away. Look again, and give up only
			// if it keeps failing.
			if failed++; failed >= 10 {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(failed) * 200 * time.Millisecond):
			}
		} else {
			failed = 0
		}
		before := t.unavailable
		if err := t.refresh(ctx, false); err != nil {
			return err
		}
		if !slices.Equal(before, t.unavailable) {
			if err := send(TailBatch{Messages: []Message{}, Positions: t.copyPositions(), Unavailable: &t.unavailable}); err != nil {
				return err
			}
		}
	}
}

var errStopped = errors.New("send failed")

type tail struct {
	c         *Client
	topic     string
	q         TailQuery
	match     matcher
	decoder   *decoder
	id        kadm.TopicID
	leaders   map[int32]int32
	positions map[int32]int64
	// unavailable is sorted.
	unavailable []int32
	sendErr     error
}

func (t *tail) copyPositions() map[int32]int64 {
	out := make(map[int32]int64, len(t.positions))
	for p, o := range t.positions {
		out[p] = o
	}
	return out
}

// refresh looks up leaders. Partitions without a position start at their end
// the first time, and at their start if they appear later.
func (t *tail) refresh(ctx context.Context, first bool) error {
	d, err := t.c.topicDetail(ctx, t.topic)
	if err != nil {
		return err
	}
	if t.q.Partition != nil {
		if _, ok := d.Partitions[*t.q.Partition]; !ok {
			return kerr.UnknownTopicOrPartition
		}
	}
	if t.id != (kadm.TopicID{}) && d.ID != t.id {
		// Deleted and created again: the old offsets mean nothing now.
		return kerr.UnknownTopicID
	}
	t.id, t.leaders, t.unavailable = d.ID, map[int32]int32{}, nil
	var missing []int32
	for _, p := range d.Partitions.Sorted() {
		if t.q.Partition != nil && p.Partition != *t.q.Partition {
			continue
		}
		if p.Leader < 0 {
			t.unavailable = append(t.unavailable, p.Partition)
			continue
		}
		t.leaders[p.Partition] = p.Leader
		if _, ok := t.positions[p.Partition]; !ok {
			missing = append(missing, p.Partition)
		}
	}
	if len(missing) > 0 {
		list := t.c.adm.ListCommittedOffsets
		if !first {
			list = t.c.adm.ListStartOffsets
		}
		offsets, err := list(ctx, t.topic)
		if err != nil && len(offsets) == 0 {
			return err
		}
		for _, p := range missing {
			if o := offset(offsets, t.topic, p); o != nil {
				t.positions[p] = *o
			} else {
				delete(t.leaders, p)
				t.unavailable = append(t.unavailable, p)
			}
		}
		slices.Sort(t.unavailable)
	}
	return nil
}

// fetched is one answer from a leader. positions only holds partitions that
// had no error.
type fetched struct {
	found     []Message
	skipped   int64
	positions map[int32]int64
	err       error
}

// follow reads from all leaders until it is time to look up metadata again,
// or a fetch fails. Positions only move when a result arrives here, so nothing
// read in between is lost when it stops.
func (t *tail) follow(ctx context.Context, send func(TailBatch) error) error {
	ctx, cancel := context.WithTimeout(ctx, metadataEvery)
	defer cancel()
	if len(t.leaders) == 0 {
		<-ctx.Done() // nothing to read until a leader comes back
		return nil
	}

	byLeader := map[int32]map[int32]int64{}
	for p, leader := range t.leaders {
		if byLeader[leader] == nil {
			byLeader[leader] = map[int32]int64{}
		}
		byLeader[leader][p] = t.positions[p]
	}
	results := make(chan fetched)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel() // runs before wg.Wait
	for leader, positions := range byLeader {
		wg.Go(func() { t.readLeader(ctx, leader, positions, results) })
	}

	var (
		pending  []Message
		skipped  int64
		lastSend time.Time
		timer    = time.NewTimer(time.Hour)
	)
	defer timer.Stop()
	flush := func() error {
		if len(pending) == 0 && skipped == 0 {
			return nil
		}
		slices.SortStableFunc(pending, func(a, b Message) int {
			return cmp.Or(a.Time.Compare(b.Time), cmp.Compare(a.Partition, b.Partition), cmp.Compare(a.Offset, b.Offset))
		})
		cut := max(0, len(pending)-MaxTailBatch)
		b := TailBatch{Messages: pending[cut:], Skipped: skipped + int64(cut), Positions: t.copyPositions()}
		pending, skipped, lastSend = nil, 0, time.Now()
		if err := send(b); err != nil {
			t.sendErr = err
			return errStopped
		}
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return flush()
		case <-timer.C:
			if err := flush(); err != nil {
				return err
			}
		case r := <-results:
			for p, o := range r.positions {
				t.positions[p] = o
			}
			pending, skipped = append(pending, r.found...), skipped+r.skipped
			if len(pending) > MaxTailBatch {
				// Only the newest can be sent, so there is no need to keep more.
				slices.SortStableFunc(pending, func(a, b Message) int { return a.Time.Compare(b.Time) })
				skipped += int64(len(pending) - MaxTailBatch)
				pending = slices.Clone(pending[len(pending)-MaxTailBatch:])
			}
			if r.err != nil {
				return cmp.Or(flush(), r.err)
			}
			if wait := tailInterval - time.Since(lastSend); wait <= 0 {
				if err := flush(); err != nil {
					return err
				}
			} else {
				timer.Reset(wait)
			}
		}
	}
}

// readLeader fetches from one leader again and again, and passes on what it
// finds.
func (t *tail) readLeader(ctx context.Context, leader int32, positions map[int32]int64, results chan<- fetched) {
	for ctx.Err() == nil {
		f, err := t.c.fetchOnce(ctx, leader, t.topic, t.id, positions, tailWaitMillis, func(int32) int64 { return MaxTailBatch })
		r := fetched{positions: map[int32]int64{}, err: err}
		for p, pf := range f {
			switch {
			case errors.Is(pf.err, kerr.OffsetOutOfRange):
				// The partition got shorter, for example after an unclean leader
				// election. Continue at its end.
				positions[p] = pf.end
			case pf.err != nil:
				r.err = pf.err
				continue
			default:
				positions[p] = pf.next
				for _, rec := range pf.records {
					if m := t.decoder.message(ctx, rec, t.match, previewBytes, previewHeader); m != nil {
						r.found = append(r.found, *m)
					}
				}
				// Far behind: skip to the newest, so that the tail stays live.
				if behind := pf.end - pf.next; behind > maxBehind {
					positions[p] = pf.end - maxBehind/10
					r.skipped += positions[p] - pf.next
				}
			}
			r.positions[p] = positions[p]
		}
		select {
		case results <- r:
		case <-ctx.Done():
			return
		}
		if r.err != nil {
			return
		}
	}
}
