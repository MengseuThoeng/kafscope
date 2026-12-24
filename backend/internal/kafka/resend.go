package kafka

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	// MaxResendBytes is the most that ReadAt holds in memory.
	MaxResendBytes = 50 << 20
	// maxGap is how many unwanted messages ReadAt reads to save a request.
	maxGap = 100
)

// Position is the place of a message in a topic.
type Position struct {
	Partition int32
	Offset    int64
}

// Stored is a whole message, ready to be sent again.
type Stored struct {
	Position
	Time    time.Time
	Failure *Failure
	// Outgoing has all headers, also those of the failure.
	Outgoing
}

// ReadAt reads the messages at these positions in full, oldest first. It leaves
// out those that don't exist, and fails with ErrTooLarge above MaxResendBytes.
func (c *Client) ReadAt(ctx context.Context, topic string, at []Position) ([]Stored, error) {
	t, err := c.topicDetail(ctx, topic)
	if err != nil {
		return nil, err
	}
	end, err := c.adm.ListCommittedOffsets(ctx, topic)
	if err != nil && len(end) == 0 {
		return nil, err
	}
	wanted := map[int32][]int64{}
	for _, p := range at {
		detail, ok := t.Partitions[p.Partition]
		if !ok {
			continue
		}
		last, ok := end.Lookup(topic, p.Partition)
		switch {
		case detail.Leader < 0, !ok:
			return nil, kerr.LeaderNotAvailable
		case last.Err != nil:
			return nil, last.Err
		case p.Offset >= 0 && p.Offset < last.Offset: // reading past the end would wait for new messages
			wanted[p.Partition] = append(wanted[p.Partition], p.Offset)
		}
	}
	for p, offsets := range wanted {
		slices.Sort(offsets)
		wanted[p] = slices.Compact(offsets)
	}

	var (
		mu   sync.Mutex // brokers are read at the same time
		out  []Stored
		size int
	)
	// Each round reads the next offsets that are close together, so that a few
	// messages far apart don't mean reading everything between them.
	for len(wanted) > 0 {
		var ranges []*fetchRange
		for p, offsets := range wanted {
			n := 1
			for n < len(offsets) && offsets[n]-offsets[n-1] <= maxGap {
				n++
			}
			now := offsets[:n]
			if wanted[p] = offsets[n:]; n == len(offsets) {
				delete(wanted, p)
			}
			ranges = append(ranges, &fetchRange{
				partition: p, leader: t.Partitions[p].Leader, start: now[0], end: now[n-1] + 1,
				visit: func(r *kgo.Record) {
					if _, ok := slices.BinarySearch(now, r.Offset); !ok {
						return
					}
					mu.Lock()
					defer mu.Unlock()
					if size += recordSize(r); size <= MaxResendBytes {
						out = append(out, toStored(r))
					}
				},
			})
		}
		if err := c.fetchRanges(ctx, topic, t.ID, ranges); err != nil {
			return nil, err
		}
		if size > MaxResendBytes {
			return nil, ErrTooLarge
		}
	}
	slices.SortFunc(out, func(a, b Stored) int {
		return cmp.Or(a.Time.Compare(b.Time), cmp.Compare(a.Position.Partition, b.Position.Partition), cmp.Compare(a.Offset, b.Offset))
	})
	return out, nil
}

func recordSize(r *kgo.Record) int {
	size := len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		size += len(h.Key) + len(h.Value)
	}
	return size
}

func toStored(r *kgo.Record) Stored {
	s := Stored{Position: Position{r.Partition, r.Offset}, Time: r.Timestamp, Failure: toFailure(r.Headers)}
	// bytes.Clone keeps null and empty apart.
	s.Key, s.Value = bytes.Clone(r.Key), bytes.Clone(r.Value)
	for _, h := range r.Headers {
		s.Headers = append(s.Headers, OutHeader{h.Key, bytes.Clone(h.Value)})
	}
	return s
}

// WithoutFailure returns the headers the message had before it failed, and the
// names of the others.
func WithoutFailure(headers []OutHeader) (kept []OutHeader, removed []string) {
	for _, h := range headers {
		if _, ok := failureHeaders[h.Key]; ok {
			removed = append(removed, h.Key)
		} else {
			kept = append(kept, h)
		}
	}
	return kept, removed
}

// Target is a topic to send messages to.
type Target struct {
	detail kadm.TopicDetail
}

// HasPartition is false if the topic has no such partition.
func (t Target) HasPartition(p int32) bool {
	_, ok := t.detail.Partitions[p]
	return ok
}

// Targets looks up topics by name. It returns an error for each topic that
// can't be written to, as Produce does.
func (c *Client) Targets(ctx context.Context, topics []string) (map[string]Target, map[string]error, error) {
	found, failed := map[string]Target{}, map[string]error{}
	if len(topics) == 0 { // Kafka would list all
		return found, failed, nil
	}
	meta, err := c.adm.Metadata(ctx, topics...)
	if err != nil {
		return nil, nil, err
	}
	for _, name := range topics {
		t, ok := meta.Topics[name]
		switch {
		case !ok:
			failed[name] = kerr.UnknownTopicOrPartition
		case t.Err != nil:
			failed[name] = t.Err
		case t.IsInternal:
			failed[name] = ErrInternalTopic
		default:
			found[name] = Target{t}
		}
	}
	return found, failed, nil
}

// Directed is a message with the topic to send it to.
type Directed struct {
	Target
	Outgoing
}

// ProduceAll writes messages in this order and returns an error or nil for
// each. One that fails does not stop the others.
func (c *Client) ProduceAll(ctx context.Context, all []Directed) ([]error, error) {
	prod, err := c.producer()
	if err != nil {
		return nil, err
	}
	learned := map[string]bool{}
	for _, m := range all {
		if t := m.detail; !learned[t.Topic] {
			learned[t.Topic] = true
			if err := learnPartitions(ctx, prod, t); err != nil {
				return nil, err
			}
		}
	}
	errs := make([]error, len(all))
	var wg sync.WaitGroup
	for i, m := range all {
		wg.Add(1)
		prod.Produce(ctx, toRecord(ctx, m.detail.Topic, m.Outgoing), func(_ *kgo.Record, err error) {
			errs[i] = err
			wg.Done()
		})
	}
	wg.Wait()
	// Kafka accepts or refuses a whole batch, so a message can fail because of
	// others. A refused batch was not written, so it is safe to send them alone.
	for i, m := range all {
		if refusesBatch(errs[i]) {
			errs[i] = prod.ProduceSync(ctx, toRecord(ctx, m.detail.Topic, m.Outgoing)).FirstErr()
		}
	}
	return errs, nil
}

func refusesBatch(err error) bool {
	return errors.Is(err, kerr.InvalidRecord) || errors.Is(err, kerr.MessageTooLarge) || errors.Is(err, kerr.RecordListTooLarge)
}
