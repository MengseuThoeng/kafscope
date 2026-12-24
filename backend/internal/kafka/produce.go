package kafka

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// deliveryTimeout is how long a message may take to be written, retries
// included.
const deliveryTimeout = 15 * time.Second

// OutHeader is a header to send. A nil Value is a header without a value.
type OutHeader struct {
	Key   string
	Value []byte
}

// Outgoing is a message to send. A nil Key or Value is sent as null. A null
// value on a compacted topic deletes the key.
type Outgoing struct {
	// Partition is nil to let the key choose, as Kafka's own producer does.
	Partition *int32
	Key       []byte
	Value     []byte
	Headers   []OutHeader
}

// Sent is where a message was written.
type Sent struct {
	Partition int32
	Offset    int64
	Time      time.Time
}

// manualKey marks a record whose Partition is set by hand.
type manualKey struct{}

// partitioner sends records with a key where Kafka's Java producer would, so
// that they land next to those of other applications. Records without a key go
// to a random partition, and records marked with manualKey where they say.
type partitioner struct{}

func (partitioner) ForTopic(topic string) kgo.TopicPartitioner {
	return topicPartitioner{kgo.StickyKeyPartitioner(nil).ForTopic(topic)}
}

type topicPartitioner struct{ byKey kgo.TopicPartitioner }

func (topicPartitioner) RequiresConsistency(*kgo.Record) bool { return true }

func (p topicPartitioner) Partition(r *kgo.Record, n int) int {
	switch {
	case r.Context != nil && r.Context.Value(manualKey{}) != nil:
		return int(r.Partition)
	case r.Key != nil:
		return p.byKey.Partition(r, n)
	}
	return rand.IntN(n)
}

// producer returns the client that sends messages, and starts it on first use.
// It is separate from the shared client because it has its own settings.
func (c *Client) producer() (*kgo.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.prod != nil {
		return c.prod, nil
	}
	if c.closed {
		return nil, kgo.ErrClientClosed
	}
	prod, err := kgo.NewClient(append(c.opts,
		kgo.RecordPartitioner(partitioner{}),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Idempotence needs an extra permission on secured clusters, and one
		// message at a time gains nothing from it.
		kgo.DisableIdempotentWrite(),
		kgo.ProducerLinger(0),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
	)...)
	if err != nil {
		return nil, err
	}
	c.prod = prod
	return prod, nil
}

// learnPartitions makes sure that the producer knows partitions that were added
// to a topic it has used before. By itself it would notice them minutes later,
// and until then send keys to other partitions than new producers do.
func learnPartitions(ctx context.Context, prod *kgo.Client, t kadm.TopicDetail) error {
	unknown := func() bool {
		used, missing := false, false
		for id, p := range t.Partitions {
			leader, _, _ := prod.PartitionLeader(t.Topic, id)
			used = used || leader >= 0
			missing = missing || leader < 0 && p.Leader >= 0
		}
		// A topic it has not used yet is looked up when sending.
		return used && missing
	}
	if !unknown() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for unknown() {
		prod.ForceMetadataRefresh()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

// ErrInternalTopic is returned for a message to a topic that Kafka uses itself.
var ErrInternalTopic = errors.New("internal topic")

// Produce writes one message and waits until Kafka has stored it on every
// in-sync replica. It never creates the topic, and returns
// kerr.UnknownTopicOrPartition for a partition the topic does not have.
func (c *Client) Produce(ctx context.Context, topic string, m Outgoing) (Sent, error) {
	t, err := c.topicDetail(ctx, topic)
	switch {
	case err != nil:
		return Sent{}, err
	case t.IsInternal:
		return Sent{}, ErrInternalTopic
	case m.Partition != nil:
		if _, ok := t.Partitions[*m.Partition]; !ok {
			return Sent{}, kerr.UnknownTopicOrPartition
		}
	}
	prod, err := c.producer()
	if err != nil {
		return Sent{}, err
	}
	if err := learnPartitions(ctx, prod, t); err != nil {
		return Sent{}, err
	}
	res := prod.ProduceSync(ctx, toRecord(ctx, topic, m))
	if err := res.FirstErr(); err != nil {
		return Sent{}, err
	}
	if len(res) == 0 {
		return Sent{}, errors.New("no produce result")
	}
	out := res[0].Record
	return Sent{Partition: out.Partition, Offset: out.Offset, Time: out.Timestamp}, nil
}

func toRecord(ctx context.Context, topic string, m Outgoing) *kgo.Record {
	r := &kgo.Record{Topic: topic, Key: m.Key, Value: m.Value, Context: ctx}
	if m.Partition != nil {
		r.Partition = *m.Partition
		r.Context = context.WithValue(ctx, manualKey{}, true)
	}
	for _, h := range m.Headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: h.Key, Value: h.Value})
	}
	return r
}
