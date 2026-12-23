package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	fetchWaitMillis        = 100
	maxFetchBytes          = 16 << 20 // per broker and request
	maxPartitionFetchBytes = 1 << 20
	// fetchTimeout is how long a broker may take to answer, on top of the wait.
	fetchTimeout = 10 * time.Second
)

// fetchRange is a part of a partition to read, from start up to but not
// including end.
type fetchRange struct {
	partition  int32
	leader     int32
	start, end int64
	// visit gets the messages in order. It must copy what it keeps, because a
	// record holds its whole batch in memory.
	visit func(*kgo.Record)
}

// fetchRanges reads all ranges, those on different brokers at the same time.
// It sends plain fetch requests instead of using a consumer: those tell how far
// they read. A consumer stays silent when the last offsets hold no message,
// which is normal after compaction and transactions. They also involve no
// consumer group.
func (c *Client) fetchRanges(ctx context.Context, topic string, id kadm.TopicID, ranges []*fetchRange) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	byLeader := map[int32][]*fetchRange{}
	for _, r := range ranges {
		byLeader[r.leader] = append(byLeader[r.leader], r)
	}
	var (
		wg   sync.WaitGroup
		once sync.Once
		err  error
	)
	for leader, rs := range byLeader {
		wg.Go(func() {
			if e := c.fetchFrom(ctx, leader, topic, id, rs); e != nil {
				once.Do(func() { err = e })
				cancel()
			}
		})
	}
	wg.Wait()
	return err
}

// fetchFrom reads ranges that all have the same leader.
func (c *Client) fetchFrom(ctx context.Context, leader int32, topic string, id kadm.TopicID, ranges []*fetchRange) error {
	positions := map[int32]int64{}
	for _, r := range ranges {
		positions[r.partition] = r.start
	}
	for {
		want := map[int32]int64{}
		for _, r := range ranges {
			if positions[r.partition] < r.end {
				want[r.partition] = positions[r.partition]
			}
		}
		if len(want) == 0 {
			return nil
		}
		f, err := c.fetchOnce(ctx, leader, topic, id, want, fetchWaitMillis, func(p int32) int64 {
			for _, r := range ranges {
				if r.partition == p {
					return r.end - positions[p]
				}
			}
			return 1
		})
		if err != nil {
			return err
		}
		for _, r := range ranges {
			if pf, ok := f[r.partition]; ok {
				if pf.err != nil {
					return fmt.Errorf("partition %d: %w", r.partition, pf.err)
				}
				for _, rec := range pf.records {
					if rec.Offset < r.end {
						r.visit(rec)
					}
				}
				positions[r.partition] = pf.next
			}
		}
	}
}

// partitionFetch is what one fetch request returned for a partition.
type partitionFetch struct {
	records []*kgo.Record
	// next is the offset to ask for next time.
	next int64
	// end is the offset that the next message will get.
	end int64
	err error
}

// fetchOnce sends one fetch request for the partitions in positions, which
// all must have this leader. Kafka waits up to waitMillis for new messages.
// expect guesses how many messages are wanted from a partition, to size the
// request.
func (c *Client) fetchOnce(ctx context.Context, leader int32, topic string, id kadm.TopicID, positions map[int32]int64, waitMillis int32, expect func(int32) int64) (map[int32]partitionFetch, error) {
	req := kmsg.NewPtrFetchRequest()
	req.MaxWaitMillis = waitMillis
	req.MinBytes = 1
	req.MaxBytes = maxFetchBytes
	req.IsolationLevel = 1 // leaves out messages of aborted transactions
	t := kmsg.NewFetchRequestTopic()
	t.Topic, t.TopicID = topic, id // which one is sent depends on the version
	for partition, offset := range positions {
		p := kmsg.NewFetchRequestTopicPartition()
		p.Partition = partition
		p.FetchOffset = offset
		// A guess of 1 KB per message. Kafka sends at least one batch anyway.
		p.PartitionMaxBytes = int32(min(maxPartitionFetchBytes, max(64<<10, expect(partition)<<10)))
		t.Partitions = append(t.Partitions, p)
	}
	req.Topics = append(req.Topics, t)

	// Cancelling a request that Kafka is still holding closes the connection,
	// and with it the requests of others that share it. So a sent request may
	// finish, which takes at most waitMillis, and only then the caller stops.
	reqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(waitMillis)*time.Millisecond+fetchTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp, err := req.RequestWith(reqCtx, c.kgo.Broker(int(leader)))
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return nil, err
	}
	out := map[int32]partitionFetch{}
	for _, rt := range resp.Topics {
		for i := range rt.Partitions {
			rp := &rt.Partitions[i]
			from, ok := positions[rp.Partition]
			if !ok {
				continue
			}
			pErr := kerr.ErrorForCode(rp.ErrorCode)
			if errors.Is(pErr, kerr.OffsetOutOfRange) && rp.LogStartOffset > from {
				// Retention or a purge removed these messages a moment ago.
				out[rp.Partition] = partitionFetch{next: rp.LogStartOffset, end: rp.HighWatermark}
				continue
			}
			fp, after := kgo.ProcessFetchPartition(kgo.ProcessFetchPartitionOpts{
				Offset: from, Topic: topic, Partition: rp.Partition, IsolationLevel: kgo.ReadCommitted(),
			}, rp, kgo.DefaultDecompressor(), nil)
			out[rp.Partition] = partitionFetch{records: fp.Records, next: max(from, after), end: fp.LastStableOffset, err: fp.Err}
		}
	}
	return out, nil
}
