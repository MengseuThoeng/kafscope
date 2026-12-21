package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	fetchWaitMillis        = 100
	maxFetchBytes          = 16 << 20 // per broker and request
	maxPartitionFetchBytes = 1 << 20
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

// fetchRanges reads all ranges, those on different brokers at the same time. It sends plain fetch requests
// instead of using a consumer: those tell how far they read. A consumer stays
// silent when the last offsets hold no message, which is normal after compaction
// and transactions. They also involve no consumer group.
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
	next := map[int32]int64{}
	for _, r := range ranges {
		next[r.partition] = r.start
	}
	for {
		req := kmsg.NewPtrFetchRequest()
		req.MaxWaitMillis = fetchWaitMillis
		req.MinBytes = 1
		req.MaxBytes = maxFetchBytes
		req.IsolationLevel = 1 // leaves out messages of aborted transactions
		t := kmsg.NewFetchRequestTopic()
		t.Topic, t.TopicID = topic, id // which one is sent depends on the version
		pending := map[int32]*fetchRange{}
		for _, r := range ranges {
			if next[r.partition] >= r.end {
				continue
			}
			pending[r.partition] = r
			p := kmsg.NewFetchRequestTopicPartition()
			p.Partition = r.partition
			p.FetchOffset = next[r.partition]
			// A guess of 1 KB per message. Kafka sends at least one batch anyway.
			p.PartitionMaxBytes = int32(min(maxPartitionFetchBytes, max(64<<10, (r.end-p.FetchOffset)<<10)))
			t.Partitions = append(t.Partitions, p)
		}
		if len(pending) == 0 {
			return nil
		}
		req.Topics = append(req.Topics, t)

		resp, err := req.RequestWith(ctx, c.kgo.Broker(int(leader)))
		if err != nil {
			return err
		}
		if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
			return err
		}
		for _, rt := range resp.Topics {
			for i := range rt.Partitions {
				rp := &rt.Partitions[i]
				r := pending[rp.Partition]
				if r == nil {
					continue
				}
				from := next[rp.Partition]
				if errors.Is(kerr.ErrorForCode(rp.ErrorCode), kerr.OffsetOutOfRange) && rp.LogStartOffset > from {
					// Retention or a purge removed these messages a moment ago.
					next[rp.Partition] = rp.LogStartOffset
					continue
				}
				fp, after := kgo.ProcessFetchPartition(kgo.ProcessFetchPartitionOpts{
					Offset: from, Topic: topic, Partition: rp.Partition, IsolationLevel: kgo.ReadCommitted(),
				}, rp, kgo.DefaultDecompressor(), nil)
				if fp.Err != nil {
					return fmt.Errorf("partition %d: %w", rp.Partition, fp.Err)
				}
				for _, rec := range fp.Records {
					if rec.Offset < r.end {
						r.visit(rec)
					}
				}
				next[rp.Partition] = max(from, after)
			}
		}
	}
}
