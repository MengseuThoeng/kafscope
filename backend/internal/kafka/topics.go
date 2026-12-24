package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// Topic is one topic in a cluster snapshot.
type Topic struct {
	Name       string
	Internal   bool
	Partitions int
	// Replication is the number of copies of each partition.
	Replication int
	// Offline partitions have no leader. UnderReplicated counts the others that
	// lack an in-sync replica.
	Offline         int
	UnderReplicated int
	// Size is the bytes on disk over all copies, or nil if unknown.
	Size *int64
}

// TopicDetails is a topic with its partitions, sorted by number.
type TopicDetails struct {
	Topic
	PartitionList []Partition
}

type Partition struct {
	ID int32
	// Leader is -1 when the partition is offline.
	Leader   int32
	Replicas []int32
	InSync   []int32
	// Start is the oldest offset, End the one the next message gets. Both are
	// nil if unknown.
	Start *int64
	End   *int64
	// Size is the bytes on disk over all copies, or nil if unknown.
	Size *int64
}

// NewTopic describes a topic to create. Partitions and Replication may be -1 to
// use the default of the cluster.
type NewTopic struct {
	Name        string
	Partitions  int32
	Replication int16
	Configs     map[string]string
}

// RequestError is an error from Kafka together with its own explanation.
type RequestError struct {
	Err     error
	Message string
}

func (e *RequestError) Error() string { return e.Err.Error() + ": " + e.Message }
func (e *RequestError) Unwrap() error { return e.Err }

func withMessage(err error, message string) error {
	if err == nil || message == "" {
		return err
	}
	return &RequestError{err, message}
}

// TopicExists asks one broker, which may learn about a change a moment later.
func (c *Client) TopicExists(ctx context.Context, name string) (bool, error) {
	meta, err := c.adm.Metadata(ctx, name)
	if err != nil {
		return false, err
	}
	err = meta.Topics[name].Err
	if errors.Is(err, kerr.UnknownTopicOrPartition) {
		return false, nil
	}
	return err == nil, err
}

// Topic reads one topic. Offsets and sizes stay nil if Kafka won't tell.
func (c *Client) Topic(ctx context.Context, name string) (TopicDetails, error) {
	meta, err := c.adm.Metadata(ctx, name)
	if err != nil {
		return TopicDetails{}, err
	}
	t := meta.Topics[name]
	if t.Err != nil {
		return TopicDetails{}, t.Err
	}

	var (
		wg         sync.WaitGroup
		start, end kadm.ListedOffsets
		dirs       kadm.DescribedAllLogDirs
	)
	extras, cancel := context.WithTimeout(ctx, extrasTimeout)
	defer cancel()
	// These return what they have next to an error, so partial data is fine.
	wg.Go(func() { start, _ = c.adm.ListStartOffsets(extras, name) })
	wg.Go(func() { end, _ = c.adm.ListEndOffsets(extras, name) })
	wg.Go(func() {
		topics := kadm.TopicsSet{}
		topics.Add(name, t.Partitions.Numbers()...)
		dirs, _ = c.adm.DescribeAllLogDirs(extras, topics)
	})
	wg.Wait()

	s := summarize(meta)
	d := TopicDetails{Topic: s.TopicList[0]}
	online := map[int32]bool{}
	for _, b := range meta.Brokers {
		online[b.NodeID] = true
	}
	sizes := partitionSizes(dirs)[name]
	for _, p := range t.Partitions {
		d.PartitionList = append(d.PartitionList, Partition{
			ID: p.Partition, Leader: p.Leader, Replicas: p.Replicas, InSync: onlineOnly(p.ISR, online),
			Start: offset(start, name, p.Partition), End: offset(end, name, p.Partition), Size: sizes[p.Partition],
		})
	}
	slices.SortFunc(d.PartitionList, func(a, b Partition) int { return cmp.Compare(a.ID, b.ID) })
	d.Size = sum(sizes)
	return d, nil
}

func offset(offsets kadm.ListedOffsets, topic string, partition int32) *int64 {
	o, ok := offsets.Lookup(topic, partition)
	if !ok || o.Err != nil || o.Offset < 0 {
		return nil
	}
	return &o.Offset
}

// onlineOnly drops brokers that are down. Kafka keeps the last in-sync replica
// on the list even when its broker is gone.
func onlineOnly(ids []int32, online map[int32]bool) []int32 {
	return slices.DeleteFunc(slices.Clone(ids), func(id int32) bool { return !online[id] })
}

// partitionSizes adds up the copies of each partition on all brokers.
func partitionSizes(dirs kadm.DescribedAllLogDirs) map[string]map[int32]*int64 {
	sizes := map[string]map[int32]*int64{}
	dirs.Each(func(d kadm.DescribedLogDir) {
		for topic, partitions := range d.Topics {
			if sizes[topic] == nil {
				sizes[topic] = map[int32]*int64{}
			}
			for id, p := range partitions {
				if sizes[topic][id] == nil {
					sizes[topic][id] = new(int64)
				}
				*sizes[topic][id] += p.Size
			}
		}
	})
	return sizes
}

func sum(sizes map[int32]*int64) *int64 {
	if len(sizes) == 0 {
		return nil
	}
	var total int64
	for _, s := range sizes {
		total += *s
	}
	return &total
}

// TopicConfigs reads all settings of a topic, sorted by name.
func (c *Client) TopicConfigs(ctx context.Context, name string) ([]Config, error) {
	resources, err := c.adm.DescribeTopicConfigs(ctx, name)
	return toConfigs(resources, err)
}

func (c *Client) CreateTopic(ctx context.Context, t NewTopic) error {
	configs := map[string]*string{}
	for k, v := range t.Configs {
		configs[k] = &v
	}
	resp, err := c.adm.CreateTopic(ctx, t.Partitions, t.Replication, configs, t.Name)
	return withMessage(cmp.Or(resp.Err, err), resp.ErrMessage)
}

func (c *Client) DeleteTopic(ctx context.Context, name string) error {
	resp, err := c.adm.DeleteTopic(ctx, name)
	return withMessage(cmp.Or(resp.Err, err), resp.ErrMessage)
}

// SetPartitions raises the number of partitions to total. Kafka can't lower it.
func (c *Client) SetPartitions(ctx context.Context, name string, total int) error {
	resps, err := c.adm.UpdatePartitions(ctx, total, name)
	if err != nil {
		return err
	}
	resp := resps[name]
	return withMessage(resp.Err, resp.ErrMessage)
}

// AlterTopicConfigs changes the settings in set, and returns those in reset to
// the default of the cluster. Other settings stay as they are.
func (c *Client) AlterTopicConfigs(ctx context.Context, name string, set map[string]string, reset []string) error {
	var changes []kadm.AlterConfig
	for k, v := range set {
		changes = append(changes, kadm.AlterConfig{Op: kadm.SetConfig, Name: k, Value: &v})
	}
	for _, k := range reset {
		changes = append(changes, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: k})
	}
	resps, err := c.adm.AlterTopicConfigs(ctx, changes, name)
	if err != nil {
		return err
	}
	for _, r := range resps {
		if r.Err != nil {
			return withMessage(r.Err, r.ErrMessage)
		}
	}
	return nil
}

// PurgeTopic deletes all messages that are in the topic now and returns about
// how many there were. It changes nothing if a partition is offline.
func (c *Client) PurgeTopic(ctx context.Context, name string) (int64, error) {
	start, err := c.adm.ListStartOffsets(ctx, name)
	if err = cmp.Or(err, start.Error()); err != nil {
		return 0, err
	}
	end, err := c.adm.ListEndOffsets(ctx, name)
	if err = cmp.Or(err, end.Error()); err != nil {
		return 0, err
	}

	var removed int64
	end.Each(func(o kadm.ListedOffset) {
		if s, ok := start.Lookup(o.Topic, o.Partition); ok {
			removed += max(0, o.Offset-s.Offset)
		}
	})
	resps, err := c.adm.DeleteRecords(ctx, end.Offsets())
	if err != nil {
		return 0, err
	}
	for _, partitions := range resps {
		for id, p := range partitions {
			if p.Err != nil {
				return 0, fmt.Errorf("partition %d: %w", id, p.Err)
			}
		}
	}
	return removed, nil
}
