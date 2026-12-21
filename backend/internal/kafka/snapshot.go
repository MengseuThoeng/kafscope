package kafka

import (
	"cmp"
	"context"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// extrasTimeout limits the requests that a snapshot can do without.
const extrasTimeout = 5 * time.Second

// Snapshot is the state of a whole cluster at one moment.
type Snapshot struct {
	ClusterID string
	// Controller is the node ID of the active controller, or -1 if unknown. In
	// KRaft clusters it can be a node that is not a broker.
	Controller int32
	Brokers    []Broker
	// Topics leaves out internal topics such as __consumer_offsets, which
	// InternalTopics counts. Partitions includes both.
	Topics         int
	InternalTopics int
	Partitions     int
	// Problems are the partitions that lack a leader or an in-sync replica,
	// those without a leader first.
	Problems []PartitionProblem
	// TopicList has all topics, internal ones too, sorted by name.
	TopicList []Topic
}

type Broker struct {
	ID int32
	// Online is false for a broker that should hold replicas but is not part of
	// the cluster right now. Its address is unknown then.
	Online bool
	Host   string
	Port   int32
	Rack   string
	// Version is a guess such as "v4.1", or empty if unknown.
	Version  string
	Leaders  int
	Replicas int
	// OutOfSync counts the replicas on this broker that are behind.
	OutOfSync int
	// Size is the bytes on disk, or nil if the broker did not tell.
	Size *int64
}

// Addr is host:port, or empty for an offline broker.
func (b Broker) Addr() string {
	if !b.Online {
		return ""
	}
	return net.JoinHostPort(b.Host, strconv.Itoa(int(b.Port)))
}

type PartitionProblem struct {
	Topic     string
	Partition int32
	// Leader is -1 when the partition is offline.
	Leader   int32
	Replicas []int32
	InSync   []int32
}

func (p PartitionProblem) Offline() bool { return p.Leader < 0 }

// Snapshot reads the cluster state. Only the metadata is required: versions,
// disk sizes and the controller stay unknown if the cluster won't tell.
func (c *Client) Snapshot(ctx context.Context) (Snapshot, error) {
	var (
		wg       sync.WaitGroup
		meta     kadm.Metadata
		metaErr  error
		versions kadm.BrokersApiVersions
		dirs     kadm.DescribedAllLogDirs
		leader   int32
	)
	extras, cancel := context.WithTimeout(ctx, extrasTimeout)
	defer cancel()
	wg.Go(func() {
		if meta, metaErr = c.adm.Metadata(ctx); metaErr != nil {
			cancel()
		}
	})
	wg.Go(func() { versions, _ = c.adm.ApiVersions(extras) })
	wg.Go(func() { dirs, _ = c.adm.DescribeAllLogDirs(extras, nil) })
	wg.Go(func() { leader = c.quorumLeader(extras) })
	wg.Wait()
	if metaErr != nil {
		return Snapshot{}, metaErr
	}

	s := summarize(meta)
	s.Controller = leader
	if leader < 0 && !supportsQuorum(versions) {
		// A ZooKeeper cluster. In KRaft clusters this field is a random broker.
		s.Controller = meta.Controller
	}
	for i := range s.Brokers {
		b := &s.Brokers[i]
		if v, ok := versions[b.ID]; ok && v.Err == nil {
			b.Version = cleanVersion(v.VersionGuess())
		}
		b.Size = diskSize(dirs[b.ID])
	}
	sizes := partitionSizes(dirs)
	for i := range s.TopicList {
		s.TopicList[i].Size = sum(sizes[s.TopicList[i].Name])
	}
	return s, nil
}

// quorumLeader returns the active KRaft controller, or -1.
func (c *Client) quorumLeader(ctx context.Context) int32 {
	req := kmsg.NewPtrDescribeQuorumRequest()
	topic := kmsg.NewDescribeQuorumRequestTopic()
	topic.Topic = "__cluster_metadata"
	topic.Partitions = append(topic.Partitions, kmsg.NewDescribeQuorumRequestTopicPartition())
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(ctx, c.kgo)
	if err != nil || kerr.ErrorForCode(resp.ErrorCode) != nil {
		return -1
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if kerr.ErrorForCode(p.ErrorCode) == nil {
				return p.LeaderID
			}
		}
	}
	return -1
}

// supportsQuorum is true if any broker runs in KRaft mode, and also when no
// broker answered, because then nothing is known.
func supportsQuorum(versions kadm.BrokersApiVersions) bool {
	key := kmsg.NewPtrDescribeQuorumRequest().Key()
	answered := false
	for _, v := range versions {
		if v.Err != nil {
			continue
		}
		answered = true
		if _, ok := v.KeyMaxVersion(key); ok {
			return true
		}
	}
	return !answered
}

// cleanVersion shortens a guess such as "at least v4.1" to "v4.1+".
func cleanVersion(guess string) string {
	guess, atLeast := strings.CutPrefix(guess, "at least ")
	if !strings.HasPrefix(guess, "v") {
		return ""
	}
	if atLeast {
		return guess + "+"
	}
	return guess
}

func diskSize(dirs kadm.DescribedLogDirs) *int64 {
	var size int64
	readable := false
	for _, d := range dirs {
		if d.Err == nil {
			readable = true
			size += d.Size()
		}
	}
	if !readable {
		return nil
	}
	return &size
}

func summarize(meta kadm.Metadata) Snapshot {
	s := Snapshot{ClusterID: meta.Cluster, Controller: -1}
	brokers := map[int32]*Broker{}
	for _, b := range meta.Brokers {
		rack := ""
		if b.Rack != nil {
			rack = *b.Rack
		}
		brokers[b.NodeID] = &Broker{ID: b.NodeID, Online: true, Host: b.Host, Port: b.Port, Rack: rack}
	}
	// A broker that is down is missing above, but partitions still name it.
	broker := func(id int32) *Broker {
		if brokers[id] == nil {
			brokers[id] = &Broker{ID: id}
		}
		return brokers[id]
	}

	online := map[int32]bool{}
	for id := range brokers {
		online[id] = true
	}
	for _, t := range meta.Topics {
		topic := Topic{Name: t.Topic, Internal: t.IsInternal, Partitions: len(t.Partitions)}
		if t.IsInternal {
			s.InternalTopics++
		} else {
			s.Topics++
		}
		for _, p := range t.Partitions {
			s.Partitions++
			inSync := onlineOnly(p.ISR, online)
			topic.Replication = max(topic.Replication, len(p.Replicas))
			if p.Leader < 0 {
				topic.Offline++
			} else if len(inSync) < len(p.Replicas) {
				topic.UnderReplicated++
			}
			if p.Leader >= 0 {
				broker(p.Leader).Leaders++
			}
			for _, id := range p.Replicas {
				b := broker(id)
				b.Replicas++
				if !slices.Contains(inSync, id) {
					b.OutOfSync++
				}
			}
			if p.Leader < 0 || len(inSync) < len(p.Replicas) {
				s.Problems = append(s.Problems, PartitionProblem{
					Topic: p.Topic, Partition: p.Partition, Leader: p.Leader, Replicas: p.Replicas, InSync: inSync,
				})
			}
		}
		s.TopicList = append(s.TopicList, topic)
	}
	slices.SortFunc(s.TopicList, func(a, b Topic) int { return cmp.Compare(a.Name, b.Name) })

	slices.SortFunc(s.Problems, func(a, b PartitionProblem) int {
		if a.Offline() != b.Offline() {
			if a.Offline() {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})
	for _, id := range slices.Sorted(maps.Keys(brokers)) {
		s.Brokers = append(s.Brokers, *brokers[id])
	}
	return s
}
