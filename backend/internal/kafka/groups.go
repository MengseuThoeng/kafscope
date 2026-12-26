package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// Group is a consumer or share group with its members and how far behind it is.
type Group struct {
	Name string
	// State is Stable, Empty, PreparingRebalance, CompletingRebalance or Dead
	// for classic groups, and Stable, Empty, Assigning, Reconciling or Dead for
	// groups that use the newer consumer protocol (KIP-848).
	State string
	// Type is "classic", "consumer" or "share", or empty if the cluster did not say.
	Type string
	// ProtocolType is "consumer" for consumers and "connect" for Kafka Connect.
	ProtocolType string
	Assignor     string
	// Coordinator is the broker that manages the group, or -1 if unknown.
	Coordinator int32
	Members     []Member
	// Offsets are sorted by topic and partition.
	Offsets []GroupOffset
	// Err is set if the group could not be read. The fields above it may still
	// be set.
	Err error
}

type Member struct {
	ID         string
	InstanceID string
	ClientID   string
	Host       string
	// Assigned is sorted by topic.
	Assigned []TopicPartitions
}

type TopicPartitions struct {
	Topic      string
	Partitions []int32
}

// GroupOffset is where a group is in one partition.
type GroupOffset struct {
	Topic     string
	Partition int32
	// Committed is nil if the group has not committed an offset here yet. For a
	// share group it is the start: every message before it is done. Kafka moves it
	// late, so some after it can be done too, and only Lag is exact.
	Committed *int64
	// End is the offset the next message gets, or nil if unknown.
	End *int64
	// Lag is the number of messages the group has yet to read, or nil if
	// unknown. In a share group it leaves out those after the start that are done.
	Lag *int64
	// Member is the ID of the member that reads the partition, or empty. It is
	// always empty for share groups, where several can read it.
	Member string
}

// Lag adds up the known lag. known is false if some partition is unknown.
func (g Group) Lag() (total int64, known bool) {
	known = g.Err == nil
	for _, o := range g.Offsets {
		if o.Lag == nil {
			known = false
		} else {
			total += *o.Lag
		}
	}
	return total, known
}

// Empty is true when no member is in the group, which Kafka requires before
// its offsets can change.
func (g Group) Empty() bool { return g.State == "Empty" }

// Groups reads all consumer and share groups, or only the ones named, sorted by
// name. Streams groups are left out.
func (c *Client) Groups(ctx context.Context, names ...string) ([]Group, error) {
	listed, err := c.adm.ListGroups(ctx)
	if se, ok := errors.AsType[*kadm.ShardErrors](err); err != nil && (!ok || se.AllFailed) {
		return nil, err
	}
	if len(names) == 0 {
		for _, g := range listed {
			if g.GroupType == "" || g.GroupType == "classic" || g.GroupType == "consumer" || g.GroupType == typeShare {
				names = append(names, g.Group)
			}
		}
	}
	if len(names) == 0 {
		return []Group{}, nil
	}
	var shared, consumers []string
	for _, name := range names {
		if listed[name].GroupType == typeShare {
			shared = append(shared, name)
		} else {
			consumers = append(consumers, name)
		}
	}
	groups := make([]Group, 0, len(names))
	// Without names, kadm would read all groups.
	if len(consumers) > 0 {
		lags, err := c.adm.Lag(ctx, consumers...)
		if err != nil {
			return nil, err
		}
		for _, l := range lags {
			groups = append(groups, toGroup(l, listed[l.Group].GroupType))
		}
	}
	if len(shared) > 0 {
		more, err := c.shareGroups(ctx, shared)
		if err != nil {
			return nil, err
		}
		groups = append(groups, more...)
	}
	slices.SortFunc(groups, func(a, b Group) int { return cmp.Compare(a.Name, b.Name) })
	return groups, nil
}

// Group reads one group. It returns kerr.GroupIDNotFound if there is none.
func (c *Client) Group(ctx context.Context, name string) (Group, error) {
	groups, err := c.Groups(ctx, name)
	if err != nil {
		return Group{}, err
	}
	g := groups[0]
	if errors.Is(g.Err, kerr.GroupIDNotFound) || g.State == "Dead" && len(g.Members) == 0 && len(g.Offsets) == 0 {
		return Group{}, kerr.GroupIDNotFound
	}
	return g, nil
}

func toGroup(l kadm.DescribedGroupLag, kind string) Group {
	g := Group{
		Name: l.Group, State: l.State, Type: kind, ProtocolType: l.ProtocolType, Assignor: l.Protocol,
		Coordinator: l.Coordinator.NodeID, Err: l.Error(), Members: []Member{}, Offsets: []GroupOffset{},
	}
	if l.Coordinator.Host == "" {
		g.Coordinator = -1
	}
	for _, m := range l.Members {
		member := Member{ID: m.MemberID, ClientID: m.ClientID, Host: m.ClientHost, Assigned: []TopicPartitions{}}
		if m.InstanceID != nil {
			member.InstanceID = *m.InstanceID
		}
		if a, ok := m.Assigned.AsConsumer(); ok {
			for _, t := range a.Topics {
				member.Assigned = append(member.Assigned, TopicPartitions{t.Topic, slices.Sorted(slices.Values(t.Partitions))})
			}
		}
		slices.SortFunc(member.Assigned, func(a, b TopicPartitions) int { return cmp.Compare(a.Topic, b.Topic) })
		g.Members = append(g.Members, member)
	}
	for _, p := range l.Lag.Sorted() {
		o := GroupOffset{Topic: p.Topic, Partition: p.Partition}
		if p.Commit.At >= 0 {
			o.Committed = &p.Commit.At
		}
		if p.End.Err == nil && p.End.Offset >= 0 {
			o.End = &p.End.Offset
		}
		if p.Err == nil && p.Lag >= 0 {
			o.Lag = &p.Lag
		}
		if p.Member != nil {
			o.Member = p.Member.MemberID
		}
		g.Offsets = append(g.Offsets, o)
	}
	return g
}

// ResetTo says where a reset moves the offsets.
type ResetTo string

const (
	ResetEarliest ResetTo = "earliest"
	ResetLatest   ResetTo = "latest"
	ResetOffset   ResetTo = "offset"
	ResetTime     ResetTo = "time"
	ResetShift    ResetTo = "shift"
)

type Reset struct {
	// Topic is empty for all topics the group has offsets in.
	Topic string
	// Partition is nil for all partitions. It needs a Topic.
	Partition *int32
	To        ResetTo
	// Offset is used with ResetOffset, Time with ResetTime, and Shift, which
	// may be negative, with ResetShift.
	Offset int64
	Time   time.Time
	Shift  int64
}

// OffsetChange is a planned new offset for one partition.
type OffsetChange struct {
	Topic     string
	Partition int32
	// Current is nil if the group has no offset here yet.
	Current *int64
	New     int64
	// Clamped is true if the asked offset was outside the partition and New
	// is its first or next offset instead.
	Clamped bool
}

// ErrNoOffsets is returned for a reset of all topics when the group has no
// offsets yet.
var ErrNoOffsets = errors.New("the group has no offsets")

// OfflinePartitionError says which partition has no leader to ask.
type OfflinePartitionError struct {
	Topic     string
	Partition int32
	Err       error
}

func (e *OfflinePartitionError) Error() string {
	return fmt.Sprintf("%s partition %d: %v", e.Topic, e.Partition, e.Err)
}
func (e *OfflinePartitionError) Unwrap() error { return e.Err }

// PlanReset works out new offsets without changing anything. They always lie
// between the first offset of a partition and the next one. A shift leaves out
// partitions without a committed offset, because there is nothing to move.
func (c *Client) PlanReset(ctx context.Context, group string, r Reset) ([]OffsetChange, error) {
	committed, err := c.groupOffsets(ctx, group)
	if err != nil {
		return nil, err
	}
	var topics []string
	if r.Topic != "" {
		topics = []string{r.Topic}
	} else {
		for t := range committed {
			topics = append(topics, t)
		}
		if len(topics) == 0 {
			return nil, ErrNoOffsets
		}
		slices.Sort(topics)
	}
	meta, err := c.adm.Metadata(ctx, topics...)
	if err != nil {
		return nil, err
	}
	for _, t := range topics {
		if err := meta.Topics[t].Err; err != nil {
			return nil, err
		}
		if r.Partition != nil {
			if _, ok := meta.Topics[t].Partitions[*r.Partition]; !ok {
				return nil, kerr.UnknownTopicOrPartition
			}
		}
	}

	start, err := c.adm.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	end, err := c.adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	var at kadm.ListedOffsets
	if r.To == ResetTime {
		if at, err = c.adm.ListOffsetsAfterMilli(ctx, r.Time.UnixMilli(), topics...); err != nil {
			return nil, err
		}
	}

	var changes []OffsetChange
	for _, t := range topics {
		for _, p := range meta.Topics[t].Partitions.Sorted() {
			if r.Partition != nil && p.Partition != *r.Partition {
				continue
			}
			first, ok1 := start.Lookup(t, p.Partition)
			next, ok2 := end.Lookup(t, p.Partition)
			if err := cmp.Or(first.Err, next.Err); !ok1 || !ok2 || err != nil {
				return nil, &OfflinePartitionError{t, p.Partition, cmp.Or[error](err, kerr.LeaderNotAvailable)}
			}
			ch := OffsetChange{Topic: t, Partition: p.Partition}
			if o, ok := committed.Lookup(t, p.Partition); ok && o.Err == nil && o.At >= 0 {
				ch.Current = &o.At
			}
			var want int64
			switch r.To {
			case ResetEarliest:
				want = first.Offset
			case ResetLatest:
				want = next.Offset
			case ResetOffset:
				want = r.Offset
			case ResetTime:
				// After the newest message there is no offset for the time.
				want = next.Offset
				if o, ok := at.Lookup(t, p.Partition); ok && o.Err == nil && o.Offset >= 0 {
					want = o.Offset
				}
			case ResetShift:
				if ch.Current == nil {
					continue
				}
				want = *ch.Current + r.Shift
			default:
				return nil, fmt.Errorf("unknown reset %q", r.To)
			}
			ch.New = min(max(want, first.Offset), next.Offset)
			ch.Clamped = ch.New != want
			changes = append(changes, ch)
		}
	}
	return changes, nil
}

// CommitOffsets sets the offsets of a group. Kafka refuses it while the group
// has members.
func (c *Client) CommitOffsets(ctx context.Context, group string, changes []OffsetChange) error {
	offsets := kadm.Offsets{}
	for _, ch := range changes {
		offsets.Add(kadm.Offset{Topic: ch.Topic, Partition: ch.Partition, At: ch.New, LeaderEpoch: -1})
	}
	// Never guess: a commit to a share group's name could create another group.
	share, err := c.isShare(ctx, group)
	if err != nil {
		return err
	}
	if share {
		resp, err := c.adm.AlterShareGroupOffsets(ctx, group, offsets)
		return cmp.Or(err, resp.Error())
	}
	resp, err := c.adm.CommitOffsets(ctx, group, offsets)
	return cmp.Or(err, resp.Error())
}

// DeleteGroup removes a group and its offsets. Kafka refuses it while the
// group has members.
func (c *Client) DeleteGroup(ctx context.Context, group string) error {
	resp, err := c.adm.DeleteGroup(ctx, group)
	return withMessage(cmp.Or(err, resp.Err), resp.ErrMessage)
}
