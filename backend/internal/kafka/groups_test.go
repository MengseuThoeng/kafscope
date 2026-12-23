package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// commit sets offsets of a group without members, by partition of "orders".
func commit(t *testing.T, cl *Client, group string, offsets map[int32]int64) {
	t.Helper()
	os := kadm.Offsets{}
	for p, at := range offsets {
		os.Add(kadm.Offset{Topic: "orders", Partition: p, At: at, LeaderEpoch: -1})
	}
	if err := cl.adm.CommitAllOffsets(t.Context(), group, os); err != nil {
		t.Fatal(err)
	}
}

// join starts a consumer in group and waits until it has read every message
// in partitions 0 to 2 of "orders", which hold 5, 4 and 3 after setupMessages(12).
func join(t *testing.T, cl *Client, group string) {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(cl.kgo.OptValue(kgo.SeedBrokers).([]string)...),
		kgo.ConsumerGroup(group), kgo.ConsumeTopics("orders"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for read := 0; read < 12; {
		f := c.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatal("the consumer did not read everything")
		}
		read += f.NumRecords()
	}
	if err := c.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatal(err)
	}
}

func lagOf(g Group) map[int32]int64 {
	out := map[int32]int64{}
	for _, o := range g.Offsets {
		if o.Lag != nil {
			out[o.Partition] = *o.Lag
		}
	}
	return out
}

func TestGroups(t *testing.T) {
	cl := setupMessages(t, 12)
	commit(t, cl, "billing", map[int32]int64{0: 2, 1: 4})
	join(t, cl, "shipping")

	groups, err := cl.Groups(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 2 || groups[0].Name != "billing" || groups[1].Name != "shipping" {
		t.Fatalf("got %+v", groups)
	}
	billing, shipping := groups[0], groups[1]
	if !billing.Empty() || len(billing.Members) != 0 {
		t.Errorf("billing is %s with %d members", billing.State, len(billing.Members))
	}
	// A group without members counts every partition of its topics.
	if got := lagOf(billing); got[0] != 3 || got[1] != 0 || got[2] != 3 || got[3] != 0 {
		t.Errorf("billing lag %v", got)
	}
	if total, known := billing.Lag(); total != 6 || !known {
		t.Errorf("billing total %d, %v", total, known)
	}
	if shipping.State != "Stable" || len(shipping.Members) != 1 || shipping.Coordinator < 0 {
		t.Errorf("shipping is %s with %d members, coordinator %d", shipping.State, len(shipping.Members), shipping.Coordinator)
	}
	m := shipping.Members[0]
	if len(m.Assigned) != 1 || m.Assigned[0].Topic != "orders" || len(m.Assigned[0].Partitions) != 4 {
		t.Errorf("assigned %+v", m.Assigned)
	}
	for _, o := range shipping.Offsets {
		if o.Member != m.ID {
			t.Errorf("partition %d read by %q", o.Partition, o.Member)
		}
	}
	if total, _ := shipping.Lag(); total != 0 {
		t.Errorf("shipping lag %d", total)
	}

	if _, err := cl.Group(t.Context(), "nobody"); !errors.Is(err, kerr.GroupIDNotFound) {
		t.Errorf("unknown group: %v", err)
	}
	if g, err := cl.Group(t.Context(), "billing"); err != nil || g.Name != "billing" {
		t.Errorf("got %+v, %v", g, err)
	}
}

func TestPlanReset(t *testing.T) {
	cl := setupMessages(t, 12)
	commit(t, cl, "billing", map[int32]int64{0: 2, 1: 4})
	p := func(n int32) *int32 { return &n }
	newOffsets := func(r Reset) map[int32]int64 {
		t.Helper()
		changes, err := cl.PlanReset(t.Context(), "billing", r)
		if err != nil {
			t.Fatal(err)
		}
		out := map[int32]int64{}
		for _, c := range changes {
			out[c.Partition] = c.New
		}
		return out
	}
	equal := func(name string, got, want map[int32]int64) {
		t.Helper()
		if len(got) != len(want) {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s: got %v, want %v", name, got, want)
			}
		}
	}
	equal("earliest", newOffsets(Reset{To: ResetEarliest}), map[int32]int64{0: 0, 1: 0, 2: 0, 3: 0})
	equal("latest", newOffsets(Reset{To: ResetLatest}), map[int32]int64{0: 5, 1: 4, 2: 3, 3: 0})
	equal("offset", newOffsets(Reset{To: ResetOffset, Offset: 4}), map[int32]int64{0: 4, 1: 4, 2: 3, 3: 0})
	equal("one partition", newOffsets(Reset{Topic: "orders", Partition: p(0), To: ResetOffset, Offset: 1}), map[int32]int64{0: 1})
	// Only partitions with an offset can move.
	equal("shift", newOffsets(Reset{To: ResetShift, Shift: -3}), map[int32]int64{0: 0, 1: 1})
	// Partition 0 holds messages 0, 3, 6, 7 and 10, one second apart.
	equal("time", newOffsets(Reset{Topic: "orders", Partition: p(0), To: ResetTime, Time: epoch.Add(5 * time.Second)}), map[int32]int64{0: 2})
	equal("future", newOffsets(Reset{Topic: "orders", Partition: p(0), To: ResetTime, Time: epoch.Add(time.Hour)}), map[int32]int64{0: 5})

	changes, _ := cl.PlanReset(t.Context(), "billing", Reset{Topic: "orders", Partition: p(0), To: ResetOffset, Offset: 99})
	if c := changes[0]; !c.Clamped || c.New != 5 || *c.Current != 2 {
		t.Errorf("got %+v", c)
	}
	if _, err := cl.PlanReset(t.Context(), "billing", Reset{Topic: "orders", Partition: p(9), To: ResetLatest}); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Errorf("missing partition: %v", err)
	}
	if _, err := cl.PlanReset(t.Context(), "billing", Reset{Topic: "nope", To: ResetLatest}); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Errorf("missing topic: %v", err)
	}
	if _, err := cl.PlanReset(t.Context(), "new", Reset{To: ResetLatest}); !errors.Is(err, ErrNoOffsets) {
		t.Errorf("no offsets: %v", err)
	}

	// Apply it.
	changes, _ = cl.PlanReset(t.Context(), "billing", Reset{To: ResetEarliest})
	if err := cl.CommitOffsets(t.Context(), "billing", changes); err != nil {
		t.Fatal(err)
	}
	g, _ := cl.Group(t.Context(), "billing")
	if got := lagOf(g); got[0] != 5 || got[1] != 4 || got[2] != 3 {
		t.Errorf("lag after reset %v", got)
	}
}

func TestActiveGroupsRefuseChanges(t *testing.T) {
	cl := setupMessages(t, 12)
	join(t, cl, "shipping")
	changes, err := cl.PlanReset(t.Context(), "shipping", Reset{To: ResetEarliest})
	if err != nil {
		t.Fatal(err)
	}
	if err := cl.CommitOffsets(t.Context(), "shipping", changes); err == nil {
		t.Error("a reset of an active group worked")
	}
	if err := cl.DeleteGroup(t.Context(), "shipping"); !errors.Is(err, kerr.NonEmptyGroup) {
		t.Errorf("delete of an active group: %v", err)
	}

	commit(t, cl, "billing", map[int32]int64{0: 1})
	if err := cl.DeleteGroup(t.Context(), "billing"); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Group(t.Context(), "billing"); !errors.Is(err, kerr.GroupIDNotFound) {
		t.Errorf("deleted group: %v", err)
	}
}
