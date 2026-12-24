package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

var epoch = time.UnixMilli(1_700_000_000_000)

// setupMessages produces n messages to "orders", one per second and spread
// unevenly over 4 partitions. Their value is their number.
func setupMessages(t *testing.T, n int) *Client {
	t.Helper()
	p := NewPool()
	t.Cleanup(p.Close)
	cl, err := p.Get(fake(t, kfake.SeedTopics(4, "orders")))
	if err != nil {
		t.Fatal(err)
	}
	var records []*kgo.Record
	for i := range n {
		records = append(records, &kgo.Record{
			Topic: "orders", Partition: int32(i % 7 % 3), // the last partition stays empty
			Key: fmt.Appendf(nil, "k%d", i%10), Value: fmt.Append(nil, i), Timestamp: epoch.Add(time.Duration(i) * time.Second),
		})
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(cl.kgo.OptValue(kgo.SeedBrokers).([]string)...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := producer.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	return cl
}

// browseAll follows Next until the end and returns all values in order.
func browseAll(t *testing.T, cl *Client, q BrowseQuery) []string {
	t.Helper()
	var values []string
	for range 1000 {
		r, err := cl.Browse(t.Context(), "orders", q)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range r.Messages {
			values = append(values, string(m.Value.Bytes))
		}
		if q.Positions = r.Next; r.Next == nil {
			return values
		}
	}
	t.Fatal("browsing never ends")
	return nil
}

func TestBrowseReadsEverythingOnceInOrder(t *testing.T) {
	cl := setupMessages(t, 500)
	var all []string
	for i := range 500 {
		all = append(all, fmt.Sprint(i))
	}
	reversed := slices.Clone(all)
	slices.Reverse(reversed)
	for _, limit := range []int{7, 100, 1000} {
		if got := browseAll(t, cl, BrowseQuery{From: FromOldest, Limit: limit}); !slices.Equal(got, all) {
			t.Errorf("oldest first, limit %d: got %d messages, %v", limit, len(got), got[:min(20, len(got))])
		}
		if got := browseAll(t, cl, BrowseQuery{From: FromNewest, Limit: limit}); !slices.Equal(got, reversed) {
			t.Errorf("newest first, limit %d: got %d messages, %v", limit, len(got), got[:min(20, len(got))])
		}
	}
}

func TestBrowseStart(t *testing.T) {
	cl := setupMessages(t, 500)
	one := int32(1)
	first := func(q BrowseQuery) Message {
		t.Helper()
		q.Limit = 5
		r, err := cl.Browse(t.Context(), "orders", q)
		if err != nil || len(r.Messages) != 5 || r.Stopped != StopLimit {
			t.Fatalf("got %+v, %v", r, err)
		}
		return r.Messages[0]
	}
	if m := first(BrowseQuery{From: FromTime, Time: epoch.Add(200500 * time.Millisecond)}); string(m.Value.Bytes) != "201" {
		t.Errorf("got %s", m.Value.Bytes)
	}
	if m := first(BrowseQuery{From: FromOffset, Offset: 30, Partition: &one}); m.Partition != 1 || m.Offset != 30 {
		t.Errorf("got %d/%d", m.Partition, m.Offset)
	}
	if m := first(BrowseQuery{Partition: &one}); m.Partition != 1 {
		t.Errorf("got partition %d", m.Partition)
	}
	for name, q := range map[string]BrowseQuery{
		"future time": {From: FromTime, Time: epoch.Add(time.Hour), Limit: 5},
		"high offset": {From: FromOffset, Offset: 1e6, Partition: &one, Limit: 5},
	} {
		if r, err := cl.Browse(t.Context(), "orders", q); err != nil || len(r.Messages) != 0 || r.Stopped != StopEnd {
			t.Errorf("%s: got %+v, %v", name, r, err)
		}
	}
	nine := int32(9)
	if _, err := cl.Browse(t.Context(), "orders", BrowseQuery{Partition: &nine, Limit: 5}); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Errorf("got %v", err)
	}
}

func TestBrowseSearch(t *testing.T) {
	cl := setupMessages(t, 500)
	if got := browseAll(t, cl, BrowseQuery{Search: "K7", Limit: 9}); len(got) != 50 || got[0] != "497" {
		t.Errorf("got %d messages, %v", len(got), got)
	}
	if got := browseAll(t, cl, BrowseQuery{From: FromOldest, Search: "49", Limit: 100}); !slices.Equal(got[:3], []string{"49", "149", "249"}) || len(got) != 15 {
		t.Errorf("got %v", got)
	}
}

func TestBrowseStopsAtTheScanLimit(t *testing.T) {
	cl := setupMessages(t, MaxScan+10_000)
	q := BrowseQuery{From: FromOldest, Search: "59999", Limit: 5}
	r, err := cl.Browse(t.Context(), "orders", q)
	if err != nil {
		t.Fatal(err)
	}
	if r.Stopped != StopScan || r.Scanned != MaxScan || len(r.Messages) != 0 || r.Next == nil {
		t.Fatalf("got %+v", r)
	}
	q.Positions = r.Next
	if r, err = cl.Browse(t.Context(), "orders", q); err != nil || len(r.Messages) != 1 || r.Stopped != StopEnd || r.Scanned != 10_000 {
		t.Errorf("got %+v, %v", r, err)
	}
}

func TestBrowseCancel(t *testing.T) {
	cl := setupMessages(t, 10)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := cl.Browse(ctx, "orders", BrowseQuery{Limit: 5}); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v", err)
	}
}

func TestToData(t *testing.T) {
	if d := toData(nil, 5); d.Bytes != nil || !d.Text {
		t.Errorf("null should stay null, got %+v", d)
	}
	if d := toData([]byte{}, 5); d.Bytes == nil {
		t.Error("empty is not null")
	}
	if d := toData([]byte{0, 0xff}, 5); d.Text || d.Size != 2 {
		t.Errorf("got %+v", d)
	}
	if d := toData([]byte(strings.Repeat("ក", 4)), 5); string(d.Bytes) != "ក" || d.Size != 12 || !d.Text {
		t.Errorf("got %+v", d)
	}
}

func TestBrowseFull(t *testing.T) {
	cl := setupMessages(t, 2000)
	r, err := cl.Browse(t.Context(), "orders", BrowseQuery{From: FromOldest, Limit: 1500, Full: true})
	if err != nil || len(r.Messages) != 1500 || string(r.Messages[1499].Value.Bytes) != "1499" || r.Stopped != StopLimit {
		t.Fatalf("got %d messages, %s, %v", len(r.Messages), r.Stopped, err)
	}

	big := strings.Repeat("x", 900<<10)
	for range 3 {
		produce(t, cl, 3, big)
	}
	three := int32(3)
	r, err = cl.Browse(t.Context(), "orders", BrowseQuery{Partition: &three, Limit: 10, Full: true})
	if err != nil || len(r.Messages) != 3 || len(r.Messages[0].Value.Bytes) != len(big) {
		t.Fatalf("got %d messages, %v", len(r.Messages), err)
	}
	for range 115 {
		produce(t, cl, 3, big)
	}
	if _, err = cl.Browse(t.Context(), "orders", BrowseQuery{Partition: &three, Limit: 1000, Full: true}); !errors.Is(err, ErrTooLarge) {
		t.Errorf("got %v", err)
	}
	// The limit is for what is kept, not for what is searched.
	if _, err = cl.Browse(t.Context(), "orders", BrowseQuery{Search: "nothing", Limit: 1000, Full: true}); err != nil {
		t.Errorf("got %v", err)
	}
}
