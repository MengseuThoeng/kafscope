package kafka

import (
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
)

func TestProduce(t *testing.T) {
	cl := setupMessages(t, 0)
	ctx := t.Context()
	three := int32(3)
	sent, err := cl.Produce(ctx, "orders", Outgoing{
		Partition: &three, Key: []byte("k"), Value: []byte(`{"total":9007199254740993}`),
		Headers: []OutHeader{{"source", []byte("kafscope")}, {"empty", nil}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if sent.Partition != 3 || sent.Offset != 0 || time.Since(sent.Time) > time.Minute {
		t.Errorf("sent %+v", sent)
	}
	m, err := cl.Message(ctx, "orders", 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	if string(m.Key.Bytes) != "k" || string(m.Value.Bytes) != `{"total":9007199254740993}` ||
		len(m.Headers) != 2 || string(m.Headers[0].Value.Bytes) != "kafscope" || m.Headers[1].Value.Bytes != nil {
		t.Errorf("read back %+v", m)
	}

	// A key always goes to the same partition, and null stays null.
	first, _ := cl.Produce(ctx, "orders", Outgoing{Key: []byte("user-7")})
	for range 5 {
		again, err := cl.Produce(ctx, "orders", Outgoing{Key: []byte("user-7")})
		if err != nil || again.Partition != first.Partition {
			t.Fatalf("key went to %d, then %d: %v", first.Partition, again.Partition, err)
		}
	}
	m, _ = cl.Message(ctx, "orders", first.Partition, first.Offset)
	if m.Value.Bytes != nil {
		t.Errorf("null value read back as %q", m.Value.Bytes)
	}

	// Without a key, messages spread out.
	used := map[int32]bool{}
	for range 40 {
		s, err := cl.Produce(ctx, "orders", Outgoing{Value: []byte("x")})
		if err != nil {
			t.Fatal(err)
		}
		used[s.Partition] = true
	}
	if len(used) < 3 {
		t.Errorf("40 messages without a key used partitions %v", used)
	}

	start := time.Now()
	if _, err := cl.Produce(ctx, "missing", Outgoing{Value: []byte("x")}); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Errorf("unknown topic: %v", err)
	}
	if exists, _ := cl.TopicExists(ctx, "missing"); exists {
		t.Error("sending created the topic")
	}
	t.Logf("unknown topic failed after %s", time.Since(start))
	nine := int32(9)
	if _, err := cl.Produce(ctx, "orders", Outgoing{Partition: &nine}); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Errorf("missing partition: %v", err)
	}
}
