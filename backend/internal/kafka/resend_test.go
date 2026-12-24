package kafka

import (
	"errors"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func headers(pairs ...string) []kgo.RecordHeader {
	var out []kgo.RecordHeader
	for i := 0; i < len(pairs); i += 2 {
		out = append(out, kgo.RecordHeader{Key: pairs[i], Value: []byte(pairs[i+1])})
	}
	return out
}

func TestToFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		in   []kgo.RecordHeader
		want string
	}{
		"nothing":      {headers("source", "web"), ""},
		"only retries": {headers("retry_topic-attempts", "\x00\x00\x00\x02"), ""},
		"spring": {headers("kafka_dlt-original-topic", "orders", "kafka_dlt-original-partition", "\x00\x00\x00\x03",
			"kafka_dlt-original-offset", "\x00\x00\x00\x00\x00\x00\x01\x00", "kafka_dlt-exception-fqcn", "ListenerExecutionFailedException",
			"kafka_dlt-exception-cause-fqcn", "java.io.IOException", "kafka_dlt-exception-message", "no disk",
			"kafka_dlt-original-consumer-group", "billing"), "orders 3 256 no disk|java.io.IOException|billing"},
		"connect": {headers("__connect.errors.topic", "orders", "__connect.errors.partition", "3", "__connect.errors.offset", "12345678",
			"__connect.errors.exception.class.name", "DataException", "__connect.errors.exception.message", "bad", "__connect.errors.connector.name", "sink"),
			"orders 3 12345678 bad|DataException|sink"},
		"streams":  {headers("__streams.errors.topic", "a", "__streams.errors.exception", "E", "__streams.errors.message", "m"), "a - - m|E|"},
		"smallrye": {headers("dead-letter-topic", "a", "dead-letter-reason", "r", "dead-letter-exception-class-name", "E", "dead-letter-cause-class-name", "C"), "a - - r|C|"},
		"cloud":    {headers("x-original-topic", "a", "x-exception-message", "m"), "a - - m||"},
		"failed twice": {headers("kafka_dlt-original-topic", "a", "kafka_dlt-exception-message", "one",
			"kafka_dlt-original-topic", "a-retry", "kafka_dlt-exception-message", "two"), "a - - two||"},
		"strange numbers": {headers("x-original-topic", "a", "x-original-partition", "\xff\xff\xff\xff", "x-original-offset", "abc"), "a - - ||"},
		"binary text":     {headers("x-original-topic", "a\xff"), "a\uFFFD - - ||"},
	} {
		got := ""
		if f := toFailure(tc.in); f != nil {
			p, o := "-", "-"
			if f.Partition != nil {
				p = fmt.Sprint(*f.Partition)
			}
			if f.Offset != nil {
				o = fmt.Sprint(*f.Offset)
			}
			got = fmt.Sprintf("%s %s %s %s|%s|%s", f.Topic, p, o, f.Error, f.Exception, f.Consumer)
		}
		if got != tc.want {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}

func TestReadAt(t *testing.T) {
	cl := setupMessages(t, 1000)
	ctx := t.Context()
	// Next to each other, far apart, twice, past the end and in no partition.
	at := []Position{{0, 400}, {0, 1}, {0, 2}, {0, 1}, {1, 0}, {0, 99999}, {3, 0}, {9, 0}, {0, -1}}
	got, err := cl.ReadAt(ctx, "orders", at)
	if err != nil {
		t.Fatal(err)
	}
	var values string
	for _, m := range got {
		values += string(m.Value) + " "
	}
	if values != "1 3 6 934 " {
		t.Errorf("got %q", values)
	}
	for i, m := range got {
		if i > 0 && m.Time.Before(got[i-1].Time) {
			t.Error("not sorted by time")
		}
		one, err := cl.Message(ctx, "orders", m.Position.Partition, m.Offset)
		if err != nil || string(one.Value.Bytes) != string(m.Value) || string(one.Key.Bytes) != string(m.Key) {
			t.Errorf("%v: got %q, want %+v, %v", m.Position, m.Value, one, err)
		}
	}

	// 60 messages of 900 KB are too much to hold.
	targets, _, err := cl.Targets(ctx, []string{"orders"})
	if err != nil {
		t.Fatal(err)
	}
	three := int32(3)
	var big []Directed
	at = nil
	for i := range 60 {
		big = append(big, Directed{targets["orders"], Outgoing{Partition: &three, Value: make([]byte, 900_000)}})
		at = append(at, Position{3, int64(i)})
	}
	if _, err := cl.ProduceAll(ctx, big); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.ReadAt(ctx, "orders", at); !errors.Is(err, ErrTooLarge) {
		t.Errorf("54 MB: %v", err)
	}
}

func TestProduceAllKeepsTheOrder(t *testing.T) {
	cl := setupMessages(t, 0)
	ctx := t.Context()
	targets, failed, err := cl.Targets(ctx, []string{"orders", "gone"})
	if err != nil || failed["gone"] == nil || !targets["orders"].HasPartition(3) || targets["orders"].HasPartition(4) {
		t.Fatalf("got %v, %v, %v", targets, failed, err)
	}
	var all []Directed
	for i := range 500 {
		all = append(all, Directed{targets["orders"], Outgoing{Key: []byte("same"), Value: fmt.Append(nil, i)}})
	}
	// One that is too large fails alone.
	all[250].Value = make([]byte, 3<<20)
	errs, err := cl.ProduceAll(ctx, all)
	if err != nil {
		t.Fatal(err)
	}
	for i, err := range errs {
		if (err != nil) != (i == 250) {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	values := browseAll(t, cl, BrowseQuery{From: FromOldest, Limit: 1000})
	last := -1
	for _, v := range values {
		var n int
		_, _ = fmt.Sscan(v, &n)
		if n <= last {
			t.Fatalf("%d came after %d", n, last)
		}
		last = n
	}
	if len(values) != 499 {
		t.Errorf("read back %d", len(values))
	}
}
