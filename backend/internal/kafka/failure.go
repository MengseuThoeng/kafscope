package kafka

import (
	"encoding/binary"
	"slices"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Failure is what the headers of a dead letter say about the message it was.
type Failure struct {
	// Topic is where the message came from, or empty if the headers don't say.
	Topic string
	// Partition and Offset are nil if they are unknown.
	Partition *int32
	Offset    *int64
	// Error is the message of the exception, Exception its class.
	Error     string
	Exception string
	// Consumer is the consumer group or connector that gave up.
	Consumer string
}

type failurePart int

const (
	// failureOther is only removed before a message is sent back.
	failureOther failurePart = iota
	failureTopic
	failurePartition
	failureOffset
	failureError
	failureException
	// failureCause is the exception behind a general one, so it says more.
	failureCause
	failureConsumer
)

const shareLetter = "__dlq.errors."

// failureHeaders are the headers that frameworks add to a dead letter.
var failureHeaders = func() map[string]failurePart {
	all := map[string]failurePart{
		"retry_topic-attempts":           failureOther,
		"retry_topic-backoff-timestamp":  failureOther,
		"retry_topic-original-timestamp": failureOther,
	}
	add := func(prefix string, names map[string]failurePart) {
		for name, part := range names {
			all[prefix+name] = part
		}
	}
	spring := map[string]failurePart{
		"original-topic": failureTopic, "original-partition": failurePartition, "original-offset": failureOffset,
		"original-timestamp": failureOther, "original-timestamp-type": failureOther, "original-consumer-group": failureConsumer,
		"exception-message": failureError, "exception-fqcn": failureException, "exception-cause-fqcn": failureCause,
		"exception-stacktrace":  failureOther,
		"key-exception-message": failureError, "key-exception-fqcn": failureException, "key-exception-stacktrace": failureOther,
	}
	add("kafka_dlt-", spring)
	add("kafka_", spring)
	// Spring Cloud Stream
	add("x-", map[string]failurePart{
		"original-topic": failureTopic, "original-partition": failurePartition, "original-offset": failureOffset,
		"original-timestamp": failureOther, "original-timestamp-type": failureOther,
		"exception-message": failureError, "exception-fqcn": failureException, "exception-stacktrace": failureOther,
	})
	// Kafka Connect
	add("__connect.errors.", map[string]failurePart{
		"topic": failureTopic, "partition": failurePartition, "offset": failureOffset, "connector.name": failureConsumer,
		"task.id": failureOther, "stage": failureOther, "class.name": failureOther,
		"exception.message": failureError, "exception.class.name": failureException, "exception.stacktrace": failureOther,
	})
	// Kafka itself, for share groups
	add(shareLetter, map[string]failurePart{
		"topic": failureTopic, "partition": failurePartition, "offset": failureOffset,
		"group": failureConsumer, "message": failureError, "delivery.count": failureOther,
	})
	// Kafka Streams
	add("__streams.errors.", map[string]failurePart{
		"topic": failureTopic, "partition": failurePartition, "offset": failureOffset,
		"message": failureError, "exception": failureException, "stacktrace": failureOther,
	})
	// SmallRye, which Quarkus uses
	add("dead-letter-", map[string]failurePart{
		"topic": failureTopic, "partition": failurePartition, "offset": failureOffset,
		"reason": failureError, "exception-class-name": failureException,
		"cause": failureOther, "cause-class-name": failureCause,
	})
	return all
}()

// toFailure returns nil if the headers don't belong to a dead letter.
func toFailure(headers []kgo.RecordHeader) *Failure {
	var (
		out   Failure
		found bool
		cause string
	)
	for _, h := range headers {
		part, ok := failureHeaders[h.Key]
		if !ok || part == failureOther || len(h.Value) == 0 {
			continue
		}
		// A message that failed more than once can have a header for each time.
		// It came from the first topic, and the last error is the current one.
		switch part {
		case failureTopic:
			if out.Topic == "" {
				out.Topic = headerText(h.Value)
			}
		case failurePartition:
			if n, ok := headerNumber(h.Value); ok && out.Partition == nil && n <= 1<<31-1 {
				p := int32(n)
				out.Partition = &p
			}
		case failureOffset:
			if n, ok := headerNumber(h.Value); ok && out.Offset == nil {
				out.Offset = &n
			}
		case failureError:
			out.Error = headerText(h.Value)
		case failureException:
			out.Exception = headerText(h.Value)
		case failureCause:
			cause = headerText(h.Value)
		case failureConsumer:
			out.Consumer = headerText(h.Value)
		}
		found = true
	}
	if !found {
		return nil
	}
	if cause != "" {
		out.Exception = cause
	}
	return &out
}

// WithoutContent is true for a dead letter of a share group that only says which
// message failed. Kafka leaves the content out unless the group asks for it.
func (o Outgoing) WithoutContent() bool {
	return o.Key == nil && o.Value == nil &&
		slices.ContainsFunc(o.Headers, func(h OutHeader) bool { return strings.HasPrefix(h.Key, shareLetter) })
}

func headerText(b []byte) string {
	return strings.ToValidUTF8(string(toData(b, previewHeader).Bytes), "\uFFFD")
}

// headerNumber reads a number that is written as text or, by Spring, as the
// bytes of an int or a long.
func headerNumber(b []byte) (int64, bool) {
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		switch len(b) {
		case 4:
			n = int64(int32(binary.BigEndian.Uint32(b)))
		case 8:
			n = int64(binary.BigEndian.Uint64(b))
		default:
			return 0, false
		}
	}
	return n, n >= 0
}
