package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

const (
	defaultMessages = 100
	maxMessages     = 1000
	maxSearch       = 200
)

// Messages reads messages. It never joins a consumer group or commits offsets.
type Messages struct {
	conns *Connections
	tails chan struct{} // holds one value per open tail
}

func NewMessages(conns *Connections) *Messages {
	return &Messages{conns: conns, tails: make(chan struct{}, MaxTails)}
}

type MessageQuery struct {
	// From is newest (the default), oldest, offset or time.
	From   string
	Offset *int64
	Time   *time.Time
	// Partition is nil for all. FromOffset needs one.
	Partition *int32
	Search    string
	Limit     int
	// Cursor is the Next of an earlier page with the same query.
	Cursor string
}

type MessagePage struct {
	kafka.BrowseResult
	// Next is the cursor of the next page, or empty at the end.
	Next string
}

func (s *Messages) Browse(ctx context.Context, id, topic string, q MessageQuery) (MessagePage, error) {
	query, err := q.validate()
	if err != nil {
		return MessagePage{}, err
	}
	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return MessagePage{}, err
	}
	r, err := cl.Browse(ctx, topic, query)
	if err != nil {
		return MessagePage{}, s.conns.explain(ctx, c, partitionError(topic, q.Partition, err))
	}
	return MessagePage{BrowseResult: r, Next: encodeCursor(r.Next)}, nil
}

// Get reads one message in full.
func (s *Messages) Get(ctx context.Context, id, topic string, partition int32, offset int64) (kafka.Message, error) {
	m, err := read(ctx, s.conns, id, topic, func(ctx context.Context, cl *kafka.Client) (*kafka.Message, error) {
		m, err := cl.Message(ctx, topic, partition, offset)
		return m, partitionError(topic, &partition, err)
	})
	if err != nil {
		return kafka.Message{}, err
	}
	if m == nil {
		return kafka.Message{}, &Error{Code: CodeMessageNotFound, Message: fmt.Sprintf("Partition %d has no message at offset %d. It may have expired.", partition, offset)}
	}
	return *m, nil
}

func (q MessageQuery) validate() (kafka.BrowseQuery, error) {
	out := kafka.BrowseQuery{Partition: q.Partition, Search: q.Search, Limit: defaultMessages}
	invalid := func(field, message string) (kafka.BrowseQuery, error) {
		return out, &Error{Code: CodeInvalid, Field: field, Message: message}
	}
	if q.Limit != 0 {
		out.Limit = q.Limit
	}
	if out.Limit < 1 || out.Limit > maxMessages {
		return invalid("limit", fmt.Sprintf("Use a number from 1 to %d.", maxMessages))
	}
	if len(q.Search) > maxSearch {
		return invalid("search", fmt.Sprintf("Use at most %d characters.", maxSearch))
	}
	if q.Partition != nil && *q.Partition < 0 {
		return invalid("partition", "Use 0 or more.")
	}
	switch q.From {
	case "", "newest":
	case "oldest":
		out.From = kafka.FromOldest
	case "offset":
		if q.Partition == nil {
			return invalid("partition", "Choose a partition. Each partition has its own offsets.")
		}
		if q.Offset == nil || *q.Offset < 0 {
			return invalid("offset", "Enter an offset of 0 or more.")
		}
		out.From, out.Offset = kafka.FromOffset, *q.Offset
	case "time":
		if q.Time == nil || q.Time.UnixMilli() < 0 {
			return invalid("time", "Enter a date and time.")
		}
		out.From, out.Time = kafka.FromTime, *q.Time
	default:
		return invalid("from", "Use newest, oldest, offset or time.")
	}
	if q.Cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(q.Cursor)
		if err != nil || json.Unmarshal(raw, &out.Positions) != nil || out.Positions == nil {
			return invalid("cursor", "This page link is not valid. Read the topic again.")
		}
	}
	return out, nil
}

func encodeCursor(positions map[int32]int64) string {
	if positions == nil {
		return ""
	}
	raw, _ := json.Marshal(positions) // can't fail for a map of numbers
	return base64.RawURLEncoding.EncodeToString(raw)
}

func partitionError(topic string, partition *int32, err error) error {
	switch {
	case partition != nil && errors.Is(err, kerr.UnknownTopicOrPartition):
		return &Error{Code: CodeTopicNotFound, Message: fmt.Sprintf("The topic %s or its partition %d does not exist.", topic, *partition)}
	case errors.Is(err, kerr.UnknownTopicID):
		return &Error{Code: CodeTopicNotFound, Message: fmt.Sprintf("The topic %s was deleted.", topic)}
	case errors.Is(err, kerr.TopicAuthorizationFailed):
		return &Error{Code: CodeKafka, Message: fmt.Sprintf("This user is not allowed to read messages from %s.", topic)}
	}
	return topicError(topic, err)
}
