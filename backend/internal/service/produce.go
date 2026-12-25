package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

const (
	// maxSendBytes keeps a message within Kafka's default limit of 1 MB. Topics
	// with a higher max.message.bytes are rare enough to use other tools.
	maxSendBytes = 1_000_000
	maxHeaders   = 100
)

// Send writes one message to a topic and says where it went.
func (s *Messages) Send(ctx context.Context, id, topic string, m kafka.Outgoing) (kafka.Sent, error) {
	size := len(m.Key) + len(m.Value)
	for i, h := range m.Headers {
		if h.Key == "" {
			return kafka.Sent{}, &Error{Code: CodeInvalid, Field: fmt.Sprintf("headers.%d.key", i), Message: "Give every header a name."}
		}
		size += len(h.Key) + len(h.Value)
	}
	switch {
	case !validTopic.MatchString(topic):
		return kafka.Sent{}, &Error{Code: CodeInvalid, Message: "This is not a valid topic name."}
	case m.Partition != nil && *m.Partition < 0:
		return kafka.Sent{}, &Error{Code: CodeInvalid, Field: "partition", Message: "Use 0 or more."}
	case len(m.Headers) > maxHeaders:
		return kafka.Sent{}, &Error{Code: CodeInvalid, Field: "headers", Message: fmt.Sprintf("Use at most %d headers.", maxHeaders)}
	case size > maxSendBytes:
		return kafka.Sent{}, &Error{Code: CodeInvalid, Field: "value", Message: "Kafscope sends messages up to 1 MB. Make this one smaller."}
	}

	var sent kafka.Sent
	e := &account.Event{Action: "message.send", Target: topic}
	err := s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		var err error
		sent, err = cl.Produce(ctx, topic, m)
		if err == nil {
			e.Details = fmt.Sprintf("Partition %d, offset %d", sent.Partition, sent.Offset)
		}
		return sendError(topic, m, err)
	})
	return sent, err
}

func sendError(topic string, m kafka.Outgoing, err error) error {
	switch {
	case errors.Is(err, kafka.ErrInternalTopic):
		return &Error{Code: CodeInvalid, Message: "Kafka uses its internal topics itself, so Kafscope does not write to them."}
	case m.Partition != nil && errors.Is(err, kerr.UnknownTopicOrPartition):
		return &Error{Code: CodeInvalid, Field: "partition", Message: fmt.Sprintf("The topic %s has no partition %d.", topic, *m.Partition)}
	case errors.Is(err, kerr.MessageTooLarge), errors.Is(err, kerr.RecordListTooLarge):
		return &Error{Code: CodeInvalid, Field: "value", Message: "The message is larger than this topic allows. Make it smaller, or raise max.message.bytes in the topic settings."}
	case errors.Is(err, kerr.InvalidRecord) && m.Key == nil:
		return &Error{Code: CodeInvalid, Field: "key", Message: "This topic is compacted, so every message needs a key."}
	}
	return topicError(topic, err)
}
