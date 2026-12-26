package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

const maxResend = 1000

// Resend says which messages of a topic to send again.
type Resend struct {
	Messages []kafka.Position
	// To is the topic to send them to, or empty for the topic that each came
	// from, as its failure headers say.
	To string
}

// ResendTarget is a topic, and how many messages go there.
type ResendTarget struct {
	Topic    string
	Messages int
}

// NotSent is a message that is or was left out, and why.
type NotSent struct {
	kafka.Position
	Reason string
}

type ResendResult struct {
	Targets []ResendTarget
	NotSent []NotSent
	// RemovedHeaders are the names of failure headers that are not sent.
	RemovedHeaders []string
}

type planned struct {
	kafka.Position
	topic string
	kafka.Directed
}

// PreviewResend says what Resend would do.
func (s *Messages) PreviewResend(ctx context.Context, id, topic string, r Resend) (ResendResult, error) {
	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return ResendResult{}, err
	}
	if err := writable(ctx, c); err != nil {
		return ResendResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	plan, out, err := planResend(ctx, cl, topic, r)
	if err != nil {
		return ResendResult{}, s.conns.explain(ctx, c, err)
	}
	for _, m := range plan {
		out.add(m.topic)
	}
	return out, nil
}

// Resend sends messages again, without their failure headers and otherwise
// unchanged. They also stay where they are, since Kafka can't remove single
// messages. It returns the messages that Kafka confirmed as Targets.
func (s *Messages) Resend(ctx context.Context, id, topic string, r Resend) (ResendResult, error) {
	var out ResendResult
	// Closing the browser must not stop this halfway.
	e := &account.Event{Action: "message.resend", Target: topic}
	err := s.conns.write(context.WithoutCancel(ctx), id, e, func(ctx context.Context, cl *kafka.Client) error {
		plan, result, err := planResend(ctx, cl, topic, r)
		if err != nil || len(plan) == 0 {
			out = result
			return err
		}
		all := make([]kafka.Directed, len(plan))
		for i, m := range plan {
			all[i] = m.Directed
		}
		errs, err := cl.ProduceAll(ctx, all)
		if err != nil {
			return err
		}
		for i, m := range plan {
			if errs[i] == nil {
				result.add(m.topic)
			} else {
				result.NotSent = append(result.NotSent, NotSent{m.Position, resendReason(m, errs[i])})
			}
		}
		out = result
		e.Details = result.text()
		return nil
	})
	return out, err
}

func (r *ResendResult) add(topic string) {
	i := slices.IndexFunc(r.Targets, func(t ResendTarget) bool { return t.Topic == topic })
	if i < 0 {
		i = len(r.Targets)
		r.Targets = append(r.Targets, ResendTarget{Topic: topic})
	}
	r.Targets[i].Messages++
}

func (r Resend) validate(topic string) error {
	switch {
	case len(r.Messages) == 0:
		return &Error{Code: CodeInvalid, Field: "messages", Message: "Select at least one message."}
	case len(r.Messages) > maxResend:
		return &Error{Code: CodeInvalid, Field: "messages", Message: fmt.Sprintf("Select at most %d messages.", maxResend)}
	case r.To == topic:
		return &Error{Code: CodeInvalid, Field: "to", Message: "The messages are in this topic already. Choose another one."}
	case r.To != "" && !validTopic.MatchString(r.To):
		return &Error{Code: CodeInvalid, Field: "to", Message: "This is not a valid topic name."}
	}
	return nil
}

// planResend reads the messages and decides where each goes. The result has
// what is left out, but no targets yet.
func planResend(ctx context.Context, cl *kafka.Client, topic string, r Resend) ([]planned, ResendResult, error) {
	var out ResendResult
	if err := r.validate(topic); err != nil {
		return nil, out, err
	}
	stored, err := cl.ReadAt(ctx, topic, r.Messages)
	if errors.Is(err, kafka.ErrTooLarge) {
		return nil, out, &Error{Code: CodeInvalid, Field: "messages", Message: fmt.Sprintf("These messages are larger than %d MB together. Select fewer.", kafka.MaxResendBytes>>20)}
	}
	if err != nil {
		return nil, out, partitionError(topic, nil, err)
	}

	origin := func(m kafka.Stored) string {
		if r.To == "" && m.Failure != nil {
			return m.Failure.Topic
		}
		return r.To
	}
	var topics []string
	for _, m := range stored {
		if to := origin(m); to != "" && !slices.Contains(topics, to) {
			topics = append(topics, to)
		}
	}
	targets, failed, err := cl.Targets(ctx, topics)
	if err != nil {
		return nil, out, err
	}
	if r.To != "" && failed[r.To] != nil {
		e := &Error{Code: CodeInvalid, Field: "to", Message: reasonOf(sendError(r.To, kafka.Outgoing{}, failed[r.To]))}
		return nil, out, e
	}

	var plan []planned
	skip := func(p kafka.Position, reason string) { out.NotSent = append(out.NotSent, NotSent{p, reason}) }
	found := map[kafka.Position]bool{}
	for _, m := range stored {
		found[m.Position] = true
		to := origin(m)
		size := len(m.Key) + len(m.Value)
		for _, h := range m.Headers {
			size += len(h.Key) + len(h.Value)
		}
		switch {
		case to == "":
			skip(m.Position, "Its headers don't say which topic it came from.")
			continue
		case to == topic:
			skip(m.Position, "Its headers say that it came from this same topic.")
			continue
		case failed[to] != nil:
			skip(m.Position, reasonOf(sendError(to, kafka.Outgoing{}, failed[to])))
			continue
		case m.WithoutContent():
			skip(m.Position, "Kafka stored only which message failed, not its content. To get it too, set errors.deadletterqueue.copy.record.enable to true for the share group.")
			continue
		case size > maxSendBytes:
			skip(m.Position, "It is larger than 1 MB, the most that Kafscope sends.")
			continue
		}
		p := planned{Position: m.Position, topic: to, Directed: kafka.Directed{Target: targets[to], Outgoing: m.Outgoing}}
		headers, removed := kafka.WithoutFailure(m.Headers)
		p.Headers = headers
		for _, name := range removed {
			if !slices.Contains(out.RemovedHeaders, name) {
				out.RemovedHeaders = append(out.RemovedHeaders, name)
			}
		}
		// Not all producers pick partitions as Kafka's own does, so the original
		// partition is the best place to keep a key together.
		if f := m.Failure; f != nil && f.Topic == to && f.Partition != nil && targets[to].HasPartition(*f.Partition) {
			p.Outgoing.Partition = f.Partition
		}
		plan = append(plan, p)
	}
	for _, p := range r.Messages {
		if !found[p] {
			found[p] = true
			skip(p, "It no longer exists. It may have expired.")
		}
	}
	slices.SortFunc(out.NotSent, func(a, b NotSent) int {
		return cmp.Or(cmp.Compare(a.Partition, b.Partition), cmp.Compare(a.Offset, b.Offset))
	})
	slices.Sort(out.RemovedHeaders)
	return plan, out, nil
}

func resendReason(m planned, err error) string {
	if !kafka.Answered(err) {
		return fmt.Sprintf("Kafka did not confirm it in time. It may be in %s anyway, so check there before you send it again.", m.topic)
	}
	return reasonOf(sendError(m.topic, m.Outgoing, err))
}

func reasonOf(err error) string {
	if e, ok := errors.AsType[*Error](err); ok {
		return e.Message
	}
	return kafka.Explain(err)
}

func (r ResendResult) text() string {
	var out []string
	for _, t := range r.Targets {
		out = append(out, plural(t.Messages, "message")+" to "+t.Topic)
	}
	if n := len(r.NotSent); n > 0 {
		out = append(out, fmt.Sprintf("%d not sent", n))
	}
	return strings.Join(out, "; ")
}
