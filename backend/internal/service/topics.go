package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

const (
	maxPageSize     = 200
	defaultPageSize = 50
	maxPartitions   = 10_000
)

// Topics reads and changes the topics of a cluster.
type Topics struct{ conns *Connections }

func NewTopics(conns *Connections) *Topics { return &Topics{conns} }

type TopicQuery struct {
	// Search matches any part of the name, ignoring case.
	Search   string
	Internal bool
	// Sort is name, partitions or size, with "-" in front for descending.
	Sort string
	// Page starts at 1. A page past the end gives the last one.
	Page     int
	PageSize int
}

type TopicPage struct {
	Topics   []kafka.Topic
	Total    int
	Page     int
	PageSize int
}

func (s *Topics) List(ctx context.Context, id string, q TopicQuery) (TopicPage, error) {
	snapshot, err := s.conns.snapshot(ctx, id)
	if err != nil {
		return TopicPage{}, err
	}
	search := strings.ToLower(strings.TrimSpace(q.Search))
	var topics []kafka.Topic
	for _, t := range snapshot.TopicList {
		if (q.Internal || !t.Internal) && strings.Contains(strings.ToLower(t.Name), search) {
			topics = append(topics, t)
		}
	}
	sortTopics(topics, q.Sort)

	p := TopicPage{Total: len(topics), PageSize: defaultPageSize}
	if q.PageSize > 0 {
		p.PageSize = min(q.PageSize, maxPageSize)
	}
	pages := max(1, (p.Total+p.PageSize-1)/p.PageSize)
	p.Page = min(max(1, q.Page), pages)
	from := (p.Page - 1) * p.PageSize
	p.Topics = topics[from:min(from+p.PageSize, p.Total)]
	return p, nil
}

// sortTopics expects topics sorted by name, and keeps that order for equals.
func sortTopics(topics []kafka.Topic, by string) {
	by, descending := strings.CutPrefix(by, "-")
	compare := func(a, b kafka.Topic) int { return cmp.Compare(a.Name, b.Name) }
	switch by {
	case "partitions":
		compare = func(a, b kafka.Topic) int { return cmp.Compare(a.Partitions, b.Partitions) }
	case "size":
		size := func(t kafka.Topic) int64 {
			if t.Size == nil {
				return -1
			}
			return *t.Size
		}
		compare = func(a, b kafka.Topic) int { return cmp.Compare(size(a), size(b)) }
	}
	slices.SortStableFunc(topics, func(a, b kafka.Topic) int {
		if descending {
			return compare(b, a)
		}
		return compare(a, b)
	})
}

func (s *Topics) Get(ctx context.Context, id, topic string) (kafka.TopicDetails, error) {
	return read(ctx, s.conns, id, topic, func(ctx context.Context, cl *kafka.Client) (kafka.TopicDetails, error) {
		return cl.Topic(ctx, topic)
	})
}

func (s *Topics) Configs(ctx context.Context, id, topic string) ([]kafka.Config, error) {
	return read(ctx, s.conns, id, topic, func(ctx context.Context, cl *kafka.Client) ([]kafka.Config, error) {
		return cl.TopicConfigs(ctx, topic)
	})
}

func read[V any](ctx context.Context, conns *Connections, id, topic string, f func(context.Context, *kafka.Client) (V, error)) (V, error) {
	cl, c, err := conns.client(ctx, id)
	if err != nil {
		var zero V
		return zero, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	v, err := f(reqCtx, cl)
	return v, conns.explain(ctx, c, topicError(topic, err))
}

var validTopic = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

func (s *Topics) Create(ctx context.Context, id string, t kafka.NewTopic) error {
	e := &account.Event{Action: "topic.create", Target: t.Name}
	if t.Partitions > 0 {
		e.Details = plural(t.Partitions, "partition")
	}
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		switch {
		case t.Name == "":
			return &Error{Code: CodeInvalid, Field: "name", Message: "Enter a name."}
		case !validTopic.MatchString(t.Name) || t.Name == "." || t.Name == "..":
			return &Error{Code: CodeInvalid, Field: "name", Message: "Use up to 249 letters, digits, dots, dashes and underscores."}
		case t.Partitions != -1 && (t.Partitions < 1 || t.Partitions > maxPartitions):
			return &Error{Code: CodeInvalid, Field: "partitions", Message: fmt.Sprintf("Use a number from 1 to %d.", maxPartitions)}
		case t.Replication != -1 && t.Replication < 1:
			return &Error{Code: CodeInvalid, Field: "replication", Message: "Use 1 or more."}
		}
		if err := cl.CreateTopic(ctx, t); err != nil {
			return createError(t.Name, err)
		}
		awaitTopic(ctx, cl, t.Name, true)
		return nil
	})
}

// Delete removes a topic. confirm must repeat its name.
func (s *Topics) Delete(ctx context.Context, id, topic, confirm string) error {
	e := &account.Event{Action: "topic.delete", Target: topic}
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		if err := s.checkDestructive(ctx, cl, topic, confirm); err != nil {
			return err
		}
		if err := cl.DeleteTopic(ctx, topic); err != nil {
			return topicError(topic, err)
		}
		awaitTopic(ctx, cl, topic, false)
		return nil
	})
}

// Purge deletes all messages of a topic and returns about how many there were.
// confirm must repeat its name.
func (s *Topics) Purge(ctx context.Context, id, topic, confirm string) (int64, error) {
	var removed int64
	e := &account.Event{Action: "topic.purge", Target: topic}
	err := s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		if err := s.checkDestructive(ctx, cl, topic, confirm); err != nil {
			return err
		}
		n, err := cl.PurgeTopic(ctx, topic)
		removed = n
		if err == nil {
			e.Details = "About " + plural(n, "message")
		}
		if errors.Is(err, kerr.PolicyViolation) {
			return &Error{Code: CodeKafka, Message: "Kafka can't purge a topic that is only compacted. Set cleanup.policy to include delete, then try again."}
		}
		return topicError(topic, err)
	})
	return removed, err
}

// SetPartitions raises the number of partitions of a topic to total.
func (s *Topics) SetPartitions(ctx context.Context, id, topic string, total int) error {
	e := &account.Event{Action: "topic.partitions", Target: topic}
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		t, err := cl.Topic(ctx, topic)
		switch {
		case err != nil:
			return topicError(topic, err)
		case t.Internal:
			return &Error{Code: CodeInvalid, Message: "Kafka needs its internal topics as they are, so Kafscope does not add partitions to them."}
		case total <= t.Partitions:
			return &Error{Code: CodeInvalid, Field: "total", Message: fmt.Sprintf("The topic already has %d. Use a higher number, because Kafka can't remove partitions.", t.Partitions)}
		case total > maxPartitions:
			return &Error{Code: CodeInvalid, Field: "total", Message: fmt.Sprintf("Use %d or less.", maxPartitions)}
		}
		e.Details = fmt.Sprintf("From %d to %d", t.Partitions, total)
		err = cl.SetPartitions(ctx, topic, total)
		if errors.Is(err, kerr.InvalidPartitions) {
			return &Error{Code: CodeInvalid, Field: "total", Message: kafka.Explain(err)}
		}
		if err != nil {
			return topicError(topic, err)
		}
		await(ctx, func(ctx context.Context) bool {
			now, err := cl.Topic(ctx, topic)
			return err == nil && now.Partitions >= total && !slices.ContainsFunc(now.PartitionList[t.Partitions:], func(p kafka.Partition) bool {
				return p.Leader < 0 || p.End == nil
			})
		})
		return nil
	})
}

// Alter changes the settings in set, and returns those in reset to the default.
func (s *Topics) Alter(ctx context.Context, id, topic string, set map[string]string, reset []string) error {
	e := &account.Event{Action: "topic.settings", Target: topic, Details: settingsText(set, reset)}
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		if len(set)+len(reset) == 0 {
			return &Error{Code: CodeInvalid, Message: "Change at least one setting."}
		}
		err := cl.AlterTopicConfigs(ctx, topic, set, reset)
		if errors.Is(err, kerr.InvalidConfig) {
			return &Error{Code: CodeInvalid, Field: "value", Message: kafka.Explain(err)}
		}
		if err != nil {
			return topicError(topic, err)
		}
		await(ctx, func(ctx context.Context) bool {
			configs, err := cl.TopicConfigs(ctx, topic)
			return err == nil && applied(configs, kafka.SourceTopic, set, reset)
		})
		return nil
	})
}

// applied is true once the settings, which come from source, are as asked.
func applied(configs []kafka.Config, source kafka.Source, set map[string]string, reset []string) bool {
	for _, c := range configs {
		if want, ok := set[c.Name]; ok && (c.Source != source || c.Value != nil && *c.Value != want) {
			return false
		}
		if c.Source == source && slices.Contains(reset, c.Name) {
			return false
		}
	}
	return true
}

func (s *Topics) checkDestructive(ctx context.Context, cl *kafka.Client, topic, confirm string) error {
	if confirm != topic {
		return &Error{Code: CodeInvalid, Field: "confirm", Message: "Type the topic name exactly to confirm."}
	}
	t, err := cl.Topic(ctx, topic)
	if err != nil {
		return topicError(topic, err)
	}
	if t.Internal {
		return &Error{Code: CodeInvalid, Message: "Kafka needs its internal topics to work, so Kafscope does not delete or purge them."}
	}
	return nil
}

// await waits until a change is visible, so that the next page load shows it.
// Brokers confirm changes a moment before they apply them. It gives up quietly,
// because the change itself has worked.
func await(ctx context.Context, visible func(context.Context) bool) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for !visible(ctx) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func awaitTopic(ctx context.Context, cl *kafka.Client, name string, want bool) {
	await(ctx, func(ctx context.Context) bool {
		exists, err := cl.TopicExists(ctx, name)
		return err == nil && exists == want
	})
}

func topicError(topic string, err error) error {
	if errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.InvalidTopicException) {
		return &Error{Code: CodeTopicNotFound, Message: fmt.Sprintf("The topic %s does not exist. It may have been deleted.", topic)}
	}
	return err
}

func createError(topic string, err error) error {
	field := ""
	switch {
	case errors.Is(err, kerr.TopicAlreadyExists):
		return &Error{Code: CodeTopicExists, Field: "name", Message: fmt.Sprintf("A topic named %s already exists.", topic)}
	case errors.Is(err, kerr.InvalidTopicException):
		field = "name"
	case errors.Is(err, kerr.InvalidPartitions):
		field = "partitions"
	case errors.Is(err, kerr.InvalidReplicationFactor):
		field = "replication"
	case errors.Is(err, kerr.InvalidConfig):
	default:
		return err
	}
	return &Error{Code: CodeInvalid, Field: field, Message: kafka.Explain(err)}
}

func settingsText(set map[string]string, reset []string) string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(set)) {
		out = append(out, name+" = "+set[name])
	}
	for _, name := range reset {
		out = append(out, name+" back to the default")
	}
	return strings.Join(out, "; ")
}

func plural[N int | int32 | int64](n N, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return fmt.Sprintf("%d %ss", n, word)
}
