package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

// Groups reads consumer and share groups, and changes their offsets.
type Groups struct {
	conns *Connections
	// all keeps the groups of each cluster briefly, so that several open pages
	// share one load. Lag needs a request to every broker.
	all *cache[[]kafka.Group]
}

func NewGroups(conns *Connections) *Groups {
	s := &Groups{conns: conns, all: newCache[[]kafka.Group](snapshotTTL, requestTimeout)}
	conns.clusters.OnChange(s.all.drop)
	return s
}

type GroupQuery struct {
	// Search matches any part of the name, ignoring case.
	Search string
	// Topic keeps the groups that read this topic.
	Topic string
	// Sort is name, members or lag, with "-" in front for descending.
	Sort     string
	Page     int
	PageSize int
}

type GroupPage struct {
	Groups   []kafka.Group
	Total    int
	Page     int
	PageSize int
}

// load returns all groups of a cluster, at most a few seconds old. Callers share
// the slice, so they must not change it.
func (s *Groups) load(ctx context.Context, id string) ([]kafka.Group, error) {
	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return nil, err
	}
	all, err := s.all.get(ctx, id, func(ctx context.Context) ([]kafka.Group, error) { return cl.Groups(ctx) })
	return all, s.conns.explain(ctx, c, err)
}

func (s *Groups) List(ctx context.Context, id string, q GroupQuery) (GroupPage, error) {
	all, err := s.load(ctx, id)
	if err != nil {
		return GroupPage{}, err
	}
	search := strings.ToLower(strings.TrimSpace(q.Search))
	var groups []kafka.Group
	for _, g := range all {
		if strings.Contains(strings.ToLower(g.Name), search) && (q.Topic == "" || reads(g, q.Topic)) {
			groups = append(groups, g)
		}
	}
	sortGroups(groups, q.Sort)

	p := GroupPage{Total: len(groups), PageSize: defaultPageSize}
	if q.PageSize > 0 {
		p.PageSize = min(q.PageSize, maxPageSize)
	}
	pages := max(1, (p.Total+p.PageSize-1)/p.PageSize)
	p.Page = min(max(1, q.Page), pages)
	from := (p.Page - 1) * p.PageSize
	p.Groups = groups[from:min(from+p.PageSize, p.Total)]
	return p, nil
}

func reads(g kafka.Group, topic string) bool {
	return slices.ContainsFunc(g.Offsets, func(o kafka.GroupOffset) bool { return o.Topic == topic }) ||
		slices.ContainsFunc(g.Members, func(m kafka.Member) bool {
			return slices.ContainsFunc(m.Assigned, func(a kafka.TopicPartitions) bool { return a.Topic == topic })
		})
}

// sortGroups expects groups sorted by name, and keeps that order for equals.
// Unknown lag sorts below zero.
func sortGroups(groups []kafka.Group, by string) {
	by, descending := strings.CutPrefix(by, "-")
	compare := func(a, b kafka.Group) int { return cmp.Compare(a.Name, b.Name) }
	switch by {
	case "members":
		compare = func(a, b kafka.Group) int { return cmp.Compare(len(a.Members), len(b.Members)) }
	case "lag":
		lag := func(g kafka.Group) int64 {
			if total, known := g.Lag(); known || total > 0 {
				return total
			}
			return -1
		}
		compare = func(a, b kafka.Group) int { return cmp.Compare(lag(a), lag(b)) }
	}
	slices.SortStableFunc(groups, func(a, b kafka.Group) int {
		if descending {
			return compare(b, a)
		}
		return compare(a, b)
	})
}

func (s *Groups) Get(ctx context.Context, id, group string) (kafka.Group, error) {
	return read(ctx, s.conns, id, "", func(ctx context.Context, cl *kafka.Client) (kafka.Group, error) {
		g, err := cl.Group(ctx, group)
		return g, groupError(group, err)
	})
}

// Configs returns the settings that Kafka keeps for a group.
func (s *Groups) Configs(ctx context.Context, id, group string) ([]kafka.Config, error) {
	return read(ctx, s.conns, id, "", func(ctx context.Context, cl *kafka.Client) ([]kafka.Config, error) {
		g, err := cl.Group(ctx, group)
		if err != nil {
			return nil, groupError(group, err)
		}
		return cl.GroupConfigs(ctx, g)
	})
}

// Alter changes the settings in set, and returns those in reset to the default.
func (s *Groups) Alter(ctx context.Context, id, group string, set map[string]string, reset []string) error {
	e := &account.Event{Action: "group.settings", Target: group, Details: settingsText(set, reset)}
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		if len(set)+len(reset) == 0 {
			return &Error{Code: CodeInvalid, Message: "Change at least one setting."}
		}
		// Kafka would keep settings for a group that does not exist.
		g, err := cl.Group(ctx, group)
		if err != nil {
			return groupError(group, err)
		}
		for _, name := range slices.AppendSeq(slices.Clone(reset), maps.Keys(set)) {
			if !g.HasSetting(name) {
				return &Error{Code: CodeInvalid, Field: "value", Message: fmt.Sprintf("%s is not a setting for this type of group.", name)}
			}
		}
		if topic := set[kafka.DeadLetterTopic]; topic != "" {
			problem, err := cl.DeadLetterProblem(ctx, topic)
			if err != nil {
				return err
			}
			if problem != "" {
				return &Error{Code: CodeInvalid, Field: "value", Message: problem}
			}
		}
		err = cl.AlterGroupConfigs(ctx, group, set, reset)
		if errors.Is(err, kerr.InvalidConfig) || errors.Is(err, kerr.InvalidRequest) {
			return &Error{Code: CodeInvalid, Field: "value", Message: kafka.Explain(err)}
		}
		if err != nil {
			return err
		}
		await(ctx, func(ctx context.Context) bool {
			configs, err := cl.GroupConfigs(ctx, g)
			return err == nil && applied(configs, kafka.SourceGroup, set, reset)
		})
		return nil
	})
}

// PlanReset shows what Reset would do, without changing anything.
func (s *Groups) PlanReset(ctx context.Context, id, group string, r kafka.Reset) ([]kafka.OffsetChange, error) {
	if err := checkReset(r); err != nil {
		return nil, err
	}
	return read(ctx, s.conns, id, r.Topic, func(ctx context.Context, cl *kafka.Client) ([]kafka.OffsetChange, error) {
		if _, err := cl.Group(ctx, group); err != nil {
			return nil, groupError(group, err)
		}
		changes, err := cl.PlanReset(ctx, group, r)
		return changes, resetError(group, r, err)
	})
}

// Reset moves the offsets of a group that has no members. confirm must repeat
// its name. It returns what changed.
func (s *Groups) Reset(ctx context.Context, id, group string, r kafka.Reset, confirm string) ([]kafka.OffsetChange, error) {
	if err := checkReset(r); err != nil {
		return nil, err
	}
	var changes []kafka.OffsetChange
	e := &account.Event{Action: "group.reset", Target: group}
	err := s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		defer s.all.drop(id)
		if err := s.checkIdle(ctx, cl, group, confirm); err != nil {
			return err
		}
		var err error
		if changes, err = cl.PlanReset(ctx, group, r); err != nil {
			return resetError(group, r, err)
		}
		if len(changes) == 0 {
			return &Error{Code: CodeInvalid, Message: "No partition has an offset to move. Pick another way to reset."}
		}
		e.Details = resetText(r, len(changes))
		return groupError(group, cl.CommitOffsets(ctx, group, changes))
	})
	return changes, err
}

// Delete removes a group that has no members, with its offsets. confirm must
// repeat its name.
func (s *Groups) Delete(ctx context.Context, id, group, confirm string) error {
	e := &account.Event{Action: "group.delete", Target: group}
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		defer s.all.drop(id)
		if err := s.checkIdle(ctx, cl, group, confirm); err != nil {
			return err
		}
		return groupError(group, cl.DeleteGroup(ctx, group))
	})
}

func (s *Groups) checkIdle(ctx context.Context, cl *kafka.Client, group, confirm string) error {
	if confirm != group {
		return &Error{Code: CodeInvalid, Field: "confirm", Message: "Type the group name exactly to confirm."}
	}
	g, err := cl.Group(ctx, group)
	if err != nil {
		return groupError(group, err)
	}
	if !g.Empty() {
		return activeError(group, len(g.Members))
	}
	return nil
}

func checkReset(r kafka.Reset) error {
	switch {
	case !slices.Contains([]kafka.ResetTo{kafka.ResetEarliest, kafka.ResetLatest, kafka.ResetOffset, kafka.ResetTime, kafka.ResetShift}, r.To):
		return &Error{Code: CodeInvalid, Field: "to", Message: "Choose earliest, latest, offset, time or shift."}
	case r.Topic != "" && !validTopic.MatchString(r.Topic):
		return &Error{Code: CodeInvalid, Field: "topic", Message: "This is not a valid topic name."}
	case r.Partition != nil && r.Topic == "":
		return &Error{Code: CodeInvalid, Field: "partition", Message: "Choose a topic to reset one partition."}
	case r.Partition != nil && *r.Partition < 0:
		return &Error{Code: CodeInvalid, Field: "partition", Message: "Use 0 or more."}
	case r.To == kafka.ResetOffset && r.Offset < 0:
		return &Error{Code: CodeInvalid, Field: "offset", Message: "Use 0 or more."}
	case r.To == kafka.ResetTime && r.Time.IsZero():
		return &Error{Code: CodeInvalid, Field: "time", Message: "Enter a date and time."}
	case r.To == kafka.ResetShift && r.Shift == 0:
		return &Error{Code: CodeInvalid, Field: "shift", Message: "Enter how many messages to move, such as -100 or 100."}
	}
	return nil
}

func activeError(group string, members int) error {
	who, them := "Consumers are", "them"
	switch {
	case members == 1:
		who, them = "1 consumer is", "it"
	case members > 1:
		who = fmt.Sprintf("%d consumers are", members)
	}
	return &Error{Code: CodeGroupActive, Message: fmt.Sprintf(
		"%s still in the group %s. Stop %s first: Kafka only changes a group that has no members.", who, group, them)}
}

func groupError(group string, err error) error {
	switch {
	case errors.Is(err, kerr.GroupIDNotFound):
		return &Error{Code: CodeGroupNotFound, Message: fmt.Sprintf("The consumer group %s does not exist. It may have been deleted.", group)}
	case errors.Is(err, kerr.NonEmptyGroup), errors.Is(err, kerr.UnknownMemberID),
		errors.Is(err, kerr.IllegalGeneration), errors.Is(err, kerr.StaleMemberEpoch), errors.Is(err, kerr.RebalanceInProgress):
		// A consumer joined between the check and the change.
		return activeError(group, 0)
	}
	return err
}

func resetError(group string, r kafka.Reset, err error) error {
	if offline, ok := errors.AsType[*kafka.OfflinePartitionError](err); ok {
		return &Error{Code: CodeKafka, Message: fmt.Sprintf(
			"Partition %d of %s has no leader, so its offsets can't be read. Try again when it is back, or reset another partition.",
			offline.Partition, offline.Topic)}
	}
	switch {
	case errors.Is(err, kafka.ErrNoOffsets):
		return &Error{Code: CodeInvalid, Field: "topic", Message: fmt.Sprintf("The group %s has no offsets yet. Choose a topic to reset.", group)}
	case r.Partition != nil && errors.Is(err, kerr.UnknownTopicOrPartition):
		return &Error{Code: CodeInvalid, Field: "partition", Message: fmt.Sprintf("The topic %s has no partition %d, or does not exist.", r.Topic, *r.Partition)}
	}
	return groupError(group, topicError(r.Topic, err))
}

func resetText(r kafka.Reset, partitions int) string {
	to := map[kafka.ResetTo]string{
		kafka.ResetEarliest: "to the earliest offset",
		kafka.ResetLatest:   "to the latest offset",
		kafka.ResetOffset:   fmt.Sprintf("to offset %d", r.Offset),
		kafka.ResetTime:     "to " + r.Time.UTC().Format(time.RFC3339),
		kafka.ResetShift:    fmt.Sprintf("by %+d", r.Shift),
	}[r.To]
	topic := ""
	if r.Topic != "" {
		topic = " of " + r.Topic
	}
	return fmt.Sprintf("Moved %s%s %s", plural(partitions, "partition"), topic, to)
}
