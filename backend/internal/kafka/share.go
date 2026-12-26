package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// typeShare is the type of a share group (KIP-932). Its members share
// partitions as they would a queue: each message goes to one of them, and Kafka
// keeps track of every message that is not done yet, not only of an offset.
const typeShare = "share"

// Share is true for a share group.
func (g Group) Share() bool { return g.Type == typeShare }

// shareGroups reads the named share groups. One that can't be read has its Err set.
func (c *Client) shareGroups(ctx context.Context, names []string) ([]Group, error) {
	described, descErr := c.adm.DescribeShareGroups(ctx, names...)
	offsets, offErr := c.adm.DescribeShareGroupOffsets(ctx, names...)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var topics []string
	for _, g := range offsets {
		for t := range g.Offsets {
			if !slices.Contains(topics, t) {
				topics = append(topics, t)
			}
		}
	}
	var ends kadm.ListedOffsets
	if len(topics) > 0 {
		// Without them only the next offsets are unknown.
		ends, _ = c.adm.ListEndOffsets(ctx, topics...)
	}
	groups := make([]Group, 0, len(names))
	for _, name := range names {
		g := Group{Name: name, Type: typeShare, ProtocolType: typeShare, Coordinator: -1, Members: []Member{}, Offsets: []GroupOffset{}}
		d, ok := described[name]
		if ok {
			g.State, g.Assignor, g.Err = d.GroupState, d.Assignor, d.Err
			if d.Coordinator.Host != "" {
				g.Coordinator = d.Coordinator.NodeID
			}
		} else {
			g.Err = cmp.Or(descErr, error(kerr.CoordinatorNotAvailable))
		}
		for _, m := range d.Members {
			member := Member{ID: m.MemberID, ClientID: m.ClientID, Host: m.ClientHost, Assigned: []TopicPartitions{}}
			for _, t := range m.Assignment.Sorted() {
				member.Assigned = append(member.Assigned, TopicPartitions{t.Topic, slices.Sorted(slices.Values(t.Partitions))})
			}
			g.Members = append(g.Members, member)
		}
		o, ok := offsets[name]
		if !ok {
			g.Err = cmp.Or(g.Err, offErr, error(kerr.CoordinatorNotAvailable))
		}
		// Kafka says this for a group that has not read anything.
		if !errors.Is(o.Err, kerr.GroupIDNotFound) {
			g.Err = cmp.Or(g.Err, o.Err)
		}
		for _, p := range o.Offsets.Sorted() {
			at := GroupOffset{Topic: p.Topic, Partition: p.Partition}
			if p.Err == nil && p.StartOffset >= 0 {
				at.Committed = &p.StartOffset
			}
			if p.Err == nil && p.Lag >= 0 {
				at.Lag = &p.Lag
			}
			if end, ok := ends.Lookup(p.Topic, p.Partition); ok && end.Err == nil && end.Offset >= 0 {
				at.End = &end.Offset
			}
			g.Offsets = append(g.Offsets, at)
		}
		groups = append(groups, g)
	}
	return groups, nil
}

// isShare asks for the type of a group. Offsets of the two kinds are read and
// changed with different requests.
func (c *Client) isShare(ctx context.Context, group string) (bool, error) {
	listed, err := c.adm.ListGroups(ctx)
	if g, ok := listed[group]; ok {
		return g.GroupType == typeShare, nil
	}
	return false, err
}

// groupOffsets returns the committed offsets of a consumer group, or the start
// offsets of a share group.
func (c *Client) groupOffsets(ctx context.Context, group string) (kadm.OffsetResponses, error) {
	share, err := c.isShare(ctx, group)
	if err != nil {
		return nil, err
	}
	if !share {
		committed, err := c.adm.FetchOffsets(ctx, group)
		return committed, cmp.Or(err, committed.Error())
	}
	all, err := c.adm.DescribeShareGroupOffsets(ctx, group)
	if err = cmp.Or(err, all[group].Err, all[group].Offsets.Error()); err != nil {
		return nil, err
	}
	out := kadm.OffsetResponses{}
	for _, o := range all[group].Offsets.Sorted() {
		out.Add(kadm.OffsetResponse{Offset: kadm.Offset{Topic: o.Topic, Partition: o.Partition, At: o.StartOffset}})
	}
	return out, nil
}

// groupSettings are the settings that count for a type of group. Kafka returns
// those of all types.
func groupSettings(kind string) []string {
	switch kind {
	case typeShare:
		return []string{"share.", "errors.deadletterqueue."}
	case "consumer":
		return []string{"consumer."}
	}
	return nil
}

// HasSetting is true if name is a setting for groups of this type.
func (g Group) HasSetting(name string) bool {
	return slices.ContainsFunc(groupSettings(g.Type), func(prefix string) bool { return strings.HasPrefix(name, prefix) })
}

// GroupConfigs reads the settings that count for a group, sorted by name. A
// classic group has none in Kafka.
func (c *Client) GroupConfigs(ctx context.Context, g Group) ([]Config, error) {
	if groupSettings(g.Type) == nil {
		return []Config{}, nil
	}
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.IncludeSynonyms = true
	r := kmsg.NewDescribeConfigsRequestResource()
	r.ResourceType, r.ResourceName = kmsg.ConfigResourceTypeGroupConfig, g.Name
	req.Resources = append(req.Resources, r)
	resp, err := req.RequestWith(ctx, c.kgo)
	if err != nil {
		return nil, err
	}
	configs := []Config{}
	for _, r := range resp.Resources {
		if err := kerr.ErrorForCode(r.ErrorCode); err != nil {
			return nil, withMessage(err, deref(r.ErrorMessage))
		}
		for _, conf := range r.Configs {
			if !g.HasSetting(conf.Name) {
				continue
			}
			k := kadm.Config{Key: conf.Name, Value: conf.Value, Sensitive: conf.IsSensitive, Source: conf.Source}
			for _, s := range conf.ConfigSynonyms {
				k.Synonyms = append(k.Synonyms, kadm.ConfigSynonym{Key: s.Name, Value: s.Value, Source: s.Source})
			}
			configs = append(configs, toConfig(k))
		}
	}
	slices.SortFunc(configs, func(a, b Config) int { return cmp.Compare(a.Name, b.Name) })
	return configs, nil
}

// AlterGroupConfigs changes the settings in set, and returns those in reset to
// the default of the cluster.
func (c *Client) AlterGroupConfigs(ctx context.Context, group string, set map[string]string, reset []string) error {
	r := kmsg.NewIncrementalAlterConfigsRequestResource()
	r.ResourceType, r.ResourceName = kmsg.ConfigResourceTypeGroupConfig, group
	add := func(name string, op kmsg.IncrementalAlterConfigOp, value *string) {
		conf := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
		conf.Name, conf.Op, conf.Value = name, op, value
		r.Configs = append(r.Configs, conf)
	}
	for k, v := range set {
		add(k, kmsg.IncrementalAlterConfigOpSet, &v)
	}
	for _, k := range reset {
		add(k, kmsg.IncrementalAlterConfigOpDelete, nil)
	}
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	req.Resources = append(req.Resources, r)
	resp, err := req.RequestWith(ctx, c.kgo)
	if err != nil {
		return err
	}
	for _, r := range resp.Resources {
		if err := kerr.ErrorForCode(r.ErrorCode); err != nil {
			return withMessage(err, deref(r.ErrorMessage))
		}
	}
	return nil
}

// DeadLetterTopic is the setting of a share group for where failed messages go.
const DeadLetterTopic = "errors.deadletterqueue.topic.name"

// DeadLetterProblem says why Kafka would not write dead letters of a share group
// to a topic. Kafka takes any name, and then drops the messages without a word.
func (c *Client) DeadLetterProblem(ctx context.Context, topic string) (string, error) {
	brokers, err := c.adm.ListBrokers(ctx)
	if err != nil {
		return "", err
	}
	setting := map[string]string{}
	if len(brokers) > 0 {
		// Without the right to read them, the checks that need them are left out.
		configs, _ := c.BrokerConfigs(ctx, brokers[0].NodeID)
		for _, conf := range configs {
			setting[conf.Name] = deref(conf.Value)
		}
	}
	if prefix := setting["errors.deadletterqueue.topic.name.prefix"]; !strings.HasPrefix(topic, prefix) {
		return fmt.Sprintf("On this cluster the name has to start with %s (errors.deadletterqueue.topic.name.prefix). Kafka would drop the messages otherwise.", prefix), nil
	}
	configs, err := c.TopicConfigs(ctx, topic)
	if errors.Is(err, kerr.UnknownTopicOrPartition) {
		if setting["errors.deadletterqueue.auto.create.topics.enable"] == "true" {
			return "", nil
		}
		return fmt.Sprintf("The topic %s does not exist. Create it first, with errors.deadletterqueue.group.enable set to true.", topic), nil
	}
	for _, conf := range configs {
		if conf.Name == "errors.deadletterqueue.group.enable" && deref(conf.Value) != "true" {
			return fmt.Sprintf("The topic %s does not take dead letters yet. Set errors.deadletterqueue.group.enable to true in its settings first.", topic), nil
		}
	}
	return "", err
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
