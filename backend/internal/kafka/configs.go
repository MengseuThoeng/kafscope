package kafka

import (
	"cmp"
	"context"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Source says where the value of a setting comes from.
type Source string

const (
	SourceDefault        Source = "default"
	SourceStatic         Source = "static"          // the broker's own config file
	SourceDynamicBroker  Source = "dynamic_broker"  // set for one broker while running
	SourceDynamicCluster Source = "dynamic_cluster" // set for all brokers while running
	SourceTopic          Source = "topic"
	SourceGroup          Source = "group"
	SourceOther          Source = "other"
)

type Config struct {
	Name string
	// Value is nil when Kafka hides it because it is sensitive.
	Value     *string
	Sensitive bool
	Source    Source
	// Default is the value that applies when a topic or group does not set its own. It is
	// nil if Kafka did not tell, as for retention.ms, which brokers usually work
	// out from log.retention.hours.
	Default *string
}

// BrokerConfigs reads all settings of one broker, sorted by name.
func (c *Client) BrokerConfigs(ctx context.Context, broker int32) ([]Config, error) {
	resources, err := c.adm.DescribeBrokerConfigs(ctx, broker)
	return toConfigs(resources, err)
}

func toConfigs(resources kadm.ResourceConfigs, err error) ([]Config, error) {
	if err != nil {
		return nil, err
	}
	var configs []Config
	for _, r := range resources {
		if r.Err != nil {
			return nil, withMessage(r.Err, r.ErrMessage)
		}
		for _, conf := range r.Configs {
			configs = append(configs, toConfig(conf))
		}
	}
	slices.SortFunc(configs, func(a, b Config) int { return cmp.Compare(a.Name, b.Name) })
	return configs, nil
}

func toConfig(c kadm.Config) Config {
	out := Config{Name: c.Key, Value: c.Value, Sensitive: c.Sensitive, Source: SourceOther}
	if c.Sensitive {
		out.Value = nil // Kafka already leaves it out, this makes sure
	}
	for _, syn := range c.Synonyms {
		if syn.Source != kmsg.ConfigSourceDynamicTopicConfig && syn.Source != kmsg.ConfigSourceGroupConfig {
			if !c.Sensitive {
				out.Default = syn.Value
			}
			break
		}
	}
	switch c.Source {
	case kmsg.ConfigSourceDefaultConfig:
		out.Source = SourceDefault
	case kmsg.ConfigSourceStaticBrokerConfig:
		out.Source = SourceStatic
	case kmsg.ConfigSourceDynamicBrokerConfig:
		out.Source = SourceDynamicBroker
	case kmsg.ConfigSourceDynamicDefaultBrokerConfig:
		out.Source = SourceDynamicCluster
	case kmsg.ConfigSourceDynamicTopicConfig:
		out.Source = SourceTopic
	case kmsg.ConfigSourceGroupConfig:
		out.Source = SourceGroup
	}
	return out
}
