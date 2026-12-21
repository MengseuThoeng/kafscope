package service

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

const (
	// metadataTTL keeps several open pages from each asking Kafka.
	metadataTTL    = 5 * time.Second
	requestTimeout = 10 * time.Second
)

// Health sums up the partitions of a cluster.
type Health string

const (
	// Healthy means that every replica is in sync.
	Healthy Health = "healthy"
	// Degraded means that all data is available, but with fewer copies.
	Degraded Health = "degraded"
	// Critical means that some partitions can't be read or written.
	Critical Health = "critical"
)

type Overview struct {
	kafka.Snapshot
	Health Health
	// OfflinePartitions have no leader. UnderReplicated counts the others that
	// lack an in-sync replica.
	OfflinePartitions int
	UnderReplicated   int
}

// Brokers reports on the brokers and the health of a cluster.
type Brokers struct {
	conns     *Connections
	overviews *cache[Overview]
}

func NewBrokers(conns *Connections) *Brokers {
	b := &Brokers{conns: conns, overviews: newCache[Overview](metadataTTL, requestTimeout)}
	conns.clusters.OnChange(b.overviews.drop)
	return b
}

func (s *Brokers) Overview(ctx context.Context, id string) (Overview, error) {
	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return Overview{}, err
	}
	o, err := s.overviews.get(ctx, id, func(ctx context.Context) (Overview, error) {
		snapshot, err := cl.Snapshot(ctx)
		return assess(snapshot), err
	})
	return o, s.conns.explain(ctx, c, err)
}

func assess(s kafka.Snapshot) Overview {
	o := Overview{Snapshot: s, Health: Healthy}
	for _, p := range s.Problems {
		if p.Offline() {
			o.OfflinePartitions++
		} else {
			o.UnderReplicated++
		}
	}
	switch {
	case o.OfflinePartitions > 0:
		o.Health = Critical
	case o.UnderReplicated > 0:
		o.Health = Degraded
	}
	return o
}

// Configs returns the settings of one broker.
func (s *Brokers) Configs(ctx context.Context, id string, broker int32) ([]kafka.Config, error) {
	o, err := s.Overview(ctx, id)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(o.Brokers, func(b kafka.Broker) bool { return b.ID == broker })
	if i < 0 {
		return nil, &Error{Code: CodeBrokerNotFound, Message: fmt.Sprintf("This cluster has no broker %d.", broker)}
	}
	if !o.Brokers[i].Online {
		return nil, &Error{Code: CodeBrokerOffline, Message: fmt.Sprintf("Broker %d is offline, so its settings can't be read. Start it and try again.", broker)}
	}

	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	configs, err := cl.BrokerConfigs(reqCtx, broker)
	return configs, s.conns.explain(ctx, c, err)
}
