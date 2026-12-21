package service

import (
	"context"
	"errors"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

// Connections gives other services a Kafka client for a cluster ID, and turns
// Kafka errors into messages for the user.
type Connections struct {
	clusters *Clusters
	pool     *kafka.Pool
}

func NewConnections(clusters *Clusters, pool *kafka.Pool) *Connections {
	clusters.OnChange(pool.Drop)
	return &Connections{clusters: clusters, pool: pool}
}

func (s *Connections) client(ctx context.Context, id string) (*kafka.Client, cluster.Cluster, error) {
	c, err := s.clusters.Get(ctx, id)
	if err != nil {
		return nil, c, err
	}
	cl, err := s.pool.Get(c)
	return cl, c, err
}

// explain finds out why a request failed. A shared client only reports that it
// ran out of time, so if Kafka gave no answer this checks the connection.
func (s *Connections) explain(ctx context.Context, c cluster.Cluster, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*Error](err); ok {
		return err
	}
	if !kafka.Answered(err) {
		if _, checkErr := s.clusters.run(ctx, c); checkErr != nil {
			return checkErr
		}
	}
	return &Error{Code: CodeKafka, Message: kafka.Explain(err)}
}
