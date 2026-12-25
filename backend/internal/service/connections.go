package service

import (
	"context"
	"errors"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

const (
	// snapshotTTL keeps several open pages from each asking Kafka.
	snapshotTTL    = 5 * time.Second
	requestTimeout = 10 * time.Second
	// writeTimeout is longer, because a change may have to reach all brokers.
	writeTimeout = 30 * time.Second
)

// Connections gives other services a Kafka client for a cluster ID, and turns
// Kafka errors into messages for the user.
type Connections struct {
	clusters *Clusters
	pool     *kafka.Pool
	// snapshots is shared by all pages that show cluster state.
	snapshots *cache[kafka.Snapshot]
}

func NewConnections(clusters *Clusters, pool *kafka.Pool) *Connections {
	s := &Connections{clusters: clusters, pool: pool, snapshots: newCache[kafka.Snapshot](snapshotTTL, requestTimeout)}
	clusters.OnChange(pool.Drop)
	clusters.OnChange(s.snapshots.drop)
	return s
}

func (s *Connections) client(ctx context.Context, id string) (*kafka.Client, cluster.Cluster, error) {
	c, err := s.clusters.Get(ctx, id)
	if err != nil {
		return nil, c, err
	}
	cl, err := s.pool.Get(c)
	return cl, c, err
}

// snapshot returns the state of a cluster, at most a few seconds old.
func (s *Connections) snapshot(ctx context.Context, id string) (kafka.Snapshot, error) {
	cl, c, err := s.client(ctx, id)
	if err != nil {
		return kafka.Snapshot{}, err
	}
	snapshot, err := s.snapshots.get(ctx, id, cl.Snapshot)
	return snapshot, s.explain(ctx, c, err)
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

// write is the only way to change a cluster, so that read-only mode can't be
// missed. It also clears cached state and writes e to the audit log, whose
// Details f may still fill in.
func (s *Connections) write(ctx context.Context, id string, e *account.Event, f func(context.Context, *kafka.Client) error) error {
	cl, c, err := s.client(ctx, id)
	if err != nil {
		return err
	}
	e.ClusterID, e.ClusterName = c.ID, c.Name
	if err := writable(ctx, c); err != nil {
		s.clusters.audit.record(ctx, *e, err)
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	err = f(reqCtx, cl)
	// Even a failed change may have done something.
	s.snapshots.drop(id)
	err = s.explain(ctx, c, err)
	s.clusters.audit.record(ctx, *e, err)
	return err
}

func writable(ctx context.Context, c cluster.Cluster) error {
	if err := editable(ctx, c); err != nil {
		return err
	}
	if c.ReadOnly {
		return &Error{Code: CodeReadOnly, Message: c.Name + " is read-only in Kafscope, so nothing was changed."}
	}
	return nil
}

// editable refuses users who may only look at the cluster.
func editable(ctx context.Context, c cluster.Cluster) error {
	if !roleOn(ctx, c.ID).Includes(account.Editor) {
		return NeedsRole(account.Editor, true)
	}
	return nil
}

// NeedsRole is the answer to users without the role, on this cluster or at all.
func NeedsRole(role account.Role, onCluster bool) *Error {
	where := ""
	if onCluster {
		where = " on this cluster"
	}
	return &Error{Code: CodeNotAllowed, Message: "Your account can't do this. It needs the role " + string(role) + where + ". Ask an admin."}
}
