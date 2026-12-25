package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/alert"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

const (
	sampleEvery = time.Minute
	// sampleTimeout leaves time to say why a cluster can't be read.
	sampleTimeout = 25 * time.Second
	// fineKeep is how long the lag of each minute is kept.
	fineKeep = 24 * time.Hour
	// maxSamples limits what one cluster adds each minute.
	maxSamples = 5000
	// maxClusters are read at the same time.
	maxClusters = 8
	maxPoints   = 720
)

type monitorStore interface {
	RecordLag(ctx context.Context, clusterID string, at time.Time, samples []alert.Sample) error
	Lag(ctx context.Context, clusterID, group, topic string, from time.Time, bucket time.Duration, fine bool) ([]alert.Point, error)
	LagTopics(ctx context.Context, clusterID, group string) ([]string, error)
	PruneLag(ctx context.Context, fine, coarse time.Time) error
	DeleteLag(ctx context.Context, clusterID string) error

	AlertRules(ctx context.Context, clusterID string) ([]alert.Rule, error)
	CreateAlertRule(ctx context.Context, r alert.Rule) error
	UpdateAlertRule(ctx context.Context, r alert.Rule) error
	DeleteAlertRule(ctx context.Context, clusterID, id string) error
	FiringAlerts(ctx context.Context, clusterID string) ([]alert.Alert, error)
	PastAlerts(ctx context.Context, clusterID string, limit int) ([]alert.Alert, error)
	SaveAlerts(ctx context.Context, alerts []alert.Alert) error
	UntoldNotices(ctx context.Context) ([]alert.Notice, error)
	MarkTold(ctx context.Context, notices []alert.Notice) error

	Webhook(ctx context.Context) (alert.Webhook, error)
	SetWebhook(ctx context.Context, h alert.Webhook) error
	DeleteWebhook(ctx context.Context) error
}

// Monitor reads the consumer lag of all clusters every minute. It keeps the
// history, and fires alerts.
type Monitor struct {
	groups *Groups
	store  monitorStore
	// keep is how long the history goes back. Zero turns the monitor off.
	keep time.Duration

	mu sync.Mutex
	// problems says why a cluster could not be read the last time.
	problems map[string]string
	// over is since when a rule and a group are over the limit, by cluster.
	over map[string]map[overKey]time.Time
	// sendProblem says why the last notification failed.
	sendProblem string
}

type overKey struct{ rule, group string }

func NewMonitor(groups *Groups, store monitorStore, keep time.Duration) *Monitor {
	s := &Monitor{groups: groups, store: store, keep: keep, problems: map[string]string{}, over: map[string]map[overKey]time.Time{}}
	groups.conns.clusters.OnChange(s.clusterChanged)
	return s
}

// clusterChanged forgets a cluster that was removed.
func (s *Monitor) clusterChanged(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	_, err := s.groups.conns.clusters.Get(ctx, id)
	if e, ok := errors.AsType[*Error](err); !ok || e.Code != CodeNotFound {
		return
	}
	s.mu.Lock()
	delete(s.problems, id)
	delete(s.over, id)
	s.mu.Unlock()
	if err := s.store.DeleteLag(ctx, id); err != nil {
		slog.Error("delete lag history", "cluster", id, "error", err)
	}
}

// Run works until ctx is done.
func (s *Monitor) Run(ctx context.Context) {
	if s.keep == 0 {
		return
	}
	var pruned time.Time
	for ctx.Err() == nil {
		now := time.Now()
		s.round(ctx, now)
		if now.Sub(pruned) >= time.Hour {
			pruned = now
			if err := s.store.PruneLag(ctx, now.Add(-fineKeep), now.Add(-s.keep)); err != nil && ctx.Err() == nil {
				slog.Error("clean up lag history", "error", err)
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Until(time.Now().Truncate(sampleEvery).Add(sampleEvery))):
		}
	}
}

// round reads every cluster once and then sends notifications.
func (s *Monitor) round(ctx context.Context, now time.Time) {
	clusters, err := s.groups.conns.clusters.List(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Error("list clusters to read their lag", "error", err)
		}
		return
	}
	now = now.Truncate(sampleEvery)
	var wg sync.WaitGroup
	free := make(chan struct{}, maxClusters)
	for _, c := range clusters {
		free <- struct{}{}
		wg.Go(func() {
			defer func() { <-free }()
			sampleCtx, cancel := context.WithTimeout(ctx, sampleTimeout)
			defer cancel()
			err := s.sample(sampleCtx, c, now)
			if ctx.Err() == nil {
				s.report(c, err)
			}
		})
	}
	wg.Wait()
	names := map[string]string{}
	for _, c := range clusters {
		names[c.ID] = c.Name
	}
	s.notify(ctx, names, now)
}

// report remembers why a cluster can't be read, and logs it once.
func (s *Monitor) report(c cluster.Cluster, err error) {
	problem := ""
	if e, ok := errors.AsType[*Error](err); ok {
		problem = e.Message
	} else if err != nil {
		problem = "Unexpected error. The server log has the details."
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if problem != "" && problem != s.problems[c.ID] {
		slog.Warn("can't read consumer lag", "cluster", c.Name, "error", err)
	}
	s.problems[c.ID] = problem
}

func (s *Monitor) sample(ctx context.Context, c cluster.Cluster, now time.Time) (err error) {
	// Nothing else would catch a panic here, and it would end the server.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
	}()
	groups, err := s.groups.load(ctx, c.ID)
	if err != nil {
		return err
	}
	samples := lagSamples(groups)
	if len(samples) > maxSamples {
		samples = samples[:maxSamples]
	}
	if err := s.store.RecordLag(ctx, c.ID, now, samples); err != nil {
		return err
	}
	return s.evaluate(ctx, c.ID, groups, now)
}

// lagSamples has the total of each group first, and then their topics. Unknown
// lag is left out, so that it shows up as a gap and not as a drop.
func lagSamples(groups []kafka.Group) []alert.Sample {
	var totals, topics []alert.Sample
	for _, g := range groups {
		if len(g.Offsets) == 0 {
			continue
		}
		if total, known := g.Lag(); known {
			totals = append(totals, alert.Sample{Group: g.Name, Lag: total})
		}
		if g.Offsets[0].Topic == g.Offsets[len(g.Offsets)-1].Topic {
			continue // the total says it all
		}
		for i := 0; i < len(g.Offsets); {
			sum, known, topic := int64(0), true, g.Offsets[i].Topic
			for ; i < len(g.Offsets) && g.Offsets[i].Topic == topic; i++ {
				if lag := g.Offsets[i].Lag; lag != nil {
					sum += *lag
				} else {
					known = false
				}
			}
			if known {
				topics = append(topics, alert.Sample{Group: g.Name, Topic: topic, Lag: sum})
			}
		}
	}
	return append(totals, topics...)
}

// LagHistory is the lag of a group over time.
type LagHistory struct {
	// Days is how far it can go back. Zero means that nothing is recorded.
	Days int
	From time.Time
	To   time.Time
	// Step is the time between two points. A larger distance is a gap.
	Step   time.Duration
	Points []alert.Point
	// Topics have a history of their own. It is empty if there is only one.
	Topics []string
}

// History covers the last hours. topic is empty for the total.
func (s *Monitor) History(ctx context.Context, id, group, topic string, hours int) (LagHistory, error) {
	out := LagHistory{Days: int(s.keep / (24 * time.Hour)), To: time.Now(), Topics: []string{}}
	if _, err := s.groups.conns.clusters.Get(ctx, id); err != nil || s.keep == 0 {
		return out, err
	}
	if hours < 1 || hours > out.Days*24 {
		return out, &Error{Code: CodeInvalid, Field: "hours", Message: fmt.Sprintf("Use a number from 1 to %d.", out.Days*24)}
	}
	span := time.Duration(hours) * time.Hour
	fine := span <= fineKeep
	out.Step = time.Minute
	if !fine {
		out.Step = 10 * time.Minute
	}
	for span/out.Step > maxPoints {
		out.Step *= 2
	}
	out.From = out.To.Add(-span)
	var err error
	if out.Points, err = s.store.Lag(ctx, id, group, topic, out.From, out.Step, fine); err != nil {
		return out, err
	}
	out.Topics, err = s.store.LagTopics(ctx, id, group)
	return out, err
}
