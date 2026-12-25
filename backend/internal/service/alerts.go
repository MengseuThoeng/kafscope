package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/alert"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

const (
	maxRules      = 100
	maxRuleLag    = 1_000_000_000_000
	maxRuleWait   = 24 * 60
	maxRuleGroup  = 300
	maxPastAlerts = 50
	// giveUp is when a notification that can't be sent is old news.
	giveUp = time.Hour
)

// evaluate starts, updates and ends the alerts of a cluster.
func (s *Monitor) evaluate(ctx context.Context, id string, groups []kafka.Group, now time.Time) error {
	rules, err := s.store.AlertRules(ctx, id)
	if err != nil {
		return err
	}
	firing, err := s.store.FiringAlerts(ctx, id)
	if err != nil {
		return err
	}
	open := map[overKey]alert.Alert{}
	for _, a := range firing {
		open[overKey{a.RuleID, a.Group}] = a
	}
	s.mu.Lock()
	before := s.over[id]
	s.mu.Unlock()
	over := map[overKey]time.Time{}
	var changed []alert.Alert
	for _, r := range rules {
		matches := r.Matcher()
		for _, g := range groups {
			if !matches(g.Name) {
				continue
			}
			key := overKey{r.ID, g.Name}
			a, isOpen := open[key]
			lag, known := g.Lag()
			if lag <= r.Lag {
				if known {
					continue // an open one ends below
				}
				// It can't be told, so everything stays as it was.
				delete(open, key)
				if since, ok := before[key]; ok {
					over[key] = since
				}
				continue
			}
			since, ok := before[key]
			if !ok {
				since = now
			}
			over[key] = since
			switch {
			case isOpen:
				a.Lag, a.Peak = lag, max(a.Peak, lag)
				changed = append(changed, a)
				delete(open, key)
			case now.Sub(since) >= time.Duration(r.Minutes)*time.Minute:
				changed = append(changed, alert.Alert{
					RuleID: r.ID, Group: g.Name, Limit: r.Lag, Minutes: r.Minutes, Lag: lag, Peak: lag, Started: now,
				})
			}
		}
	}
	// What is left is not over a limit anymore, or its group is gone.
	for _, a := range open {
		if i := slices.IndexFunc(groups, func(g kafka.Group) bool { return g.Name == a.Group }); i >= 0 {
			a.Lag, _ = groups[i].Lag()
		}
		a.Ended = now
		changed = append(changed, a)
	}
	if len(changed) > 0 {
		if err := s.store.SaveAlerts(ctx, changed); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.over[id] = over
	s.mu.Unlock()
	return nil
}

// notify sends what nobody was told about yet. If that fails, the next round
// tries again.
func (s *Monitor) notify(ctx context.Context, clusterNames map[string]string, now time.Time) {
	fail := func(err error) {
		if ctx.Err() == nil {
			slog.Error("send alerts", "error", err)
		}
	}
	notices, err := s.store.UntoldNotices(ctx)
	if err != nil {
		fail(err)
		return
	}
	if len(notices) == 0 {
		return
	}
	hook, err := s.store.Webhook(ctx)
	if errors.Is(err, store.ErrNoWebhook) {
		if err := s.store.MarkTold(ctx, notices); err != nil {
			fail(err)
		}
		return
	}
	if err != nil {
		fail(err)
		return
	}
	var fresh, old []alert.Notice
	for _, n := range notices {
		n.ClusterName = clusterNames[n.ClusterID]
		at := n.Started
		if n.End {
			at = n.Ended
		}
		if now.Sub(at) > giveUp {
			old = append(old, n)
		} else {
			fresh = append(fresh, n)
		}
	}
	if len(fresh) > 0 {
		err := hook.Send(ctx, fresh)
		s.sent(err)
		if err != nil {
			fail(err)
			fresh = nil
		}
	}
	if err := s.store.MarkTold(ctx, append(old, fresh...)); err != nil {
		fail(err)
	}
}

func (s *Monitor) sent(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sendProblem = ""
	if err != nil {
		s.sendProblem = err.Error()
	}
}

// AlertState is everything about the alerts of a cluster.
type AlertState struct {
	// Off is true if lag is not recorded, so no alert can fire.
	Off bool
	// Problem says why the cluster can't be checked right now.
	Problem string
	Rules   []alert.Rule
	Firing  []alert.Alert
	// Past are the last ones that ended.
	Past []alert.Alert
}

func (s *Monitor) Alerts(ctx context.Context, id string) (AlertState, error) {
	out := AlertState{Off: s.keep == 0}
	if _, err := s.groups.conns.clusters.Get(ctx, id); err != nil {
		return out, err
	}
	s.mu.Lock()
	out.Problem = s.problems[id]
	s.mu.Unlock()
	var err error
	if out.Rules, err = s.store.AlertRules(ctx, id); err != nil {
		return out, err
	}
	if out.Firing, err = s.store.FiringAlerts(ctx, id); err != nil {
		return out, err
	}
	out.Past, err = s.store.PastAlerts(ctx, id, maxPastAlerts)
	return out, err
}

// CreateRule works on read-only clusters too, because it changes nothing there.
func (s *Monitor) CreateRule(ctx context.Context, r alert.Rule) (alert.Rule, error) {
	c, err := s.checkRule(ctx, &r)
	if err != nil {
		return r, err
	}
	rules, err := s.store.AlertRules(ctx, r.ClusterID)
	if err != nil {
		return r, err
	}
	if len(rules) >= maxRules {
		return r, &Error{Code: CodeInvalid, Message: fmt.Sprintf("A cluster can have %d alert rules. Remove one first, or use * in a group name to cover several.", maxRules)}
	}
	r.ID = newID()
	err = s.store.CreateAlertRule(ctx, r)
	s.recordRule(ctx, "alert.create", c, r, err)
	return r, err
}

func (s *Monitor) UpdateRule(ctx context.Context, r alert.Rule) (alert.Rule, error) {
	c, err := s.checkRule(ctx, &r)
	if err != nil {
		return r, err
	}
	err = ruleError(s.store.UpdateAlertRule(ctx, r))
	s.recordRule(ctx, "alert.update", c, r, err)
	return r, err
}

// DeleteRule also removes its alerts, without a notification.
func (s *Monitor) DeleteRule(ctx context.Context, clusterID, id string) error {
	c, err := s.groups.conns.clusters.Get(ctx, clusterID)
	if err != nil {
		return err
	}
	if err := editable(ctx, c); err != nil {
		return err
	}
	rules, err := s.store.AlertRules(ctx, clusterID)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(rules, func(r alert.Rule) bool { return r.ID == id })
	if i < 0 {
		return ruleError(store.ErrRuleNotFound)
	}
	err = ruleError(s.store.DeleteAlertRule(ctx, clusterID, id))
	s.recordRule(ctx, "alert.delete", c, rules[i], err)
	return err
}

func (s *Monitor) recordRule(ctx context.Context, action string, c cluster.Cluster, r alert.Rule, err error) {
	s.audit().record(ctx, account.Event{
		Action: action, ClusterID: c.ID, ClusterName: c.Name, Target: r.Group,
		Details: fmt.Sprintf("More than %s behind for %s", plural(r.Lag, "message"), plural(r.Minutes, "minute")),
	}, err)
}

func (s *Monitor) audit() *Audit { return s.groups.conns.clusters.audit }

func (s *Monitor) checkRule(ctx context.Context, r *alert.Rule) (cluster.Cluster, error) {
	c, err := s.groups.conns.clusters.Get(ctx, r.ClusterID)
	if err != nil {
		return c, err
	}
	if err := editable(ctx, c); err != nil {
		return c, err
	}
	r.Group = strings.TrimSpace(r.Group)
	switch {
	case r.Group == "":
		err = &Error{Code: CodeInvalid, Field: "group", Message: "Enter a group name, or * for all groups."}
	case len(r.Group) > maxRuleGroup || !utf8.ValidString(r.Group):
		err = &Error{Code: CodeInvalid, Field: "group", Message: "Use a shorter group name."}
	case r.Lag < 0 || r.Lag > maxRuleLag:
		err = &Error{Code: CodeInvalid, Field: "lag", Message: "Enter a number of messages, 0 or more."}
	case r.Minutes < 0 || r.Minutes > maxRuleWait:
		err = &Error{Code: CodeInvalid, Field: "minutes", Message: fmt.Sprintf("Use a number from 0 to %d.", maxRuleWait)}
	}
	return c, err
}

func ruleError(err error) error {
	if errors.Is(err, store.ErrRuleNotFound) {
		return &Error{Code: CodeRuleNotFound, Message: "This alert rule does not exist. It may have been removed."}
	}
	return err
}

// Notifications says where alerts are sent, without the secret address.
type Notifications struct {
	// Host is empty if they are not sent anywhere.
	Host   string
	Format alert.Format
	// Problem says why the last one could not be sent.
	Problem string
}

func (s *Monitor) Notifications(ctx context.Context) (Notifications, error) {
	h, err := s.store.Webhook(ctx)
	if errors.Is(err, store.ErrNoWebhook) {
		return Notifications{}, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return Notifications{Host: h.Host(), Format: h.Format, Problem: s.sendProblem}, err
}

func checkWebhook(h *alert.Webhook) error {
	h.URL = strings.TrimSpace(h.URL)
	if !slices.Contains([]alert.Format{alert.Slack, alert.Discord, alert.JSON}, h.Format) {
		return &Error{Code: CodeInvalid, Field: "format", Message: "Choose slack, discord or json."}
	}
	if message := h.Validate(); message != "" {
		return &Error{Code: CodeInvalid, Field: "url", Message: message}
	}
	return nil
}

func (s *Monitor) SetNotifications(ctx context.Context, h alert.Webhook) error {
	if err := checkWebhook(&h); err != nil {
		return err
	}
	err := s.store.SetWebhook(ctx, h)
	if err == nil {
		s.sent(nil)
	}
	s.audit().record(ctx, account.Event{Action: "notifications.update", Target: h.Host()}, err)
	return err
}

func (s *Monitor) DeleteNotifications(ctx context.Context) error {
	err := s.store.DeleteWebhook(ctx)
	if err == nil {
		s.sent(nil)
	}
	s.audit().record(ctx, account.Event{Action: "notifications.delete"}, err)
	return err
}

// TestNotifications sends a message to h, or to the saved one if it has no URL.
func (s *Monitor) TestNotifications(ctx context.Context, h alert.Webhook) error {
	if h.URL == "" {
		var err error
		if h, err = s.store.Webhook(ctx); errors.Is(err, store.ErrNoWebhook) {
			return &Error{Code: CodeInvalid, Field: "url", Message: "Enter the address of the webhook."}
		} else if err != nil {
			return err
		}
	} else if err := checkWebhook(&h); err != nil {
		return err
	}
	if err := h.SendTest(ctx); err != nil {
		return &Error{Code: CodeNotSent, Message: err.Error()}
	}
	return nil
}
