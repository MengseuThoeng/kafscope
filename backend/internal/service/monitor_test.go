package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/alert"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

func newMonitor(t *testing.T, groups *Groups) *Monitor {
	t.Helper()
	st, ok := groups.conns.clusters.store.(*store.Store)
	if !ok {
		t.Fatal("needs the real store")
	}
	return NewMonitor(groups, st, 7*24*time.Hour)
}

func behind(name string, lags ...int64) kafka.Group {
	g := kafka.Group{Name: name}
	for i, lag := range lags {
		o := kafka.GroupOffset{Topic: "orders", Partition: int32(i)}
		if lag >= 0 {
			o.Lag = &lag
		}
		g.Offsets = append(g.Offsets, o)
	}
	return g
}

func TestMonitorRecordsLag(t *testing.T) {
	clusters, groups := setupGroups(t)
	s := newMonitor(t, groups)
	ctx := t.Context()
	s.round(ctx, time.Now())

	h, err := s.History(ctx, "env-fake", "billing", "", 1)
	if err != nil || len(h.Points) != 1 || h.Step != time.Minute || h.Days != 7 {
		t.Fatalf("got %+v, %v", h, err)
	}
	g, err := groups.Get(ctx, "env-fake", "billing")
	if err != nil {
		t.Fatal(err)
	}
	if total, _ := g.Lag(); h.Points[0].Lag != total || total == 0 {
		t.Errorf("got %d, want %d", h.Points[0].Lag, total)
	}
	if strings.Join(h.Topics, " ") != "audit orders" {
		t.Errorf("got topics %v", h.Topics)
	}
	if h, err := s.History(ctx, "env-fake", "billing", "audit", 1); err != nil || len(h.Points) != 1 || h.Points[0].Lag != 1 {
		t.Errorf("got %+v, %v", h, err)
	}
	if h, err := s.History(ctx, "env-fake", "shipping", "", 168); err != nil || len(h.Points) != 1 || h.Points[0].Lag != 0 || len(h.Topics) != 0 {
		t.Errorf("got %+v, %v", h, err)
	}
	for _, hours := range []int{0, 169} {
		_, err := s.History(ctx, "env-fake", "billing", "", hours)
		wantCode(t, err, CodeInvalid, "hours")
	}
	_, err = s.History(ctx, "nope", "billing", "", 1)
	wantCode(t, err, CodeNotFound, "")

	// A removed cluster takes its history and rules along.
	c, err := clusters.Create(ctx, input("Prod"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.store.RecordLag(ctx, c.ID, time.Now(), []alert.Sample{{Group: "a", Lag: 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateRule(ctx, alert.Rule{ClusterID: c.ID, Group: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := clusters.Delete(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	rules, _ := s.store.AlertRules(ctx, c.ID)
	points, _ := s.store.Lag(ctx, c.ID, "a", "", time.Time{}, time.Minute, true)
	if len(rules) != 0 || len(points) != 0 {
		t.Errorf("left %v, %v", rules, points)
	}
}

func TestMonitorKeepsHighestAndGaps(t *testing.T) {
	_, groups := setupGroups(t)
	s := newMonitor(t, groups)
	ctx, now := t.Context(), time.Now().Truncate(10*time.Minute)
	for i, lag := range []int64{5, 90, 7} {
		at := now.Add(time.Duration(i-20) * time.Minute)
		if err := s.store.RecordLag(ctx, "env-fake", at, lagSamples([]kafka.Group{behind("a", lag), behind("unknown", 1, -1)})); err != nil {
			t.Fatal(err)
		}
	}
	if h, err := s.History(ctx, "env-fake", "a", "", 48); err != nil || len(h.Points) != 1 || h.Points[0].Lag != 90 || h.Step != 10*time.Minute {
		t.Errorf("got %+v, %v", h, err)
	}
	if h, err := s.History(ctx, "env-fake", "a", "", 1); err != nil || len(h.Points) != 3 {
		t.Errorf("got %+v, %v", h, err)
	}
	if h, _ := s.History(ctx, "env-fake", "unknown", "", 1); len(h.Points) != 0 {
		t.Errorf("recorded unknown lag: %+v", h)
	}
	// Each minute goes first, then all of it.
	if err := s.store.PruneLag(ctx, now, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	fine, _ := s.History(ctx, "env-fake", "a", "", 1)
	coarse, _ := s.History(ctx, "env-fake", "a", "", 48)
	if len(fine.Points) != 0 || len(coarse.Points) != 1 {
		t.Errorf("kept %v and %v", fine.Points, coarse.Points)
	}
}

func TestAlerts(t *testing.T) {
	_, groups := setupGroups(t)
	s := newMonitor(t, groups)
	ctx, start := t.Context(), time.Now().Truncate(time.Minute)
	var bodies []string
	status := 200
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if status == 200 {
			bodies = append(bodies, string(b))
		}
		w.WriteHeader(status)
	}))
	defer hook.Close()
	if err := s.SetNotifications(ctx, alert.Webhook{URL: hook.URL + "/secret", Format: alert.Slack}); err != nil {
		t.Fatal(err)
	}

	rule, err := s.CreateRule(ctx, alert.Rule{ClusterID: "env-fake", Group: " bill* ", Lag: 1000, Minutes: 2})
	if err != nil || rule.Group != "bill*" {
		t.Fatalf("got %+v, %v", rule, err)
	}
	minute := 0
	step := func(firing int, all ...kafka.Group) {
		t.Helper()
		now := start.Add(time.Duration(minute) * time.Minute)
		minute++
		if err := s.evaluate(ctx, "env-fake", all, now); err != nil {
			t.Fatal(err)
		}
		s.notify(ctx, map[string]string{"env-fake": "Prod"}, now)
		a, err := s.Alerts(ctx, "env-fake")
		if err != nil || len(a.Firing) != firing {
			t.Fatalf("minute %d: got %+v, %v", minute-1, a, err)
		}
	}
	other := behind("shipping", 9000)
	step(0, behind("billing", 1001), other)
	step(0, behind("billing", 900), other) // starts over
	step(0, behind("billing", 1500), other)
	step(0, behind("billing", -1, 0), other) // unknown changes nothing
	step(1, behind("billing", 12345), other)
	step(1, behind("billing", 99999), other)
	step(1, behind("billing", -1), other)
	if len(bodies) != 1 || bodies[0] != `{"text":"Alert: billing on Prod is 12,345 messages behind. The limit is 1,000 for 2 minutes."}` {
		t.Fatalf("got %v", bodies)
	}

	// A failed notification is sent later, and the UI shows why it failed.
	status = 500
	step(0, behind("billing", 1000), other)
	if n, err := s.Notifications(ctx); err != nil || !strings.Contains(n.Problem, "500") || strings.Contains(n.Problem+n.Host, "secret") {
		t.Errorf("got %+v, %v", n, err)
	}
	status = 200
	step(0, behind("billing", 1000), other)
	step(0, behind("billing", 1000), other)
	if len(bodies) != 2 || bodies[1] != `{"text":"Resolved: billing on Prod. It was firing for 3 minutes, with up to 99,999 messages behind."}` {
		t.Errorf("got %v", bodies)
	}
	if n, _ := s.Notifications(ctx); n.Problem != "" {
		t.Errorf("got %+v", n)
	}

	// It also ends when the group is gone, and lag 0 with no wait fires at once.
	rule.Lag, rule.Minutes, rule.Group = 0, 0, "*"
	if _, err := s.UpdateRule(ctx, rule); err != nil {
		t.Fatal(err)
	}
	step(2, behind("billing", 1), other)
	step(1, other)
	a, _ := s.Alerts(ctx, "env-fake")
	if len(a.Past) != 2 || a.Past[1].Peak != 99999 {
		t.Errorf("got %+v", a.Past)
	}
	if err := s.DeleteRule(ctx, "env-fake", rule.ID); err != nil {
		t.Fatal(err)
	}
	wantCode(t, s.DeleteRule(ctx, "env-fake", rule.ID), CodeRuleNotFound, "")
	_, err = s.UpdateRule(ctx, rule)
	wantCode(t, err, CodeRuleNotFound, "")
	step(0, other)

	for field, r := range map[string]alert.Rule{
		"group": {Group: " "}, "lag": {Group: "a", Lag: -1}, "minutes": {Group: "a", Minutes: 1441},
	} {
		r.ClusterID = "env-fake"
		_, err := s.CreateRule(ctx, r)
		wantCode(t, err, CodeInvalid, field)
	}
}

func TestMonitorSaysWhenItCantRead(t *testing.T) {
	_, conns, k := setupKafka(t)
	k.Close()
	groups := NewGroups(conns)
	groups.all.timeout /= 10
	s := newMonitor(t, groups)
	s.round(t.Context(), time.Now())
	if a, err := s.Alerts(t.Context(), "env-fake"); err != nil || a.Problem == "" {
		t.Errorf("got %+v, %v", a, err)
	}
	// Run ends with its context.
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	s.Run(ctx)
}

func TestWebhookFormats(t *testing.T) {
	_, groups := setupGroups(t)
	s := newMonitor(t, groups)
	ctx := t.Context()
	var body map[string]any
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body = nil
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if r.URL.Path == "/moved" {
			http.Redirect(w, r, "/", http.StatusFound)
		}
	}))
	defer hook.Close()
	n := alert.Notice{Alert: alert.Alert{Group: "<!channel>", Lag: 5, Started: time.Now()}, ClusterName: "Prod"}
	send := func(f alert.Format, notices ...alert.Notice) {
		t.Helper()
		if err := (alert.Webhook{URL: hook.URL, Format: f}).Send(ctx, notices); err != nil {
			t.Fatal(err)
		}
	}
	send(alert.Slack, n)
	if text := body["text"].(string); strings.Contains(text, "<") {
		t.Errorf("not escaped: %s", text)
	}
	send(alert.Slack, make([]alert.Notice, 15)...)
	if text := body["text"].(string); strings.Count(text, "\n") != 10 || !strings.HasSuffix(text, "and 5 more") {
		t.Errorf("got %s", text)
	}
	send(alert.Discord, n)
	if body["content"] == nil || body["allowed_mentions"] == nil {
		t.Errorf("got %v", body)
	}
	n.End, n.Ended = true, time.Now()
	send(alert.JSON, n)
	if a := body["alerts"].([]any)[0].(map[string]any); a["status"] != "resolved" || a["group"] != "<!channel>" || a["endedAt"] == nil {
		t.Errorf("got %v", a)
	}

	wantCode(t, s.TestNotifications(ctx, alert.Webhook{Format: alert.Slack}), CodeInvalid, "url")
	wantCode(t, s.TestNotifications(ctx, alert.Webhook{URL: "ftp://x", Format: alert.Slack}), CodeInvalid, "url")
	wantCode(t, s.SetNotifications(ctx, alert.Webhook{URL: hook.URL, Format: "x"}), CodeInvalid, "format")
	wantCode(t, s.TestNotifications(ctx, alert.Webhook{URL: hook.URL + "/moved", Format: alert.Slack}), CodeNotSent, "")
	hook.Close()
	err := s.TestNotifications(ctx, alert.Webhook{URL: hook.URL + "/secret", Format: alert.Slack})
	wantCode(t, err, CodeNotSent, "")
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("shows the secret address: %v", err)
	}
	if err := s.DeleteNotifications(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Notifications(ctx); err != nil || n != (Notifications{}) {
		t.Errorf("got %+v, %v", n, err)
	}
}

// A big cluster must not take a noticeable part of the minute.
func TestRecordManySeries(t *testing.T) {
	_, groups := setupGroups(t)
	s := newMonitor(t, groups)
	samples := make([]alert.Sample, maxSamples)
	for i := range samples {
		samples[i] = alert.Sample{Group: "group-" + strings.Repeat("x", 30) + time.Duration(i).String(), Lag: int64(i)}
	}
	begin := time.Now()
	for i := range 3 {
		if err := s.store.RecordLag(t.Context(), "big", begin.Add(time.Duration(i)*time.Minute), samples); err != nil {
			t.Fatal(err)
		}
	}
	took := time.Since(begin) / 3
	t.Logf("%d series took %s", len(samples), took)
	if took > 10*time.Second {
		t.Errorf("too slow: %s", took)
	}
	if err := s.store.PruneLag(t.Context(), begin.Add(time.Hour), begin.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
}
