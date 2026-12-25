package api

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/alert"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

type historyResponse struct {
	// Days is how far it can go back. Zero means that nothing is recorded.
	Days int   `json:"days"`
	From int64 `json:"from"`
	To   int64 `json:"to"`
	// Step is the time between two points. A larger distance is a gap.
	Step int64 `json:"step"`
	// Points are pairs of a time and the highest lag from then on. All times
	// are in milliseconds.
	Points [][2]int64 `json:"points"`
	Topics []string   `json:"topics"`
}

type ruleResponse struct {
	ID      string `json:"id"`
	Group   string `json:"group"`
	Lag     int64  `json:"lag"`
	Minutes int    `json:"minutes"`
}

type alertResponse struct {
	ID      int64     `json:"id"`
	Rule    string    `json:"rule"`
	Group   string    `json:"group"`
	Limit   int64     `json:"limit"`
	Minutes int       `json:"minutes"`
	Lag     int64     `json:"lag"`
	Peak    int64     `json:"peak"`
	Started time.Time `json:"started"`
	// Ended is null while it is firing.
	Ended *time.Time `json:"ended"`
}

type alertsResponse struct {
	// Off is true if lag is not recorded, so no alert can fire.
	Off bool `json:"off"`
	// Problem says why the cluster can't be checked right now, or is empty.
	Problem string          `json:"problem"`
	Rules   []ruleResponse  `json:"rules"`
	Firing  []alertResponse `json:"firing"`
	Past    []alertResponse `json:"past"`
}

type notificationsResponse struct {
	// Host is empty if notifications are not sent anywhere.
	Host    string       `json:"host"`
	Format  alert.Format `json:"format"`
	Problem string       `json:"problem"`
}

type ruleRequest struct {
	Group   string `json:"group"`
	Lag     int64  `json:"lag"`
	Minutes int    `json:"minutes"`
}

type webhookRequest struct {
	URL    string       `json:"url"`
	Format alert.Format `json:"format"`
}

func toRule(r alert.Rule) ruleResponse { return ruleResponse{r.ID, r.Group, r.Lag, r.Minutes} }

func toAlerts(alerts []alert.Alert) []alertResponse {
	out := make([]alertResponse, len(alerts))
	for i, a := range alerts {
		out[i] = alertResponse{a.ID, a.RuleID, a.Group, a.Limit, a.Minutes, a.Lag, a.Peak, a.Started.UTC(), nil}
		if !a.Ended.IsZero() {
			ended := a.Ended.UTC()
			out[i].Ended = &ended
		}
	}
	return out
}

func alertRoutes(r chi.Router, s *service.Monitor) {
	r.Get("/{id}/groups/{group}/lag", handle(http.StatusOK, func(r *http.Request) (any, error) {
		hours, _ := strconv.Atoi(r.URL.Query().Get("hours"))
		h, err := s.History(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "group"), r.URL.Query().Get("topic"), hours)
		out := historyResponse{
			Days: h.Days, From: h.From.UnixMilli(), To: h.To.UnixMilli(), Step: h.Step.Milliseconds(),
			Points: make([][2]int64, len(h.Points)), Topics: h.Topics,
		}
		for i, p := range h.Points {
			out.Points[i] = [2]int64{p.Time.UnixMilli(), p.Lag}
		}
		return out, err
	}))
	r.Get("/{id}/alerts", handle(http.StatusOK, func(r *http.Request) (any, error) {
		a, err := s.Alerts(r.Context(), chi.URLParam(r, "id"))
		out := alertsResponse{Off: a.Off, Problem: a.Problem, Rules: make([]ruleResponse, len(a.Rules)), Firing: toAlerts(a.Firing), Past: toAlerts(a.Past)}
		for i, rule := range a.Rules {
			out.Rules[i] = toRule(rule)
		}
		return out, err
	}))
	save := func(status int, f func(*http.Request, alert.Rule) (alert.Rule, error)) http.HandlerFunc {
		return handle(status, func(r *http.Request) (any, error) {
			var req ruleRequest
			if err := readJSON(r, &req); err != nil {
				return nil, err
			}
			rule, err := f(r, alert.Rule{
				ID: chi.URLParam(r, "rule"), ClusterID: chi.URLParam(r, "id"), Group: req.Group, Lag: req.Lag, Minutes: req.Minutes,
			})
			return toRule(rule), err
		})
	}
	r.Post("/{id}/alerts", save(http.StatusCreated, func(r *http.Request, rule alert.Rule) (alert.Rule, error) {
		return s.CreateRule(r.Context(), rule)
	}))
	r.Put("/{id}/alerts/{rule}", save(http.StatusOK, func(r *http.Request, rule alert.Rule) (alert.Rule, error) {
		return s.UpdateRule(r.Context(), rule)
	}))
	r.Delete("/{id}/alerts/{rule}", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		return nil, s.DeleteRule(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "rule"))
	}))
}

// notificationRoutes are for admins, because they decide where data is sent.
func notificationRoutes(r chi.Router, s *service.Monitor) {
	r.Get("/notifications", handle(http.StatusOK, func(r *http.Request) (any, error) {
		n, err := s.Notifications(r.Context())
		return notificationsResponse(n), err
	}))
	send := func(f func(*http.Request, alert.Webhook) error) http.HandlerFunc {
		return handle(http.StatusNoContent, func(r *http.Request) (any, error) {
			var req webhookRequest
			if err := readJSON(r, &req); err != nil {
				return nil, err
			}
			return nil, f(r, alert.Webhook(req))
		})
	}
	r.Put("/notifications", send(func(r *http.Request, h alert.Webhook) error { return s.SetNotifications(r.Context(), h) }))
	r.Post("/notifications/test", send(func(r *http.Request, h alert.Webhook) error { return s.TestNotifications(r.Context(), h) }))
	r.Delete("/notifications", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		return nil, s.DeleteNotifications(r.Context())
	}))
}
