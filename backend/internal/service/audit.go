package service

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
)

const maxDetails = 500

type auditStore interface {
	AddEvent(ctx context.Context, e account.Event, oldest time.Time) error
	Events(ctx context.Context, search string, offset, limit int) ([]account.Event, int, error)
}

// Audit records who changed what. Events also go to the server log, where users
// of Kafscope can't reach them.
type Audit struct {
	store auditStore
	keep  time.Duration
}

func NewAudit(store auditStore, keep time.Duration) *Audit { return &Audit{store, keep} }

type actorKey struct{}

// WithActor says who acts in ctx. The name is empty if login is off.
func WithActor(ctx context.Context, u account.User) context.Context {
	return context.WithValue(ctx, actorKey{}, u)
}

// roleOn returns what whoever acts in ctx may do on a cluster. Kafscope itself,
// such as the monitor, acts without a user and may do everything.
func roleOn(ctx context.Context, clusterID string) account.Role {
	if u, ok := ctx.Value(actorKey{}).(account.User); ok {
		return u.On(clusterID)
	}
	return account.Admin
}

func actor(ctx context.Context) account.User {
	u, _ := ctx.Value(actorKey{}).(account.User)
	return u
}

// recorded are the failures worth keeping. With the others, such as a typo in a
// name, nothing was tried.
var recorded = []Code{CodeReadOnly, CodeKafka, CodeUnreachable, CodeConnect, CodeRegistry, CodeSignIn}

// record writes e, with the user from ctx unless it has one. It does not fail,
// because the change has happened by now. A nil Audit records nothing.
func (s *Audit) record(ctx context.Context, e account.Event, err error) {
	if s == nil {
		return
	}
	if err != nil {
		known, ok := errors.AsType[*Error](err)
		switch {
		case ok && !slices.Contains(recorded, known.Code):
			return
		case ok:
			e.Error = known.Message
		case ctx.Err() != nil:
			e.Error = "The request was cancelled, so this may not have finished."
		default:
			e.Error = "Unexpected error. The server log has the details."
		}
	}
	e.Time = time.Now()
	if e.User == "" {
		e.User = actor(ctx).Name
	}
	e.Details = shorten(e.Details)
	e.Error = shorten(e.Error)
	slog.Info("audit", "user", e.User, "action", e.Action, "cluster", e.ClusterID, "target", e.Target, "details", e.Details, "error", e.Error)

	// Closing the browser must not lose the entry.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
	defer cancel()
	if err := s.store.AddEvent(ctx, e, e.Time.Add(-s.keep)); err != nil {
		slog.Error("write audit log", "action", e.Action, "error", err)
	}
}

func shorten(s string) string {
	s = strings.ToValidUTF8(s, "")
	if r := []rune(s); len(r) > maxDetails {
		return string(r[:maxDetails]) + "…"
	}
	return s
}

type EventPage struct {
	Events   []account.Event
	Total    int
	Page     int
	PageSize int
}

// List returns the newest events first. Every word of search has to match.
func (s *Audit) List(ctx context.Context, search string, page int) (EventPage, error) {
	if len(search) > maxSearch {
		return EventPage{}, &Error{Code: CodeInvalid, Field: "search", Message: "Use a shorter search."}
	}
	p := EventPage{Page: min(max(1, page), 1_000_000), PageSize: defaultPageSize}
	var err error
	p.Events, p.Total, err = s.store.Events(ctx, search, (p.Page-1)*p.PageSize, p.PageSize)
	return p, err
}
