package api

import (
	"context"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

const (
	sessionCookie = "kafscope_session"
	maxLoginBody  = 8 << 10
)

// recheck is how soon a live view ends after its session did, or after the
// roles of its user changed.
var recheck = 15 * time.Second

type userResponse struct {
	ID   string       `json:"id"`
	Name string       `json:"name"`
	Role account.Role `json:"role"`
	// Clusters has the roles on single clusters, by ID. Role is for the others.
	Clusters map[string]account.Role `json:"clusters"`
	// SSO is true for someone who signs in with single sign-on.
	SSO bool `json:"sso"`
}

type sessionResponse struct {
	// Login is false until the first user exists. Everyone is an admin then.
	Login bool `json:"login"`
	// User is null if nobody is signed in.
	User *userResponse `json:"user"`
	// SSO is null if single sign-on is not set up.
	SSO *ssoResponse `json:"sso"`
	// Password is false if nobody can sign in with a password.
	Password bool `json:"password"`
}

type userListItem struct {
	userResponse
	// LastSeen is null for a user without an open session.
	LastSeen *time.Time `json:"lastSeen"`
}

type credentials struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type eventResponse struct {
	ID      int64     `json:"id"`
	Time    time.Time `json:"time"`
	User    string    `json:"user"`
	Action  string    `json:"action"`
	Cluster string    `json:"cluster"`
	Target  string    `json:"target"`
	Details string    `json:"details"`
	Error   string    `json:"error"`
}

type eventPageResponse struct {
	Events   []eventResponse `json:"events"`
	Total    int             `json:"total"`
	Page     int             `json:"page"`
	PageSize int             `json:"pageSize"`
}

func toUser(u account.User) userResponse {
	out := userResponse{u.ID, u.Name, u.Role, map[string]account.Role{}, u.SSO != ""}
	maps.Copy(out.Clusters, u.Clusters)
	return out
}

func sessionToken(r *http.Request) string {
	if c, err := r.Cookie(sessionCookie); err == nil {
		return c.Value
	}
	return ""
}

// secure reports whether the browser uses TLS. Without it, a secure cookie would
// never come back. The header is from a proxy, and a client that fakes it only
// hurts itself.
func secure(r *http.Request) bool {
	return r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

func setSession(w http.ResponseWriter, r *http.Request, token string) {
	c := &http.Cookie{
		Name: sessionCookie, Value: token, Path: "/api", MaxAge: int(service.SessionLife.Seconds()),
		HttpOnly: true, SameSite: http.SameSiteStrictMode,
		Secure: secure(r),
	}
	if token == "" {
		c.MaxAge = -1
	}
	http.SetCookie(w, c)
}

// authenticate puts the user into the context, and refuses everyone else.
func authenticate(auth *service.Auth) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := sessionToken(r)
			u, err := auth.Authenticate(r.Context(), token)
			if err != nil {
				fail(w, r, err)
				return
			}
			ctx := service.WithActor(r.Context(), u)
			if strings.HasSuffix(r.URL.Path, "/live") {
				// It stays open for hours, so check again now and then.
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				go func() {
					t := time.NewTicker(recheck)
					defer t.Stop()
					for {
						select {
						case <-ctx.Done():
							return
						case <-t.C:
							// The client then connects again, with its new role.
							if now, err := auth.Authenticate(ctx, token); err != nil || !now.SameAccess(u) {
								cancel()
								return
							}
						}
					}
				}()
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, userKey{}, u)))
		})
	}
}

type userKey struct{}

func currentUser(r *http.Request) account.User {
	u, _ := r.Context().Value(userKey{}).(account.User)
	return u
}

// allow refuses users whose role does not include role.
func allow(role account.Role) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !currentUser(r).Role.Includes(role) {
				fail(w, r, service.NeedsRole(role, false))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// clusterAccess covers every route below /clusters, so that a new one can't be
// forgotten: seeing a cluster needs a viewer, and what is not a plain read an
// editor. The service layer checks the same again for the cluster it uses.
func clusterAccess(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := currentUser(r)
		role, id := u.Role, clusterID(r)
		if id != "" {
			role = u.On(id)
			if !role.Includes(account.Viewer) {
				// The same answer as for one that does not exist.
				fail(w, r, service.ErrNoCluster)
				return
			}
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead && !role.Includes(account.Editor) {
			fail(w, r, service.NeedsRole(account.Editor, id != ""))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// clusterID reads the ID from the path below /clusters, before chi has found
// the route. It has to read it as param does.
func clusterID(r *http.Request) string {
	id, _, _ := strings.Cut(strings.TrimPrefix(chi.RouteContext(r.Context()).RoutePath, "/"), "/")
	if r.URL.RawPath != "" {
		if plain, err := url.PathUnescape(id); err == nil {
			return plain
		}
	}
	return id
}

// sessionRoutes work without being signed in.
func sessionRoutes(r chi.Router, s *service.Auth) {
	r.Get("/session", handle(http.StatusOK, func(r *http.Request) (any, error) {
		login, err := s.Required(r.Context())
		if err != nil || !login {
			return sessionResponse{}, err
		}
		u, err := s.Authenticate(r.Context(), sessionToken(r))
		if err != nil {
			if e, ok := err.(*service.Error); ok && e.Code == service.CodeSignedOut {
				passwords, err := s.Passwords(r.Context())
				return sessionResponse{Login: true, SSO: toSSO(s), Password: passwords}, err
			}
			return nil, err
		}
		me := toUser(u)
		passwords, err := s.Passwords(r.Context())
		return sessionResponse{Login: true, User: &me, SSO: toSSO(s), Password: passwords}, err
	}))
	start := func(open func(*http.Request, credentials) (string, account.User, error)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			handleUpTo(maxLoginBody, http.StatusOK, func(r *http.Request) (any, error) {
				var req credentials
				if err := readJSON(r, &req); err != nil {
					return nil, err
				}
				token, u, err := open(r, req)
				if err != nil {
					return nil, err
				}
				setSession(w, r, token)
				me := toUser(u)
				return sessionResponse{Login: true, User: &me, SSO: toSSO(s), Password: true}, nil
			})(w, r)
		}
	}
	r.Post("/session", start(func(r *http.Request, c credentials) (string, account.User, error) {
		remote, _, _ := net.SplitHostPort(r.RemoteAddr)
		return s.SignIn(r.Context(), c.Username, c.Password, remote)
	}))
	r.Post("/setup", start(func(r *http.Request, c credentials) (string, account.User, error) {
		return s.SetUp(r.Context(), c.Username, c.Password)
	}))
	ssoRoutes(r, s)
	r.Delete("/session", func(w http.ResponseWriter, r *http.Request) {
		handle(http.StatusNoContent, func(r *http.Request) (any, error) {
			if err := s.SignOut(r.Context(), sessionToken(r)); err != nil {
				return nil, err
			}
			setSession(w, r, "")
			return nil, nil
		})(w, r)
	})
}

// accountRoutes are for everyone who is signed in.
func accountRoutes(r chi.Router, s *service.Auth) {
	r.Put("/session/password", handleUpTo(maxLoginBody, http.StatusNoContent, func(r *http.Request) (any, error) {
		var req struct {
			Current  string `json:"current"`
			Password string `json:"password"`
		}
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return nil, s.ChangePassword(r.Context(), sessionToken(r), req.Current, req.Password)
	}))
}

// adminRoutes are for admins only.
func adminRoutes(r chi.Router, s *service.Auth, audit *service.Audit) {
	r.Get("/users", handle(http.StatusOK, func(r *http.Request) (any, error) {
		users, err := s.Users(r.Context())
		out := make([]userListItem, len(users))
		for i, u := range users {
			out[i].userResponse = toUser(u)
			if !u.LastSeen.IsZero() {
				out[i].LastSeen = &u.LastSeen
			}
		}
		return out, err
	}))
	r.Post("/users", handle(http.StatusCreated, func(r *http.Request) (any, error) {
		var req struct {
			credentials
			Role     account.Role            `json:"role"`
			Clusters map[string]account.Role `json:"clusters"`
		}
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		u, err := s.CreateUser(r.Context(), req.Username, req.Role, req.Clusters, req.Password)
		return toUser(u), err
	}))
	r.Patch("/users/{id}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		var req struct {
			Role *account.Role `json:"role"`
			// Clusters replaces all roles on single clusters, unless it is left out.
			Clusters map[string]account.Role `json:"clusters"`
			Password *string                 `json:"password"`
		}
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		u, err := s.UpdateUser(r.Context(), chi.URLParam(r, "id"), req.Role, req.Clusters, req.Password)
		return toUser(u), err
	}))
	r.Delete("/users/{id}", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		return nil, s.DeleteUser(r.Context(), chi.URLParam(r, "id"))
	}))
	r.Get("/audit", handle(http.StatusOK, func(r *http.Request) (any, error) {
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		p, err := audit.List(r.Context(), r.URL.Query().Get("search"), page)
		out := eventPageResponse{Events: make([]eventResponse, len(p.Events)), Total: p.Total, Page: p.Page, PageSize: p.PageSize}
		for i, e := range p.Events {
			out.Events[i] = eventResponse{e.ID, e.Time.UTC(), e.User, e.Action, e.ClusterName, e.Target, e.Details, e.Error}
		}
		return out, err
	}))
}
