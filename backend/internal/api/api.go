// Package api is the HTTP layer: routing, validation and error mapping.
package api

import (
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

type Options struct {
	Version string
	// UI serves everything outside /api.
	UI       http.Handler
	Auth     *service.Auth
	Audit    *service.Audit
	Clusters *service.Clusters
	Brokers  *service.Brokers
	Topics   *service.Topics
	Messages *service.Messages
	Groups   *service.Groups
	Monitor  *service.Monitor
	Connect  *service.Connect
	Schemas  *service.Schemas
	ACLs     *service.ACLs
	// AllowedHosts are host names the API answers to besides localhost and IPs.
	AllowedHosts []string
}

// New returns the handler for the whole server.
func New(opts Options) http.Handler {
	r := chi.NewRouter()
	r.Use(logRequests, recoverPanics, securityHeaders, blockCrossOrigin)

	r.Route("/api", func(r chi.Router) {
		r.Use(checkHost(opts.AllowedHosts))
		r.NotFound(func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusNotFound, "not_found", "This API endpoint does not exist.")
		})
		r.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "This API endpoint does not support that method.")
		})
		r.Route("/v1", func(r chi.Router) {
			r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
				writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "version": opts.Version})
			})
			sessionRoutes(r, opts.Auth)
			r.Group(func(r chi.Router) {
				r.Use(authenticate(opts.Auth))
				accountRoutes(r, opts.Auth)
				r.Group(func(r chi.Router) {
					r.Use(allow(account.Admin))
					adminRoutes(r, opts.Auth, opts.Audit)
					notificationRoutes(r, opts.Monitor)
				})
				r.Route("/clusters", func(r chi.Router) {
					r.Use(clusterAccess)
					clusterRoutes(r, opts.Clusters)
					brokerRoutes(r, opts.Brokers)
					topicRoutes(r, opts.Topics)
					messageRoutes(r, opts.Messages)
					exportRoutes(r, opts.Messages)
					tailRoutes(r, opts.Messages)
					produceRoutes(r, opts.Messages)
					resendRoutes(r, opts.Messages)
					groupRoutes(r, opts.Groups)
					alertRoutes(r, opts.Monitor)
					connectRoutes(r, opts.Connect)
					schemaRoutes(r, opts.Schemas)
					aclRoutes(r, opts.ACLs)
				})
			})
		})
	})

	r.Get("/*", opts.UI.ServeHTTP)
	return r
}

// blockCrossOrigin stops other websites from sending writes through the user's
// browser, which would act with their session.
func blockCrossOrigin(next http.Handler) http.Handler {
	p := http.NewCrossOriginProtection()
	p.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusForbidden, "cross_origin", "This request came from another website and was blocked.")
	}))
	return p.Handler(next)
}

// checkHost stops DNS rebinding, where a website points its own name at this
// server and then counts as the same origin. An IP address can't be rebound.
func checkHost(allowed []string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			host := r.Host
			if h, _, err := net.SplitHostPort(host); err == nil {
				host = h
			}
			host = strings.Trim(host, "[]")
			known := net.ParseIP(host) != nil || strings.EqualFold(host, "localhost") ||
				slices.ContainsFunc(allowed, func(a string) bool { return strings.EqualFold(a, host) })
			if !known {
				writeError(w, http.StatusForbidden, "unknown_host",
					"Kafscope does not know this address. Add "+host+" to KAFSCOPE_ALLOWED_HOSTS and restart it.")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func recoverPanics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler {
				panic(v)
			}
			slog.Error("panic", "path", r.URL.Path, "value", v, "stack", string(debug.Stack()))
			writeError(w, http.StatusInternalServerError, "internal", unexpected)
		}()
		next.ServeHTTP(w, r)
	})
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		// This wrapper keeps http.Flusher working, which SSE needs.
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)
		// The query is left out: it can hold message search text.
		slog.Debug("request", "method", r.Method, "path", r.URL.Path,
			"status", ww.Status(), "duration", time.Since(start))
	})
}
