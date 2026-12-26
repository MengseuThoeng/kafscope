package api

import (
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/service"
	"github.com/MengseuThoeng/kafscope/backend/internal/sso"
)

const (
	ssoCookie = "kafscope_sso"
	ssoPath   = "/api/v1/session/sso"
)

type ssoResponse struct {
	// Name is for the button.
	Name string `json:"name"`
	// Groups is true if the groups of the provider decide about roles.
	Groups bool `json:"groups"`
}

func toSSO(s *service.Auth) *ssoResponse {
	if s.SSO == nil {
		return nil
	}
	return &ssoResponse{s.SSO.Name, s.SSO.GroupRoles()}
}

// ssoRoutes are opened by the browser as pages, so they answer with redirects.
func ssoRoutes(r chi.Router, s *service.Auth) {
	r.Get("/session/sso", func(w http.ResponseWriter, r *http.Request) {
		if s.SSO == nil {
			http.Redirect(w, r, "/", http.StatusSeeOther)
			return
		}
		params := r.URL.Query()
		// The provider sends everyone back to the one address it knows, and
		// only there the cookie counts. A proxy may change the host, so this
		// tries it only once.
		own, _ := url.Parse(s.SSO.URL)
		if !strings.EqualFold(r.Host, own.Host) && !params.Has("moved") {
			params.Set("moved", "")
			http.Redirect(w, r, s.SSO.URL+ssoPath+"?"+params.Encode(), http.StatusSeeOther)
			return
		}
		address, pending, err := s.SSO.Start(r.Context(), params.Get("to"))
		if err != nil {
			ssoFailed(w, r, err)
			return
		}
		setSSOCookie(w, r, pending.Encode(), 600)
		http.Redirect(w, r, address, http.StatusSeeOther)
	})
	r.Get("/session/sso/callback", func(w http.ResponseWriter, r *http.Request) {
		if s.SSO == nil {
			http.Redirect(w, r, "/", http.StatusSeeOther)
			return
		}
		var pending sso.Pending
		if c, err := r.Cookie(ssoCookie); err == nil {
			pending = sso.DecodePending(c.Value)
		}
		setSSOCookie(w, r, "", -1)
		token, _, err := s.FinishSSO(r.Context(), pending, r.URL.Query())
		if err != nil {
			ssoFailed(w, r, err)
			return
		}
		setSession(w, r, token)
		http.Redirect(w, r, sso.LocalPath(pending.To), http.StatusSeeOther)
	})
}

// ssoFailed goes back to the sign-in page, which has the words for each code.
func ssoFailed(w http.ResponseWriter, r *http.Request, err error) {
	code, ok := errors.AsType[sso.Error](err)
	if !ok {
		code = sso.ErrFailed
		slog.Error("single sign-on failed", "error", err)
	}
	http.Redirect(w, r, "/?sso="+string(code), http.StatusSeeOther)
}

func setSSOCookie(w http.ResponseWriter, r *http.Request, value string, seconds int) {
	http.SetCookie(w, &http.Cookie{
		Name: ssoCookie, Value: value, Path: ssoPath, MaxAge: seconds, HttpOnly: true, Secure: secure(r),
		// Strict would keep it back when the provider sends the browser here.
		SameSite: http.SameSiteLaxMode,
	})
}
