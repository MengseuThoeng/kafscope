package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/sso"
	"github.com/MengseuThoeng/kafscope/backend/internal/sso/ssotest"
)

func ssoConfig(p *ssotest.Provider, groups map[account.Role][]string) *sso.Provider {
	c := sso.Config{Name: "Acme", Issuer: p.URL, ClientID: "kafscope", URL: "http://localhost:8080", Groups: groups}
	c.Normalize()
	return sso.New(c)
}

// ssoSignIn goes through the whole sign-in as a browser does.
func ssoSignIn(t *testing.T, h http.Handler, p *ssotest.Provider, to string) *httptest.ResponseRecorder {
	t.Helper()
	get := func(path, cookie string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "http://localhost:8080"+path, nil)
		req.Header.Set("Sec-Fetch-Site", "cross-site")
		if cookie != "" {
			req.Header.Set("Cookie", cookie)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	rec := get("/api/v1/session/sso?to="+url.QueryEscape(to), "")
	cookies := rec.Result().Cookies()
	if rec.Code != 303 || len(cookies) != 1 || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteLaxMode {
		t.Fatalf("got %d %v %+v", rec.Code, rec.Header(), cookies)
	}
	return get(sso.CallbackPath+"?"+p.Allow(t, rec.Header().Get("Location")).Encode(), cookies[0].Name+"="+cookies[0].Value)
}

func sessionOf(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookie && c.HttpOnly && c.SameSite == http.SameSiteStrictMode {
			return c.Name + "=" + c.Value
		}
	}
	t.Fatalf("no session: %d %v", rec.Code, rec.Header())
	return ""
}

func TestSingleSignOn(t *testing.T) {
	h, auth := newLoginAPI(t)
	p := ssotest.Start(t)
	auth.SSO = ssoConfig(p, map[account.Role][]string{account.Admin: {"platform"}, account.Viewer: {"staff"}})

	// Login is on without any user, and nobody can make themselves an admin.
	if rec := send(h, "GET", "/clusters", "", ""); rec.Code != 401 {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	if rec := send(h, "POST", "/setup", `{"username":"eve","password":"`+password+`"}`, ""); rec.Code != 409 {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	if rec := send(h, "GET", "/session", "", ""); !strings.Contains(rec.Body.String(), `"user":null,"sso":{"name":"Acme","groups":true},"password":false`) {
		t.Errorf("got %s", rec.Body)
	}

	p.Claims = map[string]any{"sub": "1", "preferred_username": "ann", "groups": []string{"platform"}}
	rec := ssoSignIn(t, h, p, "/c/x/topics")
	if rec.Code != 303 || rec.Header().Get("Location") != "/c/x/topics" {
		t.Fatalf("got %d %v", rec.Code, rec.Header())
	}
	ann := sessionOf(t, rec)
	if rec := send(h, "GET", "/session", "", ann); !strings.Contains(rec.Body.String(), `"name":"ann","role":"admin","clusters":{},"sso":true`) || !strings.Contains(rec.Body.String(), `"password":false`) {
		t.Errorf("got %s", rec.Body)
	}
	// They have no password, also not an empty one.
	for _, body := range []string{`{"username":"ann","password":""}`, `{"username":"ann","password":"` + password + `"}`} {
		if rec := send(h, "POST", "/session", body, ""); rec.Code != 403 {
			t.Errorf("got %d %s", rec.Code, rec.Body)
		}
	}
	if rec := send(h, "PUT", "/session/password", `{"current":"","password":"`+password+`"}`, ann); rec.Code != 400 {
		t.Errorf("got %d %s", rec.Code, rec.Body)
	}

	// Another person with the name of an account does not get that account.
	if rec := send(h, "POST", "/users", `{"username":"root","role":"admin","password":"`+password+`"}`, ann); rec.Code != 201 {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	p.Claims = map[string]any{"sub": "2", "preferred_username": "Root", "groups": []string{"staff"}}
	root := sessionOf(t, ssoSignIn(t, h, p, "https://evil.io"))
	if rec := send(h, "GET", "/session", "", root); !strings.Contains(rec.Body.String(), `"name":"Root (2)","role":"viewer"`) {
		t.Errorf("got %s", rec.Body)
	}

	// The groups decide, not an admin in Kafscope.
	users, err := auth.Users(t.Context())
	if err != nil || len(users) != 3 {
		t.Fatal(users, err)
	}
	for _, u := range users {
		if u.Name == "Root (2)" {
			if rec := send(h, "PATCH", "/users/"+u.ID, `{"role":"admin"}`, ann); rec.Code != 400 || !strings.Contains(rec.Body.String(), "groups in Acme") {
				t.Errorf("got %d %s", rec.Code, rec.Body)
			}
			if rec := send(h, "PATCH", "/users/"+u.ID, `{"password":"`+password+`"}`, ann); rec.Code != 400 {
				t.Errorf("got %d %s", rec.Code, rec.Body)
			}
		}
	}

	// Whoever leaves the group loses the role with the next sign-in, also in
	// the sessions that are still open.
	p.Claims = map[string]any{"sub": "1", "preferred_username": "ann.new", "groups": []string{}}
	sessionOf(t, ssoSignIn(t, h, p, "/"))
	if rec := send(h, "GET", "/users", "", ann); rec.Code != 403 {
		t.Errorf("got %d %s", rec.Code, rec.Body)
	}
	if rec := send(h, "GET", "/session", "", ann); !strings.Contains(rec.Body.String(), `"name":"ann.new","role":"none"`) {
		t.Errorf("got %s", rec.Body)
	}
}

func TestSingleSignOnWithoutGroups(t *testing.T) {
	h, auth := newLoginAPI(t)
	admin := cookieOf(t, send(h, "POST", "/setup", `{"username":"root","password":"`+password+`"}`, ""))
	p := ssotest.Start(t)
	auth.SSO = ssoConfig(p, nil)
	p.Claims = map[string]any{"sub": "1", "email": "bob@example.com"}
	bob := sessionOf(t, ssoSignIn(t, h, p, "/"))
	if rec := send(h, "GET", "/session", "", bob); !strings.Contains(rec.Body.String(), `"role":"none"`) {
		t.Errorf("got %s", rec.Body)
	}
	users, _ := auth.Users(t.Context())
	for _, u := range users {
		if u.SSO != "" {
			if rec := send(h, "PATCH", "/users/"+u.ID, `{"role":"editor"}`, admin); rec.Code != 200 {
				t.Errorf("got %d %s", rec.Code, rec.Body)
			}
		}
	}
	bob = sessionOf(t, ssoSignIn(t, h, p, "/"))
	if rec := send(h, "GET", "/session", "", bob); !strings.Contains(rec.Body.String(), `"role":"editor"`) {
		t.Errorf("the role from Kafscope has to stay, got %s", rec.Body)
	}
	// The way back in from the command line gives them a password as well.
	pw, err := auth.ResetPassword(t.Context(), "bob@example.com")
	if err != nil {
		t.Fatal(err)
	}
	if rec := send(h, "POST", "/session", `{"username":"bob@example.com","password":"`+pw+`"}`, ""); rec.Code != 200 {
		t.Errorf("got %d %s", rec.Code, rec.Body)
	}
	sessionOf(t, ssoSignIn(t, h, p, "/"))
}

func TestSingleSignOnFailures(t *testing.T) {
	h, auth := newLoginAPI(t)
	get := func(address string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", address, nil))
		return rec
	}
	if rec := get("http://localhost:8080/api/v1/session/sso"); rec.Header().Get("Location") != "/" {
		t.Errorf("without single sign-on: got %v", rec.Header())
	}
	p := ssotest.Start(t)
	auth.SSO = ssoConfig(p, nil)
	if rec := get("http://localhost:8080" + sso.CallbackPath + "?state=&code=x"); rec.Header().Get("Location") != "/?sso=expired" {
		t.Errorf("got %v", rec.Header())
	}
	// From another address of the same server it first moves, but only once.
	rec := get("http://127.0.0.1:8080/api/v1/session/sso?to=%2Fc")
	if got := rec.Header().Get("Location"); got != "http://localhost:8080/api/v1/session/sso?moved=&to=%2Fc" {
		t.Errorf("got %s", got)
	}
	if rec := get("http://127.0.0.1:8080/api/v1/session/sso?moved="); !strings.HasPrefix(rec.Header().Get("Location"), p.URL+"/auth?") {
		t.Errorf("got %v", rec.Header())
	}
	auth.SSO = ssoConfig(&ssotest.Provider{URL: "http://127.0.0.1:1"}, nil)
	if rec := get("http://localhost:8080/api/v1/session/sso"); rec.Header().Get("Location") != "/?sso=failed" {
		t.Errorf("got %v", rec.Header())
	}
	if err := auth.CheckSSO(t.Context()); err == nil {
		t.Error("nobody could become an admin")
	}
}
