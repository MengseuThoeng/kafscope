package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

const password = "hunter2 hunter2"

// minimum is the role that each route needs. A new route has to be added here.
var minimum = map[string]account.Role{
	"GET /health": "", "GET /session": "", "POST /session": "", "DELETE /session": "", "POST /setup": "",
	"PUT /session/password": account.Viewer,
	"GET /users":            account.Admin, "POST /users": account.Admin, "PATCH /users/{id}": account.Admin, "DELETE /users/{id}": account.Admin,
	"GET /notifications": account.Admin, "PUT /notifications": account.Admin, "DELETE /notifications": account.Admin, "POST /notifications/test": account.Admin,
	"GET /clusters/{id}/groups/{group}/lag": account.Viewer, "GET /clusters/{id}/alerts": account.Viewer,
	"POST /clusters/{id}/alerts": account.Editor, "PUT /clusters/{id}/alerts/{rule}": account.Editor, "DELETE /clusters/{id}/alerts/{rule}": account.Editor,
	"GET /audit":     account.Admin,
	"POST /clusters": account.Admin, "POST /clusters/test": account.Admin,
	"PUT /clusters/{id}": account.Admin, "DELETE /clusters/{id}": account.Admin,
	"GET /clusters": account.Viewer, "GET /clusters/{id}": account.Viewer, "GET /clusters/{id}/status": account.Viewer,
	"GET /clusters/{id}/overview": account.Viewer, "GET /clusters/{id}/brokers": account.Viewer, "GET /clusters/{id}/brokers/{broker}/configs": account.Viewer,
	"GET /clusters/{id}/topics": account.Viewer, "POST /clusters/{id}/topics": account.Editor,
	"GET /clusters/{id}/topics/{topic}": account.Viewer, "DELETE /clusters/{id}/topics/{topic}": account.Editor,
	"POST /clusters/{id}/topics/{topic}/purge": account.Editor, "POST /clusters/{id}/topics/{topic}/partitions": account.Editor,
	"GET /clusters/{id}/topics/{topic}/configs": account.Viewer, "PATCH /clusters/{id}/topics/{topic}/configs": account.Editor,
	"GET /clusters/{id}/topics/{topic}/messages": account.Viewer, "POST /clusters/{id}/topics/{topic}/messages": account.Editor,
	"GET /clusters/{id}/topics/{topic}/messages/{partition}/{offset}": account.Viewer,
	"GET /clusters/{id}/topics/{topic}/messages/export":               account.Viewer,
	"GET /clusters/{id}/topics/{topic}/messages/live":                 account.Viewer,
	"POST /clusters/{id}/topics/{topic}/messages/resend":              account.Editor,
	"POST /clusters/{id}/topics/{topic}/messages/resend/preview":      account.Editor,
	"GET /clusters/{id}/groups":                                       account.Viewer, "GET /clusters/{id}/groups/{group}": account.Viewer,
	"DELETE /clusters/{id}/groups/{group}": account.Editor, "POST /clusters/{id}/groups/{group}/reset": account.Editor,
	"POST /clusters/{id}/groups/{group}/reset/preview": account.Editor,
	"GET /clusters/{id}/connectors":                    account.Viewer, "GET /clusters/{id}/connectors/{connect}/{name}": account.Viewer,
	"GET /clusters/{id}/connect/{connect}/plugins":                         account.Viewer,
	"GET /clusters/{id}/connect/{connect}/plugins/{class}/settings":        account.Viewer,
	"POST /clusters/{id}/connectors/{connect}":                             account.Editor,
	"POST /clusters/{id}/connectors/{connect}/check":                       account.Editor,
	"POST /clusters/{id}/connectors/{connect}/{name}/check":                account.Editor,
	"PUT /clusters/{id}/connectors/{connect}/{name}":                       account.Editor,
	"DELETE /clusters/{id}/connectors/{connect}/{name}":                    account.Editor,
	"POST /clusters/{id}/connectors/{connect}/{name}/{action}":             account.Editor,
	"POST /clusters/{id}/connectors/{connect}/{name}/tasks/{task}/restart": account.Editor,
}

func newLoginAPI(t *testing.T) (http.Handler, *service.Auth) {
	t.Helper()
	st, err := store.Open(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	audit := service.NewAudit(st, time.Hour)
	auth := newAuth(t, st)
	clusters := service.NewClusters(nil, st, func(context.Context, cluster.Cluster) (kafka.Status, error) { return kafka.Status{}, nil }, audit)
	pool := kafka.NewPool()
	t.Cleanup(pool.Close)
	conns := service.NewConnections(clusters, pool)
	groups := service.NewGroups(conns)
	return New(Options{
		UI: http.NotFoundHandler(), Auth: auth, Audit: audit, Clusters: clusters,
		Brokers: service.NewBrokers(conns), Topics: service.NewTopics(conns), Messages: service.NewMessages(conns),
		Groups: groups, Monitor: service.NewMonitor(groups, st, 7*24*time.Hour), Connect: service.NewConnect(conns),
	}), auth
}

func send(h http.Handler, method, path, body, cookie string) *httptest.ResponseRecorder {
	req := newRequest(method, "/api/v1"+path, strings.NewReader(body))
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func cookieOf(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	c := rec.Result().Cookies()
	if len(c) != 1 || !c[0].HttpOnly || c[0].SameSite != http.SameSiteStrictMode {
		t.Fatalf("got %d %s, cookies %+v", rec.Code, rec.Body, c)
	}
	return c[0].Name + "=" + c[0].Value
}

func TestEveryRouteNeedsItsRole(t *testing.T) {
	h, auth := newLoginAPI(t)
	cookies := map[account.Role]string{account.Admin: cookieOf(t, send(h, "POST", "/setup", `{"username":"ann","password":"`+password+`"}`, ""))}
	for _, role := range []account.Role{account.Viewer, account.Editor} {
		if _, err := auth.CreateUser(t.Context(), string(role), role, password); err != nil {
			t.Fatal(err)
		}
		cookies[role] = cookieOf(t, send(h, "POST", "/session", `{"username":"`+string(role)+`","password":"`+password+`"}`, ""))
	}

	seen := 0
	param := regexp.MustCompile(`\{\w+\}`)
	err := chi.Walk(h.(chi.Routes), func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		path, ok := strings.CutPrefix(route, "/api/v1")
		if !ok {
			return nil // the UI
		}
		seen++
		path = strings.TrimSuffix(path, "/")
		min, known := minimum[method+" "+path]
		if !known {
			t.Errorf("%s %s is not in the list of roles", method, path)
			return nil
		}
		if min == "" {
			return nil
		}
		url := param.ReplaceAllString(path, "1")
		if rec := send(h, method, url, "{}", ""); rec.Code != 401 || errorCode(t, rec) != "signed_out" {
			t.Errorf("%s %s without a session: got %d %s", method, path, rec.Code, rec.Body)
		}
		for role, cookie := range cookies {
			rec := send(h, method, url, "{}", cookie)
			refused := rec.Code == 403 && strings.Contains(rec.Body.String(), "not_allowed")
			if refused == role.Includes(min) {
				t.Errorf("%s %s as %s: got %d %s", method, path, role, rec.Code, rec.Body)
			}
		}
		return nil
	})
	if err != nil || seen != len(minimum) {
		t.Errorf("checked %d of %d routes, %v", seen, len(minimum), err)
	}
}

func TestSessionEndpoints(t *testing.T) {
	h, _ := newLoginAPI(t)
	want := func(rec *httptest.ResponseRecorder, status int, part string) {
		t.Helper()
		if rec.Code != status || !strings.Contains(rec.Body.String(), part) || strings.Contains(rec.Body.String(), "hunter2") {
			t.Errorf("want %d %s, got %d %s", status, part, rec.Code, rec.Body)
		}
	}
	want(send(h, "GET", "/session", "", ""), 200, `{"login":false,"user":null}`)
	want(send(h, "GET", "/clusters", "", ""), 200, `[]`)
	rec := send(h, "POST", "/setup", `{"username":"ann","password":"`+password+`"}`, "")
	want(rec, 200, `"name":"ann","role":"admin"`)
	ann := cookieOf(t, rec)
	want(send(h, "GET", "/session", "", ""), 200, `{"login":true,"user":null}`)
	want(send(h, "GET", "/session", "", ann), 200, `"name":"ann"`)
	want(send(h, "POST", "/setup", `{"username":"eve","password":"`+password+`"}`, ""), 409, "login_on")
	want(send(h, "POST", "/session", `{"username":"ann","password":"nope"}`, ""), 403, "wrong_login")

	want(send(h, "POST", "/users", `{"username":"bob","role":"viewer","password":"`+password+`"}`, ann), 201, `"role":"viewer"`)
	want(send(h, "GET", "/users", "", ann), 200, `"name":"bob","role":"viewer","lastSeen":null`)
	want(send(h, "GET", "/audit?search=user.create", "", ann), 200, `"user":"ann","action":"user.create","cluster":"","target":"bob","details":"Role viewer","error":""}],"total":1`)
	want(send(h, "PUT", "/session/password", `{"current":"x","password":"`+password+`"}`, ann), 400, `"field":"current"`)

	// Behind a proxy with TLS, the cookie never travels without it.
	req := newRequest("POST", "/api/v1/session", strings.NewReader(`{"username":"bob","password":"`+password+`"}`))
	req.Header.Set("X-Forwarded-Proto", "https")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if c := rec.Result().Cookies(); len(c) != 1 || !c[0].Secure {
		t.Errorf("got %+v", c)
	}

	want(send(h, "DELETE", "/session", "", ann), 204, "")
	want(send(h, "GET", "/clusters", "", ann), 401, "signed_out")

	// Another website can't sign anyone in or set up login.
	req = newRequest("POST", "/api/v1/session", strings.NewReader("{}"))
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	want(rec, 403, "cross_origin")
	_, _ = io.Copy(io.Discard, rec.Body)
}
