package api

import (
	"context"
	"encoding/json"
	"fmt"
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
	"GET /session/sso": "", "GET /session/sso/callback": "",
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
	"GET /clusters/{id}/groups/{group}/configs":        account.Viewer, "PATCH /clusters/{id}/groups/{group}/configs": account.Editor,
	"GET /clusters/{id}/schemas": account.Viewer, "GET /clusters/{id}/schemas/{subject}": account.Viewer,
	"GET /clusters/{id}/schemas/{subject}/versions/{version}": account.Viewer, "POST /clusters/{id}/schemas/{subject}/check": account.Editor,
	"POST /clusters/{id}/schemas/{subject}/versions": account.Editor, "DELETE /clusters/{id}/schemas/{subject}/versions/{version}": account.Editor,
	"DELETE /clusters/{id}/schemas/{subject}": account.Editor, "PUT /clusters/{id}/schemas/{subject}/compatibility": account.Editor,
	"PUT /clusters/{id}/schema-compatibility": account.Editor,
	"GET /clusters/{id}/acls":                 account.Viewer, "POST /clusters/{id}/acls": account.Admin,
	"DELETE /clusters/{id}/acls": account.Admin, "POST /clusters/{id}/acls/check": account.Admin,
	"GET /clusters/{id}/connectors": account.Viewer, "GET /clusters/{id}/connectors/{connect}/{name}": account.Viewer,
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
	auth.Clusters = clusters
	pool := kafka.NewPool()
	t.Cleanup(pool.Close)
	conns := service.NewConnections(clusters, pool)
	groups := service.NewGroups(conns)
	return New(Options{
		UI: http.NotFoundHandler(), Auth: auth, Audit: audit, Clusters: clusters,
		Brokers: service.NewBrokers(conns), Topics: service.NewTopics(conns), Messages: service.NewMessages(conns),
		Groups: groups, Monitor: service.NewMonitor(groups, st, 7*24*time.Hour), Connect: service.NewConnect(conns), Schemas: service.NewSchemas(conns), ACLs: service.NewACLs(conns),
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
	for _, role := range []account.Role{account.NoAccess, account.Viewer, account.Editor} {
		if _, err := auth.CreateUser(t.Context(), string(role), role, nil, password); err != nil {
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
			if role == account.NoAccess && strings.HasPrefix(path, "/clusters/{id}") {
				if rec.Code != 404 || errorCode(t, rec) != "cluster_not_found" {
					t.Errorf("%s %s without access: got %d %s", method, path, rec.Code, rec.Body)
				}
				continue
			}
			if role == account.NoAccess && (path == "/clusters" && method == "GET" || path == "/session/password" || path == "/clusters/test") {
				continue // the list is empty, the own password is fine, and "test" looks like a cluster
			}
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

func TestRolesOnClusters(t *testing.T) {
	h, _ := newLoginAPI(t)
	ann := cookieOf(t, send(h, "POST", "/setup", `{"username":"ann","password":"`+password+`"}`, ""))
	id := map[string]string{}
	for _, name := range []string{"prod", "staging", "secret", "other"} {
		rec := send(h, "POST", "/clusters", `{"name":"`+name+`","bootstrapServers":["127.0.0.1:1"]}`, ann)
		var c struct{ ID string }
		if err := json.Unmarshal(rec.Body.Bytes(), &c); err != nil || c.ID == "" {
			t.Fatalf("got %d %s", rec.Code, rec.Body)
		}
		id[name] = c.ID
	}
	roles := func(role, prod, staging, secret string) string {
		return `"role":"` + role + `","clusters":{"` + id["prod"] + `":"` + prod + `","` + id["staging"] + `":"` + staging + `","` + id["secret"] + `":"` + secret + `"}`
	}
	rec := send(h, "POST", "/users", `{"username":"bob","password":"`+password+`",`+roles("viewer", "viewer", "editor", "none")+`}`, ann)
	var bob struct {
		ID       string
		Clusters map[string]account.Role
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &bob); err != nil || rec.Code != 201 || bob.Clusters[id["staging"]] != account.Editor {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	cookie := cookieOf(t, send(h, "POST", "/session", `{"username":"bob","password":"`+password+`"}`, ""))

	// can returns "hidden", "view" or "edit".
	can := func(cluster string) string {
		t.Helper()
		// Nothing listens there, so what is allowed fails later.
		read := send(h, "GET", "/clusters/"+cluster+"/alerts", "", cookie)
		write := send(h, "POST", "/clusters/"+cluster+"/alerts", `{"group":"a","lag":1,"minutes":1}`, cookie)
		switch {
		case read.Code == 404 && write.Code == 404:
			return "hidden"
		case read.Code == 200 && write.Code == 403:
			return "view"
		case read.Code == 200 && write.Code == 201:
			return "edit"
		}
		return fmt.Sprintf("read %d %s, write %d %s", read.Code, read.Body, write.Code, write.Body)
	}
	check := func(when string, want map[string]string) {
		t.Helper()
		list := send(h, "GET", "/clusters", "", cookie).Body.String()
		for name, access := range want {
			if got := can(id[name]); got != access {
				t.Errorf("%s: %s is %s, want %s", when, name, got, access)
			}
			// Another spelling of the ID is not a way around it. Some routes don't
			// find the cluster then, which is fine.
			escaped := "/clusters/" + fmt.Sprintf("%%%02X", id[name][0]) + id[name][1:] + "/alerts"
			if rec := send(h, "GET", escaped, "", cookie); rec.Code == 200 && access == "hidden" {
				t.Errorf("%s: %s can be read with an escaped ID", when, name)
			}
			if rec := send(h, "POST", escaped, `{"group":"a","lag":1,"minutes":1}`, cookie); rec.Code < 400 && access != "edit" {
				t.Errorf("%s: %s can be changed with an escaped ID", when, name)
			}
			if listed := strings.Contains(list, id[name]); listed != (access != "hidden") {
				t.Errorf("%s: %s in the list: %v", when, name, listed)
			}
		}
	}
	check("at first", map[string]string{"prod": "view", "staging": "edit", "secret": "hidden", "other": "view"})
	missing, hidden := send(h, "GET", "/clusters/nope", "", cookie), send(h, "GET", "/clusters/"+id["secret"], "", cookie)
	if missing.Code != hidden.Code || missing.Body.String() != hidden.Body.String() {
		t.Errorf("a hidden cluster can be told from a missing one: %s, %s", hidden.Body, missing.Body)
	}
	if rec := send(h, "PUT", "/clusters/"+id["staging"], "{}", cookie); rec.Code != 403 {
		t.Errorf("an editor of a cluster changed its connection: %d", rec.Code)
	}
	if rec := send(h, "GET", "/session", "", cookie); !strings.Contains(rec.Body.String(), `"`+id["secret"]+`":"none"`) {
		t.Errorf("got %s", rec.Body)
	}

	patch := func(body string, status int) {
		t.Helper()
		if rec := send(h, "PATCH", "/users/"+bob.ID, body, ann); rec.Code != status {
			t.Errorf("%s: got %d %s", body, rec.Code, rec.Body)
		}
	}
	patch("{"+roles("none", "editor", "viewer", "none")+"}", 200)
	check("changed", map[string]string{"prod": "edit", "staging": "view", "secret": "hidden", "other": "hidden"})
	if rec := send(h, "GET", "/audit?search=user.role", "", ann); !strings.Contains(rec.Body.String(), "From viewer to none; prod: editor; staging: viewer") {
		t.Errorf("got %s", rec.Body)
	}
	// The role alone leaves the others as they are.
	patch(`{"role":"editor"}`, 200)
	check("role only", map[string]string{"prod": "edit", "staging": "view", "secret": "hidden", "other": "edit"})
	patch(`{"clusters":{"`+id["prod"]+`":"admin"}}`, 400)
	patch(`{"clusters":{"`+id["prod"]+`":"boss"}}`, 400)
	patch(`{"clusters":{"nope":"viewer"}}`, 400)
	check("refused changes", map[string]string{"prod": "edit", "staging": "view", "secret": "hidden"})

	// Removing a cluster forgets its roles, and an admin has none.
	if rec := send(h, "DELETE", "/clusters/"+id["staging"], "", ann); rec.Code != 204 {
		t.Errorf("got %d", rec.Code)
	}
	if rec := send(h, "GET", "/users", "", ann); strings.Contains(rec.Body.String(), id["staging"]) {
		t.Errorf("got %s", rec.Body)
	}
	patch(`{"role":"admin"}`, 200)
	check("admin", map[string]string{"prod": "edit", "secret": "edit", "other": "edit"})
	patch(`{"role":"none"}`, 200)
	check("nothing", map[string]string{"prod": "hidden", "secret": "hidden", "other": "hidden"})
}

func TestLiveViewsEndWhenTheRoleChanges(t *testing.T) {
	defer func(d time.Duration) { recheck = d }(recheck)
	recheck = 10 * time.Millisecond
	h, auth := newLoginAPI(t)
	send(h, "POST", "/setup", `{"username":"ann","password":"`+password+`"}`, "")
	bob, err := auth.CreateUser(t.Context(), "bob", account.Viewer, nil, password)
	if err != nil {
		t.Fatal(err)
	}
	cookie := cookieOf(t, send(h, "POST", "/session", `{"username":"bob","password":"`+password+`"}`, ""))
	ended := make(chan struct{})
	started := make(chan struct{})
	live := authenticate(auth)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(ended)
	}))
	req := newRequest("GET", "/api/v1/clusters/a/topics/b/messages/live", nil)
	req.Header.Set("Cookie", cookie)
	go live.ServeHTTP(httptest.NewRecorder(), req)
	<-started
	select {
	case <-ended:
		t.Fatal("it ended although nothing changed")
	case <-time.After(100 * time.Millisecond):
	}
	none := account.NoAccess
	if _, err := auth.UpdateUser(t.Context(), bob.ID, &none, nil, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Error("it is still open")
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
	want(send(h, "GET", "/session", "", ""), 200, `{"login":false,"user":null,"sso":null,"password":false}`)
	want(send(h, "GET", "/clusters", "", ""), 200, `[]`)
	rec := send(h, "POST", "/setup", `{"username":"ann","password":"`+password+`"}`, "")
	want(rec, 200, `"name":"ann","role":"admin"`)
	ann := cookieOf(t, rec)
	want(send(h, "GET", "/session", "", ""), 200, `{"login":true,"user":null,"sso":null,"password":true}`)
	want(send(h, "GET", "/session", "", ann), 200, `"name":"ann"`)
	want(send(h, "POST", "/setup", `{"username":"eve","password":"`+password+`"}`, ""), 409, "login_on")
	want(send(h, "POST", "/session", `{"username":"ann","password":"nope"}`, ""), 403, "wrong_login")

	want(send(h, "POST", "/users", `{"username":"bob","role":"viewer","password":"`+password+`"}`, ann), 201, `"role":"viewer"`)
	want(send(h, "GET", "/users", "", ann), 200, `"name":"bob","role":"viewer","clusters":{},"sso":false,"lastSeen":null`)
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
