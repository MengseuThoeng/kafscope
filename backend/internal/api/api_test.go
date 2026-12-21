package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func newTestAPI(ui http.HandlerFunc) http.Handler {
	if ui == nil {
		ui = func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ui")) }
	}
	return New(Options{Version: "test", UI: ui})
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body errorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("not a JSON error: %q", rec.Body)
	}
	if body.Error.Message == "" {
		t.Error("error has no message")
	}
	return body.Error.Code
}

func TestHealth(t *testing.T) {
	rec := httptest.NewRecorder()
	newTestAPI(nil).ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/health", nil))
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 200 || body["status"] != "ok" || body["version"] != "test" {
		t.Fatalf("got %d %v", rec.Code, body)
	}
}

func TestErrorsAreJSON(t *testing.T) {
	for _, tc := range []struct {
		method, path, code string
		status             int
	}{
		{"GET", "/api/v1/nope", "not_found", 404},
		{"GET", "/api/nope", "not_found", 404},
		{"POST", "/api/v1/health", "method_not_allowed", 405},
	} {
		rec := httptest.NewRecorder()
		newTestAPI(nil).ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if code := errorCode(t, rec); rec.Code != tc.status || code != tc.code {
			t.Errorf("%s %s: got %d %s", tc.method, tc.path, rec.Code, code)
		}
	}
}

func TestOtherPathsGoToUI(t *testing.T) {
	rec := httptest.NewRecorder()
	newTestAPI(nil).ServeHTTP(rec, httptest.NewRequest("GET", "/topics/orders", nil))
	if rec.Body.String() != "ui" {
		t.Fatalf("got %q", rec.Body)
	}
}

func TestCrossOriginWritesAreBlocked(t *testing.T) {
	req := httptest.NewRequest("POST", "/api/v1/health", nil)
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	rec := httptest.NewRecorder()
	newTestAPI(nil).ServeHTTP(rec, req)
	if code := errorCode(t, rec); rec.Code != 403 || code != "cross_origin" {
		t.Fatalf("got %d %s", rec.Code, code)
	}
}

func TestPanicBecomesJSONError(t *testing.T) {
	rec := httptest.NewRecorder()
	newTestAPI(func(http.ResponseWriter, *http.Request) { panic("boom") }).
		ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if code := errorCode(t, rec); rec.Code != 500 || code != "internal" {
		t.Fatalf("got %d %s", rec.Code, code)
	}
}
