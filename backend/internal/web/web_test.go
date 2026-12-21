package web

import (
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

func TestHandler(t *testing.T) {
	h := handler(fstest.MapFS{
		"index.html":       {Data: []byte("<html>app</html>")},
		"assets/app-1a.js": {Data: []byte("js")},
	})
	for _, tc := range []struct {
		path, body, cache string
		status            int
	}{
		{"/", "app", "no-cache", 200},
		{"/topics/orders.v1", "app", "no-cache", 200},
		{"/assets/app-1a.js", "js", "immutable", 200},
		{"/assets/old.js", "not found", "", 404},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", tc.path, nil))
		if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.body) ||
			!strings.Contains(rec.Header().Get("Cache-Control"), tc.cache) {
			t.Errorf("%s: got %d %q %q", tc.path, rec.Code, rec.Body, rec.Header().Get("Cache-Control"))
		}
	}
}

func TestMissingBuildExplainsWhatToDo(t *testing.T) {
	rec := httptest.NewRecorder()
	handler(fstest.MapFS{}).ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != 404 || !strings.Contains(rec.Body.String(), "npm run dev") {
		t.Fatalf("got %d %q", rec.Code, rec.Body)
	}
}
