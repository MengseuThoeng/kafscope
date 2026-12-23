package web

import (
	"compress/gzip"
	"io"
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

func TestCompressesText(t *testing.T) {
	js := strings.Repeat("console.log('kafscope');", 200)
	h := handler(fstest.MapFS{"assets/app.js": {Data: []byte(js)}, "assets/font.woff2": {Data: []byte("woff")}})
	get := func(name, accept string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		r := httptest.NewRequest("GET", "/assets/"+name, nil)
		r.Header.Set("Accept-Encoding", accept)
		h.ServeHTTP(rec, r)
		return rec
	}
	rec := get("app.js", "br, gzip")
	if rec.Header().Get("Content-Encoding") != "gzip" || rec.Body.Len() >= len(js) || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/javascript") {
		t.Fatalf("got %v, %d bytes", rec.Header(), rec.Body.Len())
	}
	zr, err := gzip.NewReader(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	if body, _ := io.ReadAll(zr); string(body) != js {
		t.Error("the compressed body differs")
	}
	for _, tc := range []struct{ name, accept string }{{"app.js", ""}, {"app.js", "gzip;q=0"}, {"font.woff2", "gzip"}} {
		if rec := get(tc.name, tc.accept); rec.Header().Get("Content-Encoding") != "" || rec.Code != 200 {
			t.Errorf("%s with %q: %v", tc.name, tc.accept, rec.Header())
		}
	}
}
