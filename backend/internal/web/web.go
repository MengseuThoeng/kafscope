// Package web serves the React build that is embedded in the binary.
package web

import (
	"bytes"
	"compress/gzip"
	"embed"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strings"
	"sync"
)

//go:embed all:dist
var dist embed.FS

// Handler serves the embedded build.
func Handler() http.Handler {
	files, err := fs.Sub(dist, "dist")
	if err != nil {
		panic(err) // dist is embedded at compile time
	}
	return handler(files)
}

// handler serves files, and index.html for any other page so that client-side
// routes survive a reload.
func handler(files fs.FS) http.Handler {
	server := http.FileServerFS(files)
	var zipped sync.Map // name → []byte, or nil if it does not shrink
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if info, err := fs.Stat(files, name); err == nil && !info.IsDir() {
			if strings.HasPrefix(name, "assets/") {
				// Vite puts a content hash in these names.
				w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
				if compressible[path.Ext(name)] {
					w.Header().Add("Vary", "Accept-Encoding")
					if body := gzipped(&zipped, files, name); body != nil && acceptsGzip(r) {
						w.Header().Set("Content-Encoding", "gzip")
						w.Header().Set("Content-Type", mime.TypeByExtension(path.Ext(name)))
						http.ServeContent(w, r, "", info.ModTime(), bytes.NewReader(body))
						return
					}
				}
			}
			server.ServeHTTP(w, r)
			return
		}
		if strings.HasPrefix(name, "assets/") {
			http.NotFound(w, r)
			return
		}
		index, err := fs.ReadFile(files, "index.html")
		if err != nil {
			http.Error(w, "The UI is not part of this build. Run `npm run dev` in frontend/ and open http://localhost:5173.", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		_, _ = w.Write(index)
	})
}

// compressible files are text. Fonts and images are compressed already.
var compressible = map[string]bool{".js": true, ".css": true, ".svg": true, ".json": true, ".map": true}

func acceptsGzip(r *http.Request) bool {
	for part := range strings.SplitSeq(r.Header.Get("Accept-Encoding"), ",") {
		coding, params, _ := strings.Cut(strings.TrimSpace(part), ";")
		if strings.EqualFold(coding, "gzip") && !strings.Contains(strings.ReplaceAll(params, " ", ""), "q=0") {
			return true
		}
	}
	return false
}

// gzipped compresses a file once and keeps the result, since embedded files
// never change.
func gzipped(cache *sync.Map, files fs.FS, name string) []byte {
	if v, ok := cache.Load(name); ok {
		return v.([]byte)
	}
	raw, err := fs.ReadFile(files, name)
	if err != nil {
		return nil
	}
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	_, _ = zw.Write(raw)
	_ = zw.Close()
	var body []byte
	if buf.Len() < len(raw) {
		body = buf.Bytes()
	}
	cache.Store(name, body)
	return body
}
