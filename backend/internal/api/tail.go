package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

// heartbeat keeps proxies from closing a quiet stream.
const heartbeat = 15 * time.Second

type tailMessagesEvent struct {
	Messages []messageResponse `json:"messages"`
	// Skipped counts matching messages left out to keep up.
	Skipped int64 `json:"skipped"`
}

type tailStatusEvent struct {
	Unavailable []int32 `json:"unavailable"`
}

// sse writes Server-Sent Events. The heartbeat writes from its own goroutine.
type sse struct {
	mu sync.Mutex
	w  http.ResponseWriter
	rc *http.ResponseController
}

func (s *sse) write(id, event string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if id != "" {
		if _, err := fmt.Fprintf(s.w, "id: %s\n", id); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", event, raw); err != nil {
		return err
	}
	return s.rc.Flush()
}

func (s *sse) comment(text string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := fmt.Fprintf(s.w, ": %s\n\n", text); err != nil {
		return err
	}
	return s.rc.Flush()
}

// GET .../messages/live streams new messages. Events are "ready" and "status"
// with the unavailable partitions, "messages", and "error" before it ends. The
// ID of each event continues the stream after a lost connection.
func tailRoutes(r chi.Router, s *service.Messages) {
	r.Get("/{id}/topics/{topic}/messages/live", func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		q := service.TailQuery{Search: params.Get("search"), Where: params.Get("where"), Cursor: r.Header.Get("Last-Event-ID")}
		if v := params.Get("partition"); v != "" {
			n, err := strconv.ParseInt(v, 10, 32)
			if err != nil {
				fail(w, r, &service.Error{Code: service.CodeInvalid, Field: "partition", Message: "Enter a whole number."})
				return
			}
			p := int32(n)
			q.Partition = &p
		}

		out := &sse{w: w, rc: http.NewResponseController(w)}
		var once sync.Once
		stop := make(chan struct{})
		defer close(stop)
		start := func() {
			h := w.Header()
			h.Set("Content-Type", "text/event-stream")
			h.Set("Cache-Control", "no-store")
			h.Set("X-Accel-Buffering", "no") // tells nginx not to hold events back
			w.WriteHeader(http.StatusOK)
			go func() {
				t := time.NewTicker(heartbeat)
				defer t.Stop()
				for {
					select {
					case <-stop:
						return
					case <-t.C:
						if out.comment("ping") != nil {
							return
						}
					}
				}
			}()
		}

		first := true
		ready, err := s.Tail(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "topic"), q, func(e service.TailEvent) error {
			once.Do(start)
			unavailable := func() any { return tailStatusEvent{append([]int32{}, *e.Unavailable...)} }
			switch {
			case first:
				first = false
				return out.write(e.Cursor, "ready", unavailable())
			case e.Unavailable != nil:
				return out.write(e.Cursor, "status", unavailable())
			}
			ev := tailMessagesEvent{Messages: make([]messageResponse, len(e.Messages)), Skipped: e.Skipped}
			for i, m := range e.Messages {
				ev.Messages[i] = toMessage(m)
			}
			return out.write(e.Cursor, "messages", ev)
		})
		switch {
		case r.Context().Err() != nil:
			// The browser closed the stream.
		case !ready:
			fail(w, r, err)
		default:
			body := errorBody{errorDetail{Code: "internal", Message: unexpected}}
			if e, ok := err.(*service.Error); ok {
				body = errorBody{errorDetail{string(e.Code), e.Message, e.Field}}
			}
			_ = out.write("", "error", body)
		}
	})
}
