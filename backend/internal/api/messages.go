package api

import (
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/schema"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

type messagePageResponse struct {
	Messages []messageResponse `json:"messages"`
	Stopped  kafka.StopReason  `json:"stopped"`
	Scanned  int               `json:"scanned"`
	// Next is the cursor for more, or null at the end.
	Next *string `json:"next"`
	// Unavailable partitions are offline and were left out.
	Unavailable []int32 `json:"unavailable"`
}

type messageResponse struct {
	Partition int32            `json:"partition"`
	Offset    int64            `json:"offset"`
	Timestamp int64            `json:"timestamp"` // in milliseconds
	Key       *dataResponse    `json:"key"`       // null if there is none
	Value     *dataResponse    `json:"value"`     // null for a deletion
	Headers   []headerResponse `json:"headers"`
	// Failure is there if the headers say why an application gave up on this message.
	Failure *failureResponse `json:"failure,omitempty"`
}

type failureResponse struct {
	Topic     string `json:"topic"`
	Partition *int32 `json:"partition"`
	Offset    *int64 `json:"offset"`
	Error     string `json:"error"`
	Exception string `json:"exception"`
	Consumer  string `json:"consumer"`
}

type headerResponse struct {
	Key   string        `json:"key"`
	Value *dataResponse `json:"value"`
}

// dataResponse has either Text or, for binary data, Base64.
type dataResponse struct {
	Text   *string `json:"text,omitempty"`
	Base64 []byte  `json:"base64,omitempty"`
	// Size is the full length in bytes. Truncated is true if this is only the start.
	Size      int  `json:"size"`
	Truncated bool `json:"truncated"`
	// Decoded is there if the data was written with a schema.
	Decoded *decodedResponse `json:"decoded,omitempty"`
}

// decodedResponse has either Text or a Problem that says why not.
type decodedResponse struct {
	SchemaID  int         `json:"schemaId"`
	Type      schema.Kind `json:"type,omitempty"`
	Text      *string     `json:"text,omitempty"`
	Truncated bool        `json:"truncated"`
	Problem   string      `json:"problem,omitempty"`
}

func toData(d kafka.Data) *dataResponse {
	if d.Bytes == nil {
		return nil
	}
	out := &dataResponse{Size: d.Size, Truncated: len(d.Bytes) < d.Size}
	if d.Text {
		text := string(d.Bytes)
		out.Text = &text
	} else {
		out.Base64 = d.Bytes
	}
	if s := d.Decoded; s != nil {
		out.Decoded = &decodedResponse{SchemaID: s.SchemaID, Type: s.Kind, Problem: s.Problem, Truncated: len(s.Text) < s.Size}
		if s.Problem == "" {
			text := string(s.Text)
			out.Decoded.Text = &text
		}
	}
	return out
}

func toMessage(m kafka.Message) messageResponse {
	out := messageResponse{
		Partition: m.Partition, Offset: m.Offset, Timestamp: m.Time.UnixMilli(),
		Key: toData(m.Key), Value: toData(m.Value), Headers: make([]headerResponse, len(m.Headers)),
	}
	if m.Failure != nil {
		f := failureResponse(*m.Failure)
		out.Failure = &f
	}
	for i, h := range m.Headers {
		out.Headers[i] = headerResponse{h.Key, toData(h.Value)}
	}
	return out
}

func toMessagePage(p service.MessagePage) messagePageResponse {
	out := messagePageResponse{
		Messages: make([]messageResponse, len(p.Messages)), Stopped: p.Stopped, Scanned: p.Scanned,
		Unavailable: append([]int32{}, p.Unavailable...),
	}
	for i, m := range p.Messages {
		out.Messages[i] = toMessage(m)
	}
	if p.Next != "" {
		out.Next = &p.Next
	}
	return out
}

func messageQuery(params url.Values) (service.MessageQuery, error) {
	q := service.MessageQuery{From: params.Get("from"), Search: params.Get("search"), Where: params.Get("where"), Cursor: params.Get("cursor")}
	var err error
	// number reads an optional parameter.
	number := func(name string, bits int, set func(int64)) {
		if v := params.Get(name); v != "" && err == nil {
			n, parseErr := strconv.ParseInt(v, 10, bits)
			if parseErr != nil {
				err = &service.Error{Code: service.CodeInvalid, Field: name, Message: "Enter a whole number."}
				return
			}
			set(n)
		}
	}
	number("limit", 32, func(n int64) { q.Limit = int(n) })
	number("offset", 64, func(n int64) { q.Offset = &n })
	number("time", 64, func(n int64) { t := time.UnixMilli(n); q.Time = &t })
	number("partition", 32, func(n int64) { p := int32(n); q.Partition = &p })
	return q, err
}

func messageRoutes(r chi.Router, s *service.Messages) {
	r.Get("/{id}/topics/{topic}/messages", handle(http.StatusOK, func(r *http.Request) (any, error) {
		q, err := messageQuery(r.URL.Query())
		if err != nil {
			return nil, err
		}
		p, err := s.Browse(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "topic"), q)
		return toMessagePage(p), err
	}))
	r.Get("/{id}/topics/{topic}/messages/{partition}/{offset}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		partition, err1 := strconv.ParseInt(chi.URLParam(r, "partition"), 10, 32)
		offset, err2 := strconv.ParseInt(chi.URLParam(r, "offset"), 10, 64)
		if err1 != nil || err2 != nil {
			return nil, &service.Error{Code: service.CodeInvalid, Message: "The partition and offset must be whole numbers."}
		}
		m, err := s.Get(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "topic"), int32(partition), offset)
		return toMessage(m), err
	}))
}
