package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

// sendBody fits a 1 MB message in base64, with room for headers.
const sendBody = 3 << 20

// dataRequest is text, or base64 for binary data. null stays null.
type dataRequest struct {
	Text   *string `json:"text"`
	Base64 []byte  `json:"base64"`
}

func (d *dataRequest) bytes() []byte {
	switch {
	case d == nil:
		return nil
	case d.Text != nil:
		return []byte(*d.Text)
	case d.Base64 != nil:
		return d.Base64
	}
	return []byte{}
}

type sendRequest struct {
	// Partition is null to let the key choose.
	Partition *int32       `json:"partition"`
	Key       *dataRequest `json:"key"`
	Value     *dataRequest `json:"value"`
	Headers   []struct {
		Key   string       `json:"key"`
		Value *dataRequest `json:"value"`
	} `json:"headers"`
}

type sentResponse struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
	Timestamp int64 `json:"timestamp"`
}

func produceRoutes(r chi.Router, s *service.Messages) {
	r.Post("/{id}/topics/{topic}/messages", handleUpTo(sendBody, http.StatusCreated, func(r *http.Request) (any, error) {
		var req sendRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		m := kafka.Outgoing{Partition: req.Partition, Key: req.Key.bytes(), Value: req.Value.bytes()}
		for _, h := range req.Headers {
			m.Headers = append(m.Headers, kafka.OutHeader{Key: h.Key, Value: h.Value.bytes()})
		}
		sent, err := s.Send(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "topic"), m)
		return sentResponse{sent.Partition, sent.Offset, sent.Time.UnixMilli()}, err
	}))
}
