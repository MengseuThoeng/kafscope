package api

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

type positionRequest struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

type resendRequest struct {
	Messages []positionRequest `json:"messages"`
	// To is empty to send each message to the topic it came from.
	To string `json:"to"`
}

type resendResponse struct {
	Targets        []targetResponse  `json:"targets"`
	NotSent        []notSentResponse `json:"notSent"`
	RemovedHeaders []string          `json:"removedHeaders"`
}

type targetResponse struct {
	Topic    string `json:"topic"`
	Messages int    `json:"messages"`
}

type notSentResponse struct {
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	Reason    string `json:"reason"`
}

func resendRoutes(r chi.Router, s *service.Messages) {
	type action func(ctx context.Context, id, topic string, r service.Resend) (service.ResendResult, error)
	run := func(do action) http.HandlerFunc {
		return handle(http.StatusOK, func(r *http.Request) (any, error) {
			var req resendRequest
			if err := readJSON(r, &req); err != nil {
				return nil, err
			}
			in := service.Resend{To: req.To}
			for _, p := range req.Messages {
				in.Messages = append(in.Messages, kafka.Position(p))
			}
			result, err := do(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "topic"), in)
			if err != nil {
				return nil, err
			}
			out := resendResponse{Targets: []targetResponse{}, NotSent: []notSentResponse{}, RemovedHeaders: append([]string{}, result.RemovedHeaders...)}
			for _, t := range result.Targets {
				out.Targets = append(out.Targets, targetResponse(t))
			}
			for _, n := range result.NotSent {
				out.NotSent = append(out.NotSent, notSentResponse{n.Partition, n.Offset, n.Reason})
			}
			return out, nil
		})
	}
	r.Post("/{id}/topics/{topic}/messages/resend/preview", run(s.PreviewResend))
	r.Post("/{id}/topics/{topic}/messages/resend", run(s.Resend))
}
