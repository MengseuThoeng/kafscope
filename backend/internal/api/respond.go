package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

const (
	maxBody    = 1 << 20
	unexpected = "Kafscope hit an unexpected error. The server log has the details."
)

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	// Code is stable and meant for programs, Message is shown to the user.
	Code    string `json:"code"`
	Message string `json:"message"`
	// Field is the input that caused the error, such as "sasl.password".
	Field string `json:"field,omitempty"`
}

var statusByCode = map[service.Code]int{
	service.CodeInvalid:           http.StatusBadRequest,
	service.CodeNotFound:          http.StatusNotFound,
	service.CodeNameTaken:         http.StatusConflict,
	service.CodeManaged:           http.StatusConflict,
	service.CodeUnreachable:       http.StatusBadGateway,
	service.CodeReadOnly:          http.StatusForbidden,
	service.CodeNotAllowed:        http.StatusForbidden,
	service.CodeTopicNotFound:     http.StatusNotFound,
	service.CodeTopicExists:       http.StatusConflict,
	service.CodeGroupNotFound:     http.StatusNotFound,
	service.CodeGroupActive:       http.StatusConflict,
	service.CodeConnectorNotFound: http.StatusNotFound,
	service.CodeConnectorExists:   http.StatusConflict,
	service.CodeConnect:           http.StatusBadGateway,
	service.CodeNoRegistry:        http.StatusNotFound,
	service.CodeSchemaNotFound:    http.StatusNotFound,
	service.CodeSchemaExists:      http.StatusConflict,
	service.CodeRegistry:          http.StatusBadGateway,
	service.CodeACLsOff:           http.StatusConflict,
	service.CodeMessageNotFound:   http.StatusNotFound,
	service.CodeTooManyTails:      http.StatusTooManyRequests,
	service.CodeTooManyExports:    http.StatusTooManyRequests,
	service.CodeKafka:             http.StatusBadGateway,
	service.CodeBrokerNotFound:    http.StatusNotFound,
	service.CodeSignedOut:         http.StatusUnauthorized,
	service.CodeSignIn:            http.StatusForbidden,
	service.CodeTooManySignIns:    http.StatusTooManyRequests,
	service.CodeLoginOn:           http.StatusConflict,
	service.CodeUserNotFound:      http.StatusNotFound,
	service.CodeRuleNotFound:      http.StatusNotFound,
	service.CodeNotSent:           http.StatusBadGateway,
	service.CodeLastAdmin:         http.StatusConflict,
	service.CodeBrokerOffline:     http.StatusConflict,
}

// handle turns the result of f into a response with the given success status.
func handle(status int, f func(*http.Request) (any, error)) http.HandlerFunc {
	return handleUpTo(maxBody, status, f)
}

// handleUpTo is handle for requests whose body may be up to limit bytes.
func handleUpTo(limit int64, status int, f func(*http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		v, err := f(r)
		if err != nil {
			fail(w, r, err)
			return
		}
		if status == http.StatusNoContent {
			w.WriteHeader(status)
			return
		}
		writeJSON(w, status, v)
	}
}

func fail(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return // the browser is gone
	}
	if e, ok := errors.AsType[*service.Error](err); ok {
		writeJSON(w, statusByCode[e.Code], errorBody{errorDetail{string(e.Code), e.Message, e.Field}})
		return
	}
	slog.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	writeError(w, http.StatusInternalServerError, "internal", unexpected)
}

func readJSON(r *http.Request, v any) error {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		// The decoder's own text can quote the input, so it is not passed on.
		return &service.Error{Code: service.CodeInvalid, Message: "The request is not valid JSON for this endpoint."}
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Debug("write response", "error", err)
	}
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{errorDetail{Code: code, Message: message}})
}
