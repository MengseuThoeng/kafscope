package api

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/schema"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

// schemaListItem is the latest version of a schema.
type schemaListItem struct {
	Subject  string      `json:"subject"`
	Type     schema.Kind `json:"type"`
	Version  int         `json:"version"`
	SchemaID int         `json:"schemaId"`
}

type schemaPageResponse struct {
	Schemas  []schemaListItem `json:"schemas"`
	Total    int              `json:"total"`
	Page     int              `json:"page"`
	PageSize int              `json:"pageSize"`
	// Compatibility is the default rule, or empty if it can't be read.
	Compatibility string `json:"compatibility"`
}

type schemaVersionResponse struct {
	schemaListItem
	Schema     string                  `json:"schema"`
	References []kafka.SchemaReference `json:"references"`
}

func toSchemaVersion(v kafka.SchemaVersion) schemaVersionResponse {
	return schemaVersionResponse{
		schemaListItem{v.Subject, v.Kind, v.Version, v.ID}, v.Text, append([]kafka.SchemaReference{}, v.References...),
	}
}

type compatibilityResponse struct {
	Level string `json:"level"`
	// Own is false if the schema follows the default.
	Own bool `json:"own"`
}

type schemaDetailsResponse struct {
	Subject       string                `json:"subject"`
	Versions      []int                 `json:"versions"`
	Compatibility compatibilityResponse `json:"compatibility"`
	Topic         string                `json:"topic"`
}

type schemaRequest struct {
	Type       schema.Kind             `json:"type"`
	Schema     string                  `json:"schema"`
	References []kafka.SchemaReference `json:"references"`
	// New is for adding a schema that must not exist yet.
	New bool `json:"new"`
}

func (s schemaRequest) schema() kafka.NewSchema {
	return kafka.NewSchema{Kind: s.Type, Text: s.Schema, References: s.References}
}

type schemaConflict struct {
	Version int      `json:"version"`
	Reasons []string `json:"reasons"`
}

type schemaCheckResponse struct {
	// SameAs is the version that has this schema already, or 0.
	SameAs    int              `json:"sameAs"`
	Level     string           `json:"level"`
	Compared  []int            `json:"compared"`
	Conflicts []schemaConflict `json:"conflicts"`
}

type compatibilityRequest struct {
	Level string `json:"level"`
}

func schemaRoutes(r chi.Router, s *service.Schemas) {
	r.Get("/{id}/schemas", handle(http.StatusOK, func(r *http.Request) (any, error) {
		params := r.URL.Query()
		page, _ := strconv.Atoi(params.Get("page"))
		size, _ := strconv.Atoi(params.Get("pageSize"))
		p, err := s.List(r.Context(), param(r, "id"), service.SchemaQuery{
			Search: params.Get("search"), Descending: strings.HasPrefix(params.Get("sort"), "-"), Page: page, PageSize: size,
		})
		out := schemaPageResponse{
			Schemas: make([]schemaListItem, len(p.Schemas)), Total: p.Total, Page: p.Page, PageSize: p.PageSize, Compatibility: p.Compatibility,
		}
		for i, v := range p.Schemas {
			out.Schemas[i] = toSchemaVersion(v).schemaListItem
		}
		return out, err
	}))
	r.Put("/{id}/schema-compatibility", setCompatibility(s))
	r.Get("/{id}/schemas/{subject}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		d, err := s.Get(r.Context(), param(r, "id"), param(r, "subject"))
		return schemaDetailsResponse{d.Subject, append([]int{}, d.Versions...), compatibilityResponse(d.Compatibility), d.Topic}, err
	}))
	r.Put("/{id}/schemas/{subject}/compatibility", setCompatibility(s))
	r.Delete("/{id}/schemas/{subject}", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		return nil, deleteSchema(r, s, 0)
	}))
	r.Post("/{id}/schemas/{subject}/check", handle(http.StatusOK, func(r *http.Request) (any, error) {
		var req schemaRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		c, err := s.Check(r.Context(), param(r, "id"), param(r, "subject"), req.schema())
		out := schemaCheckResponse{c.SameAs, c.Level, append([]int{}, c.Compared...), make([]schemaConflict, len(c.Conflicts))}
		for i, conflict := range c.Conflicts {
			out.Conflicts[i] = schemaConflict{conflict.Version, append([]string{}, conflict.Reasons...)}
		}
		return out, err
	}))
	r.Post("/{id}/schemas/{subject}/versions", handle(http.StatusCreated, func(r *http.Request) (any, error) {
		var req schemaRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		v, err := s.Add(r.Context(), param(r, "id"), param(r, "subject"), req.schema(), req.New)
		return toSchemaVersion(v), err
	}))
	r.Get("/{id}/schemas/{subject}/versions/{version}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		version, err := schemaVersion(r)
		if err != nil {
			return nil, err
		}
		v, err := s.Version(r.Context(), param(r, "id"), param(r, "subject"), version)
		return toSchemaVersion(v), err
	}))
	r.Delete("/{id}/schemas/{subject}/versions/{version}", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		version, err := schemaVersion(r)
		if err != nil {
			return nil, err
		}
		return nil, deleteSchema(r, s, version)
	}))
}

// setCompatibility is for one schema, or without a subject for the default.
func setCompatibility(s *service.Schemas) http.HandlerFunc {
	return handle(http.StatusOK, func(r *http.Request) (any, error) {
		var req compatibilityRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		subject := param(r, "subject")
		if subject == "" && strings.HasSuffix(r.URL.Path, "/compatibility") {
			return nil, &service.Error{Code: service.CodeInvalid, Field: "subject", Message: "Give the name of a schema."}
		}
		c, err := s.SetCompatibility(r.Context(), param(r, "id"), subject, req.Level)
		return compatibilityResponse(c), err
	})
}

func deleteSchema(r *http.Request, s *service.Schemas, version int) error {
	var req confirmRequest
	if err := readJSON(r, &req); err != nil {
		return err
	}
	return s.Delete(r.Context(), param(r, "id"), param(r, "subject"), version, req.Confirm)
}

func schemaVersion(r *http.Request) (int, error) {
	v, err := strconv.Atoi(param(r, "version"))
	if err != nil || v < 1 {
		return 0, &service.Error{Code: service.CodeInvalid, Message: "The version must be a number from 1."}
	}
	return v, nil
}
