package api

import (
	"context"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

// aclRule uses Kafka's names, such as TOPIC, PREFIXED and DESCRIBE_CONFIGS.
type aclRule struct {
	Principal  string   `json:"principal"`
	Allow      bool     `json:"allow"`
	Resource   string   `json:"resource"`
	Name       string   `json:"name"`
	Pattern    string   `json:"pattern"`
	Host       string   `json:"host"`
	Operations []string `json:"operations"`
}

type aclPageResponse struct {
	// Off is true if the cluster has no authorizer.
	Off      bool      `json:"off"`
	Rules    []aclRule `json:"rules"`
	Total    int       `json:"total"`
	Page     int       `json:"page"`
	PageSize int       `json:"pageSize"`
}

type aclRequest struct {
	Rules []aclRule `json:"rules"`
}

type aclCheckRequest struct {
	Rules []aclRule `json:"rules"`
	// Remove checks what removing the rules would do, instead of adding them.
	Remove bool `json:"remove"`
}

type aclCheckResponse struct {
	Total    int      `json:"total"`
	Existing int      `json:"existing"`
	Warnings []string `json:"warnings"`
}

func toRules(rules []aclRule) []service.ACLRule {
	out := make([]service.ACLRule, len(rules))
	for i, r := range rules {
		out[i] = service.ACLRule(r)
	}
	return out
}

func aclRoutes(r chi.Router, s *service.ACLs) {
	r.Get("/{id}/acls", handle(http.StatusOK, func(r *http.Request) (any, error) {
		params := r.URL.Query()
		page, _ := strconv.Atoi(params.Get("page"))
		size, _ := strconv.Atoi(params.Get("pageSize"))
		p, err := s.List(r.Context(), param(r, "id"), service.ACLQuery{
			Search: params.Get("search"), Resource: params.Get("resource"), Name: params.Get("name"),
			Sort: params.Get("sort"), Page: page, PageSize: size,
		})
		out := aclPageResponse{p.Off, make([]aclRule, len(p.Rules)), p.Total, p.Page, p.PageSize}
		for i, rule := range p.Rules {
			out.Rules[i] = aclRule(rule)
		}
		return out, err
	}))
	admin := r.With(allow(account.Admin))
	admin.Post("/{id}/acls", changeACLs(s.Add))
	admin.Delete("/{id}/acls", changeACLs(s.Remove))
	admin.Post("/{id}/acls/check", handle(http.StatusOK, func(r *http.Request) (any, error) {
		var req aclCheckRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		c, err := s.Check(r.Context(), param(r, "id"), toRules(req.Rules), req.Remove)
		return aclCheckResponse{c.Total, c.Existing, append([]string{}, c.Warnings...)}, err
	}))
}

func changeACLs(change func(context.Context, string, []service.ACLRule) error) http.HandlerFunc {
	return handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		var req aclRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return nil, change(r.Context(), param(r, "id"), toRules(req.Rules))
	})
}
