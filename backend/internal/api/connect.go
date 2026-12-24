package api

import (
	"net/http"
	"net/url"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

type connectorResponse struct {
	Connect string `json:"connect"`
	Name    string `json:"name"`
	// Type is "source" or "sink", or empty if unknown.
	Type   string               `json:"type"`
	Class  string               `json:"class"`
	State  kafka.ConnectorState `json:"state"`
	Failed bool                 `json:"failed"` // itself or one of its tasks
	Worker string               `json:"worker"`
	Tasks  []connectorTask      `json:"tasks"`
}

type connectorTask struct {
	ID     int                  `json:"id"`
	State  kafka.ConnectorState `json:"state"`
	Worker string               `json:"worker"`
	// Trace is left out of lists.
	Trace string `json:"trace,omitempty"`
}

type connectorDetails struct {
	connectorResponse
	Trace  string             `json:"trace"`
	Config []connectorSetting `json:"config"`
	Topics []string           `json:"topics"`
	// Group is the consumer group of a sink, or empty.
	Group string `json:"group"`
}

type connectorSetting struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	// Hidden is true for a value that looks like a secret. Value is empty then.
	Hidden bool `json:"hidden"`
}

type connectorPageResponse struct {
	Connectors []connectorResponse `json:"connectors"`
	Total      int                 `json:"total"`
	Failed     int                 `json:"failed"`
	Page       int                 `json:"page"`
	PageSize   int                 `json:"pageSize"`
	Problems   []string            `json:"problems"`
}

func toConnector(c service.Connector, traces bool) connectorResponse {
	out := connectorResponse{
		Connect: c.Connect, Name: c.Name, Type: c.Type, Class: c.Class, State: c.State, Failed: c.Failed(), Worker: c.Worker,
		Tasks: make([]connectorTask, len(c.Tasks)),
	}
	for i, t := range c.Tasks {
		out.Tasks[i] = connectorTask(t)
		if !traces {
			out.Tasks[i].Trace = ""
		}
	}
	return out
}

func toConnectorDetails(c service.Connector) connectorDetails {
	out := connectorDetails{
		connectorResponse: toConnector(c, true), Trace: c.Trace, Group: c.Group,
		Config: make([]connectorSetting, len(c.Config)), Topics: append([]string{}, c.Topics...),
	}
	for i, s := range c.Config {
		out.Config[i] = connectorSetting(s)
	}
	return out
}

// param is a path parameter in which any character is possible. chi leaves it
// escaped if the path has characters such as %2F.
func param(r *http.Request, name string) string {
	v := chi.URLParam(r, name)
	if r.URL.RawPath != "" {
		if plain, err := url.PathUnescape(v); err == nil {
			return plain
		}
	}
	return v
}

func connectRoutes(r chi.Router, s *service.Connect) {
	r.Get("/{id}/connectors", handle(http.StatusOK, func(r *http.Request) (any, error) {
		params := r.URL.Query()
		page, _ := strconv.Atoi(params.Get("page"))
		size, _ := strconv.Atoi(params.Get("pageSize"))
		p, err := s.List(r.Context(), param(r, "id"), service.ConnectorQuery{
			Search: params.Get("search"), Sort: params.Get("sort"), Page: page, PageSize: size,
		})
		out := connectorPageResponse{
			Connectors: make([]connectorResponse, len(p.Connectors)), Total: p.Total, Failed: p.Failed,
			Page: p.Page, PageSize: p.PageSize, Problems: append([]string{}, p.Problems...),
		}
		for i, c := range p.Connectors {
			out.Connectors[i] = toConnector(c, false)
		}
		return out, err
	}))
	r.Get("/{id}/connectors/{connect}/{name}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		c, err := s.Get(r.Context(), param(r, "id"), param(r, "connect"), param(r, "name"))
		return toConnectorDetails(c), err
	}))
	r.Post("/{id}/connectors/{connect}/{name}/{action}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		c, err := s.Change(r.Context(), param(r, "id"), param(r, "connect"), param(r, "name"), kafka.ConnectorAction(param(r, "action")))
		return toConnectorDetails(c), err
	}))
	r.Post("/{id}/connectors/{connect}/{name}/tasks/{task}/restart", handle(http.StatusOK, func(r *http.Request) (any, error) {
		task, err := strconv.Atoi(param(r, "task"))
		if err != nil || task < 0 {
			return nil, &service.Error{Code: service.CodeInvalid, Message: "The task must be a number."}
		}
		c, err := s.RestartTask(r.Context(), param(r, "id"), param(r, "connect"), param(r, "name"), task)
		return toConnectorDetails(c), err
	}))
}
