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
	// Hidden is true for a value that looks like a secret. Value is empty then,
	// or has "hidden" in place of the password.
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

// connectorRequest has the settings of a new or changed connector.
type connectorRequest struct {
	// Name is only for new connectors.
	Name     string       `json:"name"`
	Settings []newSetting `json:"settings"`
}

type newSetting struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	// Keep leaves the value as it is, for secrets that were not shown.
	Keep bool `json:"keep"`
}

func readConnector(r *http.Request) (name string, settings []kafka.NewSetting, err error) {
	var req connectorRequest
	if err := readJSON(r, &req); err != nil {
		return "", nil, err
	}
	for _, s := range req.Settings {
		settings = append(settings, kafka.NewSetting(s))
	}
	return req.Name, settings, nil
}

type settingDefinition struct {
	Name       string   `json:"name"`
	Label      string   `json:"label"`
	Type       string   `json:"type"`
	Required   bool     `json:"required"`
	Default    *string  `json:"default"`
	Importance string   `json:"importance"`
	Help       string   `json:"help"`
	Values     []string `json:"values"`
}

type settingProblem struct {
	Setting string `json:"setting"`
	Message string `json:"message"`
}

type checkResponse struct {
	Problems []settingProblem `json:"problems"`
}

func toCheck(problems []kafka.SettingProblem) checkResponse {
	out := checkResponse{Problems: make([]settingProblem, len(problems))}
	for i, p := range problems {
		out.Problems[i] = settingProblem(p)
	}
	return out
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
	r.Get("/{id}/connect/{connect}/plugins", handle(http.StatusOK, func(r *http.Request) (any, error) {
		p, err := s.Plugins(r.Context(), param(r, "id"), param(r, "connect"))
		return append([]kafka.ConnectorPlugin{}, p...), err
	}))
	r.Get("/{id}/connect/{connect}/plugins/{class}/settings", handle(http.StatusOK, func(r *http.Request) (any, error) {
		defs, err := s.Settings(r.Context(), param(r, "id"), param(r, "connect"), param(r, "class"))
		out := make([]settingDefinition, len(defs))
		for i, d := range defs {
			out[i] = settingDefinition(d)
			out[i].Values = append([]string{}, d.Values...)
		}
		return out, err
	}))
	r.Post("/{id}/connectors/{connect}", handle(http.StatusCreated, func(r *http.Request) (any, error) {
		name, settings, err := readConnector(r)
		if err != nil {
			return nil, err
		}
		c, err := s.Create(r.Context(), param(r, "id"), param(r, "connect"), name, settings)
		return toConnectorDetails(c), err
	}))
	// These check settings and change nothing.
	r.Post("/{id}/connectors/{connect}/check", handle(http.StatusOK, func(r *http.Request) (any, error) {
		name, settings, err := readConnector(r)
		if err != nil {
			return nil, err
		}
		problems, err := s.Check(r.Context(), param(r, "id"), param(r, "connect"), name, settings, false)
		return toCheck(problems), err
	}))
	r.Post("/{id}/connectors/{connect}/{name}/check", handle(http.StatusOK, func(r *http.Request) (any, error) {
		_, settings, err := readConnector(r)
		if err != nil {
			return nil, err
		}
		problems, err := s.Check(r.Context(), param(r, "id"), param(r, "connect"), param(r, "name"), settings, true)
		return toCheck(problems), err
	}))
	r.Put("/{id}/connectors/{connect}/{name}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		_, settings, err := readConnector(r)
		if err != nil {
			return nil, err
		}
		c, err := s.Update(r.Context(), param(r, "id"), param(r, "connect"), param(r, "name"), settings)
		return toConnectorDetails(c), err
	}))
	r.Delete("/{id}/connectors/{connect}/{name}", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		var req confirmRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return nil, s.Delete(r.Context(), param(r, "id"), param(r, "connect"), param(r, "name"), req.Confirm)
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
