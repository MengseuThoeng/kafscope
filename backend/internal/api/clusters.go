package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

// clusterResponse never holds secrets, only whether they are set.
type clusterResponse struct {
	ID               string            `json:"id"`
	Name             string            `json:"name"`
	BootstrapServers []string          `json:"bootstrapServers"`
	ReadOnly         bool              `json:"readOnly"`
	Color            cluster.Color     `json:"color"`
	Managed          bool              `json:"managed"`
	TLS              tlsResponse       `json:"tls"`
	SASL             saslResponse      `json:"sasl"`
	SchemaRegistry   registryResponse  `json:"schemaRegistry"`
	Connect          []connectResponse `json:"connect"`
}

type connectResponse struct {
	Name        string `json:"name"`
	URL         string `json:"url"`
	Username    string `json:"username"`
	HasPassword bool   `json:"hasPassword"`
}

type registryResponse struct {
	URL         string `json:"url"` // empty if there is none
	Username    string `json:"username"`
	HasPassword bool   `json:"hasPassword"`
}

type tlsResponse struct {
	Enabled      bool   `json:"enabled"`
	SkipVerify   bool   `json:"skipVerify"`
	CACert       string `json:"caCert"`
	ClientCert   string `json:"clientCert"`
	HasClientKey bool   `json:"hasClientKey"`
}

type saslResponse struct {
	Mechanism   cluster.Mechanism `json:"mechanism"`
	Username    string            `json:"username"`
	HasPassword bool              `json:"hasPassword"`
}

func toResponse(c cluster.Cluster) clusterResponse {
	connect := make([]connectResponse, len(c.Connect))
	for i, k := range c.Connect {
		connect[i] = connectResponse{k.Name, k.URL, k.Username, k.Password != ""}
	}
	return clusterResponse{
		Connect: connect,
		ID:      c.ID, Name: c.Name, BootstrapServers: c.BootstrapServers, ReadOnly: c.ReadOnly, Color: c.Color, Managed: c.Managed,
		TLS: tlsResponse{
			Enabled: c.TLS.Enabled, SkipVerify: c.TLS.SkipVerify, CACert: c.TLS.CACert,
			ClientCert: c.TLS.ClientCert, HasClientKey: c.TLS.ClientKey != "",
		},
		SASL: saslResponse{Mechanism: c.SASL.Mechanism, Username: c.SASL.Username, HasPassword: c.SASL.Password != ""},
		SchemaRegistry: registryResponse{
			URL: c.SchemaRegistry.URL, Username: c.SchemaRegistry.Username, HasPassword: c.SchemaRegistry.Password != "",
		},
	}
}

// clusterRequest leaves out clientKey or a password to keep the saved one.
type clusterRequest struct {
	Name             string        `json:"name"`
	BootstrapServers []string      `json:"bootstrapServers"`
	ReadOnly         bool          `json:"readOnly"`
	Color            cluster.Color `json:"color"`
	TLS              struct {
		Enabled    bool    `json:"enabled"`
		SkipVerify bool    `json:"skipVerify"`
		CACert     string  `json:"caCert"`
		ClientCert string  `json:"clientCert"`
		ClientKey  *string `json:"clientKey"`
	} `json:"tls"`
	SASL struct {
		Mechanism cluster.Mechanism `json:"mechanism"`
		Username  string            `json:"username"`
		Password  *string           `json:"password"`
	} `json:"sasl"`
	SchemaRegistry struct {
		URL      string  `json:"url"`
		Username string  `json:"username"`
		Password *string `json:"password"`
	} `json:"schemaRegistry"`
	Connect []struct {
		Name     string  `json:"name"`
		URL      string  `json:"url"`
		Username string  `json:"username"`
		Password *string `json:"password"`
	} `json:"connect"`
}

func (r clusterRequest) input() service.ClusterInput {
	in := service.ClusterInput{
		Cluster: cluster.Cluster{
			Name: r.Name, BootstrapServers: r.BootstrapServers, ReadOnly: r.ReadOnly, Color: r.Color,
			TLS: cluster.TLS{
				Enabled: r.TLS.Enabled, SkipVerify: r.TLS.SkipVerify,
				CACert: r.TLS.CACert, ClientCert: r.TLS.ClientCert,
			},
			SASL:           cluster.SASL{Mechanism: r.SASL.Mechanism, Username: r.SASL.Username},
			SchemaRegistry: cluster.SchemaRegistry{URL: r.SchemaRegistry.URL, Username: r.SchemaRegistry.Username},
		},
		Password: r.SASL.Password, ClientKey: r.TLS.ClientKey, RegistryPassword: r.SchemaRegistry.Password,
	}
	for _, k := range r.Connect {
		in.Connect = append(in.Connect, cluster.Connect{Name: k.Name, URL: k.URL, Username: k.Username})
		in.ConnectPasswords = append(in.ConnectPasswords, k.Password)
	}
	return in
}

type testRequest struct {
	// ID is the cluster being edited, or empty for a new one.
	ID string `json:"id"`
	clusterRequest
}

type statusResponse struct {
	ClusterID string   `json:"clusterId"`
	Brokers   int      `json:"brokers"`
	Warnings  []string `json:"warnings"`
	// SchemaRegistry is true if the cluster has one and it answered.
	SchemaRegistry bool `json:"schemaRegistry"`
	// Connect is true if the cluster has Kafka Connect and all of it answered.
	Connect bool `json:"connect"`
}

func toStatus(s kafka.Status) statusResponse {
	return statusResponse{ClusterID: s.ClusterID, Brokers: s.Brokers, Warnings: append([]string{}, s.Warnings...), SchemaRegistry: s.Registry, Connect: s.Connect}
}

func clusterRoutes(r chi.Router, s *service.Clusters) {
	// Whoever edits a connection decides where its password is sent.
	admin := r.With(allow(account.Admin))
	r.Get("/", handle(http.StatusOK, func(r *http.Request) (any, error) {
		list, err := s.List(r.Context())
		out := make([]clusterResponse, len(list))
		for i, c := range list {
			out[i] = toResponse(c)
		}
		return out, err
	}))
	admin.Post("/", handle(http.StatusCreated, func(r *http.Request) (any, error) {
		var req clusterRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		c, err := s.Create(r.Context(), req.input())
		return toResponse(c), err
	}))
	admin.Post("/test", handle(http.StatusOK, func(r *http.Request) (any, error) {
		var req testRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		status, err := s.Test(r.Context(), req.ID, req.input())
		return toStatus(status), err
	}))
	r.Get("/{id}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		c, err := s.Get(r.Context(), chi.URLParam(r, "id"))
		return toResponse(c), err
	}))
	admin.Put("/{id}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		var req clusterRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		c, err := s.Update(r.Context(), chi.URLParam(r, "id"), req.input())
		return toResponse(c), err
	}))
	admin.Delete("/{id}", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		return nil, s.Delete(r.Context(), chi.URLParam(r, "id"))
	}))
	r.Get("/{id}/status", handle(http.StatusOK, func(r *http.Request) (any, error) {
		status, err := s.Status(r.Context(), chi.URLParam(r, "id"))
		return toStatus(status), err
	}))
}
