package api

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

// maxProblems limits the listed partitions. The counts always cover all.
const maxProblems = 100

type overviewResponse struct {
	ClusterID string `json:"clusterId"`
	// Controller is a node ID, or null if unknown.
	Controller        *int32            `json:"controller"`
	Health            service.Health    `json:"health"`
	Topics            int               `json:"topics"`
	InternalTopics    int               `json:"internalTopics"`
	Partitions        int               `json:"partitions"`
	OfflinePartitions int               `json:"offlinePartitions"`
	UnderReplicated   int               `json:"underReplicated"`
	Problems          []problemResponse `json:"problems"`
}

type problemResponse struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	// Leader is null when the partition is offline.
	Leader   *int32  `json:"leader"`
	Replicas []int32 `json:"replicas"`
	InSync   []int32 `json:"inSync"`
}

type brokerResponse struct {
	ID         int32 `json:"id"`
	Online     bool  `json:"online"`
	Controller bool  `json:"controller"`
	// Address is empty for an offline broker.
	Address   string `json:"address"`
	Rack      string `json:"rack"`
	Version   string `json:"version"`
	Leaders   int    `json:"leaders"`
	Replicas  int    `json:"replicas"`
	OutOfSync int    `json:"outOfSync"`
	SizeBytes *int64 `json:"sizeBytes"`
}

type configResponse struct {
	Name      string       `json:"name"`
	Value     *string      `json:"value"`
	Sensitive bool         `json:"sensitive"`
	Source    kafka.Source `json:"source"`
	Default   *string      `json:"default"`
}

func toOverview(o service.Overview) overviewResponse {
	out := overviewResponse{
		ClusterID: o.ClusterID, Controller: nodeID(o.Controller), Health: o.Health,
		Topics: o.Topics, InternalTopics: o.InternalTopics, Partitions: o.Partitions,
		OfflinePartitions: o.OfflinePartitions, UnderReplicated: o.UnderReplicated,
		Problems: []problemResponse{},
	}
	for _, p := range o.Problems[:min(len(o.Problems), maxProblems)] {
		out.Problems = append(out.Problems, problemResponse{
			Topic: p.Topic, Partition: p.Partition, Leader: nodeID(p.Leader),
			Replicas: append([]int32{}, p.Replicas...), InSync: append([]int32{}, p.InSync...),
		})
	}
	return out
}

func toBrokers(o service.Overview) []brokerResponse {
	out := make([]brokerResponse, len(o.Brokers))
	for i, b := range o.Brokers {
		out[i] = brokerResponse{
			ID: b.ID, Online: b.Online, Controller: b.ID == o.Controller, Address: b.Addr(), Rack: b.Rack, Version: b.Version,
			Leaders: b.Leaders, Replicas: b.Replicas, OutOfSync: b.OutOfSync, SizeBytes: b.Size,
		}
	}
	return out
}

func toConfigs(configs []kafka.Config) []configResponse {
	out := make([]configResponse, len(configs))
	for i, c := range configs {
		out[i] = configResponse(c)
	}
	return out
}

// nodeID turns Kafka's -1 into null.
func nodeID(id int32) *int32 {
	if id < 0 {
		return nil
	}
	return &id
}

func brokerRoutes(r chi.Router, s *service.Brokers) {
	r.Get("/{id}/overview", handle(http.StatusOK, func(r *http.Request) (any, error) {
		o, err := s.Overview(r.Context(), chi.URLParam(r, "id"))
		return toOverview(o), err
	}))
	r.Get("/{id}/brokers", handle(http.StatusOK, func(r *http.Request) (any, error) {
		o, err := s.Overview(r.Context(), chi.URLParam(r, "id"))
		return toBrokers(o), err
	}))
	r.Get("/{id}/brokers/{broker}/configs", handle(http.StatusOK, func(r *http.Request) (any, error) {
		id, err := strconv.ParseInt(chi.URLParam(r, "broker"), 10, 32)
		if err != nil {
			return nil, &service.Error{Code: service.CodeInvalid, Message: "A broker ID must be a number."}
		}
		configs, err := s.Configs(r.Context(), chi.URLParam(r, "id"), int32(id))
		return toConfigs(configs), err
	}))
}
