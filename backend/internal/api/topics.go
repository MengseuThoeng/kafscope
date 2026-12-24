package api

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

type topicResponse struct {
	Name        string `json:"name"`
	Internal    bool   `json:"internal"`
	Partitions  int    `json:"partitions"`
	Replication int    `json:"replication"`
	// Offline and UnderReplicated count partitions and do not overlap.
	Offline         int    `json:"offline"`
	UnderReplicated int    `json:"underReplicated"`
	SizeBytes       *int64 `json:"sizeBytes"`
}

type topicPageResponse struct {
	Topics   []topicResponse `json:"topics"`
	Total    int             `json:"total"`
	Page     int             `json:"page"`
	PageSize int             `json:"pageSize"`
}

type topicDetailsResponse struct {
	topicResponse
	PartitionList []partitionResponse `json:"partitionList"`
}

type partitionResponse struct {
	ID int32 `json:"id"`
	// Leader is null when the partition is offline.
	Leader    *int32  `json:"leader"`
	Replicas  []int32 `json:"replicas"`
	InSync    []int32 `json:"inSync"`
	Start     *int64  `json:"start"`
	End       *int64  `json:"end"`
	SizeBytes *int64  `json:"sizeBytes"`
}

func toTopic(t kafka.Topic) topicResponse {
	return topicResponse{
		Name: t.Name, Internal: t.Internal, Partitions: t.Partitions, Replication: t.Replication,
		Offline: t.Offline, UnderReplicated: t.UnderReplicated, SizeBytes: t.Size,
	}
}

func toTopicPage(p service.TopicPage) topicPageResponse {
	out := topicPageResponse{Topics: make([]topicResponse, len(p.Topics)), Total: p.Total, Page: p.Page, PageSize: p.PageSize}
	for i, t := range p.Topics {
		out.Topics[i] = toTopic(t)
	}
	return out
}

func toTopicDetails(t kafka.TopicDetails) topicDetailsResponse {
	out := topicDetailsResponse{topicResponse: toTopic(t.Topic), PartitionList: make([]partitionResponse, len(t.PartitionList))}
	for i, p := range t.PartitionList {
		out.PartitionList[i] = partitionResponse{
			ID: p.ID, Leader: nodeID(p.Leader), Replicas: append([]int32{}, p.Replicas...), InSync: append([]int32{}, p.InSync...),
			Start: p.Start, End: p.End, SizeBytes: p.Size,
		}
	}
	return out
}

type createTopicRequest struct {
	Name string `json:"name"`
	// Leave out Partitions or Replication to use the default of the cluster.
	Partitions  *int32            `json:"partitions"`
	Replication *int16            `json:"replication"`
	Configs     map[string]string `json:"configs"`
}

func (r createTopicRequest) topic() kafka.NewTopic {
	t := kafka.NewTopic{Name: r.Name, Partitions: -1, Replication: -1, Configs: r.Configs}
	if r.Partitions != nil {
		t.Partitions = max(0, *r.Partitions) // -1 from a caller is a mistake, not a default
	}
	if r.Replication != nil {
		t.Replication = max(0, *r.Replication)
	}
	return t
}

// confirmRequest repeats the name of what is about to be destroyed.
type confirmRequest struct {
	Confirm string `json:"confirm"`
}

type alterRequest struct {
	Set map[string]string `json:"set"`
	// Reset lists settings that go back to the default.
	Reset []string `json:"reset"`
}

func topicRoutes(r chi.Router, s *service.Topics) {
	ids := func(r *http.Request) (string, string) { return chi.URLParam(r, "id"), chi.URLParam(r, "topic") }

	r.Get("/{id}/topics", handle(http.StatusOK, func(r *http.Request) (any, error) {
		q := r.URL.Query()
		number := func(key string) int { n, _ := strconv.Atoi(q.Get(key)); return n }
		p, err := s.List(r.Context(), chi.URLParam(r, "id"), service.TopicQuery{
			Search: q.Get("search"), Internal: q.Get("internal") == "true", Sort: q.Get("sort"),
			Page: number("page"), PageSize: number("pageSize"),
		})
		return toTopicPage(p), err
	}))
	r.Post("/{id}/topics", handle(http.StatusCreated, func(r *http.Request) (any, error) {
		var req createTopicRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return map[string]string{"name": req.Name}, s.Create(r.Context(), chi.URLParam(r, "id"), req.topic())
	}))
	r.Get("/{id}/topics/{topic}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		id, topic := ids(r)
		t, err := s.Get(r.Context(), id, topic)
		return toTopicDetails(t), err
	}))
	r.Delete("/{id}/topics/{topic}", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		id, topic := ids(r)
		var req confirmRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return nil, s.Delete(r.Context(), id, topic, req.Confirm)
	}))
	r.Post("/{id}/topics/{topic}/purge", handle(http.StatusOK, func(r *http.Request) (any, error) {
		id, topic := ids(r)
		var req confirmRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		removed, err := s.Purge(r.Context(), id, topic, req.Confirm)
		return map[string]int64{"removed": removed}, err
	}))
	r.Post("/{id}/topics/{topic}/partitions", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		id, topic := ids(r)
		var req struct {
			// Total is the new number of partitions, not how many to add, so
			// that sending a request twice does no harm.
			Total int `json:"total"`
		}
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return nil, s.SetPartitions(r.Context(), id, topic, req.Total)
	}))
	r.Get("/{id}/topics/{topic}/configs", handle(http.StatusOK, func(r *http.Request) (any, error) {
		id, topic := ids(r)
		configs, err := s.Configs(r.Context(), id, topic)
		return toConfigs(configs), err
	}))
	r.Patch("/{id}/topics/{topic}/configs", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		id, topic := ids(r)
		var req alterRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return nil, s.Alter(r.Context(), id, topic, req.Set, req.Reset)
	}))
}
