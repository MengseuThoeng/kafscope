package api

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
)

type groupResponse struct {
	Name  string `json:"name"`
	State string `json:"state"`
	// Type is "classic", "consumer" or "share", or empty if unknown.
	Type         string `json:"type"`
	ProtocolType string `json:"protocolType"`
	// Coordinator is null if unknown.
	Coordinator *int32 `json:"coordinator"`
	Members     int    `json:"members"`
	// Lag is null if it is unknown for some partition.
	Lag    *int64     `json:"lag"`
	Topics []topicLag `json:"topics"`
	Error  *string    `json:"error"`
}

type topicLag struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
	// Lag is null if it is unknown for some partition.
	Lag *int64 `json:"lag"`
}

type groupPageResponse struct {
	Groups   []groupResponse `json:"groups"`
	Total    int             `json:"total"`
	Page     int             `json:"page"`
	PageSize int             `json:"pageSize"`
}

type groupDetailsResponse struct {
	groupResponse
	Assignor   string           `json:"assignor"`
	MemberList []memberResponse `json:"memberList"`
	Offsets    []offsetResponse `json:"offsets"`
}

type memberResponse struct {
	ID         string          `json:"id"`
	InstanceID string          `json:"instanceId"`
	ClientID   string          `json:"clientId"`
	Host       string          `json:"host"`
	Assigned   []assignedTopic `json:"assigned"`
}

type assignedTopic struct {
	Topic      string  `json:"topic"`
	Partitions []int32 `json:"partitions"`
}

type offsetResponse struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Committed *int64 `json:"committed"`
	End       *int64 `json:"end"`
	Lag       *int64 `json:"lag"`
	// Member is the ID of the member that reads it, or empty.
	Member string `json:"member"`
}

func toGroup(g kafka.Group) groupResponse {
	out := groupResponse{
		Name: g.Name, State: g.State, Type: g.Type, ProtocolType: g.ProtocolType,
		Coordinator: nodeID(g.Coordinator), Members: len(g.Members), Topics: []topicLag{},
	}
	if total, known := g.Lag(); known {
		out.Lag = &total
	}
	for _, o := range g.Offsets {
		if n := len(out.Topics); n == 0 || out.Topics[n-1].Name != o.Topic {
			out.Topics = append(out.Topics, topicLag{Name: o.Topic, Lag: new(int64)})
		}
		t := &out.Topics[len(out.Topics)-1]
		t.Partitions++
		if o.Lag == nil {
			t.Lag = nil
		} else if t.Lag != nil {
			*t.Lag += *o.Lag
		}
	}
	if g.Err != nil {
		message := kafka.Explain(g.Err)
		out.Error = &message
	}
	return out
}

func toGroupDetails(g kafka.Group) groupDetailsResponse {
	out := groupDetailsResponse{groupResponse: toGroup(g), Assignor: g.Assignor, MemberList: []memberResponse{}, Offsets: []offsetResponse{}}
	for _, m := range g.Members {
		member := memberResponse{ID: m.ID, InstanceID: m.InstanceID, ClientID: m.ClientID, Host: m.Host, Assigned: []assignedTopic{}}
		for _, a := range m.Assigned {
			member.Assigned = append(member.Assigned, assignedTopic{a.Topic, append([]int32{}, a.Partitions...)})
		}
		out.MemberList = append(out.MemberList, member)
	}
	for _, o := range g.Offsets {
		out.Offsets = append(out.Offsets, offsetResponse{o.Topic, o.Partition, o.Committed, o.End, o.Lag, o.Member})
	}
	return out
}

type resetRequest struct {
	// Topic is empty for every topic the group has offsets in.
	Topic     string        `json:"topic"`
	Partition *int32        `json:"partition"`
	To        kafka.ResetTo `json:"to"`
	Offset    int64         `json:"offset"`
	Time      *time.Time    `json:"time"`
	Shift     int64         `json:"shift"`
	// Confirm repeats the group name. Only a reset needs it, not a preview.
	Confirm string `json:"confirm"`
}

func (r resetRequest) reset() kafka.Reset {
	out := kafka.Reset{Topic: r.Topic, Partition: r.Partition, To: r.To, Offset: r.Offset, Shift: r.Shift}
	if r.Time != nil {
		out.Time = *r.Time
	}
	return out
}

type changeResponse struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Current   *int64 `json:"current"`
	New       int64  `json:"new"`
	Clamped   bool   `json:"clamped"`
}

func toChanges(changes []kafka.OffsetChange) map[string][]changeResponse {
	out := make([]changeResponse, len(changes))
	for i, c := range changes {
		out[i] = changeResponse{c.Topic, c.Partition, c.Current, c.New, c.Clamped}
	}
	return map[string][]changeResponse{"changes": out}
}

func groupRoutes(r chi.Router, s *service.Groups) {
	ids := func(r *http.Request) (string, string) { return chi.URLParam(r, "id"), chi.URLParam(r, "group") }

	r.Get("/{id}/groups", handle(http.StatusOK, func(r *http.Request) (any, error) {
		q := r.URL.Query()
		number := func(key string) int { n, _ := strconv.Atoi(q.Get(key)); return n }
		p, err := s.List(r.Context(), chi.URLParam(r, "id"), service.GroupQuery{
			Search: q.Get("search"), Topic: q.Get("topic"), Sort: q.Get("sort"),
			Page: number("page"), PageSize: number("pageSize"),
		})
		out := groupPageResponse{Groups: make([]groupResponse, len(p.Groups)), Total: p.Total, Page: p.Page, PageSize: p.PageSize}
		for i, g := range p.Groups {
			out.Groups[i] = toGroup(g)
		}
		return out, err
	}))
	r.Get("/{id}/groups/{group}", handle(http.StatusOK, func(r *http.Request) (any, error) {
		id, group := ids(r)
		g, err := s.Get(r.Context(), id, group)
		return toGroupDetails(g), err
	}))
	r.Delete("/{id}/groups/{group}", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		id, group := ids(r)
		var req confirmRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return nil, s.Delete(r.Context(), id, group, req.Confirm)
	}))
	r.Get("/{id}/groups/{group}/configs", handle(http.StatusOK, func(r *http.Request) (any, error) {
		id, group := ids(r)
		configs, err := s.Configs(r.Context(), id, group)
		return toConfigs(configs), err
	}))
	r.Patch("/{id}/groups/{group}/configs", handle(http.StatusNoContent, func(r *http.Request) (any, error) {
		id, group := ids(r)
		var req alterRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		return nil, s.Alter(r.Context(), id, group, req.Set, req.Reset)
	}))
	r.Post("/{id}/groups/{group}/reset/preview", handle(http.StatusOK, func(r *http.Request) (any, error) {
		id, group := ids(r)
		var req resetRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		changes, err := s.PlanReset(r.Context(), id, group, req.reset())
		return toChanges(changes), err
	}))
	r.Post("/{id}/groups/{group}/reset", handle(http.StatusOK, func(r *http.Request) (any, error) {
		id, group := ids(r)
		var req resetRequest
		if err := readJSON(r, &req); err != nil {
			return nil, err
		}
		changes, err := s.Reset(r.Context(), id, group, req.reset(), req.Confirm)
		return toChanges(changes), err
	}))
}
