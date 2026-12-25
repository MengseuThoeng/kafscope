package service

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/alert"
)

// The service refuses on its own, whatever the HTTP layer let through.
func TestServicesCheckRoles(t *testing.T) {
	clusters, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders"))
	topics, id := NewTopics(conns), clusters.managed[0].ID
	as := func(role account.Role) account.User {
		return account.User{ID: "u", Name: "u", Role: account.Editor, Clusters: map[string]account.Role{id: role}}
	}

	hidden := WithActor(t.Context(), as(account.NoAccess))
	if list, err := clusters.List(hidden); err != nil || len(list) != 0 {
		t.Errorf("got %+v, %v", list, err)
	}
	_, err := topics.List(hidden, id, TopicQuery{})
	wantCode(t, err, CodeNotFound, "")
	wantCode(t, topics.Delete(hidden, id, "orders", "orders"), CodeNotFound, "")

	viewer := WithActor(t.Context(), as(account.Viewer))
	if p, err := topics.List(viewer, id, TopicQuery{}); err != nil || p.Total != 1 {
		t.Errorf("got %+v, %v", p, err)
	}
	wantCode(t, topics.Delete(viewer, id, "orders", "orders"), CodeNotAllowed, "")
	monitor := &Monitor{groups: NewGroups(conns)}
	_, err = monitor.CreateRule(viewer, alert.Rule{ClusterID: id, Group: "a"})
	wantCode(t, err, CodeNotAllowed, "")
	wantCode(t, monitor.DeleteRule(viewer, id, "x"), CodeNotAllowed, "")

	if err := topics.Delete(WithActor(t.Context(), as(account.Editor)), id, "orders", "orders"); err != nil {
		t.Error(err)
	}
	// Kafscope itself has no user.
	if list, err := clusters.List(t.Context()); err != nil || len(list) != 1 {
		t.Errorf("got %+v, %v", list, err)
	}
}
