package service

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

// setupACLs starts a fake Kafka that checks permissions. Kafscope is its super user.
func setupACLs(t *testing.T) (*ACLs, *store.Store) {
	t.Helper()
	k, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.EnableSASL(), kfake.Superuser("PLAIN", "scope", "test"), kfake.EnableACLs())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Close)
	st, err := store.Open(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	c := cluster.Cluster{ID: "a", Name: "A", BootstrapServers: k.ListenAddrs(), Managed: true, SASL: cluster.SASL{Mechanism: cluster.Plain, Username: "scope", Password: "test"}}
	ro := c
	ro.ID, ro.Name, ro.ReadOnly = "ro", "RO", true
	pool := kafka.NewPool()
	t.Cleanup(pool.Close)
	return NewACLs(NewConnections(NewClusters([]cluster.Cluster{c, ro}, st, kafka.Check, NewAudit(st, time.Hour)), pool)), st
}

func rule(user, resource, name string, ops ...string) ACLRule {
	return ACLRule{Principal: "User:" + user, Allow: true, Resource: resource, Name: name, Pattern: "LITERAL", Host: "*", Operations: ops}
}

func TestChangesACLs(t *testing.T) {
	s, st := setupACLs(t)
	ctx := t.Context()
	list := func(q ACLQuery) []ACLRule {
		t.Helper()
		p, err := s.List(ctx, "a", q)
		if err != nil || p.Off {
			t.Fatal(p, err)
		}
		return p.Rules
	}
	orders := rule("app", "TOPIC", "orders", "WRITE", "READ")
	prefix := rule("Bob", "TOPIC", "ord", "READ")
	prefix.Pattern = "PREFIXED"
	group := rule("app", "GROUP", "orders", "READ")
	c, err := s.Check(ctx, "a", []ACLRule{orders, group}, false)
	if err != nil || c.Total != 3 || c.Existing != 0 || len(c.Warnings) != 2 || !strings.Contains(c.Warnings[0], "the topic orders yet") {
		t.Errorf("got %+v, %v", c, err)
	}
	if err := s.Add(ctx, "a", []ACLRule{orders, prefix, group, rule("app", "TOPIC", "other", "READ")}); err != nil {
		t.Fatal(err)
	}
	all := list(ACLQuery{})
	if len(all) != 4 || !slices.Equal(all[1].Operations, []string{"READ", "WRITE"}) {
		t.Errorf("got %+v", all)
	}
	if got := list(ACLQuery{Resource: "TOPIC", Name: "orders", Sort: "-principal"}); len(got) != 2 || got[0].Principal != "User:Bob" {
		t.Errorf("the prefix also counts for orders, got %+v", got)
	}
	if got := list(ACLQuery{Search: "BOB"}); len(got) != 1 {
		t.Errorf("got %+v", got)
	}
	if c, err := s.Check(ctx, "a", []ACLRule{orders}, false); err != nil || c.Existing != 2 || len(c.Warnings) != 0 {
		t.Errorf("got %+v, %v", c, err)
	}

	// Removing one operation leaves the other.
	one := orders
	one.Operations = []string{"WRITE"}
	if err := s.Remove(ctx, "a", []ACLRule{one}); err != nil {
		t.Fatal(err)
	}
	if got := list(ACLQuery{Search: "app", Resource: "TOPIC", Name: "orders"}); len(got) != 1 || !slices.Equal(got[0].Operations, []string{"READ"}) {
		t.Errorf("got %+v", got)
	}
	if err := s.Remove(ctx, "a", []ACLRule{one}); err != nil {
		t.Errorf("removing twice: %v", err)
	}
	if c, err := s.Check(ctx, "a", []ACLRule{group}, true); err != nil || len(c.Warnings) != 1 || !strings.Contains(c.Warnings[0], "last permissions for the consumer group orders") {
		t.Errorf("got %+v, %v", c, err)
	}

	// Kafscope's own user.
	deny := rule("scope", "TOPIC", "orders", "READ")
	deny.Allow = false
	if c, err := s.Check(ctx, "a", []ACLRule{deny}, false); err != nil || len(c.Warnings) != 1 || !strings.Contains(c.Warnings[0], "as scope") {
		t.Errorf("got %+v, %v", c, err)
	}

	events, _, err := st.Events(ctx, "acl.add", 0, 10)
	if err != nil || len(events) != 1 || events[0].Target != "User:Bob, User:app" ||
		!strings.HasPrefix(events[0].Details, "Allow WRITE, READ on the topic orders; Allow READ on every topic that starts with ord;") {
		t.Errorf("got %+v, %v", events, err)
	}
}

func TestRefusesACLs(t *testing.T) {
	s, _ := setupACLs(t)
	good := rule("app", "TOPIC", "orders", "READ")
	wantCode(t, s.Add(t.Context(), "ro", []ACLRule{good}), CodeReadOnly, "")
	wantCode(t, s.Remove(t.Context(), "ro", []ACLRule{good}), CodeReadOnly, "")
	editor := WithActor(t.Context(), account.User{Name: "ed", Role: account.Editor})
	wantCode(t, s.Add(editor, "a", []ACLRule{good}), CodeNotAllowed, "")
	wantCode(t, s.Remove(editor, "a", []ACLRule{good}), CodeNotAllowed, "")
	_, err := s.Check(editor, "a", []ACLRule{good}, false)
	wantCode(t, err, CodeNotAllowed, "")

	wantCode(t, s.Add(t.Context(), "a", nil), CodeInvalid, "rules")
	for field, changes := range map[string][]func(*ACLRule){
		"principal": {
			func(r *ACLRule) { r.Principal = "app" }, func(r *ACLRule) { r.Principal = "User:" },
			func(r *ACLRule) { r.Principal = "User:app-*" }, func(r *ACLRule) { r.Principal = "User:app " },
		},
		"name": {
			func(r *ACLRule) { r.Name = "" }, func(r *ACLRule) { r.Name = "orders-*" },
			func(r *ACLRule) { r.Name, r.Pattern = "*", "PREFIXED" }, func(r *ACLRule) { r.Resource = "CLUSTER" },
		},
		"pattern":    {func(r *ACLRule) { r.Pattern = "MATCH" }, func(r *ACLRule) { r.Pattern = "" }},
		"resource":   {func(r *ACLRule) { r.Resource = "ANY" }},
		"host":       {func(r *ACLRule) { r.Host = "example.com" }, func(r *ACLRule) { r.Host = "" }, func(r *ACLRule) { r.Host = "10.0.0.0/8" }},
		"operations": {func(r *ACLRule) { r.Operations = nil }, func(r *ACLRule) { r.Operations = []string{"ANY"} }, func(r *ACLRule) { r.Operations = []string{"CLUSTER_ACTION"} }},
	} {
		for _, change := range changes {
			r := good
			change(&r)
			wantCode(t, s.Add(t.Context(), "a", []ACLRule{r}), CodeInvalid, field)
		}
	}

	// Wildcards of a search must never reach a deletion.
	if err := s.Add(t.Context(), "a", []ACLRule{good}); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*ACLRule){
		func(r *ACLRule) { r.Operations = []string{"ANY"} }, func(r *ACLRule) { r.Pattern = "ANY" },
		func(r *ACLRule) { r.Pattern = "MATCH" }, func(r *ACLRule) { r.Resource = "ANY" }, func(r *ACLRule) { r.Resource = "UNKNOWN" },
	} {
		r := good
		change(&r)
		wantCode(t, s.Remove(t.Context(), "a", []ACLRule{r}), CodeInvalid, "")
	}
	if p, err := s.List(t.Context(), "a", ACLQuery{}); err != nil || p.Total != 1 {
		t.Errorf("got %+v, %v", p, err)
	}
}

func TestACLsOff(t *testing.T) {
	_, conns, _ := setupKafka(t)
	s := NewACLs(conns)
	if p, err := s.List(context.Background(), "env-fake", ACLQuery{}); err != nil || !p.Off {
		t.Errorf("got %+v, %v", p, err)
	}
	wantCode(t, s.Add(t.Context(), "env-fake", []ACLRule{rule("app", "TOPIC", "orders", "READ")}), CodeACLsOff, "")
}
