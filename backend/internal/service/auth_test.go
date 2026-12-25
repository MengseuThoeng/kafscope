package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

const goodPassword = "correct horse battery"

func setupAuth(t *testing.T) (*Auth, *Audit, *store.Store) {
	t.Helper()
	st, err := store.Open(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	audit := NewAudit(st, 24*time.Hour)
	auth, err := NewAuth(t.Context(), st, audit)
	if err != nil {
		t.Fatal(err)
	}
	return auth, audit, st
}

func TestLoginIsOffUntilSetUp(t *testing.T) {
	s, _, _ := setupAuth(t)
	ctx := t.Context()
	if u, err := s.Authenticate(ctx, ""); err != nil || u.Role != account.Admin || u.Name != "" {
		t.Fatalf("got %+v, %v", u, err)
	}
	_, err := s.CreateUser(ctx, "eve", account.Viewer, nil, goodPassword)
	wantCode(t, err, CodeInvalid, "")

	for field, in := range map[string][2]string{
		"username": {"", goodPassword}, "password": {"ann", "too short"},
	} {
		_, _, err := s.SetUp(ctx, in[0], in[1])
		wantCode(t, err, CodeInvalid, field)
	}
	_, _, err = s.SetUp(ctx, "a\nb", goodPassword)
	wantCode(t, err, CodeInvalid, "username")
	_, _, err = s.SetUp(ctx, "Twelve chars", "twelve chars")
	wantCode(t, err, CodeInvalid, "password")

	// Only one of many at the same time can win.
	var wg sync.WaitGroup
	tokens := make([]string, 5)
	for i := range tokens {
		wg.Go(func() { tokens[i], _, _ = s.SetUp(ctx, "ann", goodPassword) })
	}
	wg.Wait()
	won := ""
	for _, token := range tokens {
		if token != "" && won != "" {
			t.Fatal("two set-ups worked")
		}
		won += token
	}
	if u, err := s.Authenticate(ctx, won); err != nil || u.Name != "ann" || u.Role != account.Admin {
		t.Fatalf("got %+v, %v", u, err)
	}
	for _, token := range []string{"", "x", won + "x"} {
		_, err := s.Authenticate(ctx, token)
		wantCode(t, err, CodeSignedOut, "")
	}
	_, _, err = s.SetUp(ctx, "eve", goodPassword)
	wantCode(t, err, CodeLoginOn, "")
}

func TestSignIn(t *testing.T) {
	s, audit, _ := setupAuth(t)
	ctx, now := t.Context(), time.Now()
	s.now = func() time.Time { return now }
	first, ann, err := s.SetUp(ctx, "Ann", goodPassword)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := s.SignIn(ctx, " ann ", goodPassword, "1.1.1.1")
	if err != nil {
		t.Fatal(err)
	}

	// Changing the password keeps this session and ends the others.
	me := WithActor(ctx, ann)
	wantCode(t, s.ChangePassword(me, second, "wrong", goodPassword), CodeInvalid, "current")
	wantCode(t, s.ChangePassword(me, second, goodPassword, "short"), CodeInvalid, "password")
	if err := s.ChangePassword(me, second, goodPassword, "another good password"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Authenticate(ctx, second); err != nil {
		t.Error("the session that changed the password ended")
	}
	_, err = s.Authenticate(ctx, first)
	wantCode(t, err, CodeSignedOut, "")

	if err := s.SignOut(ctx, second); err != nil {
		t.Fatal(err)
	}
	_, err = s.Authenticate(ctx, second)
	wantCode(t, err, CodeSignedOut, "")

	// Guessing gets slower, but only from there, and also for unknown names.
	for _, name := range []string{"ann", "nobody"} {
		for range freeAttempts {
			_, _, err := s.SignIn(ctx, name, "wrong", "6.6.6.6")
			wantCode(t, err, CodeSignIn, "")
		}
		_, _, err := s.SignIn(ctx, name, "another good password", "6.6.6.6")
		wantCode(t, err, CodeTooManySignIns, "")
	}
	token, _, err := s.SignIn(ctx, "ann", "another good password", "1.1.1.1")
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	if _, _, err := s.SignIn(ctx, "ann", "another good password", "6.6.6.6"); err != nil {
		t.Errorf("still blocked after waiting: %v", err)
	}

	// Sessions end when unused, and at some point even when used.
	for day := range 40 {
		now = now.Add(24 * time.Hour)
		_, err := s.Authenticate(ctx, token)
		if want := day < 29; (err == nil) != want {
			t.Fatalf("day %d: %v", day, err)
		}
	}
	token, _, _ = s.SignIn(ctx, "ann", "another good password", "1.1.1.1")
	now = now.Add(8 * 24 * time.Hour)
	_, err = s.Authenticate(ctx, token)
	wantCode(t, err, CodeSignedOut, "")

	// Wrong attempts are recorded, but no name that does not exist.
	p, err := audit.List(ctx, "session.start wrong", 1)
	if err != nil || p.Total != freeAttempts || p.Events[0].User != "Ann" {
		t.Errorf("got %+v, %v", p, err)
	}
	if p, _ := audit.List(ctx, "nobody", 1); p.Total != 0 {
		t.Errorf("records an unknown name: %+v", p)
	}
}

func TestUsers(t *testing.T) {
	s, audit, _ := setupAuth(t)
	_, ann, err := s.SetUp(t.Context(), "ann", goodPassword)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithActor(t.Context(), ann)
	bob, err := s.CreateUser(ctx, "bob", account.Viewer, nil, goodPassword)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.CreateUser(ctx, "BOB", account.Viewer, nil, goodPassword)
	wantCode(t, err, CodeNameTaken, "username")
	_, err = s.CreateUser(ctx, "carl", "root", nil, goodPassword)
	wantCode(t, err, CodeInvalid, "role")

	viewer, editor, admin := account.Viewer, account.Editor, account.Admin
	_, err = s.UpdateUser(ctx, ann.ID, &viewer, nil, nil)
	wantCode(t, err, CodeLastAdmin, "")
	wantCode(t, s.DeleteUser(ctx, ann.ID), CodeInvalid, "")
	wantCode(t, s.DeleteUser(WithActor(ctx, bob), ann.ID), CodeLastAdmin, "")
	_, err = s.UpdateUser(ctx, "nope", &viewer, nil, nil)
	wantCode(t, err, CodeUserNotFound, "")

	// A new role counts at once, a new password ends the sessions.
	token, _, err := s.SignIn(ctx, "bob", goodPassword, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateUser(ctx, bob.ID, &editor, nil, nil); err != nil {
		t.Fatal(err)
	}
	if u, err := s.Authenticate(ctx, token); err != nil || u.Role != account.Editor {
		t.Errorf("got %+v, %v", u, err)
	}
	next := "a brand new password"
	if _, err := s.UpdateUser(ctx, bob.ID, nil, nil, &next); err != nil {
		t.Fatal(err)
	}
	_, err = s.Authenticate(ctx, token)
	wantCode(t, err, CodeSignedOut, "")

	made, err := s.ResetPassword(t.Context(), "bob")
	if err != nil {
		t.Fatal(err)
	}
	if token, _, err = s.SignIn(ctx, "bob", made, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateUser(ctx, bob.ID, &admin, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteUser(ctx, bob.ID); err != nil {
		t.Fatal(err)
	}
	_, err = s.Authenticate(ctx, token)
	wantCode(t, err, CodeSignedOut, "")

	p, err := audit.List(ctx, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range p.Events {
		got = append(got, strings.TrimSpace(e.User+" "+e.Action+" "+e.Target+" "+e.Details))
		if strings.Contains(e.Details, next) || strings.Contains(e.Details, made) {
			t.Errorf("has a password: %+v", e)
		}
	}
	want := `ann user.delete bob
ann user.role bob From editor to admin
bob session.start bob
Command line user.password bob
ann user.password bob
ann user.role bob From viewer to editor
bob session.start bob
ann user.create bob Role viewer
ann login.on ann`
	if strings.Join(got, "\n") != want {
		t.Errorf("got\n%s", strings.Join(got, "\n"))
	}
}

func TestAuditRecordsChanges(t *testing.T) {
	_, audit, st := setupAuth(t)
	clusters, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders"))
	clusters.audit = audit
	ctx := WithActor(t.Context(), account.User{Name: "ann", Role: account.Admin})
	topics, messages := NewTopics(conns), NewMessages(conns)

	check := func(name string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	id := clusters.managed[0].ID
	check("create", topics.Create(ctx, id, kafka.NewTopic{Name: "a", Partitions: 2, Replication: 1}))
	check("partitions", topics.SetPartitions(ctx, id, "a", 3))
	check("settings", topics.Alter(ctx, id, "a", map[string]string{"retention.ms": "5000"}, []string{"cleanup.policy"}))
	key := []byte("secret-key")
	_, err := messages.Send(ctx, id, "a", kafka.Outgoing{Key: key, Value: key})
	check("send", err)
	check("export", messages.Export(ctx, id, "a", MessageQuery{}, func(kafka.BrowseResult) {}))
	wantCode(t, topics.Delete(ctx, id, "a", "typo"), CodeInvalid, "confirm") // tried nothing
	check("delete", topics.Delete(ctx, id, "a", "a"))
	clusters.managed[0].ReadOnly = true
	wantCode(t, topics.Delete(ctx, id, "orders", "orders"), CodeReadOnly, "")

	in := input("Prod")
	c, err := clusters.Create(ctx, in)
	check("cluster", err)
	in.ReadOnly = true
	in.Password = nil
	_, err = clusters.Update(ctx, c.ID, in)
	check("update", err)
	check("remove", clusters.Delete(ctx, c.ID))

	p, err := audit.List(ctx, "", 1)
	check("list", err)
	var got []string
	for _, e := range p.Events {
		got = append(got, strings.Join([]string{e.User, e.Action, e.ClusterName, e.Target, e.Details, e.Error}, "|"))
	}
	name := clusters.managed[0].Name
	want := []string{
		"ann|cluster.delete|Prod|Prod||",
		"ann|cluster.update|Prod|Prod|Changed: read-only on|",
		"ann|cluster.create|Prod|Prod|a:1, b:1|",
		"ann|topic.delete|" + name + "|orders||" + name + " is read-only in Kafscope, so nothing was changed.",
		"ann|topic.delete|" + name + "|a||",
		"ann|message.export|" + name + "|a|1 message|",
		"", // the partition of the message varies
		"ann|topic.settings|" + name + "|a|retention.ms = 5000; cleanup.policy back to the default|",
		"ann|topic.partitions|" + name + "|a|From 2 to 3|",
		"ann|topic.create|" + name + "|a|2 partitions|",
	}
	if len(got) != len(want) {
		t.Fatalf("got\n%s", strings.Join(got, "\n"))
	}
	for i := range want {
		if want[i] != "" && got[i] != want[i] || strings.Contains(got[i], "secret") {
			t.Errorf("got %s, want %s", got[i], want[i])
		}
	}
	if !strings.HasPrefix(got[6], "ann|message.send|"+name+"|a|Partition ") {
		t.Errorf("got %s", got[6])
	}

	// Search takes every word as it is, and % is not a wildcard.
	for search, n := range map[string]int{"ann TOPIC.delete": 2, "read-only orders": 1, "%": 0, "o_ders": 0} {
		if p, err := audit.List(ctx, search, 1); err != nil || p.Total != n {
			t.Errorf("%q: got %d, %v", search, p.Total, err)
		}
	}
	if p, err := audit.List(ctx, "", 5); err != nil || len(p.Events) != 0 || p.Total != len(want) {
		t.Errorf("got %+v, %v", p, err)
	}

	// A cancelled request is still recorded, and old entries go away.
	gone, cancel := context.WithCancel(ctx)
	cancel()
	audit.record(gone, account.Event{Action: "x.y"}, errors.New("internal detail"))
	if p, _ := audit.List(ctx, "x.y", 1); p.Total != 1 || strings.Contains(p.Events[0].Error, "internal") {
		t.Errorf("got %+v", p)
	}
	time.Sleep(5 * time.Millisecond)
	NewAudit(st, time.Millisecond).record(ctx, account.Event{Action: "last"}, nil)
	if p, _ := audit.List(ctx, "", 1); p.Total != 1 {
		t.Errorf("kept %d", p.Total)
	}
}
