package service

import (
	"context"
	"errors"
	"testing"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

type fixture struct {
	*Clusters
	// checked is the last cluster that was connected to.
	checked *cluster.Cluster
}

func setup(t *testing.T) fixture {
	t.Helper()
	st, err := store.Open(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	checked := new(cluster.Cluster)
	managed := []cluster.Cluster{{ID: "env-local", Name: "Local", BootstrapServers: []string{"a:1"}, Managed: true}}
	return fixture{NewClusters(managed, st, func(_ context.Context, c cluster.Cluster) (kafka.Status, error) {
		*checked = c
		if c.BootstrapServers[0] == "down:1" {
			return kafka.Status{}, &kafka.ConnectError{Message: "down"}
		}
		return kafka.Status{Brokers: 1}, nil
	}, nil), checked}
}

func input(name string) ClusterInput {
	password := "secret"
	return ClusterInput{
		Cluster: cluster.Cluster{
			Name: name, BootstrapServers: []string{"a:1", "b:1"}, TLS: cluster.TLS{Enabled: true},
			SASL: cluster.SASL{Mechanism: cluster.ScramSHA512, Username: "u"},
		},
		Password: &password,
	}
}

func wantCode(t *testing.T, err error, code Code, field string) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) || e.Code != code || e.Field != field {
		t.Fatalf("want %s on %q, got %#v", code, field, err)
	}
}

func TestListPutsManagedFirst(t *testing.T) {
	s := setup(t)
	if _, err := s.Create(t.Context(), input("A")); err != nil {
		t.Fatal(err)
	}
	list, err := s.List(t.Context())
	if err != nil || len(list) != 2 || list[0].ID != "env-local" {
		t.Fatalf("got %+v, %v", list, err)
	}
}

func TestManagedClustersCannotChange(t *testing.T) {
	s := setup(t)
	_, err := s.Update(t.Context(), "env-local", input("x"))
	wantCode(t, err, CodeManaged, "")
	wantCode(t, s.Delete(t.Context(), "env-local"), CodeManaged, "")
}

func TestNamesAreUnique(t *testing.T) {
	s := setup(t)
	_, err := s.Create(t.Context(), input("LOCAL"))
	wantCode(t, err, CodeNameTaken, "name")
	if _, err := s.Create(t.Context(), input("A")); err != nil {
		t.Fatal(err)
	}
	_, err = s.Create(t.Context(), input("a"))
	wantCode(t, err, CodeNameTaken, "name")
}

func TestSavedPasswordIsKeptWhenSafe(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*ClusterInput)
		safe   bool
	}{
		"rename":           {func(in *ClusterInput) { in.Name = "B" }, true},
		"fewer servers":    {func(in *ClusterInput) { in.BootstrapServers = []string{"b:1"} }, true},
		"new server":       {func(in *ClusterInput) { in.BootstrapServers = []string{"a:1", "evil:1"} }, false},
		"TLS off":          {func(in *ClusterInput) { in.TLS.Enabled = false }, false},
		"verification off": {func(in *ClusterInput) { in.TLS.SkipVerify = true }, false},
		"different CA":     {func(in *ClusterInput) { in.TLS.CACert = "other" }, false},
		"PLAIN":            {func(in *ClusterInput) { in.SASL.Mechanism = cluster.Plain }, false},
	} {
		t.Run(name, func(t *testing.T) {
			s := setup(t)
			c, err := s.Create(t.Context(), input("A"))
			if err != nil {
				t.Fatal(err)
			}
			in := input("A")
			in.Password = nil
			tc.change(&in)
			_, err = s.Test(t.Context(), c.ID, in)
			if !tc.safe {
				wantCode(t, err, CodeInvalid, "sasl.password")
				if s.checked.BootstrapServers != nil {
					t.Fatal("it connected anyway")
				}
				_, err = s.Update(t.Context(), c.ID, in)
				wantCode(t, err, CodeInvalid, "sasl.password")
				return
			}
			if err != nil || s.checked.SASL.Password != "secret" {
				t.Fatalf("got %q, %v", s.checked.SASL.Password, err)
			}
			if saved, err := s.Update(t.Context(), c.ID, in); err != nil || saved.SASL.Password != "secret" {
				t.Fatalf("got %q, %v", saved.SASL.Password, err)
			}
		})
	}
}

func TestTestDoesNotNeedAName(t *testing.T) {
	s := setup(t)
	if _, err := s.Test(t.Context(), "", input("")); err != nil {
		t.Fatal(err)
	}
	in := input("")
	in.BootstrapServers = []string{"down:1"}
	_, err := s.Test(t.Context(), "", in)
	wantCode(t, err, CodeUnreachable, "")
}

func TestUnknownCluster(t *testing.T) {
	s := setup(t)
	_, err := s.Status(t.Context(), "nope")
	wantCode(t, err, CodeNotFound, "")
	wantCode(t, s.Delete(t.Context(), "nope"), CodeNotFound, "")
}

func TestRegistryPasswordIsKeptWhenSafe(t *testing.T) {
	s := setup(t)
	secret := "secret"
	in := ClusterInput{RegistryPassword: &secret, Cluster: cluster.Cluster{
		Name: "Reg", BootstrapServers: []string{"a:9092"},
		SchemaRegistry: cluster.SchemaRegistry{URL: "https://sr", Username: "u"},
	}}
	c, err := s.Create(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	in.RegistryPassword = nil
	in.BootstrapServers = []string{"b:9092"} // the registry password never goes there
	if saved, err := s.Update(t.Context(), c.ID, in); err != nil || saved.SchemaRegistry.Password != secret {
		t.Errorf("got %+v, %v", saved.SchemaRegistry, err)
	}
	for name, change := range map[string]func(*ClusterInput){
		"another address": func(in *ClusterInput) { in.SchemaRegistry.URL = "http://sr" },
		"skip verify":     func(in *ClusterInput) { in.TLS = cluster.TLS{Enabled: true, SkipVerify: true} },
	} {
		changed := in
		change(&changed)
		_, err := s.Update(t.Context(), c.ID, changed)
		if e, ok := errors.AsType[*Error](err); !ok || e.Field != "schemaRegistry.password" {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestConnectPasswordIsKeptWhenSafe(t *testing.T) {
	s := setup(t)
	secret := "secret"
	in := ClusterInput{ConnectPasswords: []*string{nil, &secret}, Cluster: cluster.Cluster{
		Name: "Con", BootstrapServers: []string{"a:9092"},
		Connect: []cluster.Connect{{URL: "https://a"}, {URL: "https://b", Username: "u"}},
	}}
	c, err := s.Create(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	// Moved to the front and renamed, but still the same server.
	in.ConnectPasswords = nil
	in.Connect = []cluster.Connect{{Name: "new", URL: "https://b/", Username: "u"}, {URL: "https://a"}}
	saved, err := s.Update(t.Context(), c.ID, in)
	if err != nil || saved.Connect[0].Password != secret || saved.Connect[1].Password != "" {
		t.Fatalf("got %+v, %v", saved.Connect, err)
	}
	for name, change := range map[string]func(*ClusterInput){
		"another address": func(in *ClusterInput) {
			in.Connect = []cluster.Connect{{URL: "https://evil", Username: "u"}}
		},
		"skip verify": func(in *ClusterInput) { in.TLS = cluster.TLS{Enabled: true, SkipVerify: true} },
	} {
		changed := in
		change(&changed)
		_, err := s.Update(t.Context(), c.ID, changed)
		if e, ok := errors.AsType[*Error](err); !ok || e.Field != "connect.0.password" {
			t.Errorf("%s: got %v", name, err)
		}
	}
}
