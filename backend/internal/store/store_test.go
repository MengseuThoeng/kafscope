package store

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

func sample() cluster.Cluster {
	return cluster.Cluster{
		ID: "c1", Name: "Prod", BootstrapServers: []string{"a:9092", "b:9092"}, ReadOnly: true, Color: "red",
		TLS:            cluster.TLS{Enabled: true, SkipVerify: true, CACert: "ca", ClientCert: "cert", ClientKey: "top-secret-key"},
		SASL:           cluster.SASL{Mechanism: cluster.Plain, Username: "user", Password: "top-secret-password"},
		SchemaRegistry: cluster.SchemaRegistry{URL: "http://sr:8081", Username: "reg", Password: "top-secret-password"},
		Connect:        []cluster.Connect{{Name: "a", URL: "http://a"}, {Name: "b", URL: "http://b", Username: "u", Password: "top-secret-password"}},
	}
}

func open(t *testing.T, dir, secret string) *Store {
	t.Helper()
	s, err := Open(t.Context(), dir, secret)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestSavesAcrossRestarts(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "odd name #1?")
	s := open(t, dir, "")
	if err := s.Create(t.Context(), sample()); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	got, err := open(t, dir, "").Get(t.Context(), "c1")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, sample()) {
		t.Fatalf("got %+v", got)
	}
}

func TestSecretsAreNotReadableOnDisk(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, "")
	if err := s.Create(t.Context(), sample()); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*"))
	found := false
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		found = found || bytes.Contains(b, []byte("Prod"))
		if bytes.Contains(b, []byte("top-secret")) {
			t.Errorf("%s holds a plain secret", f)
		}
	}
	if !found {
		t.Error("the cluster is not on disk, so this test proves nothing")
	}
}

func TestWrongKeyIsReportedOnOpen(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, "the-first-secret-key")
	if err := s.Create(t.Context(), sample()); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	_, err := Open(t.Context(), dir, "another-secret-key!!")
	if err == nil || !strings.Contains(err.Error(), "KAFSCOPE_SECRET_KEY") {
		t.Fatalf("got %v", err)
	}
}

func TestUpdateAndDelete(t *testing.T) {
	ctx, s := t.Context(), open(t, t.TempDir(), "")
	c := sample()
	if err := s.Create(ctx, c); err != nil {
		t.Fatal(err)
	}
	other := sample()
	other.ID, other.Name = "c2", "PROD"
	if err := s.Create(ctx, other); !errors.Is(err, ErrNameTaken) {
		t.Fatalf("names should ignore case, got %v", err)
	}
	c.Name, c.SASL = "Renamed", cluster.SASL{}
	if err := s.Update(ctx, c); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(ctx, "c1"); !reflect.DeepEqual(got, c) {
		t.Fatalf("got %+v", got)
	}
	if err := s.Delete(ctx, "c1"); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{s.Delete(ctx, "c1"), s.Update(ctx, c)} {
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("got %v", err)
		}
	}
}
