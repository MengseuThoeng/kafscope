// Package service holds the rules of Kafscope, independent of HTTP.
package service

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

type clusterStore interface {
	List(context.Context) ([]cluster.Cluster, error)
	Get(context.Context, string) (cluster.Cluster, error)
	Create(context.Context, cluster.Cluster) error
	Update(context.Context, cluster.Cluster) error
	Delete(context.Context, string) error
}

type checkFunc func(context.Context, cluster.Cluster) (kafka.Status, error)

// Clusters manages cluster connections. Those from the environment come first
// and can't be changed.
type Clusters struct {
	managed []cluster.Cluster
	store   clusterStore
	check   checkFunc
	audit   *Audit
	// onChange runs after a cluster was edited or removed.
	onChange []func(id string)
}

// NewClusters records changes in audit, also those inside the clusters. It may
// be nil in tests.
func NewClusters(managed []cluster.Cluster, store clusterStore, check checkFunc, audit *Audit) *Clusters {
	return &Clusters{managed: managed, store: store, check: check, audit: audit}
}

// OnChange registers f to run after a cluster was edited or removed. Call it
// before the server starts.
func (s *Clusters) OnChange(f func(id string)) { s.onChange = append(s.onChange, f) }

func (s *Clusters) changed(id string, err error) error {
	if err == nil {
		for _, f := range s.onChange {
			f(id)
		}
	}
	return storeError(err)
}

// ClusterInput is a cluster as the user entered it. A nil secret means "keep
// the saved one", because saved secrets are never sent to the browser.
type ClusterInput struct {
	cluster.Cluster
	Password  *string
	ClientKey *string
	// RegistryPassword is for the Schema Registry.
	RegistryPassword *string
	// ConnectPasswords are in the order of Connect.
	ConnectPasswords []*string
}

// List returns the clusters that the user may see.
func (s *Clusters) List(ctx context.Context) ([]cluster.Cluster, error) {
	saved, err := s.store.List(ctx)
	return slices.DeleteFunc(slices.Concat(s.managed, saved), func(c cluster.Cluster) bool {
		return !roleOn(ctx, c.ID).Includes(account.Viewer)
	}), err
}

// Get is how everything finds a cluster, so this is where one that the user may
// not see does not exist.
func (s *Clusters) Get(ctx context.Context, id string) (cluster.Cluster, error) {
	if !roleOn(ctx, id).Includes(account.Viewer) {
		return cluster.Cluster{}, ErrNoCluster
	}
	if i := slices.IndexFunc(s.managed, func(c cluster.Cluster) bool { return c.ID == id }); i >= 0 {
		return s.managed[i], nil
	}
	c, err := s.store.Get(ctx, id)
	return c, storeError(err)
}

func (s *Clusters) Create(ctx context.Context, in ClusterInput) (cluster.Cluster, error) {
	c, err := resolve(in, nil)
	if err != nil {
		return c, err
	}
	c.ID = strings.ToLower(rand.Text()[:12])
	if err := s.validate(&c); err != nil {
		return c, err
	}
	err = storeError(s.store.Create(ctx, c))
	s.audit.record(ctx, account.Event{
		Action: "cluster.create", ClusterID: c.ID, ClusterName: c.Name, Target: c.Name, Details: strings.Join(c.BootstrapServers, ", "),
	}, err)
	return c, err
}

func (s *Clusters) Update(ctx context.Context, id string, in ClusterInput) (cluster.Cluster, error) {
	saved, err := s.editable(ctx, id)
	if err != nil {
		return saved, err
	}
	c, err := resolve(in, &saved)
	if err != nil {
		return c, err
	}
	c.ID = id
	if err := s.validate(&c); err != nil {
		return c, err
	}
	err = s.changed(id, s.store.Update(ctx, c))
	s.audit.record(ctx, account.Event{
		Action: "cluster.update", ClusterID: c.ID, ClusterName: c.Name, Target: c.Name, Details: difference(saved, c),
	}, err)
	return c, err
}

func (s *Clusters) Delete(ctx context.Context, id string) error {
	c, err := s.editable(ctx, id)
	if err != nil {
		return err
	}
	err = s.changed(id, s.store.Delete(ctx, id))
	s.audit.record(ctx, account.Event{Action: "cluster.delete", ClusterID: c.ID, ClusterName: c.Name, Target: c.Name}, err)
	return err
}

// difference says what changed, without any secrets.
func difference(before, after cluster.Cluster) string {
	var out []string
	add := func(what string, changed bool) {
		if changed {
			out = append(out, what)
		}
	}
	if before.Name != after.Name {
		out = append(out, "name, before "+before.Name)
	}
	add("servers now "+strings.Join(after.BootstrapServers, ", "), !slices.Equal(before.BootstrapServers, after.BootstrapServers))
	add("read-only on", !before.ReadOnly && after.ReadOnly)
	add("read-only off", before.ReadOnly && !after.ReadOnly)
	add("color", before.Color != after.Color)
	add("TLS", before.TLS != after.TLS)
	add("login", before.SASL != after.SASL)
	add("Schema Registry", before.SchemaRegistry != after.SchemaRegistry)
	add("Kafka Connect", !slices.Equal(before.Connect, after.Connect))
	if len(out) == 0 {
		return "Nothing changed"
	}
	return "Changed: " + strings.Join(out, "; ")
}

// Test checks settings that are not saved yet. id is the cluster being edited,
// or empty for a new one.
func (s *Clusters) Test(ctx context.Context, id string, in ClusterInput) (kafka.Status, error) {
	var saved *cluster.Cluster
	if id != "" {
		c, err := s.editable(ctx, id)
		if err != nil {
			return kafka.Status{}, err
		}
		saved = &c
	}
	c, err := resolve(in, saved)
	if err != nil {
		return kafka.Status{}, err
	}
	if err := c.ValidateConnection(); err != nil {
		return kafka.Status{}, fieldError(err)
	}
	return s.runAll(ctx, c)
}

// Status checks a saved cluster.
func (s *Clusters) Status(ctx context.Context, id string) (kafka.Status, error) {
	c, err := s.Get(ctx, id)
	if err != nil {
		return kafka.Status{}, err
	}
	return s.runAll(ctx, c)
}

// runAll also checks the Schema Registry and Kafka Connect. The cluster works
// without them, so a problem there is only a warning.
func (s *Clusters) runAll(ctx context.Context, c cluster.Cluster) (kafka.Status, error) {
	problem := make(chan string, 1)
	go func() { problem <- kafka.CheckRegistry(ctx, c) }()
	connect := make(chan []string, 1)
	go func() { connect <- kafka.CheckConnect(ctx, c) }()
	status, err := s.run(ctx, c)
	if err != nil {
		return status, err
	}
	if p := <-problem; p != "" {
		status.Warnings = append(status.Warnings, p)
	} else {
		status.Registry = c.SchemaRegistry.URL != ""
	}
	problems := <-connect
	status.Warnings = append(status.Warnings, problems...)
	status.Connect = len(c.Connect) > 0 && len(problems) == 0
	return status, nil
}

func (s *Clusters) run(ctx context.Context, c cluster.Cluster) (kafka.Status, error) {
	status, err := s.check(ctx, c)
	if ce, ok := errors.AsType[*kafka.ConnectError](err); ok {
		return status, &Error{Code: CodeUnreachable, Message: ce.Message}
	}
	return status, err
}

func (s *Clusters) editable(ctx context.Context, id string) (cluster.Cluster, error) {
	c, err := s.Get(ctx, id)
	if err == nil && c.Managed {
		err = &Error{Code: CodeManaged, Message: "This cluster is set by environment variables. Change it there and restart Kafscope."}
	}
	return c, err
}

func (s *Clusters) validate(c *cluster.Cluster) error {
	if err := c.Validate(); err != nil {
		return fieldError(err)
	}
	for _, m := range s.managed {
		if strings.EqualFold(m.Name, c.Name) {
			return storeError(store.ErrNameTaken)
		}
	}
	return nil
}

// resolve fills in the saved secrets that the user left unchanged.
//
// Without the lessTrusted check, anyone who may edit a cluster could point it at
// their own server and be sent the saved password.
func resolve(in ClusterInput, saved *cluster.Cluster) (cluster.Cluster, error) {
	c := in.Cluster
	c.Managed = false
	c.SASL.Password, c.TLS.ClientKey, c.SchemaRegistry.Password = "", "", ""
	if in.Password != nil {
		c.SASL.Password = *in.Password
	}
	if in.RegistryPassword != nil {
		c.SchemaRegistry.Password = *in.RegistryPassword
	}
	if in.ClientKey != nil {
		c.TLS.ClientKey = *in.ClientKey
	}
	c.Connect = slices.Clone(c.Connect)
	for i := range c.Connect {
		c.Connect[i].Password = ""
		if p := in.connectPassword(i); p != nil {
			c.Connect[i].Password = *p
		}
	}
	c.Normalize()
	if saved == nil {
		return c, nil
	}

	// A private key is only used to sign, so it never reaches the server.
	if in.ClientKey == nil && c.TLS.ClientCert != "" {
		c.TLS.ClientKey = saved.TLS.ClientKey
	}
	if in.Password == nil && c.SASL.Mechanism != cluster.NoSASL && saved.SASL.Password != "" {
		if lessTrusted(c, *saved) {
			return c, &Error{
				Code: CodeInvalid, Field: "sasl.password",
				Message: "Enter the password again, because the servers or their security settings changed.",
			}
		}
		c.SASL.Password = saved.SASL.Password
	}
	if in.RegistryPassword == nil && c.SchemaRegistry.Username != "" && saved.SchemaRegistry.Password != "" {
		if c.SchemaRegistry.URL != saved.SchemaRegistry.URL || lessTrustedTLS(c, *saved) {
			return c, &Error{
				Code: CodeInvalid, Field: "schemaRegistry.password",
				Message: "Enter the password again, because the address of the registry or the TLS settings changed.",
			}
		}
		c.SchemaRegistry.Password = saved.SchemaRegistry.Password
	}
	for i := range c.Connect {
		k := &c.Connect[i]
		if in.connectPassword(i) != nil || k.Username == "" {
			continue
		}
		// They can be reordered and renamed, so the address says which one it is.
		j := slices.IndexFunc(saved.Connect, func(old cluster.Connect) bool { return old.URL == k.URL && old.Password != "" })
		if j < 0 || lessTrustedTLS(c, *saved) {
			return c, &Error{
				Code: CodeInvalid, Field: fmt.Sprintf("connect.%d.password", i),
				Message: "Enter the password. A saved one is only kept while the address and the TLS settings stay the same.",
			}
		}
		k.Password = saved.Connect[j].Password
	}
	return c, nil
}

// connectPassword returns nil to keep the saved one.
func (in ClusterInput) connectPassword(i int) *string {
	if i < len(in.ConnectPasswords) {
		return in.ConnectPasswords[i]
	}
	return nil
}

// lessTrusted reports whether c could send a password somewhere, or in a way,
// that saved would not.
func lessTrusted(c, saved cluster.Cluster) bool {
	for _, s := range c.BootstrapServers {
		if !slices.Contains(saved.BootstrapServers, s) {
			return true
		}
	}
	return (saved.TLS.Enabled && !c.TLS.Enabled) || lessTrustedTLS(c, saved) ||
		(c.SASL.Mechanism == cluster.Plain && saved.SASL.Mechanism != cluster.Plain)
}

// lessTrustedTLS reports whether c could accept a server that saved would not.
func lessTrustedTLS(c, saved cluster.Cluster) bool {
	return (c.TLS.SkipVerify && !saved.TLS.SkipVerify) || c.TLS.CACert != saved.TLS.CACert
}

func fieldError(err error) error {
	if fe, ok := errors.AsType[*cluster.FieldError](err); ok {
		return &Error{Code: CodeInvalid, Message: fe.Message, Field: fe.Field}
	}
	return err
}

// ErrNoCluster is also the answer to users who may not know that it exists.
var ErrNoCluster = &Error{Code: CodeNotFound, Message: "This cluster does not exist. It may have been removed."}

func storeError(err error) error {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return ErrNoCluster
	case errors.Is(err, store.ErrNameTaken):
		return &Error{Code: CodeNameTaken, Message: "Another cluster already uses this name.", Field: "name"}
	}
	return err
}
