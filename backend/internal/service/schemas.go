package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/MengseuThoeng/kafscope/backend/internal/account"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/schema"
)

const maxSchemaRefs = 100

var compatibilityLevels = []string{
	"NONE", "BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE",
}

// Schemas reads and changes the schemas in the Schema Registry of a cluster.
type Schemas struct {
	conns *Connections
	// subjects keeps the names of each cluster briefly.
	subjects *cache[[]string]
}

func NewSchemas(conns *Connections) *Schemas {
	s := &Schemas{conns: conns, subjects: newCache[[]string](snapshotTTL, requestTimeout)}
	conns.clusters.OnChange(s.subjects.drop)
	return s
}

type SchemaQuery struct {
	// Search matches any part of the name, ignoring case.
	Search string
	// Descending sorts from Z to A.
	Descending bool
	Page       int
	PageSize   int
}

type SchemaPage struct {
	Schemas  []kafka.SchemaVersion
	Total    int
	Page     int
	PageSize int
	// Compatibility is the default rule. It is empty if it can't be read.
	Compatibility string
}

// SchemaDetails are all versions of a schema and their rule.
type SchemaDetails struct {
	Subject       string
	Versions      []int
	Compatibility kafka.Compatibility
	// Topic uses this schema by the usual naming. It is empty if there is none.
	Topic string
}

func (s *Schemas) List(ctx context.Context, id string, q SchemaQuery) (SchemaPage, error) {
	cl, _, err := s.conns.client(ctx, id)
	if err != nil {
		return SchemaPage{}, err
	}
	all, err := s.subjects.get(ctx, id, cl.Subjects)
	if err != nil {
		return SchemaPage{}, schemaError(err)
	}
	search := strings.ToLower(strings.TrimSpace(q.Search))
	var found []string
	for _, name := range all {
		if strings.Contains(strings.ToLower(name), search) {
			found = append(found, name)
		}
	}
	slices.SortFunc(found, func(a, b string) int {
		n := cmp.Or(strings.Compare(strings.ToLower(a), strings.ToLower(b)), strings.Compare(a, b))
		if q.Descending {
			return -n
		}
		return n
	})
	p := SchemaPage{Total: len(found), PageSize: defaultPageSize}
	if q.PageSize > 0 {
		p.PageSize = min(q.PageSize, maxPageSize)
	}
	pages := max(1, (p.Total+p.PageSize-1)/p.PageSize)
	p.Page = min(max(1, q.Page), pages)
	from := (p.Page - 1) * p.PageSize
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	// Only for this page: a registry can have thousands.
	if p.Schemas, err = cl.LatestSchemas(ctx, found[from:min(from+p.PageSize, p.Total)]); err != nil {
		return SchemaPage{}, schemaError(err)
	}
	if rule, err := cl.SchemaCompatibility(ctx, ""); err == nil {
		p.Compatibility = rule.Level
	}
	return p, nil
}

func (s *Schemas) Get(ctx context.Context, id, subject string) (SchemaDetails, error) {
	if err := checkSubject(subject); err != nil {
		return SchemaDetails{}, err
	}
	cl, _, err := s.conns.client(ctx, id)
	if err != nil {
		return SchemaDetails{}, err
	}
	out := SchemaDetails{Subject: subject}
	if out.Versions, err = cl.SchemaVersions(ctx, subject); err != nil {
		return out, schemaError(err)
	}
	if out.Compatibility, err = cl.SchemaCompatibility(ctx, subject); err != nil {
		return out, schemaError(err)
	}
	topic, isValue := strings.CutSuffix(subject, "-value")
	if !isValue {
		topic, isValue = strings.CutSuffix(subject, "-key")
	}
	if isValue {
		// The page also works without this link.
		if snapshot, err := s.conns.snapshot(ctx, id); err == nil &&
			slices.ContainsFunc(snapshot.TopicList, func(t kafka.Topic) bool { return t.Name == topic }) {
			out.Topic = topic
		}
	}
	return out, nil
}

func (s *Schemas) Version(ctx context.Context, id, subject string, version int) (kafka.SchemaVersion, error) {
	if err := checkSubject(subject); err != nil {
		return kafka.SchemaVersion{}, err
	}
	cl, _, err := s.conns.client(ctx, id)
	if err != nil {
		return kafka.SchemaVersion{}, err
	}
	v, err := cl.SchemaVersion(ctx, subject, version)
	return v, schemaError(err)
}

// Check finds out what adding a schema would do, and adds nothing.
func (s *Schemas) Check(ctx context.Context, id, subject string, n kafka.NewSchema) (kafka.SchemaCheck, error) {
	if err := cmpErr(checkSubject(subject), checkSchema(n)); err != nil {
		return kafka.SchemaCheck{}, err
	}
	cl, _, err := s.conns.client(ctx, id)
	if err != nil {
		return kafka.SchemaCheck{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	out, err := cl.CheckSchema(ctx, subject, n)
	return out, schemaError(err)
}

// Add adds a version. With create the subject must not exist yet, and without
// it has to, so that a typo in a name can't go unnoticed.
func (s *Schemas) Add(ctx context.Context, id, subject string, n kafka.NewSchema, create bool) (kafka.SchemaVersion, error) {
	if err := cmpErr(checkSubject(subject), checkSchema(n)); err != nil {
		return kafka.SchemaVersion{}, err
	}
	var out kafka.SchemaVersion
	e := &account.Event{Action: "schema.add", Target: subject}
	err := s.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		before, err := cl.SchemaVersions(ctx, subject)
		exists := err == nil && len(before) > 0
		switch {
		case err != nil && !errors.Is(err, kafka.ErrNoSchema):
			return err
		case create && exists:
			return &Error{Code: CodeSchemaExists, Field: "subject", Message: "There is a schema with this name already. Open it to add a version."}
		case !create && !exists:
			return &kafka.RegistryProblem{Message: "This schema does not exist anymore.", Kind: kafka.ErrNoSchema}
		}
		if out, err = cl.AddSchema(ctx, subject, n); err != nil {
			return err
		}
		e.Details = fmt.Sprintf("Version %d with schema ID %d", out.Version, out.ID)
		if slices.Contains(before, out.Version) {
			e.Details += ", which was there already"
		}
		return nil
	})
	return out, err
}

// SetCompatibility changes the rule of a schema, or the default if subject is
// empty. An empty level makes a schema follow the default again.
func (s *Schemas) SetCompatibility(ctx context.Context, id, subject, level string) (kafka.Compatibility, error) {
	var out kafka.Compatibility
	if subject != "" {
		if err := checkSubject(subject); err != nil {
			return out, err
		}
	}
	if !slices.Contains(compatibilityLevels, level) && (level != "" || subject == "") {
		return out, &Error{Code: CodeInvalid, Field: "level", Message: "Choose one of the compatibility rules."}
	}
	e := &account.Event{Action: "schema.compatibility", Target: cmp.Or(subject, "Default for all schemas"), Details: "To " + cmp.Or(level, "the default")}
	err := s.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		before, err := cl.SchemaCompatibility(ctx, subject)
		if err != nil {
			return err
		}
		if subject != "" {
			// Registries also take rules for schemas that don't exist.
			if _, err := cl.SchemaVersions(ctx, subject); err != nil {
				return err
			}
		}
		e.Details = fmt.Sprintf("From %s to %s", before.Level, cmp.Or(level, "the default"))
		if err := cl.SetSchemaCompatibility(ctx, subject, level); err != nil {
			return err
		}
		out, err = cl.SchemaCompatibility(ctx, subject)
		return err
	})
	return out, err
}

// Delete deletes one version, or all for version 0. confirm must repeat the name.
func (s *Schemas) Delete(ctx context.Context, id, subject string, version int, confirm string) error {
	if err := checkSubject(subject); err != nil {
		return err
	}
	if confirm != subject {
		return &Error{Code: CodeInvalid, Field: "confirm", Message: "Type the schema name exactly to confirm."}
	}
	e := &account.Event{Action: "schema.delete", Target: subject, Details: "All versions"}
	if version > 0 {
		e.Details = fmt.Sprintf("Version %d", version)
	}
	return s.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		return cl.DeleteSchema(ctx, subject, version)
	})
}

func (s *Schemas) write(ctx context.Context, id string, e *account.Event, f func(context.Context, *kafka.Client) error) error {
	return s.conns.write(ctx, id, e, func(ctx context.Context, cl *kafka.Client) error {
		defer s.subjects.drop(id)
		return schemaError(f(ctx, cl))
	})
}

func checkSubject(name string) error {
	msg := ""
	switch {
	case name == "":
		msg = "Give the schema a name."
	case name != strings.TrimSpace(name):
		msg = "Remove the space at the start or end of the name."
	case len(name) > 300:
		msg = "Use a name of at most 300 characters."
	// The name is part of an address, where dots alone would lead elsewhere.
	case name == "." || name == ".." || strings.ContainsFunc(name, unicode.IsControl):
		msg = "The Schema Registry can't use this name. Try letters, numbers and hyphens."
	default:
		return nil
	}
	return &Error{Code: CodeInvalid, Field: "subject", Message: msg}
}

func checkSchema(n kafka.NewSchema) error {
	switch {
	case n.Kind != schema.Avro && n.Kind != schema.Protobuf && n.Kind != schema.JSON:
		return &Error{Code: CodeInvalid, Field: "type", Message: "Choose Avro, Protobuf or JSON Schema."}
	case strings.TrimSpace(n.Text) == "":
		return &Error{Code: CodeInvalid, Field: "schema", Message: "Enter the schema."}
	case len(n.References) > maxSchemaRefs:
		return &Error{Code: CodeInvalid, Field: "references", Message: fmt.Sprintf("Use at most %d references.", maxSchemaRefs)}
	}
	for _, r := range n.References {
		if r.Name == "" || r.Version < 1 || checkSubject(r.Subject) != nil {
			return &Error{Code: CodeInvalid, Field: "references", Message: "Give each reference a name, a schema and a version."}
		}
	}
	return nil
}

func schemaError(err error) error {
	p, ok := errors.AsType[*kafka.RegistryProblem](err)
	switch {
	case !ok:
		return err
	case errors.Is(err, kafka.ErrNoRegistry):
		return &Error{Code: CodeNoRegistry, Message: p.Message}
	case errors.Is(err, kafka.ErrNoSchema):
		return &Error{Code: CodeSchemaNotFound, Message: p.Message}
	case errors.Is(err, kafka.ErrBadSchema):
		return &Error{Code: CodeInvalid, Field: "schema", Message: p.Message}
	}
	return &Error{Code: CodeRegistry, Message: p.Message}
}
