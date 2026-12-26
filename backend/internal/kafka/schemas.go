package kafka

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/twmb/franz-go/pkg/sr"

	"github.com/MengseuThoeng/kafscope/backend/internal/schema"
)

const (
	// maxSchemaReads is how many requests one action sends to the registry at once.
	maxSchemaReads = 8
	// maxCompared is how many versions a new schema is compared with.
	maxCompared       = 100
	maxRegistryAnswer = 1000
)

var (
	ErrNoRegistry = errors.New("the cluster has no Schema Registry")
	ErrNoSchema   = errors.New("no such schema")
	ErrBadSchema  = errors.New("the registry refused the schema")
)

// RegistryProblem is an error for the user. Kind is one of the errors above, or nil.
type RegistryProblem struct {
	Message string
	Kind    error
}

func (e *RegistryProblem) Error() string { return e.Message }
func (e *RegistryProblem) Unwrap() error { return e.Kind }

// SchemaVersion is one version of a schema. All versions of a subject belong
// together, and a subject is mostly the key or the value of a topic.
type SchemaVersion struct {
	Subject string
	Version int
	// ID is what messages start with. Equal schemas share one, in any subject.
	ID         int
	Kind       schema.Kind
	Text       string
	References []SchemaReference
}

// SchemaReference is another schema that one uses by name.
type SchemaReference struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

// NewSchema is a schema that may become a version.
type NewSchema struct {
	Kind       schema.Kind
	Text       string
	References []SchemaReference
}

func (s NewSchema) toSR() sr.Schema {
	out := sr.Schema{Schema: s.Text}
	for t, k := range kinds {
		if k == s.Kind {
			out.Type = t
		}
	}
	for _, r := range s.References {
		out.References = append(out.References, sr.SchemaReference(r))
	}
	return out
}

func toVersion(s sr.SubjectSchema) SchemaVersion {
	out := SchemaVersion{Subject: s.Subject, Version: s.Version, ID: s.ID, Kind: kinds[s.Type], Text: s.Schema.Schema}
	for _, r := range s.References {
		out.References = append(out.References, SchemaReference(r))
	}
	return out
}

// Compatibility says which changes the registry accepts.
type Compatibility struct {
	// Level is such as BACKWARD or FULL_TRANSITIVE.
	Level string
	// Own is false if the subject follows the default of the registry.
	Own bool
}

// SchemaCheck is what adding a schema would do.
type SchemaCheck struct {
	// SameAs is the version that already has this schema, or 0.
	SameAs int
	// Level is the rule it was checked with. It is empty for a new subject.
	Level string
	// Compared are the versions it was compared with, Conflicts those it breaks.
	Compared  []int
	Conflicts []SchemaConflict
}

type SchemaConflict struct {
	Version int
	Reasons []string
}

func (c *Client) schemas() (*registry, error) {
	if c.registry == nil {
		return nil, &RegistryProblem{"This cluster has no Schema Registry.", ErrNoRegistry}
	}
	return c.registry, nil
}

// problem is explain for requests about one schema, whose errors have a meaning.
func (r *registry) problem(err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return err
	}
	re, ok := errors.AsType[*sr.ResponseError](err)
	if !ok {
		return &RegistryProblem{r.explain(err), nil}
	}
	answer := strings.TrimSpace(re.Message)
	if runes := []rune(answer); len(runes) > maxRegistryAnswer {
		answer = string(runes[:maxRegistryAnswer]) + "…"
	}
	switch {
	case re.StatusCode == http.StatusNotFound && re.ErrorCode != 0:
		return &RegistryProblem{"This schema or version is not in the Schema Registry. It may have been deleted.", ErrNoSchema}
	case re.StatusCode == http.StatusForbidden:
		return &RegistryProblem{"The user of this cluster is not allowed to do this in the Schema Registry.", nil}
	case re.StatusCode == http.StatusConflict:
		return &RegistryProblem{"This schema does not fit the earlier versions. Check it to see why.", ErrBadSchema}
	case re.ErrorCode == 42206:
		return &RegistryProblem{"Another schema refers to this one. Delete that one first.", nil}
	case re.ErrorCode == 42201 && answer != "":
		return &RegistryProblem{"The Schema Registry can't read this schema: " + answer, ErrBadSchema}
	case re.StatusCode == http.StatusUnprocessableEntity && answer != "":
		return &RegistryProblem{"The Schema Registry refused this: " + answer, nil}
	}
	return &RegistryProblem{r.explain(err), nil}
}

// forEach runs f for every item, a few at a time.
func forEach[T any](items []T, f func(i int, item T)) {
	var wg sync.WaitGroup
	slots := make(chan struct{}, maxSchemaReads)
	for i, item := range items {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			f(i, item)
		})
	}
	wg.Wait()
}

// Subjects lists the names of all schemas.
func (c *Client) Subjects(ctx context.Context) ([]string, error) {
	r, err := c.schemas()
	if err != nil {
		return nil, err
	}
	names, err := r.client.Subjects(ctx)
	return names, r.problem(err)
}

// LatestSchemas reads the newest version of each subject. One that was deleted
// in the meantime is left out.
func (c *Client) LatestSchemas(ctx context.Context, subjects []string) ([]SchemaVersion, error) {
	r, err := c.schemas()
	if err != nil {
		return nil, err
	}
	got, errs := make([]SchemaVersion, len(subjects)), make([]error, len(subjects))
	forEach(subjects, func(i int, subject string) {
		s, err := r.client.SchemaByVersion(ctx, subject, -1)
		got[i], errs[i] = toVersion(s), r.problem(err)
	})
	out := got[:0]
	for i := range got {
		switch {
		case errs[i] == nil:
			out = append(out, got[i])
		case !errors.Is(errs[i], ErrNoSchema):
			return nil, errs[i]
		}
	}
	return out, nil
}

// SchemaVersions lists the versions of a subject, oldest first.
func (c *Client) SchemaVersions(ctx context.Context, subject string) ([]int, error) {
	r, err := c.schemas()
	if err != nil {
		return nil, err
	}
	versions, err := r.client.SubjectVersions(ctx, subject)
	slices.Sort(versions)
	return versions, r.problem(err)
}

func (c *Client) SchemaVersion(ctx context.Context, subject string, version int) (SchemaVersion, error) {
	r, err := c.schemas()
	if err != nil {
		return SchemaVersion{}, err
	}
	s, err := r.client.SchemaByVersion(ctx, subject, version)
	return toVersion(s), r.problem(err)
}

// SchemaCompatibility returns the rule for a subject, or the default for an
// empty one.
func (c *Client) SchemaCompatibility(ctx context.Context, subject string) (Compatibility, error) {
	r, err := c.schemas()
	if err != nil {
		return Compatibility{}, err
	}
	if subject != "" {
		got := r.client.Compatibility(ctx, subject)[0]
		if got.Err == nil && got.Level != 0 {
			return Compatibility{got.Level.String(), true}, nil
		}
		if err := r.problem(got.Err); err != nil && !errors.Is(err, ErrNoSchema) {
			return Compatibility{}, err
		}
	}
	got := r.client.Compatibility(ctx)[0]
	if got.Err != nil {
		return Compatibility{}, r.problem(got.Err)
	}
	return Compatibility{got.Level.String(), false}, nil
}

// SetSchemaCompatibility changes the rule of a subject, or the default for an
// empty one. An empty level makes a subject follow the default again.
func (c *Client) SetSchemaCompatibility(ctx context.Context, subject, level string) error {
	r, err := c.schemas()
	if err != nil {
		return err
	}
	if level != "" {
		var l sr.CompatibilityLevel
		if err := l.UnmarshalText([]byte(level)); err != nil {
			return err
		}
		return r.problem(r.client.SetCompatibility(ctx, sr.SetCompatibility{Level: l}, subject)[0].Err)
	}
	// Resetting removes everything that is set for the subject, not only the level.
	now := r.client.Compatibility(ctx, subject)[0]
	if err := r.problem(now.Err); errors.Is(err, ErrNoSchema) {
		return nil
	} else if err != nil {
		return err
	}
	if now.Alias != "" || now.Group != "" || now.DefaultMetadata != nil || now.OverrideMetadata != nil ||
		now.DefaultRuleSet != nil || now.OverrideRuleSet != nil {
		return &RegistryProblem{"This schema has other settings in the Schema Registry, which this would delete too. Choose a rule instead.", nil}
	}
	return r.problem(r.client.ResetCompatibility(ctx, subject)[0].Err)
}

// CheckSchema finds out what adding a schema would do, and adds nothing.
func (c *Client) CheckSchema(ctx context.Context, subject string, s NewSchema) (SchemaCheck, error) {
	r, err := c.schemas()
	if err != nil {
		return SchemaCheck{}, err
	}
	versions, err := c.SchemaVersions(ctx, subject)
	if errors.Is(err, ErrNoSchema) {
		// The registry only checks schemas against others.
		return SchemaCheck{}, readable(ctx, s)
	}
	if err != nil {
		return SchemaCheck{}, err
	}
	// This also reports a schema that can't be read. Some registries don't say
	// why, so what Kafscope finds comes first.
	same, err := r.client.LookupSchema(ctx, subject, s.toSR())
	if err := r.problem(err); errors.Is(err, ErrBadSchema) {
		return SchemaCheck{}, cmp.Or(readable(ctx, s), err)
	} else if err != nil && !errors.Is(err, ErrNoSchema) {
		return SchemaCheck{}, err
	}
	rule, err := c.SchemaCompatibility(ctx, subject)
	if err != nil {
		return SchemaCheck{}, err
	}
	out := SchemaCheck{SameAs: same.Version, Level: rule.Level}
	if same.Version > 0 || rule.Level == sr.CompatNone.String() || len(versions) == 0 {
		return out, nil
	}
	// Not every registry can compare with all versions by itself, so this asks
	// for each that the rule is about.
	out.Compared = versions[len(versions)-1:]
	if strings.HasSuffix(rule.Level, "_TRANSITIVE") {
		out.Compared = versions[max(0, len(versions)-maxCompared):]
	}
	results, errs := make([]sr.CheckCompatibilityResult, len(out.Compared)), make([]error, len(out.Compared))
	forEach(out.Compared, func(i, version int) {
		results[i], errs[i] = r.client.CheckCompatibility(sr.WithParams(ctx, sr.Verbose), subject, version, s.toSR())
	})
	for i, version := range out.Compared {
		if errs[i] != nil {
			return SchemaCheck{}, r.problem(errs[i])
		}
		if !results[i].Is {
			out.Conflicts = append(out.Conflicts, SchemaConflict{version, conflictReasons(results[i].Messages)})
		}
	}
	return out, nil
}

func readable(ctx context.Context, s NewSchema) error {
	var err error
	if s.Kind != schema.Protobuf {
		var v any
		err = json.Unmarshal([]byte(s.Text), &v)
		if e, ok := errors.AsType[*json.SyntaxError](err); ok {
			before := s.Text[:min(max(0, int(e.Offset)-1), len(s.Text))]
			err = fmt.Errorf("line %d is not valid JSON, %w", strings.Count(before, "\n")+1, err)
		}
	}
	if err == nil && s.Kind != schema.JSON && len(s.References) == 0 {
		_, err = schema.Compile(ctx, schema.Source{Kind: s.Kind, Text: s.Text})
	}
	if err != nil {
		return &RegistryProblem{"Kafscope can't read this schema: " + strings.TrimSuffix(err.Error(), ".") + ".", ErrBadSchema}
	}
	return nil
}

var conflictDescription = regexp.MustCompile(`(?s)description:\s*["'](.*?)["'],\s*additionalInfo`)

// conflictReasons makes the answers of the registries readable. Confluent's has
// a kind of JSON with the reason in it, and entries that repeat the old schema.
// Karapace sometimes only names the field.
func conflictReasons(messages []string) []string {
	var out []string
	add := func(s string) {
		if s = strings.TrimSpace(s); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	for _, m := range messages {
		m = strings.TrimSpace(m)
		if d := conflictDescription.FindStringSubmatch(m); d != nil {
			add(d[1])
			continue
		}
		about := strings.TrimLeft(m, "{ ")
		if strings.HasPrefix(m, "{") && (strings.HasPrefix(about, "oldSchema") || strings.HasPrefix(about, "validateFields") || strings.HasPrefix(about, "compatibility")) {
			continue
		}
		if m != "" && !strings.ContainsAny(m, " \n") {
			m = fmt.Sprintf("%q is new, missing or different, and has no default value that makes up for it.", m)
		}
		add(m)
	}
	return out
}

// AddSchema adds a version to a subject, and creates that if need be. If the
// subject has the schema already, it returns that version.
func (c *Client) AddSchema(ctx context.Context, subject string, s NewSchema) (SchemaVersion, error) {
	r, err := c.schemas()
	if err != nil {
		return SchemaVersion{}, err
	}
	if _, err := r.client.RegisterSchema(ctx, subject, s.toSR(), -1, -1); err != nil {
		return SchemaVersion{}, r.problem(err)
	}
	added, err := r.client.LookupSchema(ctx, subject, s.toSR())
	out := toVersion(added)
	out.References = s.References // not every registry repeats them here
	return out, r.problem(err)
}

// DeleteSchema deletes one version, or the whole subject for version 0. The
// registry only marks them as deleted, so that messages stay readable.
func (c *Client) DeleteSchema(ctx context.Context, subject string, version int) error {
	r, err := c.schemas()
	if err != nil {
		return err
	}
	if version == 0 {
		_, err = r.client.DeleteSubject(ctx, subject, sr.SoftDelete)
	} else {
		err = r.client.DeleteSchema(ctx, subject, version, sr.SoftDelete)
	}
	return r.problem(err)
}
