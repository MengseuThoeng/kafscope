package kafka

import (
	"context"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/schema"
)

const (
	registryTimeout = 5 * time.Second
	// registryRetry is how long a failed lookup is remembered, so that a
	// registry that is down does not slow down every message.
	registryRetry = 15 * time.Second
	// maxLookups is how many schemas one request may look up. Binary data that
	// has nothing to do with schemas can look like thousands of them.
	maxLookups = 50
	maxRefs    = 100
)

// Decoded is the readable form of data that was written with a schema.
type Decoded struct {
	SchemaID int
	Kind     schema.Kind
	// Text is JSON, or only the text if the data is a single one.
	Text []byte
	// Size is the full length. Text is shorter if it was cut.
	Size int
	// Problem says for the user why there is no Text. It is empty if there is.
	Problem string
}

// registry reads schemas from a Schema Registry and keeps them. A schema never
// changes, because every new version gets its own ID.
type registry struct {
	client *sr.Client
	url    string

	mu      sync.Mutex
	schemas map[int]*lookup
	// down is why the registry could not be reached, until downUntil.
	down      string
	downUntil time.Time
}

type lookup struct {
	done chan struct{} // closed when the fields below are set
	// decode is nil if there is a problem.
	decode  schema.Decoder
	kind    schema.Kind
	problem string
	expires time.Time // zero for a schema that was found
}

// newRegistry returns nil if the cluster has none.
func newRegistry(c cluster.Cluster) (*registry, error) {
	r := c.SchemaRegistry
	if r.URL == "" {
		return nil, nil
	}
	// The registry often has a certificate from the same authority as Kafka,
	// or a public one, so both work.
	tlsCfg, err := tlsConfig(c.TLS)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil && tlsCfg.RootCAs != nil {
		if all, err := x509.SystemCertPool(); err == nil {
			all.AppendCertsFromPEM([]byte(c.TLS.CACert))
			tlsCfg.RootCAs = all
		}
	}
	opts := []sr.ClientOpt{
		sr.URLs(r.URL), sr.UserAgent("kafscope"),
		sr.HTTPClient(&http.Client{
			Timeout:   registryTimeout,
			Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, TLSClientConfig: tlsCfg, IdleConnTimeout: time.Minute},
			// A redirect could take the password to another server.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}),
	}
	if r.Username != "" {
		opts = append(opts, sr.BasicAuth(r.Username, r.Password))
	}
	client, err := sr.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &registry{client: client, url: r.URL, schemas: map[int]*lookup{}}, nil
}

// CheckRegistry says for the user what is wrong with the Schema Registry of a
// cluster, or returns an empty text.
func CheckRegistry(ctx context.Context, c cluster.Cluster) string {
	r, err := newRegistry(c)
	if err != nil {
		return "These Schema Registry settings can't be used: " + strings.TrimSuffix(err.Error(), ".") + "."
	}
	if r == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, registryTimeout)
	defer cancel()
	if _, err := r.client.SupportedTypes(ctx); err != nil {
		return r.explain(err)
	}
	return ""
}

func (r *registry) explain(err error) string {
	if re, ok := errors.AsType[*sr.ResponseError](err); ok {
		switch {
		case re.StatusCode == http.StatusUnauthorized:
			return "The Schema Registry rejected the login. Check its username and password."
		case re.StatusCode == http.StatusForbidden:
			return "This user is not allowed to read from the Schema Registry."
		case re.StatusCode == http.StatusNotFound:
			return fmt.Sprintf("There is no Schema Registry at %s. Check the path of the address.", r.url)
		}
		return fmt.Sprintf("The Schema Registry at %s answered with status %d.", r.url, re.StatusCode)
	}
	if _, ok := errors.AsType[*json.SyntaxError](err); ok {
		return fmt.Sprintf("There is no Schema Registry at %s. Something else answered.", r.url)
	}
	cause := err
	if ue, ok := errors.AsType[*url.Error](err); ok {
		cause = ue.Err
	}
	msg := fmt.Sprintf("Can't connect to the Schema Registry at %s: %s.", r.url, reason(cause))
	if u, err := url.Parse(r.url); err == nil && isLoopback(u.Hostname()) && inContainer() {
		msg += fmt.Sprintf(" Kafscope runs in a container, where %s is the container itself. For a registry on your computer, try host.docker.internal.", u.Hostname())
	}
	return msg
}

// schema returns what is known about an ID, and looks it up if need be. It
// returns nil if ctx ended first, or if it would need a lookup and may is false.
func (r *registry) schema(ctx context.Context, id int, may func() bool) *lookup {
	r.mu.Lock()
	now := time.Now()
	l, ok := r.schemas[id]
	if ok && !l.expires.IsZero() && now.After(l.expires) {
		ok = false
	}
	if !ok {
		if now.Before(r.downUntil) {
			l = &lookup{problem: r.down}
			r.mu.Unlock()
			return l
		}
		if !may() {
			r.mu.Unlock()
			return nil
		}
		if len(r.schemas) > 1000 {
			for id, old := range r.schemas {
				if !old.expires.IsZero() && now.After(old.expires) {
					delete(r.schemas, id)
				}
			}
		}
		l = &lookup{done: make(chan struct{})}
		r.schemas[id] = l
		// Others may wait for the same schema, so it does not end with ctx.
		go r.load(context.WithoutCancel(ctx), id, l)
	}
	r.mu.Unlock()
	select {
	case <-l.done:
		return l
	case <-ctx.Done():
		return nil
	}
}

func (r *registry) load(ctx context.Context, id int, l *lookup) {
	ctx, cancel := context.WithTimeout(ctx, registryTimeout)
	defer cancel()
	src, err := r.source(ctx, id)
	var (
		decode  schema.Decoder
		problem string
		down    bool
	)
	if err == nil {
		if decode, err = schema.Compile(ctx, src); err != nil {
			problem = fmt.Sprintf("Kafscope can't use schema %d: %s.", id, strings.TrimSuffix(err.Error(), "."))
		}
	} else if re, ok := errors.AsType[*sr.ResponseError](err); ok && re.StatusCode == http.StatusNotFound && re.ErrorCode != 0 {
		problem = fmt.Sprintf("Schema %d is not in the Schema Registry.", id)
	} else {
		problem, down = r.explain(err), true
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	l.decode, l.kind, l.problem = decode, src.Kind, problem
	if problem != "" {
		l.expires = time.Now().Add(registryRetry)
	}
	if down {
		r.down, r.downUntil = problem, l.expires
	}
	close(l.done)
}

var kinds = map[sr.SchemaType]schema.Kind{sr.TypeAvro: schema.Avro, sr.TypeProtobuf: schema.Protobuf, sr.TypeJSON: schema.JSON}

// source reads a schema and everything it refers to.
func (r *registry) source(ctx context.Context, id int) (schema.Source, error) {
	main, err := r.client.SchemaByID(ctx, id)
	if err != nil {
		return schema.Source{}, err
	}
	out := schema.Source{Kind: kinds[main.Type], Text: main.Schema}
	if out.Kind == schema.JSON {
		return out, nil // the data can be read without the schema
	}
	seen := map[string]bool{}
	var add func(refs []sr.SchemaReference) error
	add = func(refs []sr.SchemaReference) error {
		for _, ref := range refs {
			if seen[ref.Name] {
				continue
			}
			if seen[ref.Name] = true; len(seen) > maxRefs {
				return fmt.Errorf("it refers to more than %d other schemas", maxRefs)
			}
			s, err := r.client.SchemaByVersion(ctx, ref.Subject, ref.Version)
			if err != nil {
				return err
			}
			if err := add(s.References); err != nil {
				return err
			}
			out.Refs = append(out.Refs, schema.Ref{Name: ref.Name, Text: s.Schema.Schema})
		}
		return nil
	}
	return out, add(main.References)
}

// decoder decodes the messages of one request. A nil decoder does nothing.
type decoder struct {
	registry *registry
	lookups  atomic.Int32
}

func (c *Client) decoder() *decoder {
	if c.registry == nil {
		return nil
	}
	return &decoder{registry: c.registry}
}

// decode returns nil for data that does not start with a schema ID. That is a
// zero byte and four bytes for the ID.
func (d *decoder) decode(ctx context.Context, data []byte) *Decoded {
	if d == nil || len(data) < 5 || data[0] != 0 {
		return nil
	}
	id := int(binary.BigEndian.Uint32(data[1:]))
	out := &Decoded{SchemaID: id}
	l := d.registry.schema(ctx, id, func() bool { return d.lookups.Add(1) <= maxLookups })
	if l == nil {
		out.Problem = fmt.Sprintf("Schema %d was not looked up, because these messages have too many different ones.", id)
		return out
	}
	if out.Kind, out.Problem = l.kind, l.problem; l.problem != "" {
		return out
	}
	text, err := l.decode(data[5:])
	if err != nil {
		out.Problem = fmt.Sprintf("The data does not fit schema %d: %s.", id, strings.TrimSuffix(err.Error(), "."))
		return out
	}
	// A single text, such as most keys, reads better without quotes, and
	// key = order-5 finds it.
	if len(text) > 0 && text[0] == '"' {
		var s string
		if json.Unmarshal(text, &s) == nil {
			text = []byte(s)
		}
	}
	out.Text, out.Size = text, len(text)
	return out
}

// message copies a record and decodes it. It returns nil if m does not match,
// which looks at the decoded data. Longer data is cut, see toMessage.
func (d *decoder) message(ctx context.Context, rec *kgo.Record, m matcher, maxBytes, maxHeader int) *Message {
	key, value := d.decode(ctx, rec.Key), d.decode(ctx, rec.Value)
	if m.filters() {
		readable := *rec
		if key != nil && key.Problem == "" {
			readable.Key = key.Text
		}
		if value != nil && value.Problem == "" {
			readable.Value = value.Text
		}
		if !m.matches(&readable) {
			return nil
		}
	}
	out := toMessage(rec, maxBytes, maxHeader)
	for data, decoded := range map[*Data]*Decoded{&out.Key: key, &out.Value: value} {
		if decoded != nil {
			decoded.Text = toData(decoded.Text, maxBytes).Bytes
			data.Decoded = decoded
		}
	}
	return &out
}
