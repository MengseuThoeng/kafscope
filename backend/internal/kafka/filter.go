package kafka

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

const maxConditions = 10

// Condition compares one field of a message, such as status = paid.
type Condition struct {
	part part
	// path leads to a field inside the JSON of the key or value. It is empty
	// for the key or value itself. For a header it is only the name.
	path []string
	op   string
	want string
	// number is want as a number, or nil.
	number *big.Float
}

type part int

const (
	inValue part = iota
	inKey
	inHeader
)

// ParseWhere reads conditions joined by "and", such as
//
//	status = paid and customer.id > 7 and headers.source contains web
//
// A field is a path in the JSON of the value. key, value and headers.<name>
// stand for these parts of the message, and key.id is a path in a JSON key.
// The errors are meant for the user.
func ParseWhere(text string) ([]Condition, error) {
	p := whereParser{rest: strings.TrimSpace(text)}
	var out []Condition
	for p.rest != "" {
		c, err := p.condition()
		if err != nil {
			return nil, err
		}
		if out = append(out, c); len(out) > maxConditions {
			return nil, fmt.Errorf("Use at most %d conditions.", maxConditions)
		}
	}
	return out, nil
}

type whereParser struct{ rest string }

var (
	operator = regexp.MustCompile(`^(?:==|!=|>=|<=|=|>|<|(?i:contains)\b)`)
	nextAnd  = regexp.MustCompile(`(?i)\s+and\s+`)
	leadAnd  = regexp.MustCompile(`(?i)^\s*and\s+`)
	looksOr  = regexp.MustCompile(`(?i)\sor\s.*(?:[=<>]|\scontains\s)`)
)

func (p *whereParser) condition() (c Condition, err error) {
	path, plain, err := p.path()
	if err != nil {
		return c, err
	}
	p.rest = strings.TrimSpace(p.rest)
	op := operator.FindString(p.rest)
	if op == "" {
		return c, fmt.Errorf(`After %q comes =, !=, >, <, >=, <= or contains, such as status = paid. Put quotes around a value with "and" in it.`, strings.Join(path, "."))
	}
	p.rest = strings.TrimSpace(p.rest[len(op):])
	if c.op = strings.ToLower(op); c.op == "==" {
		c.op = "="
	}
	if c.want, err = p.value(); err != nil {
		return c, err
	}

	// A quoted name is always a field of the value.
	first := ""
	if plain {
		first = path[0]
	}
	switch first {
	case "key":
		c.part, c.path = inKey, path[1:]
	case "value":
		c.path = path[1:]
	case "header", "headers":
		if len(path) == 1 {
			return c, errors.New("Name the header, such as headers.source = web.")
		}
		c.part, c.path = inHeader, []string{strings.Join(path[1:], ".")}
	default:
		c.path = path
	}
	if c.op == "contains" {
		c.want = strings.ToLower(c.want)
	}
	c.number = parseNumber(c.want)
	return c, nil
}

// path reads a field name. Its parts are joined by dots, and can be quoted.
// plain is true if the first part is not quoted.
func (p *whereParser) path() (path []string, plain bool, err error) {
	for {
		quoted := strings.HasPrefix(p.rest, `"`)
		if len(path) == 0 {
			plain = !quoted
		}
		var name string
		if quoted {
			if name, err = p.quoted(); err != nil {
				return nil, false, err
			}
		} else {
			end := strings.IndexAny(p.rest, " \t\r\n.=!<>\"")
			if end < 0 {
				end = len(p.rest)
			}
			name, p.rest = p.rest[:end], p.rest[end:]
		}
		if name == "" {
			return nil, false, errors.New("Start with a field name, such as status = paid.")
		}
		path = append(path, name)
		if !strings.HasPrefix(p.rest, ".") {
			return path, plain, nil
		}
		p.rest = p.rest[1:]
	}
}

// value reads up to the next "and", or a quoted text.
func (p *whereParser) value() (string, error) {
	if strings.HasPrefix(p.rest, `"`) {
		v, err := p.quoted()
		if err != nil {
			return "", err
		}
		if p.rest = strings.TrimSpace(p.rest); p.rest != "" {
			and := leadAnd.FindString(p.rest)
			if and == "" {
				return "", errors.New(`Join conditions with "and", such as status = paid and total > 100.`)
			}
			p.rest = p.rest[len(and):]
		}
		return v, nil
	}
	v, rest := p.rest, ""
	if at := nextAnd.FindStringIndex(p.rest); at != nil {
		v, rest = p.rest[:at[0]], p.rest[at[1]:]
	}
	if v == "" || leadAnd.MatchString(p.rest) {
		return "", errors.New(`Enter a value to compare with. Use "" for an empty one.`)
	}
	if looksOr.MatchString(v) {
		return "", errors.New(`Only "and" can join conditions, not "or". Put quotes around a value with "or" in it.`)
	}
	p.rest = rest
	return v, nil
}

// quoted reads a text in double quotes, in which \ keeps the next character.
func (p *whereParser) quoted() (string, error) {
	var b strings.Builder
	for i := 1; i < len(p.rest); i++ {
		switch p.rest[i] {
		case '"':
			p.rest = p.rest[i+1:]
			return b.String(), nil
		case '\\':
			if i++; i < len(p.rest) {
				b.WriteByte(p.rest[i])
			}
		default:
			b.WriteByte(p.rest[i])
		}
	}
	return "", errors.New("A quote is not closed.")
}

// matcher decides which messages a search keeps.
type matcher struct {
	search []byte // in lower case
	where  []Condition
}

func newMatcher(search string, where []Condition) matcher {
	return matcher{bytes.ToLower([]byte(search)), where}
}

func (m matcher) filters() bool { return len(m.search) > 0 || len(m.where) > 0 }

func (m matcher) matches(r *kgo.Record) bool {
	if len(m.search) > 0 {
		has := func(b []byte) bool { return bytes.Contains(bytes.ToLower(b), m.search) }
		if !has(r.Key) && !has(r.Value) && !slices.ContainsFunc(r.Headers, func(h kgo.RecordHeader) bool {
			return has([]byte(h.Key)) || has(h.Value)
		}) {
			return false
		}
	}
	// Several conditions can look into the same JSON, so it is read once.
	var key, value document
	for i := range m.where {
		c := &m.where[i]
		ok := false
		switch {
		case c.part == inHeader:
			ok = slices.ContainsFunc(r.Headers, func(h kgo.RecordHeader) bool {
				return h.Key == c.path[0] && c.compareRaw(h.Value)
			})
		case c.part == inKey:
			ok = c.compareIn(r.Key, &key)
		default:
			ok = c.compareIn(r.Value, &value)
		}
		if !ok {
			return false
		}
	}
	return true
}

// document is the JSON of a key or value, read when it is first needed.
type document struct {
	read bool
	ok   bool
	root any
}

func (d *document) parse(raw []byte) {
	d.read = true
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // float64 would round 64-bit numbers
	if dec.Decode(&d.root) == nil {
		_, err := dec.Token()
		d.ok = errors.Is(err, io.EOF)
	}
}

func (c *Condition) compareIn(raw []byte, d *document) bool {
	if len(c.path) == 0 {
		return c.compareRaw(raw)
	}
	if !d.read {
		// Reading JSON is slow, and most messages without the name can be
		// told apart quickly. A backslash may hide the name in an escape.
		if name := c.path[0]; !isIndex(name) && !bytes.Contains(raw, []byte(name)) && !bytes.ContainsRune(raw, '\\') {
			return false
		}
		d.parse(raw)
	}
	return d.ok && c.compareField(d.root, c.path)
}

// compareField is false if there is no such field. For a list, one matching
// entry is enough.
func (c *Condition) compareField(v any, path []string) bool {
	if list, ok := v.([]any); ok {
		if len(path) > 0 {
			if i, err := strconv.Atoi(path[0]); err == nil {
				return i >= 0 && i < len(list) && c.compareField(list[i], path[1:])
			}
		}
		return slices.ContainsFunc(list, func(e any) bool { return c.compareField(e, path) })
	}
	if len(path) > 0 {
		object, _ := v.(map[string]any)
		next, ok := object[path[0]]
		return ok && c.compareField(next, path[1:])
	}
	switch v := v.(type) {
	case nil:
		return c.compare("null")
	case bool:
		return c.compare(strconv.FormatBool(v))
	case json.Number:
		return c.compare(v.String())
	case string:
		return c.compare(v)
	}
	return false // an object has no single value
}

// compareRaw compares a whole key, value or header.
func (c *Condition) compareRaw(raw []byte) bool {
	if raw == nil {
		return c.compare("null")
	}
	return c.compare(string(raw))
}

func (c *Condition) compare(got string) bool {
	if c.op == "contains" {
		return strings.Contains(strings.ToLower(got), c.want)
	}
	order := 0
	if number := c.gotNumber(got); number != nil {
		order = number.Cmp(c.number)
	} else {
		order = cmp.Compare(got, c.want)
		// Sorting text and numbers together makes no sense.
		if c.number != nil && c.op != "=" && c.op != "!=" {
			return false
		}
	}
	switch c.op {
	case "=":
		return order == 0
	case "!=":
		return order != 0
	case ">":
		return order > 0
	case ">=":
		return order >= 0
	case "<":
		return order < 0
	default:
		return order <= 0
	}
}

func (c *Condition) gotNumber(got string) *big.Float {
	if c.number == nil {
		return nil
	}
	return parseNumber(got)
}

func isIndex(s string) bool {
	_, err := strconv.Atoi(s)
	return err == nil
}

// parseNumber returns nil if s is not a decimal number. It keeps far more
// digits than 64-bit numbers have.
func parseNumber(s string) *big.Float {
	if s == "" || len(s) > 100 || (s[0] != '-' && (s[0] < '0' || s[0] > '9')) || strings.Trim(s, "0123456789+-.eE") != "" {
		return nil
	}
	f, _, err := big.ParseFloat(s, 10, 512, big.ToNearestEven)
	if err != nil {
		return nil
	}
	return f
}
