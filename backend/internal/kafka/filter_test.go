package kafka

import (
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestWhere(t *testing.T) {
	order := &kgo.Record{
		Key: []byte("order-5"),
		Value: []byte(`{"status":"paid","id":9007199254740993,"total":12.50,"note":null,"gift":true,"at":"2026-12-24T10:00:00Z",` +
			`"customer":{"id":"7","name":"Tom and Jerry"},"items":[{"sku":"book"},{"sku":"pen"}],"tags":["new","vip"],"order.id":3,"key":"inner","caf\u00e9":"x"}`),
		Headers: []kgo.RecordHeader{{Key: "source", Value: []byte("web")}, {Key: "trace.id", Value: []byte("42")}, {Key: "none"}},
	}
	for where, want := range map[string]bool{
		`status = paid`:                           true,
		`status == paid`:                          true,
		`status=paid`:                             true,
		`status = PAID`:                           false,
		`status contains PAI`:                     true,
		`STATUS = paid`:                           false,
		`status != paid`:                          false,
		`status != failed`:                        true,
		`missing != paid`:                         false, // it only looks at messages that have the field
		`id = 9007199254740993`:                   true,
		`id = 9007199254740992`:                   false, // these are equal as float64
		`id > 9007199254740992`:                   true,
		`total = 12.5`:                            true,
		`total = 1.25e1`:                          true,
		`total > 9`:                               true, // as text, 12.5 comes before 9
		`total <= 12.5`:                           true,
		`total < 12.5`:                            false,
		`total > 1e999999999`:                     false,
		`status > 5`:                              false,
		`note = null`:                             true,
		`gift = true`:                             true,
		`at >= 2026-12-24`:                        true,
		`at < 2026-12-24T09`:                      false,
		`customer.id = 7`:                         true,
		`customer.name = "Tom and Jerry"`:         true,
		`customer = 7`:                            false,
		`items.sku = pen`:                         true,
		`items.0.sku = pen`:                       false,
		`items.1.sku = pen`:                       true,
		`items.9.sku = pen`:                       false,
		`tags = vip`:                              true,
		`"order.id" = 3`:                          true,
		`order.id = 3`:                            false,
		`key = order-5`:                           true,
		`key = null`:                              false,
		`value.key = inner`:                       true,
		`"key" = inner`:                           true,
		`key.id = 5`:                              false, // the key is not JSON
		`value contains "Tom and"`:                true,
		`headers.source = web`:                    true,
		`header.trace.id = 42`:                    true,
		`headers.none = null`:                     true,
		`headers.other = web`:                     false,
		`café = x`:                                true, // written as an escape
		`status = paid and customer.id = 7`:       true,
		`status = "paid" AND total > 100`:         false,
		`status = paid and key contains "order-"`: true,
	} {
		conditions, err := ParseWhere(where)
		if err != nil {
			t.Errorf("%s: %v", where, err)
		} else if got := newMatcher("", conditions).matches(order); got != want {
			t.Errorf("%s: got %v", where, got)
		}
	}

	is := func(where string, r *kgo.Record) bool {
		conditions, err := ParseWhere(where)
		return err == nil && newMatcher("", conditions).matches(r)
	}
	if !is("value = null", &kgo.Record{}) || !is("key.id = 5", &kgo.Record{Key: []byte(`{"id":5}`)}) {
		t.Error("null values and JSON keys should match")
	}
	if is("a = 1", &kgo.Record{Value: []byte(`{"a":1} x`)}) || is("a = 1", &kgo.Record{Value: []byte("\xffa")}) {
		t.Error("only whole JSON should match")
	}
	conditions, _ := ParseWhere("status = paid")
	if m := newMatcher("ORDER-5", conditions); !m.matches(order) {
		t.Error("search and conditions should work together")
	}
	if m := newMatcher("order-6", conditions); m.matches(order) {
		t.Error("both the search and the conditions must match")
	}
}

func TestWhereErrors(t *testing.T) {
	for where, want := range map[string]string{
		`status`:                         "After",
		`= paid`:                         "Start with a field",
		`status =`:                       "Enter a value",
		`status = and x = 1`:             "Enter a value",
		`name = Tom and Jerry`:           "Put quotes",
		`status = "paid`:                 "not closed",
		`status = "paid" x`:              "Join conditions",
		`headers = web`:                  "Name the header",
		`a. = 1`:                         "Start with a field",
		`status = paid or status = lost`: `not "or"`,
		strings.Repeat("a = 1 and ", 10) + "a = 1": "at most 10",
	} {
		if _, err := ParseWhere(where); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", where, err)
		}
	}
	if c, err := ParseWhere("  "); err != nil || c != nil {
		t.Errorf("got %v, %v", c, err)
	}
}

func FuzzParseWhere(f *testing.F) {
	f.Add(`a.b = "x\"" and c > 1`)
	f.Fuzz(func(t *testing.T, where string) {
		if c, err := ParseWhere(where); err == nil {
			newMatcher("", c).matches(&kgo.Record{Value: []byte(`{"a":{"b":[1,"x"]}}`)})
		}
	})
}
