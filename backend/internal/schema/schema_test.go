package schema

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/twmb/avro"
	"google.golang.org/protobuf/encoding/protowire"
)

func decode(t *testing.T, s Source, data []byte) (string, error) {
	t.Helper()
	d, err := Compile(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	out, err := d(data)
	return string(out), err
}

func TestAvro(t *testing.T) {
	s := Source{Kind: Avro, Text: `{"type":"record","name":"Order","namespace":"shop","fields":[
		{"name":"id","type":"long"},
		{"name":"a-note","type":["null","string"]},
		{"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
		{"name":"local","type":{"type":"long","logicalType":"local-timestamp-micros"}},
		{"name":"day","type":{"type":"int","logicalType":"date"}},
		{"name":"time","type":["null",{"type":"int","logicalType":"time-millis"}]},
		{"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
		{"name":"raw","type":"bytes"},
		{"name":"ratio","type":"double"},
		{"name":"customer","type":["null","shop.Customer"]},
		{"name":"others","type":{"type":"array","items":"shop.Customer"}},
		{"name":"counts","type":{"type":"map","values":"int"}},
		{"name":"state","type":{"type":"enum","name":"State","symbols":["NEW","PAID"]}}]}`,
		Refs: []Ref{{"shop.Customer", `{"type":"record","name":"Customer","namespace":"shop","fields":[{"name":"z","type":"string"},{"name":"a","type":"float"}]}`}},
	}
	var plain avro.SchemaCache
	lax := avro.WithLaxNames(func(string) error { return nil })
	if _, err := plain.Parse(s.Refs[0].Text, lax); err != nil {
		t.Fatal(err)
	}
	writer, err := plain.Parse(s.Text, lax)
	if err != nil {
		t.Fatal(err)
	}
	tom := map[string]any{"z": "Tom <3", "a": float32(0.1)}
	data, err := writer.Encode(map[string]any{
		"id": int64(9007199254740993), "a-note": nil, "at": int64(1500), "local": int64(1_500_000), "day": int32(20446), "time": int32(3_661_000),
		"price": []byte{0xfb, 0x2e}, "raw": []byte{0xff, 1}, "ratio": math.NaN(), "customer": tom, "others": []any{tom}, "counts": map[string]any{"b": 1, "a": 2}, "state": "PAID",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"id":9007199254740993,"a-note":null,"at":"1970-01-01T00:00:01.5Z","local":"1970-01-01T00:00:01.5","day":"2025-12-24","time":"01:01:01",` +
		`"price":-12.34,"raw":"/wE=","ratio":"NaN","customer":{"z":"Tom <3","a":0.1},"others":[{"z":"Tom <3","a":0.1}],"counts":{"a":2,"b":1},"state":"PAID"}`
	if got, err := decode(t, s, data); err != nil || got != want {
		t.Errorf("got %v\n%s\nwant\n%s", err, got, want)
	}
	if _, err := decode(t, s, data[:20]); err == nil {
		t.Error("cut data should fail")
	}
	if _, err := decode(t, s, append(data, 0)); err == nil {
		t.Error("extra data should fail")
	}
	if got, err := decode(t, Source{Kind: Avro, Text: `"string"`}, []byte("\x06abc")); err != nil || got != `"abc"` {
		t.Errorf("got %s, %v", got, err)
	}
	// A few bytes must not fill the memory.
	if _, err := decode(t, Source{Kind: Avro, Text: `{"type":"array","items":"null"}`}, []byte{0xfe, 0xff, 0xff, 0xff, 0x0f, 0}); err == nil {
		t.Error("a huge list of nothing should fail")
	}
}

func TestProtobuf(t *testing.T) {
	s := Source{Kind: Protobuf, Text: `syntax = "proto3";
		package shop;
		import "shop/customer.proto";
		import "google/protobuf/timestamp.proto";
		import "confluent/meta.proto";
		message Other {}
		message Outer {
			message Order {
				int64 order_id = 1 [(confluent.field_meta).doc = "The number"];
				Customer customer = 2;
				google.protobuf.Timestamp created_at = 3;
				repeated string tags = 4;
				int32 count = 5;
			}
		}`,
		Refs: []Ref{{"shop/customer.proto", `syntax = "proto3"; package shop; message Customer { string name = 1; }`}},
	}
	field := func(b []byte, n protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(b, n, protowire.BytesType), v)
	}
	order := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 7)
	order = field(order, 2, field(nil, 1, []byte("Tom")))
	order = field(order, 3, protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 1))
	// Message 1 in the file, then message 0 inside it. The numbers are zigzag.
	data := append([]byte{4, 2, 0}, order...)
	want := `{"order_id":"7","customer":{"name":"Tom"},"created_at":"1970-01-01T00:00:01Z","tags":[],"count":0}`
	if got, err := decode(t, s, data); err != nil || got != want {
		t.Errorf("got %s, %v", got, err)
	}
	if got, err := decode(t, s, []byte{0}); err != nil || got != "{}" {
		t.Errorf("a single 0 is the first message, got %s, %v", got, err)
	}
	for _, bad := range [][]byte{nil, {2, 9}, {2, 1}, {4, 2, 0, 0xff}} {
		if _, err := decode(t, s, bad); err == nil {
			t.Errorf("%v should fail", bad)
		}
	}
	// Imports must not reach the disk.
	_, err := Compile(t.Context(), Source{Kind: Protobuf, Text: `syntax = "proto3"; import "schema_test.go"; message A {}`})
	if err == nil || !strings.Contains(err.Error(), "schema_test.go") {
		t.Errorf("got %v", err)
	}
}

func TestJSON(t *testing.T) {
	s := Source{Kind: JSON, Text: `{"type":"object"}`}
	if got, err := decode(t, s, []byte(`{"id": 1.0}`)); err != nil || got != `{"id": 1.0}` {
		t.Errorf("got %s, %v", got, err)
	}
	if _, err := decode(t, s, []byte(`{`)); err == nil {
		t.Error("broken JSON should fail")
	}
	if _, err := Compile(t.Context(), Source{Kind: "xml"}); err == nil {
		t.Error("unknown types should fail")
	}
}

// Data that is nested too deeply would crash the whole program.
func TestDeepNesting(t *testing.T) {
	deep := bytes.Repeat([]byte{2}, 5<<20)
	if _, err := decode(t, Source{Kind: Avro, Text: `{"type":"record","name":"L","fields":[{"name":"next","type":["null","L"]}]}`}, deep); err == nil {
		t.Error("deep Avro should fail")
	}
	nested := []byte{}
	for range 20_000 {
		nested = protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), nested)
	}
	if _, err := decode(t, Source{Kind: Protobuf, Text: `syntax = "proto3"; message L { L next = 1; }`}, append([]byte{0}, nested...)); err == nil {
		t.Error("deep Protobuf should fail")
	}
}
