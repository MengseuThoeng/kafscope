package schema

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/twmb/avro"
)

func compileAvro(s Source) (Decoder, error) {
	fields := map[string][]string{} // the field names of each record, in order
	opts := append(slices.Clone(readable),
		// Many real schemas have names that the standard does not allow.
		avro.WithLaxNames(func(string) error { return nil }),
		convert("", "record", func(v map[string]any, s *avro.SchemaNode) any {
			names := fields[fullName(s)]
			if len(names) != len(v) {
				return v // better in another order than incomplete
			}
			return record{names, v}
		}),
	)
	var known avro.SchemaCache
	for _, r := range s.Refs {
		ref, err := known.Parse(r.Text, opts...)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", r.Name, err)
		}
		collectFields(ref.Root(), fields)
	}
	schema, err := known.Parse(s.Text, opts...)
	if err != nil {
		return nil, err
	}
	collectFields(schema.Root(), fields)
	return func(data []byte) ([]byte, error) {
		var v any
		rest, err := schema.Decode(data, &v)
		if err != nil {
			return nil, err
		}
		if len(rest) > 0 {
			return nil, fmt.Errorf("%d bytes are left over", len(rest))
		}
		return appendAvro(nil, v)
	}, nil
}

// record keeps the fields in the order of the schema.
type record struct {
	fields []string
	values map[string]any
}

func fullName(n *avro.SchemaNode) string {
	if n.Namespace == "" || strings.Contains(n.Name, ".") {
		return n.Name
	}
	return n.Namespace + "." + n.Name
}

func collectFields(n *avro.SchemaNode, into map[string][]string) {
	if n == nil {
		return
	}
	if len(n.Fields) > 0 {
		names := make([]string, len(n.Fields))
		for i := range n.Fields {
			names[i] = n.Fields[i].Name
			collectFields(&n.Fields[i].Type, into)
		}
		into[fullName(n)] = names
	}
	collectFields(n.Items, into)
	collectFields(n.Values, into)
	for i := range n.Branches {
		collectFields(&n.Branches[i], into)
	}
}

// readable shows values as people write them: dates as text instead of a
// number of days, and decimals as numbers instead of bytes.
var readable = []avro.SchemaOpt{
	convert("date", "int", func(v int32, _ *avro.SchemaNode) any {
		return time.Unix(int64(v)*86400, 0).UTC().Format(time.DateOnly)
	}),
	convert("time-millis", "int", func(v int32, _ *avro.SchemaNode) any {
		return time.UnixMilli(int64(v)).UTC().Format("15:04:05.999")
	}),
	convert("time-micros", "long", func(v int64, _ *avro.SchemaNode) any {
		return time.UnixMicro(v).UTC().Format("15:04:05.999999")
	}),
	timestamp("millis", time.UnixMilli),
	timestamp("micros", time.UnixMicro),
	timestamp("nanos", func(v int64) time.Time { return time.Unix(0, v) }),
	localTimestamp("millis", time.UnixMilli),
	localTimestamp("micros", time.UnixMicro),
	localTimestamp("nanos", func(v int64) time.Time { return time.Unix(0, v) }),
	convert("decimal", "bytes", decimal),
	convert("decimal", "fixed", decimal),
	convert("duration", "fixed", func(v []byte, _ *avro.SchemaNode) any {
		if len(v) != 12 {
			return v
		}
		part := func(i int) uint32 { return binary.LittleEndian.Uint32(v[i:]) }
		return fmt.Sprintf("P%dM%dDT%gS", part(0), part(4), float64(part(8))/1000)
	}),
	// JSON has no numbers for these.
	convert("", "double", func(v float64, _ *avro.SchemaNode) any { return finite(v, v) }),
	convert("", "float", func(v float32, _ *avro.SchemaNode) any { return finite(float64(v), v) }),
}

func convert[T any](logical, base string, f func(T, *avro.SchemaNode) any) avro.SchemaOpt {
	return avro.CustomType{LogicalType: logical, AvroType: base, Decode: func(v any, s *avro.SchemaNode) (any, error) {
		t, ok := v.(T)
		if !ok {
			return nil, avro.ErrSkipCustomType
		}
		return f(t, s), nil
	}}
}

func timestamp(unit string, at func(int64) time.Time) avro.SchemaOpt {
	return convert("timestamp-"+unit, "long", func(v int64, _ *avro.SchemaNode) any {
		return at(v).UTC().Format(time.RFC3339Nano)
	})
}

// localTimestamp has no time zone, so it must not look like UTC.
func localTimestamp(unit string, at func(int64) time.Time) avro.SchemaOpt {
	return convert("local-timestamp-"+unit, "long", func(v int64, _ *avro.SchemaNode) any {
		return at(v).UTC().Format("2006-01-02T15:04:05.999999999")
	})
}

func decimal(v []byte, s *avro.SchemaNode) any {
	return json.Number(avro.RatFromBytes(v, s.Scale).FloatString(max(0, s.Scale)))
}

func finite(f float64, v any) any {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	return v
}

// appendAvro writes bytes as Base64, like Protobuf does.
func appendAvro(b []byte, v any) (_ []byte, err error) {
	object := func(open bool, name string, v any) error {
		if !open {
			b = append(b, ',')
		}
		if b, err = appendJSON(b, name); err != nil {
			return err
		}
		b, err = appendAvro(append(b, ':'), v)
		return err
	}
	switch v := v.(type) {
	case record:
		b = append(b, '{')
		for i, name := range v.fields {
			if err := object(i == 0, name, v.values[name]); err != nil {
				return nil, err
			}
		}
		return append(b, '}'), nil
	case map[string]any:
		b = append(b, '{')
		for i, name := range slices.Sorted(maps.Keys(v)) {
			if err := object(i == 0, name, v[name]); err != nil {
				return nil, err
			}
		}
		return append(b, '}'), nil
	case []any:
		b = append(b, '[')
		for i, e := range v {
			if i > 0 {
				b = append(b, ',')
			}
			if b, err = appendAvro(b, e); err != nil {
				return nil, err
			}
		}
		return append(b, ']'), nil
	}
	return appendJSON(b, v)
}
