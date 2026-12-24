// Package schema turns Avro, Protobuf and JSON Schema data into JSON. It works
// on schemas as text and knows nothing about where they come from.
package schema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

type Kind string

const (
	Avro     Kind = "avro"
	Protobuf Kind = "protobuf"
	JSON     Kind = "json"
)

// Source is a schema with everything it refers to.
type Source struct {
	Kind Kind
	Text string
	// Refs come before those that need them.
	Refs []Ref
}

// Ref is a schema that others use by name. For Protobuf that is the import path.
type Ref struct{ Name, Text string }

// Decoder turns the data of one message into JSON. It is safe for concurrent use.
type Decoder func(data []byte) ([]byte, error)

// Compile prepares a decoder. The schema and the data can come from anyone who
// may write to the cluster, so a crash in a decoder must not stop Kafscope.
func Compile(ctx context.Context, s Source) (_ Decoder, err error) {
	defer recovered(&err)
	var decode Decoder
	switch s.Kind {
	case Avro:
		decode, err = compileAvro(s)
	case Protobuf:
		decode, err = compileProtobuf(ctx, s)
	case JSON:
		decode = decodeJSON
	default:
		err = fmt.Errorf("unknown schema type %q", s.Kind)
	}
	if err != nil {
		return nil, err
	}
	return func(data []byte) (out []byte, err error) {
		defer recovered(&err)
		return decode(data)
	}, nil
}

func recovered(err *error) {
	if v := recover(); v != nil {
		*err = fmt.Errorf("unexpected failure: %v", v)
	}
}

// decodeJSON keeps the text as it was sent.
func decodeJSON(data []byte) ([]byte, error) {
	if !json.Valid(data) {
		return nil, errors.New("it is not valid JSON")
	}
	return data, nil
}

// appendJSON is json.Marshal without the escapes for HTML.
func appendJSON(b []byte, v any) ([]byte, error) {
	buf := bytes.NewBuffer(b)
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return b, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}
