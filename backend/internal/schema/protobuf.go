package schema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/bufbuild/protocompile"
	"github.com/twmb/franz-go/pkg/sr"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

// confluentTypes are files that Confluent's clients have built in, so schemas
// import them without a reference in the registry.
var confluentTypes = map[string]string{
	"confluent/type/decimal.proto": `syntax = "proto3";
package confluent.type;
message Decimal { bytes value = 1; uint32 precision = 2; int32 scale = 3; }`,
	"confluent/meta.proto": `syntax = "proto3";
package confluent;
import "google/protobuf/descriptor.proto";
message Meta { string doc = 1; map<string, string> params = 2; repeated string tags = 3; }
extend google.protobuf.FileOptions { Meta file_meta = 1088; }
extend google.protobuf.MessageOptions { Meta message_meta = 1088; }
extend google.protobuf.FieldOptions { Meta field_meta = 1088; }
extend google.protobuf.EnumOptions { Meta enum_meta = 1088; }
extend google.protobuf.EnumValueOptions { Meta enum_value_meta = 1088; }`,
}

const mainFile = "kafscope-schema.proto"

func compileProtobuf(ctx context.Context, s Source) (Decoder, error) {
	files := map[string]string{mainFile: s.Text}
	for _, r := range s.Refs {
		files[r.Name] = r.Text
	}
	compiler := protocompile.Compiler{
		// Only these files: an import must never read from the disk.
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: func(path string) (io.ReadCloser, error) {
				text, ok := files[path]
				if !ok {
					text, ok = confluentTypes[path]
				}
				if !ok {
					return nil, os.ErrNotExist
				}
				return io.NopCloser(strings.NewReader(text)), nil
			},
		}),
	}
	compiled, err := compiler.Compile(ctx, mainFile)
	if err != nil {
		return nil, err
	}
	file := compiled[0]
	var all protoregistry.Files
	if err := register(&all, file); err != nil {
		return nil, err
	}
	format := protojson.MarshalOptions{
		// The names as in the schema. Unset numbers and texts are shown too,
		// because the data can't tell them from 0 and "".
		UseProtoNames: true, EmitDefaultValues: true, AllowPartial: true,
		Resolver: dynamicpb.NewTypes(&all),
	}
	return func(data []byte) ([]byte, error) {
		// The data starts with the position of its type in the file.
		index, data, err := new(sr.ConfluentHeader).DecodeIndex(data, 100)
		if err != nil {
			return nil, errors.New("its message type is missing")
		}
		var message protoreflect.MessageDescriptor
		in := file.Messages()
		for _, i := range index {
			if i < 0 || i >= in.Len() {
				return nil, errors.New("the schema does not have its message type")
			}
			message = in.Get(i)
			in = message.Messages()
		}
		m := dynamicpb.NewMessage(message)
		if err := (proto.UnmarshalOptions{AllowPartial: true, Resolver: dynamicpb.NewTypes(&all)}).Unmarshal(data, m); err != nil {
			return nil, err
		}
		raw, err := format.Marshal(m)
		if err != nil {
			return nil, err
		}
		// Marshal adds random spaces on purpose.
		var out bytes.Buffer
		if err := json.Compact(&out, raw); err != nil {
			return nil, err
		}
		return out.Bytes(), nil
	}, nil
}

// register adds a file and all of its imports.
func register(all *protoregistry.Files, f protoreflect.FileDescriptor) error {
	if _, err := all.FindFileByPath(f.Path()); err == nil {
		return nil
	}
	imports := f.Imports()
	for i := range imports.Len() {
		if err := register(all, imports.Get(i).FileDescriptor); err != nil {
			return err
		}
	}
	if err := all.RegisterFile(f); err != nil {
		return fmt.Errorf("%s: %w", f.Path(), err)
	}
	return nil
}
