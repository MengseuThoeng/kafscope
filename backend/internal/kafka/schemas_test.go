package kafka

import (
	"slices"
	"testing"
)

func TestConflictReasons(t *testing.T) {
	// As Confluent's registry sends them, and then Karapace.
	got := conflictReasons([]string{
		`{errorType:'READER_FIELD_MISSING_DEFAULT_VALUE', description:'The field 'b' at path '/fields/1' in the new schema has no default value and is missing in the old schema', additionalInfo:'b'}`,
		`{errorType:"PROPERTY_REMOVED", description:"The new schema misses 'a'", additionalInfo:"a"}`,
		`{oldSchemaVersion: 1}`,
		`{oldSchema: '{"type":"record"}'}`,
		`{validateFields: 'false', compatibility: 'BACKWARD'}`,
		"reader type: int not compatible with writer type: string",
		"b", "b", "",
	})
	want := []string{
		"The field 'b' at path '/fields/1' in the new schema has no default value and is missing in the old schema",
		"The new schema misses 'a'",
		"reader type: int not compatible with writer type: string",
		`"b" is new, missing or different, and has no default value that makes up for it.`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("got %q", got)
	}
}
