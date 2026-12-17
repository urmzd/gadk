package evaltrace

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/urmzd/humagen-sdk/agent/types"
)

func TestSnapshotDefinitionsOwnsSchemaData(t *testing.T) {
	original := []types.ToolDef{{Name: "lookup", Description: "Look up evidence.", Parameters: types.ParameterSchema{
		Type: types.SchemaObject, Required: []string{"query"}, Properties: map[string]types.PropertyDef{
			"query": {Type: types.SchemaString, Enum: []string{"alpha", "beta"}},
			"limit": {Type: types.SchemaInteger, Default: json.Number("9007199254740993")},
		},
	}}}
	snapshot, err := snapshotDefinitions(original)
	if err != nil || !reflect.DeepEqual(snapshot["lookup"], original[0]) {
		t.Fatalf("snapshot %v differs from catalog: %v", snapshot, err)
	}
	original[0].Description = "Changed."
	original[0].Parameters.Required[0] = "different"
	original[0].Parameters.Properties["query"].Enum[0] = "changed"
	delete(original[0].Parameters.Properties, "limit")
	got := snapshot["lookup"]
	if got.Description != "Look up evidence." || got.Parameters.Required[0] != "query" ||
		got.Parameters.Properties["query"].Enum[0] != "alpha" ||
		got.Parameters.Properties["limit"].Default != json.Number("9007199254740993") {
		t.Fatalf("caller mutated the schema snapshot: %+v", got)
	}
}

func TestSnapshotDefinitionsDistinguishesLegacyAndStrict(t *testing.T) {
	if got, err := snapshotDefinitions(nil); err != nil || got != nil {
		t.Fatalf("legacy: %v, %v", got, err)
	}
	if got, err := snapshotDefinitions([]types.ToolDef{}); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("strict empty: %v, %v", got, err)
	}
	for _, defs := range [][]types.ToolDef{{{}}, {{Name: "same"}, {Name: "same"}}} {
		if _, err := snapshotDefinitions(defs); err == nil {
			t.Fatalf("malformed catalog accepted: %v", defs)
		}
	}
}
