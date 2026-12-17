package evaltrace

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/urmzd/humagen-sdk/agent/types"
)

func TestToolCatalogSnapshotRoundTrip(t *testing.T) {
	defs := []types.ToolDef{
		{Name: "z_unused"},
		{Name: "read", Description: "Original schema", Parameters: types.ParameterSchema{Type: types.SchemaObject, Properties: map[string]types.PropertyDef{
			"nested": {Type: types.SchemaArray, Items: &types.PropertyDef{Type: types.SchemaInteger, Default: json.Number("9007199254740993")}},
		}}},
	}
	s, err := NewToolCatalogSnapshot("policy-v1", "rev", defs)
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewToolCatalogSnapshot("policy-v1", "rev", []types.ToolDef{defs[1], defs[0]})
	if err != nil || other.Digest != s.Digest {
		t.Fatalf("catalog order changed digest: %v", err)
	}
	raw, err := json.Marshal(Trace{Run: "source", ToolCatalog: s, Tools: []ToolResult{{Name: "read", Arguments: json.RawMessage(`{}`), Result: "ok"}}})
	if err != nil {
		t.Fatal(err)
	}
	var tr Trace
	if err = json.Unmarshal(raw, &tr); err != nil {
		t.Fatal(err)
	}
	if err = tr.Validate(); err != nil {
		t.Fatal(err)
	}
	got, err := tr.ToolCatalog.Definitions()
	if err != nil || !reflect.DeepEqual(got, []types.ToolDef{defs[1], defs[0]}) {
		t.Fatalf("roundtrip: %#v %v", got, err)
	}
	got[0].Parameters.Properties["nested"].Items.Default = "changed"
	if again, err := tr.ToolCatalog.Definitions(); err != nil || !reflect.DeepEqual(again[0], defs[1]) {
		t.Fatalf("decoded schema aliases snapshot: %v %v", again, err)
	}
	fork, err := (Case{Trace: &tr}).Fork(1, "edited", "")
	if err != nil {
		t.Fatal(err)
	}
	fork.Trace.ToolCatalog.DefinitionsJSON[0] = 'x'
	if err := tr.Validate(); err != nil {
		t.Fatal("fork altered original", err)
	}
	if _, err := tr.RuntimeWithDefinitions(defs); err == nil {
		t.Fatal("retained catalog overridden")
	}
	for _, mutate := range []func(*ToolCatalogSnapshot){
		func(s *ToolCatalogSnapshot) { s.Version++ },
		func(s *ToolCatalogSnapshot) { s.Policy = "other" },
		func(s *ToolCatalogSnapshot) { s.SourceRevision = "other" },
		func(s *ToolCatalogSnapshot) { s.DefinitionsJSON = json.RawMessage(`[]`) },
	} {
		changed := s.Clone()
		mutate(changed)
		if _, err := changed.Definitions(); err == nil {
			t.Fatal("changed snapshot accepted")
		}
	}
}

func TestToolCatalogSnapshotStrictEmpty(t *testing.T) {
	s, err := NewToolCatalogSnapshot("policy", "rev", nil)
	if err != nil {
		t.Fatal(err)
	}
	defs, err := s.Definitions()
	if err != nil || defs == nil || len(defs) != 0 {
		t.Fatalf("empty catalog: %v %v", defs, err)
	}
	if _, err := NewToolCatalogSnapshot("policy", "rev", []types.ToolDef{{Name: "same"}, {Name: "same"}}); err == nil {
		t.Fatal("duplicate accepted")
	}
}
