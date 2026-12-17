package evaltrace

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/urmzd/humagen-sdk/agent/agenttest"
	"github.com/urmzd/humagen-sdk/agent/types"
	"github.com/urmzd/humagen-sdk/orchestration/event"
	"github.com/urmzd/humagen-sdk/orchestration/turn"
	"github.com/urmzd/humagen-sdk/orchestration/turn/native"
)

func TestRuntimeWithDefinitionsKeepsReplayIsolated(t *testing.T) {
	trace := Trace{Run: "original", Tools: []ToolResult{
		{Name: "read", Arguments: json.RawMessage(`{"query":"a"}`), Result: "recorded evidence"},
		{Name: "ungranted", Arguments: json.RawMessage(`{}`), Result: "private evidence"},
	}}
	read := types.ToolDef{Name: "read", Description: "Read the catalog.",
		Parameters: types.ParameterSchema{Type: types.SchemaObject, Required: []string{"query"}, Properties: map[string]types.PropertyDef{
			"query": {Type: types.SchemaString, Description: "Query text."},
			"limit": {Type: types.SchemaInteger, Description: "An optional limit."},
		}}}
	unused := types.ToolDef{Name: "unused", Description: "A tool the trace did not call.", Parameters: types.ParameterSchema{Type: types.SchemaObject}}
	ungranted := types.ToolDef{Name: "ungranted", Parameters: types.ParameterSchema{Type: types.SchemaObject}}
	defs := []types.ToolDef{read, unused, ungranted}
	run := func(t *testing.T, schema []types.ToolDef, script ...[]types.Delta) (*agenttest.ScriptedProvider, turn.Result, error) {
		t.Helper()
		provider := &agenttest.ScriptedProvider{Responses: script}
		engine, err := trace.RuntimeWithDefinitions(schema, native.WithProvider("script", func(native.Spec) (types.Provider, error) { return provider, nil }))
		if err != nil {
			return provider, turn.Result{}, err
		}
		spec := turn.Spec{Name: "agent", Provider: "script", Model: "script", Tools: []string{"read", "unused"}, Approvals: []string{"read"}}
		trigger := event.Envelope{Type: event.TypeMessagePosted, Data: event.MessagePosted{Request: event.Request{Text: "Read."}}}
		out, err := engine.Turn(t.Context(), turn.Pinned{Name: "agent", Version: "1", Spec: spec}, turn.Input{Trigger: trigger}, func(context.Context, event.Body) error { return nil })
		return provider, out, err
	}
	t.Run("recorded-and-ungranted", func(t *testing.T) {
		model, out, err := run(t, defs,
			agenttest.ToolCallResponse("1", "read", map[string]any{"query": "a"}),
			agenttest.ToolCallResponse("2", "ungranted", map[string]any{}),
			agenttest.TextResponse("done"))
		if err != nil || out.Text != "done" || out.Parked != nil {
			t.Fatalf("result %+v, err %v", out, err)
		}
		requests := model.Requests()
		if len(requests) != 3 || !reflect.DeepEqual(requests[0].Tools, []types.ToolDef{read, unused}) {
			t.Fatalf("model requests %+v, want only granted production definitions", requests)
		}
		var results []string
		for _, msg := range requests[2].Messages {
			for _, result := range types.Each[types.ToolResultPart](msg) {
				results = append(results, result.Text())
			}
		}
		if len(results) != 2 || results[0] != "recorded evidence" || strings.Contains(results[1], "private evidence") {
			t.Fatalf("unexpected results %v", results)
		}
	})
	t.Run("retained-catalog-keeps-grants", func(t *testing.T) {
		var err error
		trace.ToolCatalog, err = NewToolCatalogSnapshot("policy", "rev", defs)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { trace.ToolCatalog = nil }()
		model, out, err := run(t, nil,
			agenttest.ToolCallResponse("1", "ungranted", map[string]any{}),
			agenttest.TextResponse("done"))
		if err != nil || out.Text != "done" {
			t.Fatalf("retained replay: %+v %v", out, err)
		}
		reqs := model.Requests()
		if !reflect.DeepEqual(reqs[0].Tools, []types.ToolDef{read, unused}) {
			t.Fatal("snapshot expanded grants")
		}
		for _, msg := range reqs[1].Messages {
			for _, result := range types.Each[types.ToolResultPart](msg) {
				if strings.Contains(result.Text(), "private evidence") {
					t.Fatal("ungranted outcome exposed")
				}
			}
		}
	})
	t.Run("new-call-still-fails", func(t *testing.T) {
		_, _, err := run(t, defs, agenttest.ToolCallResponse("1", "unused", map[string]any{}), agenttest.TextResponse("done"))
		if err == nil {
			t.Fatal("unrecorded granted call passed the evaluation")
		}
	})
	t.Run("missing-schema-fails-before-model", func(t *testing.T) {
		model, _, err := run(t, []types.ToolDef{read}, agenttest.TextResponse("done"))
		if err == nil || len(model.Requests()) != 0 {
			t.Fatalf("missing schema: err %v, model calls %d", err, len(model.Requests()))
		}
	})
	t.Run("duplicate-schema", func(t *testing.T) {
		if _, err := trace.RuntimeWithDefinitions([]types.ToolDef{read, read}); err == nil {
			t.Fatal("duplicate definition accepted")
		}
	})
}
