package evaltrace

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/urmzd/humagen-sdk/agent/types"
)

func (t Trace) definition(name string) types.ToolDef {
	props := map[string]types.PropertyDef{}
	for _, step := range slices.Concat(t.Tools, t.Fixtures) {
		if step.Name == name {
			var args map[string]any
			_ = json.Unmarshal(step.Arguments, &args)
			for key, value := range args {
				props[key] = replayProperty(value)
			}
		}
	}
	return types.ToolDef{Name: name, Description: "Replay a recorded tool result. New arguments fail this evaluation.", Parameters: types.ParameterSchema{Type: types.SchemaObject, Properties: props}}
}

// Definitions returns the tool signatures offered by the recorded catalog.
func (t Trace) Definitions() []types.ToolDef {
	var defs []types.ToolDef
	for _, name := range t.Names() {
		defs = append(defs, t.definition(name))
	}
	return defs
}

func (t Trace) tool(name string, replay *Replay) (types.Tool, error) {
	return replayTool(t.definition(name), replay), nil
}

func replayTool(def types.ToolDef, replay *Replay) types.Tool {
	return &types.ToolFunc{Def: def, Fn: func(_ context.Context, args map[string]any) (string, error) {
		if args == nil {
			// A call sent with no arguments matches a recorded {}.
			args = map[string]any{}
		}
		return replay.Execute(def.Name, args)
	}}
}

func replayProperty(v any) types.PropertyDef {
	p := types.PropertyDef{}
	switch v := v.(type) {
	case string:
		p.Type = types.SchemaString
	case bool:
		p.Type = "boolean"
	case float64:
		p.Type = "number"
	case nil:
		p.Type = types.SchemaString
		p.Nullable = true
	case []any:
		p.Type = "array"
		item := types.PropertyDef{Type: types.SchemaString}
		if len(v) > 0 {
			item = replayProperty(v[0])
		}
		p.Items = &item
	case map[string]any:
		p.Type = types.SchemaObject
		p.Properties = map[string]types.PropertyDef{}
		for k, val := range v {
			p.Properties[k] = replayProperty(val)
		}
	}
	return p
}
