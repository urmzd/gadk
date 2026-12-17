package evaltrace

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/urmzd/humagen-sdk/agent/types"
)

// snapshotDefinitions owns a copy of schema data for one replay. A nil
// catalog selects legacy inferred signatures; an empty non-nil catalog
// is strict and cannot resolve any granted tool.
func snapshotDefinitions(definitions []types.ToolDef) (map[string]types.ToolDef, error) {
	if definitions == nil {
		return nil, nil
	}
	// Reject invalid JSON defaults and cyclic property trees before copying.
	// Do not unmarshal ToolDef: PropertyDef's general schema decoder can
	// round a large numeric default, changing the provider's request.
	if _, err := json.Marshal(definitions); err != nil {
		return nil, err
	}
	schemas := make(map[string]types.ToolDef, len(definitions))
	for _, def := range definitions {
		if _, duplicate := schemas[def.Name]; def.Name == "" || duplicate {
			return nil, fmt.Errorf("empty or duplicate replay definition %q", def.Name)
		}
		def.Parameters.Required = slices.Clone(def.Parameters.Required)
		props, err := snapshotProperties(def.Parameters.Properties)
		if err != nil {
			return nil, err
		}
		def.Parameters.Properties = props
		schemas[def.Name] = def
	}
	return schemas, nil
}

func snapshotProperties(in map[string]types.PropertyDef) (map[string]types.PropertyDef, error) {
	if in == nil {
		return nil, nil
	}
	out := make(map[string]types.PropertyDef, len(in))
	for name, prop := range in {
		var err error
		if out[name], err = snapshotProperty(prop); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func snapshotProperty(prop types.PropertyDef) (types.PropertyDef, error) {
	prop.Enum = slices.Clone(prop.Enum)
	prop.Required = slices.Clone(prop.Required)
	var err error
	if prop.Properties, err = snapshotProperties(prop.Properties); err != nil {
		return prop, err
	}
	if prop.Items != nil {
		item, err := snapshotProperty(*prop.Items)
		if err != nil {
			return prop, err
		}
		prop.Items = &item
	}
	if prop.Default != nil {
		raw, err := json.Marshal(prop.Default)
		if err != nil {
			return prop, err
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			return prop, err
		}
		prop.Default = value
	}
	return prop, nil
}
