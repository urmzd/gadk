package evaltrace

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/urmzd/humagen-sdk/agent/types"
)

// ToolCatalogVersion identifies the persisted schema encoding, not a tool
// grant or a version of the host's selection policy.
const ToolCatalogVersion = 1

// ToolCatalogSnapshot retains a schema-only catalog as portable evidence.
// Policy identifies the host's selection rules; SourceRevision identifies the
// definition used to assemble the catalog. The host must check its policy
// version and continue to enforce the evaluated definition's grants.
// DefinitionsJSON retains JSON numbers exactly across storage round trips.
type ToolCatalogSnapshot struct {
	Version         int             `json:"version"`
	Policy          string          `json:"policy"`
	SourceRevision  string          `json:"source_revision"`
	DefinitionsJSON json.RawMessage `json:"definitions"`
	Digest          string          `json:"digest"`
}

// NewToolCatalogSnapshot seals the complete catalog, including unused tools.
// The input order is immaterial; names must be unique.
func NewToolCatalogSnapshot(policy, revision string, definitions []types.ToolDef) (*ToolCatalogSnapshot, error) {
	if definitions == nil {
		definitions = []types.ToolDef{}
	}
	defs := slices.Clone(definitions)
	slices.SortFunc(defs, func(a, b types.ToolDef) int { return strings.Compare(a.Name, b.Name) })
	raw, err := json.Marshal(defs)
	if err != nil {
		return nil, fmt.Errorf("%w: encode tool catalog: %v", ErrInvalid, err)
	}
	s := &ToolCatalogSnapshot{Version: ToolCatalogVersion, Policy: policy, SourceRevision: revision, DefinitionsJSON: raw}
	s.Digest, err = s.digest()
	if err != nil {
		return nil, err
	}
	if _, err := s.Definitions(); err != nil {
		return nil, err
	}
	return s, nil
}

// Clone owns the snapshot bytes independently of its parent trace.
func (s *ToolCatalogSnapshot) Clone() *ToolCatalogSnapshot {
	if s == nil {
		return nil
	}
	copy := *s
	copy.DefinitionsJSON = bytes.Clone(s.DefinitionsJSON)
	return &copy
}

func (s ToolCatalogSnapshot) digest() (string, error) {
	if s.Version != ToolCatalogVersion || s.Policy == "" || s.SourceRevision == "" || len(s.Policy) > 256 || len(s.SourceRevision) > 256 || len(s.DefinitionsJSON) > 512000 || !json.Valid(s.DefinitionsJSON) {
		return "", fmt.Errorf("%w: unsupported or malformed tool catalog snapshot", ErrInvalid)
	}
	// Canonicalize object key order without converting large JSON numbers to
	// floats. A database may reorder JSON object keys on storage.
	var value any
	d := json.NewDecoder(bytes.NewReader(s.DefinitionsJSON))
	d.UseNumber()
	if err := d.Decode(&value); err != nil {
		return "", fmt.Errorf("%w: decode tool catalog: %v", ErrInvalid, err)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	s.DefinitionsJSON, s.Digest = canonical, ""
	raw, err := json.Marshal(s)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}

// Definitions verifies the persisted snapshot and returns a fresh, strict
// catalog. No executable tool, credential, or grant is restored.
func (s ToolCatalogSnapshot) Definitions() ([]types.ToolDef, error) {
	digest, err := s.digest()
	if err != nil {
		return nil, err
	}
	if s.Digest != digest {
		return nil, fmt.Errorf("%w: changed tool catalog snapshot", ErrInvalid)
	}
	var defs []types.ToolDef
	if err := json.Unmarshal(s.DefinitionsJSON, &defs); err != nil || defs == nil {
		return nil, fmt.Errorf("%w: malformed tool catalog definitions", ErrInvalid)
	}
	// PropertyDef accepts general JSON Schema and ordinarily decodes defaults
	// as floats. Recover default values from the exact JSON encoding here.
	var exact []struct {
		Parameters struct {
			Properties map[string]snapshotDefault `json:"properties"`
		} `json:"parameters"`
	}
	d := json.NewDecoder(bytes.NewReader(s.DefinitionsJSON))
	d.UseNumber()
	if err := d.Decode(&exact); err != nil {
		return nil, fmt.Errorf("%w: malformed tool catalog defaults: %v", ErrInvalid, err)
	}
	for i := range defs {
		restoreDefaults(defs[i].Parameters.Properties, exact[i].Parameters.Properties)
	}
	if _, err := snapshotDefinitions(defs); err != nil {
		return nil, fmt.Errorf("%w: invalid tool catalog: %v", ErrInvalid, err)
	}
	return defs, nil
}

type snapshotDefault struct {
	Default    any                        `json:"default"`
	Items      *snapshotDefault           `json:"items"`
	Properties map[string]snapshotDefault `json:"properties"`
}

func restoreDefaults(props map[string]types.PropertyDef, exact map[string]snapshotDefault) {
	for name, prop := range props {
		restoreDefault(&prop, exact[name])
		props[name] = prop
	}
}

func restoreDefault(prop *types.PropertyDef, exact snapshotDefault) {
	prop.Default = exact.Default
	restoreDefaults(prop.Properties, exact.Properties)
	if prop.Items != nil && exact.Items != nil {
		restoreDefault(prop.Items, *exact.Items)
	}
}
