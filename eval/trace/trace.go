package evaltrace

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/urmzd/humagen-sdk/agent/eval"
)

// Trace contains recorded tool outcomes. Replaying it never reaches a live tool.
// The original run reference is provenance, not authority to read another run.
type Trace struct {
	// ToolCatalog is optional versioned schema evidence, never a grant.
	ToolCatalog *ToolCatalogSnapshot `json:"tool_catalog,omitempty"`
	// Fixtures are outcomes a person supplies for calls after the synthetic
	// branch point. Fork leaves them empty: a recorded later call has no
	// evidence on the edited branch.
	Fixtures  []ToolResult `json:"fixtures,omitempty"`
	Run       string       `json:"run"`
	Tools     []ToolResult `json:"tools"`
	Retrieval *Retrieval   `json:"retrieval,omitempty"`
}

// ToolResult records one call, its outcome and any observed state changes.
type ToolResult struct {
	Synthetic bool            `json:"synthetic,omitempty"`
	Effects   []Effect        `json:"effects,omitempty"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
	Result    string          `json:"result,omitempty"`
	Error     string          `json:"error,omitempty"`
}

// Validate checks the recorded arguments, evidence limits and state continuity.
func (t Trace) Validate() error {
	if t.Run == "" || len(t.Tools)+len(t.Fixtures) > 100 {
		return fmt.Errorf("%w: a trace needs a run and at most 100 tool outcomes", ErrInvalid)
	}
	total := 0
	if t.ToolCatalog != nil {
		if _, err := t.ToolCatalog.Definitions(); err != nil {
			return err
		}
		raw, err := json.Marshal(t.ToolCatalog)
		if err != nil {
			return err
		}
		total += len(raw)
	}
	if t.Retrieval != nil {
		if err := t.Retrieval.Validate(); err != nil {
			return err
		}
		raw, _ := json.Marshal(t.Retrieval)
		total += len(raw)
	}
	if len(t.Fixtures) > 0 && !t.IsFork() {
		return fmt.Errorf("%w: fixtures require a fork", ErrInvalid)
	}
	// An edited outcome is the branch point, so it ends the recorded calls.
	for i, step := range slices.Concat(t.Tools, t.Fixtures) {
		if step.Synthetic && i != len(t.Tools)-1 {
			return fmt.Errorf("%w: only the last recorded call may carry an edited outcome", ErrInvalid)
		}
	}
	for _, step := range slices.Concat(t.Tools, t.Fixtures) {
		var args map[string]any
		if step.Name == "" || json.Unmarshal(step.Arguments, &args) != nil || args == nil {
			return fmt.Errorf("%w: malformed recorded tool arguments", ErrInvalid)
		}
		if len(step.Effects) > 0 {
			effects, err := json.Marshal(step.Effects)
			if err != nil {
				return fmt.Errorf("%w: invalid effect: %v", ErrInvalid, err)
			}
			total += len(effects)
		}
		total += len(step.Arguments) + len(step.Result) + len(step.Error)
	}
	if total > 512000 {
		return fmt.Errorf("%w: trace exceeds 512000 bytes", ErrInvalid)
	}
	_, err := t.reconstruct(len(t.Tools))
	return err
}

// Replay consumes matching recorded outcomes once. Calls may run concurrently;
// outcomes for equal arguments retain their original order.
type Replay eval.ToolReplay

// NewReplay prepares the unused recordings for one evaluation.
func NewReplay(t Trace) (*Replay, error) {
	if err := t.Validate(); err != nil {
		return nil, err
	}
	steps := t.Tools
	if t.IsFork() {
		steps = t.Fixtures
	}
	recordings := make([]eval.RecordedToolResult, len(steps))
	for i, step := range steps {
		recordings[i] = eval.RecordedToolResult{Name: step.Name, Arguments: step.Arguments, Result: step.Result, Error: step.Error}
	}
	replay, err := eval.NewToolReplay(recordings)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return (*Replay)(replay), nil
}

// Execute consumes the next outcome matching the name and arguments.
func (r *Replay) Execute(name string, args map[string]any) (string, error) {
	return (*eval.ToolReplay)(r).Execute(name, args)
}

// Error returns the first unmatched tool call during evaluation.
func (r *Replay) Error() error { return (*eval.ToolReplay)(r).Err() }

// IsFork reports whether the trace ends at an edited call.
func (t Trace) IsFork() bool { return len(t.Tools) > 0 && t.Tools[len(t.Tools)-1].Synthetic }
