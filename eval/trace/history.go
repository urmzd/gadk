package evaltrace

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	"github.com/urmzd/humagen-sdk/agent/types"
)

// Effect records the JSON value of a state key before and after a call.
// An absent value means the key does not exist. JSON null is a present value.
type Effect struct {
	Key    string          `json:"key"`
	Before json.RawMessage `json:"before,omitempty"`
	After  json.RawMessage `json:"after,omitempty"`
}

// Snapshot holds the recorded history and observed state at a call boundary.
type Snapshot struct {
	Definitions []types.ToolDef            `json:"definitions"`
	Calls       []ToolResult               `json:"calls"`
	State       map[string]json.RawMessage `json:"state"`
}

// History returns independent call evidence and the last observed values of
// keys with explicit effects. Legacy traces only carry call evidence.
func (t Trace) History(at int) (Snapshot, error) {
	if err := t.Validate(); err != nil {
		return Snapshot{}, err
	}
	snapshot, err := t.reconstruct(at)
	if err != nil {
		return Snapshot{}, err
	}
	snapshot.Definitions = t.Definitions()
	return snapshot, nil
}

func (t Trace) reconstruct(at int) (Snapshot, error) {
	if at < 0 || at > len(t.Tools) {
		return Snapshot{}, fmt.Errorf("%w: call count %d out of range", ErrInvalid, at)
	}
	s := Snapshot{Calls: make([]ToolResult, 0, at), State: map[string]json.RawMessage{}}
	seen := map[string]bool{}
	for i, step := range t.Tools[:at] {
		step.Arguments = bytes.Clone(step.Arguments)
		step.Effects = slices.Clone(step.Effects)
		for j, e := range step.Effects {
			if e.Key == "" || (e.Before != nil && !json.Valid(e.Before)) || (e.After != nil && !json.Valid(e.After)) {
				return Snapshot{}, fmt.Errorf("%w: invalid effect at call %d", ErrInvalid, i+1)
			}
			if seen[e.Key] && !sameValue(s.State[e.Key], e.Before) {
				return Snapshot{}, fmt.Errorf("%w: state mismatch for %q at call %d", ErrInvalid, e.Key, i+1)
			}
			seen[e.Key] = true
			step.Effects[j].Before = bytes.Clone(e.Before)
			step.Effects[j].After = bytes.Clone(e.After)
			if e.After == nil {
				delete(s.State, e.Key)
			} else {
				s.State[e.Key] = bytes.Clone(e.After)
			}
		}
		s.Calls = append(s.Calls, step)
	}
	return s, nil
}

func sameValue(a, b json.RawMessage) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	var x, y any
	for _, entry := range []struct {
		raw json.RawMessage
		dst *any
	}{{a, &x}, {b, &y}} {
		d := json.NewDecoder(bytes.NewReader(entry.raw))
		d.UseNumber()
		if d.Decode(entry.dst) != nil {
			return false
		}
	}
	return reflect.DeepEqual(x, y)
}

// Fork keeps the prefix through call at (one-based) and replaces its outcome.
// The original trace is untouched. Later calls, fixtures and the edited
// call's side effects have no evidence on this branch and are discarded. A
// replay of the fork serves no outcome after the edit: a later call misses.
func (c Case) Fork(at int, result, failure string) (Case, error) {
	if c.Trace == nil || at < 1 {
		return Case{}, fmt.Errorf("%w: fork requires a recorded call", ErrInvalid)
	}
	prefix, err := c.Trace.History(at)
	if err != nil {
		return Case{}, err
	}
	t := *c.Trace
	t.ToolCatalog = t.ToolCatalog.Clone()
	t.Fixtures = nil
	t.Tools = prefix.Calls
	step := &t.Tools[at-1]
	step.Result, step.Error, step.Synthetic, step.Effects = result, failure, true, nil
	if t.Retrieval != nil {
		r := t.Retrieval.Seal()
		t.Retrieval = &r
	}
	c.Trace = &t
	c.Checks = slices.Clone(c.Checks)
	c.Expect = slices.Clone(c.Expect)
	return c, t.Validate()
}
