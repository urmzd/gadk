package evaltrace

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/urmzd/humagen-sdk/agent/types"
	"github.com/urmzd/humagen-sdk/orchestration/event"
	"github.com/urmzd/humagen-sdk/orchestration/turn"
	"github.com/urmzd/humagen-sdk/orchestration/turn/native"
)

// Names lists the recorded tool names in first appearance order.
func (t Trace) Names() []string {
	var names []string
	for _, step := range slices.Concat(t.Tools, t.Fixtures) {
		if !slices.Contains(names, step.Name) {
			names = append(names, step.Name)
		}
	}
	return names
}

// Runtime creates an isolated, single-turn evaluator. A fork supplies the
// recorded call/result prefix to the model and replays only its fixtures.
//
// The runtime serves the trace's recorded retrieval and nothing else: it
// replaces any retriever in opts and runs each turn with the recorded
// sources. A definition naming a source without recorded context fails, as
// does any source when the trace recorded no retrieval. Replay tools never
// ask a person for approval. After the first miss, every turn of the runtime
// fails: build a new runtime for each evaluation.
func (t Trace) Runtime(opts ...native.Option) (turn.Runtime, error) {
	return t.RuntimeWithDefinitions(nil, opts...)
}

// RuntimeWithDefinitions is Runtime with a host's schema-only catalog. If
// definitions is nil, a retained tool catalog is used when present, otherwise
// Runtime's inferred signatures are used. A retained catalog cannot be overridden. Otherwise
// every explicitly granted tool must have a definition in the catalog,
// including granted tools that the original run did not call. Definitions
// never grant tools: native resolves only names in the evaluated spec.
// No executable host tool is accepted; calls still consume only recorded
// outcomes, and new arguments still fail the evaluation.
func (t Trace) RuntimeWithDefinitions(definitions []types.ToolDef, opts ...native.Option) (turn.Runtime, error) {
	if t.ToolCatalog != nil {
		if definitions != nil {
			return nil, fmt.Errorf("%w: cannot override a retained tool catalog", ErrInvalid)
		}
		var err error
		definitions, err = t.ToolCatalog.Definitions()
		if err != nil {
			return nil, err
		}
	}
	schemas, err := snapshotDefinitions(definitions)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid replay definitions: %v", ErrInvalid, err)
	}
	replay, err := NewReplay(t)
	if err != nil {
		return nil, err
	}
	t.Retrieval = t.Retrieval.clone()
	retriever, _, err := t.retrieval(nil)
	if err != nil {
		return nil, err
	}
	var history []types.Message
	if t.IsFork() {
		for i, step := range t.Tools {
			var args map[string]any
			decoder := json.NewDecoder(bytes.NewReader(step.Arguments))
			decoder.UseNumber()
			if err := decoder.Decode(&args); err != nil {
				return nil, err
			}
			id := fmt.Sprintf("replay_%d", i+1)
			output := step.Result
			if step.Error != "" {
				if output != "" {
					output += "\n"
				}
				output += step.Error
			}
			history = append(history, types.AssistantMsg(types.ToolCallPart{ID: id, Name: step.Name, Arguments: args}), types.ToolResults(types.ToolResultPart{CallID: id, Parts: []types.ToolOutputPart{types.Text(output)}, IsError: step.Error != ""}))
		}
	}
	catalog := native.ToolsFunc(func(name string) (types.Tool, error) {
		if schemas == nil {
			return t.tool(name, replay)
		}
		def, ok := schemas[name]
		if !ok {
			return nil, fmt.Errorf("%w: no replay definition for %q", native.ErrNoSuchTool, name)
		}
		return replayTool(def, replay), nil
	})
	// Last, so the recording replaces a retriever and tools in opts.
	engine := native.Runtime{Options: append(slices.Clone(opts), native.WithRetriever(retriever), native.WithRecordedTools(catalog, history))}
	return turn.Func(func(ctx context.Context, def turn.Pinned, in turn.Input, emit func(context.Context, event.Body) error) (turn.Result, error) {
		_, sources, err := t.retrieval(def.Spec.Sources)
		if err != nil {
			return turn.Result{}, err
		}
		def.Spec.Sources = sources
		out, err := engine.Turn(ctx, def, in, emit)
		if miss := replay.Error(); miss != nil {
			return out, miss
		}
		return out, err
	}), nil
}

// Run evaluates a local case using the supplied model and only its recorded
// tools and retrieval context. It needs no platform service or live tools.
func (c Case) Run(ctx context.Context, provider types.Provider, system string) (turn.Result, error) {
	if c.Trace == nil || provider == nil {
		return turn.Result{}, fmt.Errorf("%w: a case needs a trace and provider", ErrInvalid)
	}
	// Binds the recording to the case input. The runtime serves it.
	_, sources, err := c.ReplayRetrieval(nil)
	if err != nil {
		return turn.Result{}, err
	}
	engine, err := c.Trace.Runtime(native.WithProvider("selected", func(native.Spec) (types.Provider, error) { return provider, nil }))
	if err != nil {
		return turn.Result{}, err
	}
	model := types.ProviderModel(provider)
	if model == "" {
		model = "selected"
	}
	spec := turn.Spec{Name: "trace", Provider: "selected", Model: model, SystemPrompt: system, Tools: c.Trace.Names(), Sources: sources}
	trigger := event.Envelope{Type: event.TypeMessagePosted, Data: event.MessagePosted{Request: event.Request{Text: c.Input}}}
	return engine.Turn(ctx, turn.Pinned{Name: spec.Name, Version: "1", Spec: spec}, turn.Input{Trigger: trigger}, func(context.Context, event.Body) error { return nil })
}
