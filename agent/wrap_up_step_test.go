package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/urmzd/humagen-sdk/agent/agenttest"
	"github.com/urmzd/humagen-sdk/agent/types"
	"github.com/urmzd/humagen-sdk/internal/must"
)

// stepTool is a tool that records, per call, whether the call was made at
// the wrap-up step.
type stepTool struct {
	name string
	mu   sync.Mutex
	at   []bool
}

func (s *stepTool) tool() types.Tool {
	return &types.ToolFunc{
		Def: types.ToolDef{Name: s.name, Description: s.name, Parameters: types.ParameterSchema{Type: "object"}},
		Fn: func(ctx context.Context, _ map[string]any) (string, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.at = append(s.at, AtWrapUpStep(ctx))
			return s.name + " done", nil
		},
	}
}

func (s *stepTool) calls() []bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.at)
}

// lookupsThen scripts n lookup calls, each with new arguments, then final.
func lookupsThen(n int, final ...[]types.Delta) *agenttest.ScriptedProvider {
	p := &agenttest.ScriptedProvider{}
	for i := range n {
		p.Responses = append(p.Responses, agenttest.ToolCallResponse(fmt.Sprintf("l%d", i), "lookup", map[string]any{"n": i}))
	}
	p.Responses = append(p.Responses, final...)
	return p
}

// runToEnd invokes a and returns its deltas and its error.
func runToEnd(a *Agent) (*EventStream, []types.Delta, error) {
	stream := a.Invoke(context.Background(), []types.Message{types.UserMsg(types.Text("review the change"))})
	deltas := agenttest.CollectDeltas(stream.Deltas())
	return stream, deltas, stream.Wait()
}

// At the last step of its limit a reviewer is told to wrap up and offered
// only submit, so it can still submit. The submit call knows it was made
// at the wrap-up step, the other calls do not, and the forced answer at the
// limit follows as before.
func TestTheWrapUpStepOffersOnlyTheNamedTools(t *testing.T) {
	lookup, submit := &stepTool{name: "lookup"}, &stepTool{name: "submit"}
	p := lookupsThen(2,
		agenttest.ToolCallResponse("s1", "submit", map[string]any{"verdict": "comment"}),
		agenttest.TextResponse("Submitted the review; I stopped at my step limit."))
	a := must.Get(New(Config{
		Name: "reviewer", Provider: p, MaxIter: 3,
		Tools:     types.NewToolRegistry(lookup.tool(), submit.tool()),
		OnMaxIter: MaxIterForceFinal, WrapUpPrompt: "Submit your review now.",
	}, WithWrapUpLastStep("submit", "missing")))
	stream, deltas, err := runToEnd(a)
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}

	reqs := p.Requests()
	if len(reqs) != 4 {
		t.Fatalf("requests = %d, want 3 steps and the forced call", len(reqs))
	}
	for i := range 2 {
		if got := toolNames(reqs[i]); !slices.Equal(got, []string{"lookup", "submit"}) {
			t.Errorf("step %d offered %v, want every tool", i+1, got)
		}
		if strings.Contains(requestBody(reqs[i]), "<wrap_up>") {
			t.Errorf("step %d carried a wrap-up note", i+1)
		}
	}
	last := reqs[2]
	if got := toolNames(last); !slices.Equal(got, []string{"submit"}) {
		t.Fatalf("the wrap-up step offered %v, want only submit", got)
	}
	body := requestBody(last)
	for _, want := range []string{"<wrap_up>", "used 2 of 3 iterations; 1 remains.", "Submit your review now.", "This is your last step.", "It offers only these tools: submit."} {
		if !strings.Contains(body, want) {
			t.Errorf("the wrap-up step's note lacks %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, "missing") {
		t.Error("the note names a tool the turn does not have")
	}
	if forced := reqs[3]; len(forced.Tools) != 0 || !strings.Contains(requestBody(forced), DefaultForceFinalPrompt) {
		t.Errorf("the forced call kept tools %v", toolNames(forced))
	}
	if strings.Contains(requestBody(reqs[3]), "<wrap_up>") {
		t.Error("the wrap-up step's note was added to the conversation, want it sent with the step's call only")
	}

	if got := lookup.calls(); !slices.Equal(got, []bool{false, false}) {
		t.Errorf("lookup calls at the wrap-up step = %v, want [false false]", got)
	}
	if got := submit.calls(); !slices.Equal(got, []bool{true}) {
		t.Errorf("submit calls at the wrap-up step = %v, want [true]", got)
	}
	if reason, forced := stream.Forced(); !forced || !strings.Contains(reason, types.ErrMaxIterations.Error()) {
		t.Errorf("Forced() = %q, %v; want the forced answer at the limit", reason, forced)
	}
	if stream.iterations != 4 {
		t.Errorf("iterations = %d, want 4", stream.iterations)
	}
	for _, d := range deltas {
		if in, ok := d.(types.InjectedDelta); ok && in.Mode == "wrap_up" {
			t.Errorf("the wrap-up step's note was appended to the conversation: %+v", in)
		}
	}
}

// With none of its tools left, the wrap-up step offers no tools, and the
// model's answer ends the run within the limit: no forced call, no error
// even under MaxIterError, and the answer is reported as forced.
func TestAWrapUpStepWithNoToolsAsksForAnAnswer(t *testing.T) {
	p := lookupsThen(1, agenttest.TextResponse("Partial: one file read."))
	a := must.Get(New(Config{
		Name: "analyst", Provider: p, MaxIter: 2,
		Tools: types.NewToolRegistry(lookupTool()),
	}, WithWrapUpLastStep("submit")))
	stream, deltas, err := runToEnd(a)
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}
	reqs := p.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d, want 2", len(reqs))
	}
	last := reqs[1]
	if len(last.Tools) > 0 && (last.Options == nil || last.Options.ToolChoice == nil || last.Options.ToolChoice.Mode != types.ToolChoiceNone) {
		t.Errorf("the wrap-up step could call tools: %v, options %+v", toolNames(last), last.Options)
	}
	if body := requestBody(last); !strings.Contains(body, "It offers no tools, so answer now with what you have.") {
		t.Errorf("the note does not say the step offers no tools:\n%s", body)
	}
	if got := collectText(deltas); got != "Partial: one file read." {
		t.Errorf("answer = %q", got)
	}
	reason, forced := stream.Forced()
	if !forced || !strings.Contains(reason, types.ErrMaxIterations.Error()) || !strings.Contains(reason, "wrap-up step") {
		t.Errorf("Forced() = %q, %v; want the wrap-up step's answer marked", reason, forced)
	}
	if stream.iterations != 2 {
		t.Errorf("iterations = %d, want 2: the step is one of the limit's", stream.iterations)
	}
}

// A call to a tool the wrap-up step does not offer fails without running,
// and the run then reaches its limit as before.
func TestTheWrapUpStepRunsNoOtherTool(t *testing.T) {
	lookup := &stepTool{name: "lookup"}
	p := lookupsThen(2, agenttest.TextResponse("must not be asked"))
	a := must.Get(New(Config{
		Name: "reviewer", Provider: p, MaxIter: 2,
		Tools: types.NewToolRegistry(lookup.tool(), (&stepTool{name: "submit"}).tool()),
	}, WithWrapUpLastStep("submit")))
	_, _, err := runToEnd(a)
	if !errors.Is(err, types.ErrMaxIterations) {
		t.Fatalf("err = %v, want ErrMaxIterations", err)
	}
	if got := lookup.calls(); len(got) != 1 {
		t.Errorf("lookup ran %d times, want once: the wrap-up step does not offer it", len(got))
	}
	if p.CallCount() != 2 {
		t.Errorf("requests = %d, want 2", p.CallCount())
	}
}

// Without WrapUpLastStep the last step offers every tool and carries no
// note, and the forced call at the limit withholds every tool.
func TestWithoutAWrapUpStepTheLastStepOffersEveryTool(t *testing.T) {
	submit := &stepTool{name: "submit"}
	p := lookupsThen(2, agenttest.TextResponse("forced"))
	a := must.Get(New(Config{
		Name: "reviewer", Provider: p, MaxIter: 2, OnMaxIter: MaxIterForceFinal,
		Tools: types.NewToolRegistry(lookupTool(), submit.tool()),
	}))
	stream, _, err := runToEnd(a)
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}
	reqs := p.Requests()
	if len(reqs) != 3 {
		t.Fatalf("requests = %d, want 2 steps and the forced call", len(reqs))
	}
	if got := toolNames(reqs[1]); !slices.Equal(got, []string{"lookup", "submit"}) || strings.Contains(requestBody(reqs[1]), "<wrap_up>") {
		t.Errorf("the last step offered %v with a note: %v", got, strings.Contains(requestBody(reqs[1]), "<wrap_up>"))
	}
	if len(reqs[2].Tools) != 0 {
		t.Errorf("the forced call offered %v", toolNames(reqs[2]))
	}
	if reason, forced := stream.Forced(); !forced || strings.Contains(reason, "wrap-up") {
		t.Errorf("Forced() = %q, %v", reason, forced)
	}
	if stream.iterations != 3 {
		t.Errorf("iterations = %d, want 3", stream.iterations)
	}
}

// A wrap-up note due at an earlier step still comes, and the wrap-up step
// gets its own note, because its tools change.
func TestAnEarlierWrapUpNoteAndTheWrapUpStepNote(t *testing.T) {
	p := lookupsThen(3, agenttest.TextResponse("done"))
	a := must.Get(New(Config{
		Name: "reviewer", Provider: p, MaxIter: 4, WrapUpAt: 2,
		Tools: types.NewToolRegistry(lookupTool()),
	}, WithWrapUpLastStep()))
	if _, _, err := runToEnd(a); err != nil {
		t.Fatalf("run failed: %v", err)
	}
	reqs := p.Requests()
	if len(reqs) != 4 {
		t.Fatalf("requests = %d, want 4", len(reqs))
	}
	for i, want := range []int{0, 0, 1, 2} {
		if got := strings.Count(requestBody(reqs[i]), "<wrap_up>"); got != want {
			t.Errorf("request %d has %d wrap-up notes, want %d", i, got, want)
		}
	}
	if !strings.Contains(requestBody(reqs[3]), "This is your last step.") {
		t.Error("the wrap-up step's note is missing")
	}
}

func TestLastStepNote(t *testing.T) {
	named := lastStepNote("", 9, 10, runOutput{}, []string{"submit_review", "ask_person"})
	for _, want := range []string{"used 9 of 10 iterations; 1 remains.", DefaultWrapUpPrompt, "This is your last step.", "It offers only these tools: submit_review, ask_person.", "After it your tools are removed"} {
		if !strings.Contains(named, want) {
			t.Errorf("note lacks %q: %q", want, named)
		}
	}
	none := lastStepNote("Answer now.", 1, 2, runOutput{}, nil)
	if !strings.Contains(none, "It offers no tools, so answer now with what you have.") || strings.Contains(none, "After it") {
		t.Errorf("no-tools note = %q", none)
	}
	tool := lastStepNote("", 1, 2, runOutput{schema: cityPopulationSchema, mode: OutputTool}, nil)
	if !strings.Contains(tool, "Call "+FinalAnswerToolName) || strings.Contains(tool, "no tools") {
		t.Errorf("tool-mode note = %q", tool)
	}
}

func TestAtWrapUpStepMark(t *testing.T) {
	ctx := context.Background()
	if AtWrapUpStep(ctx) {
		t.Fatal("a bare context is marked")
	}
	if _, ok := WrapUpStepTools(ctx); ok {
		t.Fatal("a bare context names wrap-up tools")
	}
	if withWrapUpStep(ctx, false, nil) != ctx {
		t.Error("an unmarked context gained a value")
	}
	marked := withWrapUpStep(ctx, true, []string{"submit"})
	if tools, ok := WrapUpStepTools(marked); !AtWrapUpStep(marked) || !ok || !slices.Equal(tools, []string{"submit"}) {
		t.Fatalf("the mark reads back as %v %v %v", AtWrapUpStep(marked), tools, ok)
	}
	cleared := withWrapUpStep(marked, false, []string{"submit"})
	if _, ok := WrapUpStepTools(cleared); AtWrapUpStep(cleared) || ok {
		t.Error("a sub-agent's turn keeps its parent's mark")
	}
}

// The model call of the wrap-up step carries the mark too, with the tools
// it offers, so a hook that decides about the step's calls before they run
// knows which can run.
func TestTheWrapUpStepsModelCallKnowsItsTools(t *testing.T) {
	var mu sync.Mutex
	var seen [][]string
	hook := Hooks{Name: "watch", AfterModelCall: func(ctx context.Context, _ *AfterModelCallEvent) error {
		mu.Lock()
		defer mu.Unlock()
		tools, _ := WrapUpStepTools(ctx)
		seen = append(seen, tools)
		return nil
	}}
	p := lookupsThen(1, agenttest.TextResponse("done"))
	a := must.Get(New(Config{
		Name: "reviewer", Provider: p, MaxIter: 2, Hooks: []Hooks{hook},
		Tools: types.NewToolRegistry(lookupTool(), (&stepTool{name: "submit"}).tool()),
	}, WithWrapUpLastStep("submit")))
	if _, _, err := runToEnd(a); err != nil {
		t.Fatalf("run failed: %v", err)
	}
	if len(seen) != 2 || seen[0] != nil || !slices.Equal(seen[1], []string{"submit"}) {
		t.Fatalf("model calls saw wrap-up tools %v, want none then [submit]", seen)
	}
}

// A run that ends at the wrap-up step through final_answer, in tool output
// mode, or through a StopAtTools tool, is reported as forced, as one that
// answers in text is: the work may be unfinished.
func TestARunThatStopsAtTheWrapUpStepIsForced(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg   Config
		final []types.Delta
	}{
		"final_answer": {
			cfg:   Config{ResponseSchema: cityPopulationSchema, OutputMode: OutputTool},
			final: agenttest.ToolCallResponse("f1", FinalAnswerToolName, map[string]any{"city": "Tokyo"}),
		},
		"a stop tool": {
			cfg:   Config{StopAtTools: []string{"submit"}},
			final: agenttest.ToolCallResponse("s1", "submit", map[string]any{}),
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := lookupsThen(1, tc.final)
			cfg := tc.cfg
			cfg.Name, cfg.Provider, cfg.MaxIter = "reviewer", p, 2
			cfg.Tools = types.NewToolRegistry(lookupTool(), (&stepTool{name: "submit"}).tool())
			a := must.Get(New(cfg, WithWrapUpLastStep("submit")))
			stream, _, err := runToEnd(a)
			if err != nil {
				t.Fatalf("run failed: %v", err)
			}
			if stream.StopToolCallID() == "" {
				t.Fatal("the run did not end at the stop tool")
			}
			reason, forced := stream.Forced()
			if !forced || !strings.Contains(reason, "wrap-up step") {
				t.Errorf("Forced() = %q, %v; want the run marked as ended at the wrap-up step", reason, forced)
			}
			if stream.iterations != 2 || p.CallCount() != 2 {
				t.Errorf("iterations %d after %d calls, want 2 and 2", stream.iterations, p.CallCount())
			}
		})
	}
}

// A cap of 1 has no wrap-up step: its only turn is its first, made before
// any work is pending, so it offers every tool and carries no note.
func TestACapOfOneHasNoWrapUpStep(t *testing.T) {
	p := lookupsThen(1, agenttest.TextResponse("forced"))
	a := must.Get(New(Config{
		Name: "reviewer", Provider: p, MaxIter: 1, OnMaxIter: MaxIterForceFinal,
		Tools: types.NewToolRegistry(lookupTool(), (&stepTool{name: "submit"}).tool()),
	}, WithWrapUpLastStep("submit")))
	stream, _, err := runToEnd(a)
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}
	reqs := p.Requests()
	if len(reqs) != 2 {
		t.Fatalf("requests = %d, want the step and the forced call", len(reqs))
	}
	if got := toolNames(reqs[0]); !slices.Equal(got, []string{"lookup", "submit"}) || strings.Contains(requestBody(reqs[0]), "<wrap_up>") {
		t.Errorf("the only step offered %v, or carried a note", got)
	}
	if reason, forced := stream.Forced(); !forced || strings.Contains(reason, "wrap-up") {
		t.Errorf("Forced() = %q, %v; want the forced answer at the limit", reason, forced)
	}
}

// A run that continues a batch asked at the wrap-up step (WrapUpResume)
// runs it at that step again: only the step's tools run, with the mark,
// and the limit follows, however many turns MaxIter allows.
func TestAResumedWrapUpStepRunsOnlyItsTools(t *testing.T) {
	lookup, submit := &stepTool{name: "lookup"}, &stepTool{name: "submit"}
	// The first response is the recorded batch the run continues.
	p := &agenttest.ScriptedProvider{Responses: [][]types.Delta{
		append(agenttest.ToolCallResponse("s1", "submit", map[string]any{}), agenttest.ToolCallResponse("l1", "lookup", map[string]any{})...),
		agenttest.TextResponse("forced"),
	}}
	a := must.Get(New(Config{
		Name: "reviewer", Provider: p, MaxIter: 5, OnMaxIter: MaxIterForceFinal,
		Tools:          types.NewToolRegistry(lookup.tool(), submit.tool()),
		WrapUpLastStep: true, WrapUpTools: []string{"submit"}, WrapUpResume: true,
	}))
	stream, _, err := runToEnd(a)
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}
	if got := submit.calls(); !slices.Equal(got, []bool{true}) {
		t.Errorf("submit calls at the wrap-up step = %v, want [true]", got)
	}
	if got := lookup.calls(); len(got) != 0 {
		t.Errorf("lookup ran %d times, want never: the step withheld it", len(got))
	}
	reqs := p.Requests()
	if len(reqs) != 2 || len(reqs[1].Tools) != 0 {
		t.Fatalf("requests = %d, want the step and the forced call at the limit", len(reqs))
	}
	if !slices.Equal(toolNames(reqs[0]), []string{"submit"}) {
		t.Errorf("the resumed step offered %v, want only submit", toolNames(reqs[0]))
	}
	if _, forced := stream.Forced(); !forced {
		t.Error("the run is not forced at the limit")
	}
}

// A sub-agent keeps its own budget and wrap-up note: the parent's wrap-up
// step names the parent's tools and is not inherited.
func TestASubAgentDoesNotInheritTheWrapUpStep(t *testing.T) {
	parent := Config{Name: "lead", Provider: &namedProvider{id: "lead"}, MaxIter: 8, WrapUpLastStep: true, WrapUpTools: []string{"submit"}}
	child := childConfig(t, parent, SubAgentDef{Name: "worker", Description: "w", Provider: &namedProvider{id: "worker"}})
	if child.WrapUpLastStep || child.WrapUpTools != nil {
		t.Fatalf("child wrap-up step = %v %v, want none", child.WrapUpLastStep, child.WrapUpTools)
	}
}

// A handoff member with a larger cap gets its own wrap-up step, with its
// own note, after the entry agent's: the note goes with each step's call.
func TestAHandoffMembersOwnLastStepGetsItsNote(t *testing.T) {
	planner := &agenttest.ScriptedProvider{Responses: [][]types.Delta{
		agenttest.ToolCallResponse("l0", "lookup", map[string]any{"n": 0}),
		agenttest.ToolCallResponse("h1", "handoff_to_worker", map[string]any{}),
	}}
	worker := &agenttest.ScriptedProvider{Responses: [][]types.Delta{
		agenttest.ToolCallResponse("l1", "lookup", map[string]any{"n": 1}),
		agenttest.TextResponse("worker done"),
	}}
	a := must.Get(New(Config{
		Name: "planner", Provider: planner, MaxIter: 2,
		Tools: types.NewToolRegistry(lookupTool()),
	}, WithWrapUpLastStep("handoff_to_worker"), WithHandoffs(HandoffDef{Name: "worker", Provider: worker, MaxIter: 4})))
	stream, _, err := runToEnd(a)
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}
	preqs, wreqs := planner.Requests(), worker.Requests()
	if len(preqs) != 2 || len(wreqs) != 2 {
		t.Fatalf("requests = %d planner, %d worker; want 2 and 2", len(preqs), len(wreqs))
	}
	if !strings.Contains(requestBody(preqs[1]), "This is your last step.") || !slices.Equal(toolNames(preqs[1]), []string{"handoff_to_worker"}) {
		t.Errorf("the planner's wrap-up step offered %v:\n%s", toolNames(preqs[1]), requestBody(preqs[1]))
	}
	if strings.Contains(requestBody(wreqs[0]), "<wrap_up>") {
		t.Error("the worker's first step carried a wrap-up note")
	}
	if body := requestBody(wreqs[1]); strings.Count(body, "This is your last step.") != 1 || !strings.Contains(body, "used 3 of 4 iterations") {
		t.Errorf("the worker's own last step has no note of its own:\n%s", body)
	}
	if _, forced := stream.Forced(); !forced {
		t.Error("the worker's answer at its wrap-up step is not marked")
	}
}
