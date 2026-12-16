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
	var notes int
	for _, d := range deltas {
		if in, ok := d.(types.InjectedDelta); ok && in.Mode == "wrap_up" {
			notes++
		}
	}
	if notes != 1 {
		t.Errorf("wrap_up InjectedDeltas = %d, want 1", notes)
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
	if withWrapUpStep(ctx, false) != ctx {
		t.Error("an unmarked context gained a value")
	}
	marked := withWrapUpStep(ctx, true)
	if !AtWrapUpStep(marked) {
		t.Fatal("the mark is not read back")
	}
	if AtWrapUpStep(withWrapUpStep(marked, false)) {
		t.Error("a sub-agent's turn keeps its parent's mark")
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
