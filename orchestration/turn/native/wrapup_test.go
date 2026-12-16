package native_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/urmzd/humagen-sdk/agent/agenttest"
	sdktypes "github.com/urmzd/humagen-sdk/agent/types"

	"github.com/urmzd/humagen-sdk/orchestration/event"
	"github.com/urmzd/humagen-sdk/orchestration/turn/native"
)

// wrapUpPrompt is the wrap-up instruction these tests set.
const wrapUpPrompt = "This is your last step. If you were asked for a review, call submit_review now."

// submitTool is a submit_review that records, per call, whether the call
// was made at the wrap-up step.
type submitTool struct {
	mu sync.Mutex
	at []bool
}

func (s *submitTool) tool() sdktypes.Tool {
	return &sdktypes.ToolFunc{
		Def: sdktypes.ToolDef{Name: "submit_review", Description: "Submit the review.", Parameters: sdktypes.ParameterSchema{Type: "object"}},
		Fn: func(ctx context.Context, _ map[string]any) (string, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.at = append(s.at, native.AtWrapUpStep(ctx))
			return `{"review_url":"https://example.test/review/1"}`, nil
		},
	}
}

func (s *submitTool) calls() []bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.at)
}

// reviewRunner builds a runner of a revision granted lookup and
// submit_review, on p.
func reviewRunner(t *testing.T, p sdktypes.Provider, submit *submitTool, maxSteps int, failAtLimit bool, opts ...native.Option) *native.Runner {
	t.Helper()
	rev := offlineRevision(1, "You review changes.")
	rev.Spec.Tools = []string{"lookup", "submit_review"}
	rev.Spec.MaxSteps = maxSteps
	rev.Spec.FailAtStepLimit = failAtLimit
	opts = append([]native.Option{
		native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return p, nil }),
		native.WithTools(native.StaticTools(lookupTool("lookup"), submit.tool())),
	}, opts...)
	r, err := native.New(rev, opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func toolNamesOf(c agenttest.ScriptedCall) []string {
	var names []string
	for _, d := range c.Tools {
		names = append(names, d.Name)
	}
	return names
}

// A reviewer that is still reading at its last step is told to wrap up and
// offered only submit_review, so it submits before the limit instead of
// reaching it with every tool withheld. The call knows it was made at the
// wrap-up step, and the forced answer at the limit ends the turn.
func TestWrapUpLetsAReviewerSubmitAtItsLastStep(t *testing.T) {
	t.Parallel()
	submit := &submitTool{}
	p := lookups(2,
		agenttest.ToolCallResponse("s1", "submit_review", map[string]any{"verdict": "comment"}),
		agenttest.TextResponse("I submitted the review. I stopped at my step limit."))
	_, res, err := runSteps(reviewRunner(t, p, submit, 3, false,
		native.WithForceFinal(stopPrompt), native.WithWrapUp(wrapUpPrompt, "submit_review")))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	calls := p.Requests()
	if len(calls) != 4 {
		t.Fatalf("the model was called %d times, want 3 steps and the forced call", len(calls))
	}
	if got := toolNamesOf(calls[1]); !slices.Equal(got, []string{"lookup", "submit_review"}) {
		t.Errorf("step 2 offered %v, want every tool", got)
	}
	last := calls[2]
	if got := toolNamesOf(last); !slices.Equal(got, []string{"submit_review"}) {
		t.Fatalf("the last step offered %v, want only submit_review", got)
	}
	if !messagesContain(last.Messages, wrapUpPrompt) {
		t.Error("the last step did not carry the wrap-up instruction")
	}
	if got := submit.calls(); !slices.Equal(got, []bool{true}) {
		t.Errorf("submit_review calls at the wrap-up step = %v, want [true]", got)
	}
	if !res.Forced || res.Text != "I submitted the review. I stopped at my step limit." {
		t.Errorf("Result = %+v, want the forced answer", res)
	}
}

// With none of the named tools granted, the last step offers no tools and
// the model's answer ends the turn within its limit, marked forced.
func TestWrapUpWithoutItsToolsAsksForAnAnswer(t *testing.T) {
	t.Parallel()
	p := lookups(1, agenttest.TextResponse("I read one file and stopped at my step limit."))
	_, res, err := runSteps(stepRunner(t, p, 2, native.WithForceFinal(stopPrompt), native.WithWrapUp("", "submit_review")))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	calls := p.Requests()
	if len(calls) != 2 {
		t.Fatalf("the model was called %d times, want 2: the step is one of the limit's", len(calls))
	}
	last := calls[1]
	if len(last.Tools) > 0 && (last.Options == nil || last.Options.ToolChoice == nil || last.Options.ToolChoice.Mode != sdktypes.ToolChoiceNone) {
		t.Errorf("the last step could call tools: %v, options %+v", toolNamesOf(last), last.Options)
	}
	if !messagesContain(last.Messages, "Stop starting new work") {
		t.Error("an empty prompt did not send humagen's wrap-up instruction")
	}
	if !res.Forced || !strings.Contains(res.ForcedReason, sdktypes.ErrMaxIterations.Error()) {
		t.Errorf("Result = %+v, want the answer marked forced at the iteration limit", res)
	}
	if res.Text != "I read one file and stopped at my step limit." {
		t.Errorf("Text = %q", res.Text)
	}
}

// Without WithWrapUp the last step offers every tool, as before.
func TestWithoutWrapUpTheLastStepOffersEveryTool(t *testing.T) {
	t.Parallel()
	submit := &submitTool{}
	p := lookups(2, agenttest.TextResponse("forced"))
	_, res, err := runSteps(reviewRunner(t, p, submit, 2, false, native.WithForceFinal(stopPrompt)))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	calls := p.Requests()
	if len(calls) != 3 {
		t.Fatalf("the model was called %d times, want 2 steps and the forced call", len(calls))
	}
	if got := toolNamesOf(calls[1]); !slices.Equal(got, []string{"lookup", "submit_review"}) || messagesContain(calls[1].Messages, "wrap_up") {
		t.Errorf("the last step offered %v, or carried a wrap-up note", got)
	}
	if !res.Forced {
		t.Error("Result.Forced is false, want the forced answer")
	}
}

// A spec that fails at its step limit gets no wrap-up step: it is never
// asked for an answer it was not to give unfinished.
func TestASpecThatFailsAtItsStepLimitGetsNoWrapUp(t *testing.T) {
	t.Parallel()
	submit := &submitTool{}
	p := lookups(2, agenttest.TextResponse("must not be asked"))
	_, res, err := runSteps(reviewRunner(t, p, submit, 2, true,
		native.WithForceFinal(stopPrompt), native.WithWrapUp(wrapUpPrompt, "submit_review")))
	if !errors.Is(err, sdktypes.ErrMaxIterations) {
		t.Fatalf("err = %v, want ErrMaxIterations", err)
	}
	calls := p.Requests()
	if len(calls) != 2 {
		t.Fatalf("the model was called %d times, want 2", len(calls))
	}
	if got := toolNamesOf(calls[1]); !slices.Equal(got, []string{"lookup", "submit_review"}) || messagesContain(calls[1].Messages, wrapUpPrompt) {
		t.Errorf("the last step offered %v, or carried the wrap-up instruction", got)
	}
	if res.Forced {
		t.Error("Result.Forced is set for a turn that failed")
	}
}

// wrapUpParkFixture is a reviewer that may park, at a step limit of 2
// unless maxSteps says otherwise, with
// lookup, deploy, ask_person and submit_review, over one scripted model
// shared by every turn built from it. Its wrap-up step offers submit_review.
type wrapUpParkFixture struct {
	model  *agenttest.ScriptedProvider
	lookup *agenttest.MockTool
	deploy *agenttest.MockTool
	submit *submitTool
	runner *native.Runner
}

func newWrapUpParkFixture(t *testing.T, approvals []string, script ...[]sdktypes.Delta) *wrapUpParkFixture {
	t.Helper()
	return newWrapUpParkFixtureAt(t, 2, approvals, script...)
}

func newWrapUpParkFixtureAt(t *testing.T, maxSteps int, approvals []string, script ...[]sdktypes.Delta) *wrapUpParkFixture {
	t.Helper()
	f := &wrapUpParkFixture{
		model:  &agenttest.ScriptedProvider{Responses: script},
		lookup: &agenttest.MockTool{Def: sdktypes.ToolDef{Name: "lookup"}, Result: "found"},
		deploy: &agenttest.MockTool{Def: sdktypes.ToolDef{Name: "deploy"}, Result: "deployed"},
		submit: &submitTool{},
	}
	rev := offlineRevision(1, "You review changes.")
	rev.Spec.Tools = []string{"lookup", "deploy", "submit_review", native.AskPersonToolName}
	rev.Spec.Approvals = approvals
	rev.Spec.MaxSteps = maxSteps
	r, err := native.New(rev,
		native.WithTools(native.StaticTools(f.lookup, f.deploy, f.submit.tool())),
		native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return f.model, nil }),
		native.WithForceFinal(stopPrompt), native.WithWrapUp(wrapUpPrompt, "submit_review"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	f.runner = r
	return f
}

func (f *wrapUpParkFixture) run(t *testing.T, tn native.Turn) native.Result {
	t.Helper()
	res, err := f.runner.Run(context.Background(), tn, func(context.Context, event.Body) error { return nil })
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return res
}

// approve answers every wait of a parked turn with an approval.
func approve(p *native.Parked) *native.Parked {
	resume := *p
	resume.Answers = map[string]event.Answer{}
	for _, w := range p.Waits() {
		resume.Answers[w.CallID] = event.Answer{QuestionID: w.Question.ID, Decision: event.DecisionApprove, By: "ana"}
	}
	return &resume
}

// A batch asked at the wrap-up step that parks, on an approval of a gated
// submit_review, records the step. The continuation runs the batch at that
// step again: submit_review runs knowing it, the withheld lookup never
// runs, and the turn ends at its limit.
func TestAWrapUpBatchThatParksOnAnApprovalContinuesAtTheStep(t *testing.T) {
	t.Parallel()
	f := newWrapUpParkFixture(t, []string{"submit_review"},
		toolCalls(sdktypes.ToolCallPart{ID: "l0", Name: "lookup", Arguments: map[string]any{}}),
		toolCalls(
			sdktypes.ToolCallPart{ID: "s1", Name: "submit_review", Arguments: map[string]any{}},
			sdktypes.ToolCallPart{ID: "l1", Name: "lookup", Arguments: map[string]any{}},
		),
		agenttest.TextResponse("I submitted the review at my step limit."))

	res := f.run(t, native.Turn{Text: "review", Park: true, Accounting: "r/a1"})
	if res.Parked == nil {
		t.Fatalf("the turn did not park: %+v", res)
	}
	if w := res.Parked.Waits(); len(w) != 1 || w[0].CallID != "s1" {
		t.Fatalf("the turn waits on %+v, want the approval of submit_review alone", w)
	}
	if res.Parked.WrapUp == nil || !slices.Equal(res.Parked.WrapUp.Tools, []string{"submit_review"}) {
		t.Errorf("Parked.WrapUp = %+v, want the step's tools", res.Parked.WrapUp)
	}

	res = f.run(t, native.Turn{Text: "review", Park: true, Accounting: "r/a2", Resume: approve(res.Parked)})
	if res.Parked != nil {
		t.Fatalf("the continuation parked again on %+v", res.Parked.Question)
	}
	if got := f.submit.calls(); !slices.Equal(got, []bool{true}) {
		t.Errorf("submit_review calls at the wrap-up step = %v, want [true]", got)
	}
	if n := f.lookup.CallCount(); n != 1 {
		t.Errorf("lookup ran %d times, want once: the wrap-up step withheld the second call", n)
	}
	if !res.Forced || res.Text != "I submitted the review at my step limit." {
		t.Errorf("Result = %+v, want the forced answer at the limit", res)
	}
}

// A call at the wrap-up step to a tool the step withholds puts no question
// to a person, gated or ask_person, and never runs: the turn goes on to its
// limit instead of parking on it.
func TestAWithheldCallAtTheWrapUpStepIsNeverAsked(t *testing.T) {
	t.Parallel()
	for name, call := range map[string]sdktypes.ToolCallPart{
		"a gated tool": {ID: "d1", Name: "deploy", Arguments: map[string]any{}},
		"ask_person":   {ID: "q1", Name: native.AskPersonToolName, Arguments: map[string]any{"question": "Ship it?"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newWrapUpParkFixture(t, []string{"deploy"},
				toolCalls(sdktypes.ToolCallPart{ID: "l0", Name: "lookup", Arguments: map[string]any{}}),
				toolCalls(call),
				agenttest.TextResponse("I stopped at my step limit."))
			res := f.run(t, native.Turn{Text: "review", Park: true, Accounting: "r/a1"})
			if res.Parked != nil {
				t.Fatalf("the turn parked on %+v, a call the wrap-up step withholds", res.Parked.Question)
			}
			if n := f.deploy.CallCount(); n != 0 {
				t.Errorf("deploy ran %d times", n)
			}
			if !res.Forced {
				t.Errorf("Result = %+v, want the forced answer at the limit", res)
			}
		})
	}
}

// A host's hold that parks the wrap-up step's batch records the step too:
// once the hold is approved, the batch runs at the step, and the withheld
// lookup never runs.
func TestAHoldAtTheWrapUpStepContinuesAtTheStep(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	batches := 0
	holds := func(context.Context) []native.Hold {
		mu.Lock()
		defer mu.Unlock()
		batches++
		if batches < 2 {
			return nil
		}
		return []native.Hold{{ID: "h1", Topic: "budget", Prompt: "Grant more?"}}
	}
	f := newWrapUpParkFixture(t, nil,
		toolCalls(sdktypes.ToolCallPart{ID: "l0", Name: "lookup", Arguments: map[string]any{}}),
		toolCalls(
			sdktypes.ToolCallPart{ID: "s1", Name: "submit_review", Arguments: map[string]any{}},
			sdktypes.ToolCallPart{ID: "l1", Name: "lookup", Arguments: map[string]any{}},
		),
		agenttest.TextResponse("I submitted the review at my step limit."))

	res := f.run(t, native.Turn{Text: "review", Park: true, Holds: holds, Accounting: "r/a1"})
	if res.Parked == nil || res.Parked.Question.Kind != event.QuestionHold {
		t.Fatalf("Result = %+v, want parked on the hold", res)
	}
	if res.Parked.WrapUp == nil {
		t.Error("the held wrap-up batch does not record the step")
	}
	res = f.run(t, native.Turn{Text: "review", Park: true, Holds: holds, Accounting: "r/a2", Resume: approve(res.Parked)})
	if res.Parked != nil {
		t.Fatalf("the continuation parked again on %+v", res.Parked.Question)
	}
	if got := f.submit.calls(); !slices.Equal(got, []bool{true}) {
		t.Errorf("submit_review calls at the wrap-up step = %v, want [true]", got)
	}
	if n := f.lookup.CallCount(); n != 1 {
		t.Errorf("lookup ran %d times, want once", n)
	}
	if !res.Forced {
		t.Errorf("Result = %+v, want the forced answer at the limit", res)
	}
}

// A host's hold does not park a wrap-up batch of only withheld calls:
// nothing in it would run, so the turn goes on to its forced answer at the
// limit instead of asking a person, whose denial would stop the run.
func TestAHoldDoesNotParkAWrapUpBatchOfWithheldCalls(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	batches := 0
	holds := func(context.Context) []native.Hold {
		mu.Lock()
		defer mu.Unlock()
		batches++
		if batches < 2 {
			return nil
		}
		return []native.Hold{{ID: "h1", Topic: "budget", Prompt: "Grant more?"}}
	}
	f := newWrapUpParkFixture(t, nil,
		toolCalls(sdktypes.ToolCallPart{ID: "l0", Name: "lookup", Arguments: map[string]any{}}),
		toolCalls(sdktypes.ToolCallPart{ID: "l1", Name: "lookup", Arguments: map[string]any{}}),
		agenttest.TextResponse("I stopped at my step limit."))
	res := f.run(t, native.Turn{Text: "review", Park: true, Holds: holds, Accounting: "r/a1"})
	if res.Parked != nil {
		t.Fatalf("the turn parked on %+v, a hold over a batch where nothing would run", res.Parked.Question)
	}
	if n := f.lookup.CallCount(); n != 1 {
		t.Errorf("lookup ran %d times, want once: the wrap-up step withheld the second call", n)
	}
	if !res.Forced || res.Text != "I stopped at my step limit." {
		t.Errorf("Result = %+v, want the forced answer at the limit", res)
	}
}

// A batch parked at any other step records no wrap-up step, and its
// continuation runs with every tool, as before.
func TestABatchParkedBeforeTheWrapUpStepRecordsNone(t *testing.T) {
	t.Parallel()
	f := newWrapUpParkFixtureAt(t, 3, []string{"deploy"},
		toolCalls(
			sdktypes.ToolCallPart{ID: "d1", Name: "deploy", Arguments: map[string]any{}},
			sdktypes.ToolCallPart{ID: "l0", Name: "lookup", Arguments: map[string]any{}},
		),
		agenttest.TextResponse("Deployed."))
	res := f.run(t, native.Turn{Text: "review", Park: true, Accounting: "r/a1"})
	if res.Parked == nil || res.Parked.WrapUp != nil {
		t.Fatalf("Parked = %+v, want a park with no wrap-up step", res.Parked)
	}
	res = f.run(t, native.Turn{Text: "review", Park: true, Accounting: "r/a2", Resume: approve(res.Parked)})
	if res.Parked != nil || res.Forced || f.deploy.CallCount() != 1 || f.lookup.CallCount() != 1 {
		t.Fatalf("Result = %+v with deploy %d, lookup %d; want both run once and a clean answer", res, f.deploy.CallCount(), f.lookup.CallCount())
	}
}
