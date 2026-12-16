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
