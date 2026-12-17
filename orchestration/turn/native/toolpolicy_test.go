package native_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/urmzd/humagen-sdk/agent/agenttest"
	"github.com/urmzd/humagen-sdk/agent/selector"
	sdktypes "github.com/urmzd/humagen-sdk/agent/types"

	"github.com/urmzd/humagen-sdk/orchestration/event"
	"github.com/urmzd/humagen-sdk/orchestration/turn/native"
)

// policyFixture is an agent granted lookup, deploy and notes that sends the
// model lookup and tool_search alone until it finds more (DeferredTools),
// over one scripted model every runner built from it shares.
type policyFixture struct {
	model  *agenttest.ScriptedProvider
	lookup *agenttest.MockTool
	deploy *agenttest.MockTool
	notes  *agenttest.MockTool
	rev    native.Revision
}

func newPolicyFixture(approvals []string, script ...[]sdktypes.Delta) *policyFixture {
	f := &policyFixture{
		model:  &agenttest.ScriptedProvider{Responses: script},
		lookup: &agenttest.MockTool{Def: sdktypes.ToolDef{Name: "lookup", Description: "Look a record up."}, Result: "found"},
		deploy: &agenttest.MockTool{Def: sdktypes.ToolDef{Name: "deploy", Description: "Deploy the service to production."}, Result: "deployed"},
		notes:  &agenttest.MockTool{Def: sdktypes.ToolDef{Name: "notes", Description: "Write meeting notes."}, Result: "noted"},
	}
	f.rev = offlineRevision(1, "You run releases.")
	f.rev.Spec.Tools = []string{"lookup", "deploy", "notes"}
	f.rev.Spec.Approvals = approvals
	return f
}

// runner builds a runner of the fixture's revision with a policy of its
// own, as orchestration/runtime builds one per turn.
func (f *policyFixture) runner(t *testing.T, opts ...native.Option) *native.Runner {
	t.Helper()
	deferred := selector.NewDeferredTools("lookup")
	opts = append([]native.Option{
		native.WithTools(native.StaticTools(f.lookup, f.deploy, f.notes)),
		native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return f.model, nil }),
		native.WithToolPolicy(deferred, deferred.Tool()),
	}, opts...)
	r, err := native.New(f.rev, opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func runTurn(t *testing.T, r *native.Runner, tn native.Turn) native.Result {
	t.Helper()
	res, err := r.Run(context.Background(), tn, func(context.Context, event.Body) error { return nil })
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return res
}

// A turn under a tool policy sends the model only what the policy selects:
// the pinned tool and the search tool, then, once the search found it, the
// tool the model asked for, which it can then call.
func TestAToolPolicyOffersWhatTheModelFinds(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(nil,
		agenttest.ToolCallResponse("s1", selector.ToolSearchName, map[string]any{"query": "deploy production"}),
		agenttest.ToolCallResponse("d1", "deploy", map[string]any{}),
		agenttest.TextResponse("Deployed."))
	res := runTurn(t, f.runner(t), native.Turn{Text: "ship it"})
	calls := f.model.Requests()
	if len(calls) != 3 {
		t.Fatalf("the model was called %d times, want 3", len(calls))
	}
	if got := toolNamesOf(calls[0]); !slices.Equal(got, []string{"lookup", selector.ToolSearchName}) {
		t.Errorf("the first step offered %v, want the pinned tool and the search", got)
	}
	if got := toolNamesOf(calls[1]); !slices.Equal(got, []string{"deploy", "lookup", selector.ToolSearchName}) {
		t.Errorf("after the search the step offered %v, want deploy too", got)
	}
	if !messagesContain(calls[1].Messages, "Deploy the service to production.") || messagesContain(calls[1].Messages, "Write meeting notes.") {
		t.Error("the search did not answer with deploy's definition alone")
	}
	if f.deploy.CallCount() != 1 || res.Text != "Deployed." {
		t.Errorf("deploy ran %d times and the turn answered %q", f.deploy.CallCount(), res.Text)
	}
}

// A call to a tool the policy did not offer fails, names no hidden tool,
// and puts no question to a person even when the tool needs approval: it
// would never run.
func TestACallToAToolThePolicyHidesFailsAndAsksNoOne(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture([]string{"deploy"},
		agenttest.ToolCallResponse("d1", "deploy", map[string]any{}),
		agenttest.TextResponse("I could not deploy."))
	res := runTurn(t, f.runner(t), native.Turn{Text: "ship it", Park: true, Accounting: "r/a1"})
	if res.Parked != nil {
		t.Fatalf("the turn parked on %+v, a call to a tool it was not offered", res.Parked.Question)
	}
	if f.deploy.CallCount() != 0 {
		t.Errorf("deploy ran %d times", f.deploy.CallCount())
	}
	calls := f.model.Requests()
	if len(calls) != 2 {
		t.Fatalf("the model was called %d times, want 2", len(calls))
	}
	if !messagesContain(calls[1].Messages, "tool not found: deploy") {
		t.Errorf("the call did not fail with tool not found:\n%s", renderMessages(calls[1].Messages))
	}
	if messagesContain(calls[1].Messages, "notes") {
		t.Error("the failed call named a hidden tool")
	}
}

// A discovered tool that needs approval parks the turn. The continuation
// runs in a runner whose policy knows nothing of the search, as the next
// turn's runner does, and still offers and runs the approved call.
func TestAContinuationRunsTheApprovedCallOfADiscoveredTool(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture([]string{"deploy"},
		agenttest.ToolCallResponse("s1", selector.ToolSearchName, map[string]any{"query": "deploy"}),
		agenttest.ToolCallResponse("d1", "deploy", map[string]any{}),
		agenttest.TextResponse("Deployed."))
	res := runTurn(t, f.runner(t), native.Turn{Text: "ship it", Park: true, Accounting: "r/a1"})
	if res.Parked == nil {
		t.Fatalf("the turn did not park on the approval: %+v", res)
	}
	if w := res.Parked.Waits(); len(w) != 1 || w[0].CallID != "d1" {
		t.Fatalf("the turn waits on %+v, want deploy's approval", w)
	}
	if got := res.Parked.Offered; !slices.Equal(got, []string{"deploy", "lookup", selector.ToolSearchName}) {
		t.Errorf("Parked.Offered = %v, want what the parked call offered", got)
	}
	res = runTurn(t, f.runner(t), native.Turn{Text: "ship it", Park: true, Accounting: "r/a2", Resume: approve(res.Parked)})
	if res.Parked != nil || f.deploy.CallCount() != 1 || res.Text != "Deployed." {
		t.Fatalf("Result = %+v with deploy run %d times; want the approved call run once and the answer", res, f.deploy.CallCount())
	}
	calls := f.model.Requests()
	if got := toolNamesOf(calls[len(calls)-1]); !slices.Contains(got, "deploy") {
		t.Errorf("the continuation offered %v, want the parked batch's deploy", got)
	}
}

// A discovered tool that needs approval parks the turn. The continuation
// runs in a runner whose policy knows nothing of the search, as the next
// turn's runner does, and still runs the approved call. Later live requests
// use the new policy rather than keeping the recorded discovery.
func TestABoundedContinuationRunsOnlyTheParkedApprovedCall(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture([]string{"deploy"},
		agenttest.ToolCallResponse("s1", selector.ToolSearchName, map[string]any{"query": "deploy"}),
		agenttest.ToolCallResponse("d1", "deploy", map[string]any{}),
		agenttest.ToolCallResponse("d2", "deploy", map[string]any{}),
		agenttest.TextResponse("Deployed."))
	runner := func() *native.Runner {
		d := selector.NewDeferredTools("lookup")
		d.WindowFits = func(defs []sdktypes.ToolDef) bool { return len(defs) <= 3 }
		return f.runner(t, native.WithToolPolicy(d, d.Tool()))
	}
	res := runTurn(t, runner(), native.Turn{Text: "ship it", Park: true, Accounting: "r/a1"})
	if res.Parked == nil {
		t.Fatalf("the turn did not park on the approval: %+v", res)
	}
	if w := res.Parked.Waits(); len(w) != 1 || w[0].CallID != "d1" {
		t.Fatalf("the turn waits on %+v, want deploy's approval", w)
	}
	if got := res.Parked.Offered; !slices.Equal(got, []string{"deploy", "lookup", selector.ToolSearchName}) {
		t.Errorf("Parked.Offered = %v, want what the parked call offered", got)
	}
	res = runTurn(t, runner(), native.Turn{Text: "ship it", Park: true, Accounting: "r/a2", Resume: approve(res.Parked)})
	if res.Parked != nil || f.deploy.CallCount() != 1 || res.Text != "Deployed." {
		t.Fatalf("Result = %+v with deploy run %d times; want the approved call run once and the answer", res, f.deploy.CallCount())
	}
	calls := f.model.Requests()
	if len(calls) != 4 {
		t.Fatalf("the model was called %d times, want two calls before parking and two after replay", len(calls))
	}
	for i := 2; i < len(calls); i++ {
		if got := toolNamesOf(calls[i]); !slices.Equal(got, []string{"lookup", selector.ToolSearchName}) {
			t.Errorf("live continuation step %d offered %v, want only the new policy's tools", i+1, got)
		}
	}
	if got := resultOf(calls[2].Messages, "d1"); !strings.Contains(got, "deployed") {
		t.Errorf("the replayed approved call answered %q, want deployed", got)
	}
	if got := resultOf(calls[3].Messages, "d2"); !strings.Contains(got, "tool not found: deploy") {
		t.Errorf("the new call to the undiscovered tool answered %q, want tool not found", got)
	}
}

// A policy's tool is not a grant: it cannot take a granted tool's name, and
// ResolveTools does not list it.
func TestAPolicyToolIsNotAGrant(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(nil)
	clash := &agenttest.MockTool{Def: sdktypes.ToolDef{Name: "lookup"}}
	if _, err := native.New(f.rev,
		native.WithTools(native.StaticTools(f.lookup, f.deploy, f.notes)),
		native.WithToolPolicy(selector.NewDeferredTools(), clash)); !errors.Is(err, native.ErrInvalid) {
		t.Errorf("New with a policy tool named like a grant: err = %v, want ErrInvalid", err)
	}
	deferred := selector.NewDeferredTools("lookup")
	granted, err := native.ResolveTools(f.rev,
		native.WithTools(native.StaticTools(f.lookup, f.deploy, f.notes)),
		native.WithToolPolicy(deferred, deferred.Tool()))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, d := range granted.Tools {
		names = append(names, d.Name)
	}
	if !slices.Equal(names, []string{"deploy", "lookup", "notes"}) {
		t.Errorf("ResolveTools listed %v, want the grants alone", names)
	}
}

// Without a policy, and with a nil one, every step offers every tool.
func TestWithoutAToolPolicyEveryToolIsOffered(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]native.Option{
		"no policy":  nil,
		"nil policy": {native.WithToolPolicy(nil)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newPolicyFixture(nil, agenttest.TextResponse("Hello."))
			opts = append([]native.Option{
				native.WithTools(native.StaticTools(f.lookup, f.deploy, f.notes)),
				native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return f.model, nil }),
			}, opts...)
			r, err := native.New(f.rev, opts...)
			if err != nil {
				t.Fatal(err)
			}
			runTurn(t, r, native.Turn{Text: "hi"})
			if got := toolNamesOf(f.model.Requests()[0]); !slices.Equal(got, []string{"deploy", "lookup", "notes"}) {
				t.Errorf("the step offered %v, want every granted tool", got)
			}
		})
	}
}

// resultOf is the tool result for call in msgs, as JSON.
func resultOf(msgs []sdktypes.Message, call string) string {
	for _, m := range msgs {
		var parts []sdktypes.Part
		switch v := m.(type) {
		case sdktypes.SystemMessage:
			for _, p := range v.Parts {
				parts = append(parts, p)
			}
		case sdktypes.UserMessage:
			for _, p := range v.Parts {
				parts = append(parts, p)
			}
		}
		for _, p := range parts {
			if r, ok := p.(sdktypes.ToolResultPart); ok && r.CallID == call {
				out, _ := json.Marshal(r)
				return string(out)
			}
		}
	}
	return ""
}

// A parked batch's call to a tool the policy hid is not offered by the
// continuation either, whether the tool needs approval or not: it fails
// with tool not found, never runs, and no person is asked about it. The
// offered call beside it runs once approved.
func TestAParkedBatchsHiddenCallsStayHiddenOnTheContinuation(t *testing.T) {
	t.Parallel()
	for name, approvals := range map[string][]string{
		"an ungated hidden call": {"lookup"},
		"a gated hidden call":    {"lookup", "notes"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newPolicyFixture(approvals,
				toolCalls(
					sdktypes.ToolCallPart{ID: "l1", Name: "lookup", Arguments: map[string]any{}},
					sdktypes.ToolCallPart{ID: "n1", Name: "notes", Arguments: map[string]any{}},
				),
				agenttest.TextResponse("Done."))
			res := runTurn(t, f.runner(t), native.Turn{Text: "go", Park: true, Accounting: "r/a1"})
			if res.Parked == nil {
				t.Fatalf("the turn did not park on lookup's approval: %+v", res)
			}
			if w := res.Parked.Waits(); len(w) != 1 || w[0].CallID != "l1" {
				t.Fatalf("the turn waits on %+v, want lookup's approval alone", w)
			}
			if got := res.Parked.Offered; !slices.Equal(got, []string{"lookup", selector.ToolSearchName}) {
				t.Errorf("Parked.Offered = %v, want lookup and tool_search", got)
			}
			res = runTurn(t, f.runner(t), native.Turn{Text: "go", Park: true, Accounting: "r/a2", Resume: approve(res.Parked)})
			if res.Parked != nil {
				t.Fatalf("the continuation parked on %+v, a call that was never offered", res.Parked.Waits())
			}
			if f.lookup.CallCount() != 1 || f.notes.CallCount() != 0 {
				t.Errorf("lookup ran %d times and notes %d, want 1 and 0", f.lookup.CallCount(), f.notes.CallCount())
			}
			calls := f.model.Requests()
			last := calls[len(calls)-1]
			if got := toolNamesOf(last); slices.Contains(got, "notes") {
				t.Errorf("the continuation offered %v, with the hidden notes", got)
			}
			if got := resultOf(last.Messages, "n1"); !strings.Contains(got, "tool not found: notes") {
				t.Errorf("the hidden call answered %q, want tool not found", got)
			}
		})
	}
}

// A host's hold does not wait on a batch none of whose calls was offered:
// the calls fail with tool not found and nobody is asked. A batch with an
// offered call is held, and once the hold is approved only that call runs.
func TestAHoldWaitsOnlyOnOfferedCalls(t *testing.T) {
	t.Parallel()
	holds := func(context.Context) []native.Hold {
		return []native.Hold{{ID: "h1", Topic: "budget", Prompt: "Grant more?"}}
	}
	hidden := newPolicyFixture(nil,
		toolCalls(
			sdktypes.ToolCallPart{ID: "n1", Name: "notes", Arguments: map[string]any{}},
			sdktypes.ToolCallPart{ID: "d1", Name: "deploy", Arguments: map[string]any{}},
		),
		agenttest.TextResponse("Neither tool is mine."))
	res := runTurn(t, hidden.runner(t), native.Turn{Text: "go", Park: true, Holds: holds, Accounting: "r/a1"})
	if res.Parked != nil {
		t.Fatalf("the turn parked on %+v over calls that were never offered", res.Parked.Question)
	}
	if hidden.notes.CallCount() != 0 || hidden.deploy.CallCount() != 0 {
		t.Errorf("notes ran %d times and deploy %d", hidden.notes.CallCount(), hidden.deploy.CallCount())
	}
	calls := hidden.model.Requests()
	if got := resultOf(calls[len(calls)-1].Messages, "d1"); !strings.Contains(got, "tool not found: deploy") {
		t.Errorf("the hidden call answered %q, want tool not found", got)
	}

	mixed := newPolicyFixture(nil,
		toolCalls(
			sdktypes.ToolCallPart{ID: "l1", Name: "lookup", Arguments: map[string]any{}},
			sdktypes.ToolCallPart{ID: "n1", Name: "notes", Arguments: map[string]any{}},
		),
		agenttest.TextResponse("Done."))
	res = runTurn(t, mixed.runner(t), native.Turn{Text: "go", Park: true, Holds: holds, Accounting: "r/a1"})
	if res.Parked == nil || res.Parked.Question.Kind != event.QuestionHold {
		t.Fatalf("Result = %+v, want parked on the hold", res)
	}
	res = runTurn(t, mixed.runner(t), native.Turn{Text: "go", Park: true, Accounting: "r/a2", Resume: approve(res.Parked)})
	if res.Parked != nil || mixed.lookup.CallCount() != 1 || mixed.notes.CallCount() != 0 {
		t.Fatalf("Result = %+v with lookup run %d times and notes %d, want 1 and 0", res, mixed.lookup.CallCount(), mixed.notes.CallCount())
	}
}

// The wrap-up step offers the named tools the policy selected: a pinned
// one, and not a found tool it does not name nor a named tool the policy
// hid.
func TestTheWrapUpStepOffersTheNamedToolsThePolicySelected(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture(nil,
		agenttest.ToolCallResponse("s1", selector.ToolSearchName, map[string]any{"query": "deploy production"}),
		agenttest.ToolCallResponse("l1", "lookup", map[string]any{}),
		agenttest.TextResponse("I looked it up at my step limit."))
	f.rev.Spec.MaxSteps = 2
	res := runTurn(t, f.runner(t, native.WithForceFinal(stopPrompt), native.WithWrapUp(wrapUpPrompt, "lookup", "notes")), native.Turn{Text: "ship it"})
	calls := f.model.Requests()
	if len(calls) != 3 {
		t.Fatalf("the model was called %d times, want 2 steps and the forced answer", len(calls))
	}
	if got := toolNamesOf(calls[1]); !slices.Equal(got, []string{"lookup"}) {
		t.Errorf("the wrap-up step offered %v, want the pinned lookup alone", got)
	}
	if f.lookup.CallCount() != 1 || !res.Forced {
		t.Errorf("lookup ran %d times and Result = %+v, want it run at the step and the answer forced", f.lookup.CallCount(), res)
	}
}

// A turn under a tool policy records what its parked call offered even
// when that was every tool it had. A tool granted between the park and the
// continuation was not offered then, so the parked batch's call to it is
// not offered on the continuation either: it fails with tool not found and
// never runs.
func TestAToolGrantedAfterTheParkIsNotOfferedToItsBatch(t *testing.T) {
	t.Parallel()
	f := newPolicyFixture([]string{"lookup"},
		toolCalls(
			sdktypes.ToolCallPart{ID: "l1", Name: "lookup", Arguments: map[string]any{}},
			sdktypes.ToolCallPart{ID: "d1", Name: "deploy", Arguments: map[string]any{}},
		),
		agenttest.TextResponse("Done."))
	build := func(tools ...string) *native.Runner {
		rev := f.rev
		rev.Spec.Tools = tools
		// Every tool granted at the park is pinned. The continuation
		// also grants and pins deploy: it may be offered to a later live
		// request, but must not become executable in the replayed batch.
		deferred := selector.NewDeferredTools("lookup", "notes", "deploy")
		r, err := native.New(rev,
			native.WithTools(native.StaticTools(f.lookup, f.deploy, f.notes)),
			native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return f.model, nil }),
			native.WithToolPolicy(deferred, deferred.Tool()))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	res := runTurn(t, build("lookup", "notes"), native.Turn{Text: "go", Park: true, Accounting: "r/a1"})
	if res.Parked == nil {
		t.Fatalf("the turn did not park on lookup's approval: %+v", res)
	}
	if got := res.Parked.Offered; !slices.Equal(got, []string{"lookup", "notes", selector.ToolSearchName}) {
		t.Errorf("Parked.Offered = %v, want every tool the parked call offered", got)
	}
	res = runTurn(t, build("lookup", "notes", "deploy"), native.Turn{Text: "go", Park: true, Accounting: "r/a2", Resume: approve(res.Parked)})
	if res.Parked != nil || f.lookup.CallCount() != 1 || f.deploy.CallCount() != 0 {
		t.Fatalf("Result = %+v with lookup run %d times and deploy %d, want 1 and 0", res, f.lookup.CallCount(), f.deploy.CallCount())
	}
	calls := f.model.Requests()
	if got := resultOf(calls[len(calls)-1].Messages, "d1"); !strings.Contains(got, "tool not found: deploy") {
		t.Errorf("the call to the newly granted tool answered %q, want tool not found", got)
	}
}
