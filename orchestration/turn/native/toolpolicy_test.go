package native_test

import (
	"context"
	"errors"
	"slices"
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
	if len(calls) != 2 || messagesContain(calls[1].Messages, "notes") {
		t.Errorf("the model was called %d times, or the failed call named a hidden tool", len(calls))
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
	res = runTurn(t, f.runner(t), native.Turn{Text: "ship it", Park: true, Accounting: "r/a2", Resume: approve(res.Parked)})
	if res.Parked != nil || f.deploy.CallCount() != 1 || res.Text != "Deployed." {
		t.Fatalf("Result = %+v with deploy run %d times; want the approved call run once and the answer", res, f.deploy.CallCount())
	}
	calls := f.model.Requests()
	if got := toolNamesOf(calls[len(calls)-1]); !slices.Contains(got, "deploy") {
		t.Errorf("the continuation offered %v, want the parked batch's deploy", got)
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
