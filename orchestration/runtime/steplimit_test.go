package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/urmzd/humagen-sdk/agent/agenttest"
	sdktypes "github.com/urmzd/humagen-sdk/agent/types"
	"github.com/urmzd/humagen-sdk/orchestration/event"
	"github.com/urmzd/humagen-sdk/orchestration/runtime"
	"github.com/urmzd/humagen-sdk/orchestration/turn"
	"github.com/urmzd/humagen-sdk/orchestration/turn/native"
	"github.com/urmzd/humagen-sdk/sandbox/controlplane"
	"github.com/urmzd/humagen-sdk/sandbox/metrics"
	"github.com/urmzd/humagen-sdk/sandbox/node/inproc"
	"github.com/urmzd/humagen-sdk/sandbox/tool"
	"github.com/urmzd/humagen-sdk/sandbox/workspace"
)

const limitPrompt = "You reached your step limit. Say so, then answer from what you have."

// stopsWhenTold asks for a tool on every call, with new arguments each
// time, until a call carries limitPrompt; that one it answers.
type stopsWhenTold struct{ calls atomic.Int64 }

func (m *stopsWhenTold) Stream(_ context.Context, req sdktypes.Request) (<-chan sdktypes.Delta, error) {
	n := m.calls.Add(1)
	deltas := agenttest.ToolCallResponse(fmt.Sprintf("c%d", n), "lookup", map[string]any{"n": n})
	if last := req.Messages.All()[len(req.Messages.All())-1]; strings.Contains(sdktypes.TextOf(last), limitPrompt) {
		deltas = agenttest.TextResponse("I stopped at my step limit.")
	}
	ch := make(chan sdktypes.Delta, len(deltas))
	for _, d := range deltas {
		ch <- d
	}
	close(ch)
	return ch, nil
}

// A run whose agent reached its step limit completes with the forced
// answer, and run.completed.v1 says it was forced and by which limit.
func TestAForcedAnswerCompletesTheRunAndSaysSo(t *testing.T) {
	t.Parallel()

	ws, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	model := &stopsWhenTold{}
	tools := tool.NewRegistry()
	plane := controlplane.NewMemory(inproc.NewFactory(tools, ws), metrics.Nop())
	s, err := runtime.NewSandbox(plane, tools, newSpecs(), runtime.WithAgentOptions(
		native.WithMaxIter(1),
		native.WithForceFinal(limitPrompt),
		native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return model, nil })))
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, newExecutor(""), runtime.WithRuntime(s))
	h.specs.revise("docs-bot", "v1")
	h.work(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	acc, err := accept(ctx, h.rt, tag("docs-bot", "Ev-step-limit", "hello"))
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if _, err := h.rt.Result(ctx, acc.RunID); err != nil {
		t.Fatalf("Result: %v", err)
	}
	completed := h.bus.ofKind(event.TypeCompleted)
	if len(completed) != 1 {
		t.Fatalf("got %d completed events, want 1", len(completed))
	}
	body, err := decode[event.Completed](completed[0])
	if err != nil {
		t.Fatalf("decode completed event: %v", err)
	}
	if body.Text != "I stopped at my step limit." {
		t.Errorf("Text = %q", body.Text)
	}
	if !body.Forced {
		t.Error("the completed event is not marked forced")
	}
	if !strings.Contains(body.ForcedReason, sdktypes.ErrMaxIterations.Error()) {
		t.Errorf("ForcedReason = %q, want it to name the iteration limit", body.ForcedReason)
	}
	if n := model.calls.Load(); n != 2 {
		t.Errorf("the model was called %d times, want one step and the forced call", n)
	}
}

// A host that wraps the sandbox in a turn.Runtime of its own reads the
// turn's result from Sandbox.Turn: a forced answer is marked there too, so
// the host can act on a turn that stopped at its step limit.
func TestASandboxedTurnsResultSaysItWasForced(t *testing.T) {
	t.Parallel()

	ws, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	model := &stopsWhenTold{}
	tools := tool.NewRegistry()
	plane := controlplane.NewMemory(inproc.NewFactory(tools, ws), metrics.Nop())
	s, err := runtime.NewSandbox(plane, tools, newSpecs(), runtime.WithAgentOptions(
		native.WithMaxIter(1),
		native.WithForceFinal(limitPrompt),
		native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return model, nil })))
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var results []turn.Result
	host := turn.Func(func(ctx context.Context, def turn.Pinned, in turn.Input, emit func(context.Context, event.Body) error) (turn.Result, error) {
		res, err := s.Turn(ctx, def, in, emit)
		mu.Lock()
		results = append(results, res)
		mu.Unlock()
		return res, err
	})
	h := newHarness(t, newExecutor(""), runtime.WithRuntime(host))
	h.specs.revise("docs-bot", "v1")
	h.work(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	acc, err := accept(ctx, h.rt, tag("docs-bot", "Ev-step-limit-host", "hello"))
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if _, err := h.rt.Result(ctx, acc.RunID); err != nil {
		t.Fatalf("Result: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(results) != 1 {
		t.Fatalf("the host read %d turn results, want 1", len(results))
	}
	res := results[0]
	if res.Text != "I stopped at my step limit." || !res.Forced || !strings.Contains(res.ForcedReason, sdktypes.ErrMaxIterations.Error()) {
		t.Fatalf("the host read %+v, want the forced answer marked forced at the iteration limit", res)
	}
}

// Options a host chooses per request reach that request's runner only:
// the run they force answers at its limit, and a run without them fails
// there as the sandbox's own options say.
func TestRequestAgentOptionsReachOnlyTheirRequest(t *testing.T) {
	t.Parallel()

	ws, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	model := &stopsWhenTold{}
	tools := tool.NewRegistry()
	plane := controlplane.NewMemory(inproc.NewFactory(tools, ws), metrics.Nop())
	var mu sync.Mutex
	var asked []string
	s, err := runtime.NewSandbox(plane, tools, newSpecs(),
		runtime.WithAgentOptions(
			native.WithMaxIter(1),
			native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return model, nil })),
		runtime.WithRequestAgentOptions(func(req runtime.Request) []native.Option {
			mu.Lock()
			asked = append(asked, req.RunID)
			mu.Unlock()
			if strings.Contains(req.Text, "answer at the limit") {
				return []native.Option{native.WithForceFinal(limitPrompt)}
			}
			return nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, newExecutor(""), runtime.WithRuntime(s))
	h.specs.revise("docs-bot", "v1")
	h.work(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	forced, err := accept(ctx, h.rt, tag("docs-bot", "Ev-request-forced", "answer at the limit"))
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if out, err := h.rt.Result(ctx, forced.RunID); err != nil || !out.Forced {
		t.Fatalf("the run given the option: %+v, %v; want a forced answer", out, err)
	}
	plain, err := accept(ctx, h.rt, tag("docs-bot", "Ev-request-plain", "hello"))
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if _, err := h.rt.Result(ctx, plain.RunID); err == nil {
		t.Fatal("the run without the option succeeded, want it failed at its limit")
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Contains(asked, forced.RunID) || !slices.Contains(asked, plain.RunID) {
		t.Errorf("the host was asked for runs %v, want both", asked)
	}
}

// An option a host gives per request comes after the sandbox's own, so a
// limit given both ways takes the request's.
func TestRequestAgentOptionsComeAfterTheSandboxsOwn(t *testing.T) {
	t.Parallel()

	ws, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	model := &stopsWhenTold{}
	tools := tool.NewRegistry()
	plane := controlplane.NewMemory(inproc.NewFactory(tools, ws), metrics.Nop())
	s, err := runtime.NewSandbox(plane, tools, newSpecs(),
		runtime.WithAgentOptions(
			native.WithMaxIter(1),
			native.WithForceFinal(limitPrompt),
			native.WithProvider(native.ProviderOffline, func(native.Spec) (sdktypes.Provider, error) { return model, nil })),
		runtime.WithRequestAgentOptions(func(runtime.Request) []native.Option {
			return []native.Option{native.WithMaxIter(2)}
		}))
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, newExecutor(""), runtime.WithRuntime(s))
	h.specs.revise("docs-bot", "v1")
	h.work(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	acc, err := accept(ctx, h.rt, tag("docs-bot", "Ev-request-order", "hello"))
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if out, err := h.rt.Result(ctx, acc.RunID); err != nil || !out.Forced {
		t.Fatalf("Result = %+v, %v; want a forced answer", out, err)
	}
	if n := model.calls.Load(); n != 3 {
		t.Errorf("the model was called %d times, want the request's 2 steps and the forced call", n)
	}
}

// A run that finishes on its own is not marked forced.
func TestACompletedRunIsNotMarkedForced(t *testing.T) {
	t.Parallel()
	h := newHarness(t, newExecutor(""))
	h.specs.revise("docs-bot", "v1")
	h.work(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	acc, err := accept(ctx, h.rt, tag("docs-bot", "Ev-not-forced", "hello"))
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if _, err := h.rt.Result(ctx, acc.RunID); err != nil {
		t.Fatalf("Result: %v", err)
	}
	completed := h.bus.ofKind(event.TypeCompleted)
	if len(completed) != 1 {
		t.Fatalf("got %d completed events, want 1", len(completed))
	}
	raw, err := json.Marshal(completed[0].Data)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "forced") {
		t.Errorf("the completed event carries a forced field: %s", raw)
	}
}

// A parent whose called run was forced to answer at its step limit reads,
// with the answer, that the run stopped early and why. Without the note the
// answer reads as a finished one.
func TestAParentReadsThatItsCalledRunWasForced(t *testing.T) {
	w := newWorld(t)
	p := newParking(t, w)
	w.specs.set(native.Spec{
		Name: "lead", Provider: native.ProviderOffline, Model: "scripted", SystemPrompt: "Lead.",
		Access: native.Access{Spawn: []string{"ops"}},
	})
	p.exec = sandboxOf(t, w.specs, map[string]sdktypes.Provider{
		"lead": routed{tool: runtime.DelegateToolName("ops"), args: map[string]any{"text": "review"}, done: "Lead got:"},
		"ops":  &stopsWhenTold{},
	}, runtime.WithAgentOptions(native.WithMaxIter(1), native.WithForceFinal(limitPrompt)))
	rt := p.rt(t, runtime.WithChildRuns())
	p.workers(t, rt, 2, 0)

	parent := p.accept(t, rt, tag("lead", "evt-forced-child", "review it"))
	out := p.result(t, rt, parent)
	if !strings.Contains(out.Text, "I stopped at my step limit.") {
		t.Fatalf("the parent answered %q, want the child's answer in it", out.Text)
	}
	if !strings.Contains(out.Text, "reached its step limit") || !strings.Contains(out.Text, sdktypes.ErrMaxIterations.Error()) {
		t.Errorf("the parent read %q, want a note that the called run reached its step limit and why", out.Text)
	}
}
