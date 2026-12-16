package agent

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/urmzd/humagen-sdk/agent/types"
)

// WithWrapUpLastStep makes the last model turn of a user turn a wrap-up
// step that offers only the tools named (see Config.WrapUpLastStep). The
// note's instruction is Config.WrapUpPrompt, or DefaultWrapUpPrompt.
func WithWrapUpLastStep(tools ...string) Option {
	return func(c *Config) {
		c.WrapUpLastStep = true
		c.WrapUpTools = slices.Clone(tools)
	}
}

// wrapUpStepKey marks the context of a model call or tool call made at the
// wrap-up step. Its value is a wrapUpMark.
type wrapUpStepKey struct{}

// wrapUpMark is what a context says of the wrap-up step: whether the call
// is made at it, and the names of the tools it offers.
type wrapUpMark struct {
	at    bool
	tools []string
}

// AtWrapUpStep reports whether ctx is the context of a model call or a tool
// call made at a run's wrap-up step (Config.WrapUpLastStep). That step is
// the run's last before its step limit, so the work behind the call may be
// unfinished: a tool that submits a result can say so, or refuse what
// needs the whole work, such as an approval.
func AtWrapUpStep(ctx context.Context) bool {
	m, _ := ctx.Value(wrapUpStepKey{}).(wrapUpMark)
	return m.at
}

// WrapUpStepTools returns the names of the tools a run's wrap-up step
// offers, when ctx is the context of a model call or a tool call made at
// it. A host that decides about the step's tool calls before they run,
// such as one that asks a person to approve them, uses it to leave out a
// call to a tool the step does not offer: that call is never run.
func WrapUpStepTools(ctx context.Context) ([]string, bool) {
	m, _ := ctx.Value(wrapUpStepKey{}).(wrapUpMark)
	if !m.at {
		return nil, false
	}
	return slices.Clone(m.tools), true
}

// withWrapUpStep returns ctx marked as the wrap-up step's, with the tools
// it offers, or unmarked. A context that carries no mark is returned as it
// is when at is false, so a run that never wraps up adds nothing; a
// sub-agent called at its parent's wrap-up step clears the mark for its
// own calls.
func withWrapUpStep(ctx context.Context, at bool, tools []string) context.Context {
	if !at && !AtWrapUpStep(ctx) {
		return ctx
	}
	if !at {
		tools = nil
	}
	return context.WithValue(ctx, wrapUpStepKey{}, wrapUpMark{at: at, tools: slices.Clone(tools)})
}

// wrapUpForcedReason is EventStream.Forced's reason for an answer given at
// the wrap-up step. That step used the last iteration, so the reason names
// the iteration limit, as a forced final answer's does.
var wrapUpForcedReason = types.ErrMaxIterations.Error() + ": answered at the wrap-up step"

// lastStepDue reports whether a run that has made used model turns of a
// user turn capped at maxIter is about to make its last one.
func lastStepDue(used, maxIter int) bool {
	return maxIter > 0 && used == maxIter-1
}

// wrapUpToolNames returns the names in WrapUpTools the turn has a tool for,
// in the order given and without repeats.
func wrapUpToolNames(active activeContext, names []string) []string {
	var kept []string
	for _, name := range names {
		if name == FinalAnswerToolName || slices.Contains(kept, name) {
			continue
		}
		if _, ok := active.tools.Get(name); ok {
			kept = append(kept, name)
		}
	}
	return kept
}

// lastStepNote is the text of the wrap-up step's note: the turns used and
// left, the instruction, and the tools the step offers.
func lastStepNote(prompt string, used, maxIter int, out runOutput, tools []string) string {
	var b strings.Builder
	writeWrapUpHead(&b, prompt, used, maxIter)
	b.WriteString(" This is your last step.")
	switch {
	case len(tools) > 0:
		fmt.Fprintf(&b, " It offers only these tools: %s.", strings.Join(tools, ", "))
	case !out.tool():
		b.WriteString(" It offers no tools, so answer now with what you have.")
	}
	writeWrapUpOutput(&b, out)
	if len(tools) > 0 {
		b.WriteString(" After it your tools are removed and you must answer with what you have.")
	}
	b.WriteString("\n</wrap_up>")
	return b.String()
}

// wrapUpStep prepares one turn as the wrap-up step, used of maxIter
// turns. Only the tools Config.WrapUpTools names, and final_answer in tool
// output mode, can be called. It returns the turn, the tools to send, the
// tool choice, and the names of the tools that can be called.
//
// The step's note is sent with this call only and is not added to the
// tree, as the forced final answer's instruction is: compaction cannot
// drop it, and a handoff member's own last step gets its own.
//
// A forced tool choice is dropped: at this step the model chooses between
// the tools it has and an answer. With no tool left, the request is shaped
// as the forced final answer's: the turn's tools are sent disabled, or
// withheld when the provider cannot disable them or a native response
// schema needs the tool-free request path. Any call the model makes anyway
// fails, because nothing is left to run it.
func (a *Agent) wrapUpStep(ctx context.Context, active activeContext, out runOutput, choice *types.ToolChoice, used, maxIter int) (activeContext, []types.ToolDef, *types.ToolChoice, []string) {
	if choice != nil && choice.Forced() {
		choice = nil
	}
	named := wrapUpToolNames(active, a.cfg.WrapUpTools)
	note := lastStepNote(a.cfg.WrapUpPrompt, used, maxIter, out, named)
	active.messages = append(slices.Clip(active.messages), types.SystemMsg(types.Text(note)))
	kept := types.NewToolRegistry()
	for _, name := range named {
		tool, _ := active.tools.Get(name)
		kept.Register(tool)
	}
	if out.tool() {
		if tool, ok := active.tools.Get(FinalAnswerToolName); ok {
			kept.Register(tool)
		}
	}
	all := active.toolDefs
	active.tools, active.toolDefs = kept, kept.Definitions()
	names := make([]string, 0, len(active.toolDefs))
	for _, d := range active.toolDefs {
		names = append(names, d.Name)
	}
	if len(active.toolDefs) > 0 {
		return active, active.toolDefs, choice, names
	}
	if a.output(ctx).native() {
		return active, nil, nil, names
	}
	return active, all, &types.ToolChoice{Mode: types.ToolChoiceNone}, names
}
