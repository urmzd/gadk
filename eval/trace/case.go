// Package evaltrace captures and replays recorded evaluation cases.
//
// Capture reads the journal of one run. For each call of the run's own agent,
// it keeps the tool name, the arguments and the outcome. Replay serves those
// recorded outcomes. It does not repeat the run.
//
// # What replay serves
//
// A replay tool serves a recorded outcome only to a call with the same name
// and the same arguments. It serves each outcome once. A call with no match
// is a miss, and the evaluation fails. A model can also skip recorded calls:
// an unused outcome does not fail an evaluation.
//
// A replay tool is not the original tool. Replay replaces its description and
// infers its parameter schema from the recorded arguments, with no required
// parameter. Hosts that know the agent's full tool catalog can supply its
// definitions (not the tools themselves) via RuntimeWithDefinitions instead.
// A host can also seal a versioned ToolCatalogSnapshot on a Trace. Runtime
// checks its digest and uses the retained catalog instead of inferring tool
// schemas. The evaluated definition's grants still select the tools. The
// host must check the retained policy version before applying its policy.
// A replay tool never asks a person for approval.
//
// # What a case does not carry
//
// A case carries the request, the calls of the run's own agent and the
// recorded retrieval. It does not carry the conversation history before the
// request, or the output schema of the definition. Capture records no
// Effects, so History returns an empty State for a captured run.
//
// # Limits
//
// A runtime from Trace.Runtime is for one turn. After its first miss, every
// later turn on that runtime fails. Make a new runtime for each evaluation.
//
// Capture records the arguments that the journal holds. A deployment that
// scrubs arguments (native.WithToolArguments) makes the journal hold the
// scrubbed arguments. A person who edits arguments at an approval makes it
// hold the edited arguments. A model that sends the arguments of the original
// call then misses, so those calls cannot replay. Capture refuses a run when
// its journal left out the arguments of a call or holds only a cut result.
//
// A fork keeps the calls through the edited call and discards the recorded
// calls after it. A replay of a fork misses on a call after the edit.
package evaltrace

import (
	"errors"

	"github.com/urmzd/humagen-sdk/agent/types"
)

// ErrInvalid identifies malformed or inconsistent replay evidence.
var ErrInvalid = errors.New("evals: invalid")

func init() { types.RegisterWireSentinel("eval.trace.invalid", ErrInvalid) }

// CheckKind is one deterministic test of an answer.
type CheckKind string

const (
	// Contains passes when the answer includes the value, ignoring case.
	Contains CheckKind = "contains"
	// NotContains passes when the answer does not include the value.
	NotContains CheckKind = "not_contains"
	// Matches passes when the answer matches the value as a regular expression.
	Matches CheckKind = "matches"
	// Equals passes when the answer is the value, ignoring surrounding space.
	Equals CheckKind = "equals"
	// Within passes when the run ended within the value, in milliseconds.
	Within CheckKind = "within_ms"
)

// Check is one test applied to an agent's answer.
type Check struct {
	Kind  CheckKind `json:"kind"`
	Value string    `json:"value"`
}

// Case is one input and what a good result looks like.
type Case struct {
	Trace *Trace `json:"trace,omitempty"`
	ID    string `json:"id"`
	// Input is the request sent to an agent, or the query sent to a source.
	Input string `json:"input"`
	// Checks apply to an agent's answer. Every one must pass.
	Checks []Check `json:"checks,omitempty"`
	// Expect names the documents, by title, that a knowledge query should
	// retrieve. The case passes when at least one ranks in the top K.
	Expect []string `json:"expect,omitempty"`
}
