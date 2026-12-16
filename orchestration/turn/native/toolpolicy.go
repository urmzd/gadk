package native

import (
	"context"
	"slices"

	sdkagent "github.com/urmzd/humagen-sdk/agent"
	sdktypes "github.com/urmzd/humagen-sdk/agent/types"
)

// offeringPending is policy for a turn whose agent is named agent, which
// also offers the tools pending calls when the turn continues a parked one
// (see WithToolPolicy). The parked batch asked only for tools its step
// offered, because a call to any other puts no question to a person, so
// offering them again lets the approved batch run under a policy that has
// forgotten the turn that parked. A sub-agent's turns, and a turn that
// continues nothing, get policy's selection as it is.
func offeringPending(policy sdkagent.ToolPolicy, agent string, pending *sdktypes.AssistantMessage) sdkagent.ToolPolicy {
	if pending == nil {
		return policy
	}
	var called []string
	for _, part := range pending.Parts {
		if tc, ok := part.(sdktypes.ToolCallPart); ok && !slices.Contains(called, tc.Name) {
			called = append(called, tc.Name)
		}
	}
	if len(called) == 0 {
		return policy
	}
	return sdkagent.ToolPolicyFunc(func(ctx context.Context, owner string, defs []sdktypes.ToolDef) ([]string, error) {
		names, err := policy.Select(ctx, owner, defs)
		if err != nil || owner != agent {
			return names, err
		}
		for _, def := range defs {
			if slices.Contains(called, def.Name) && !slices.Contains(names, def.Name) {
				names = append(names, def.Name)
			}
		}
		return names, nil
	})
}
