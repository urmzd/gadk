package native

import (
	"context"
	"slices"

	sdkagent "github.com/urmzd/humagen-sdk/agent"
	sdktypes "github.com/urmzd/humagen-sdk/agent/types"
)

// offeringParked is policy for a turn whose agent is named agent, which
// also offers what the parked turn it continues offered (see
// WithToolPolicy). A runner is built per turn, so the policy has forgotten
// what the turn that parked found; its batch asked only for tools that
// turn could call, and the continuation restores that exact granted subset
// for the replayed batch. Afterwards, bounded policies keep their window;
// other policies retain the granted parked offer for compatibility.
// resume.Offered names what the parked call offered, always when a policy
// picked its tools. A record without it comes from a turn without a policy that
// offered every tool, or from before the field, so the batch's own calls
// are offered. A call of the batch to a tool the parked call did not offer
// is not offered here either, and fails as it would have then. A
// sub-agent's turns, and a turn that continues nothing, get policy's
// selection as it is.
func offeringParked(policy sdkagent.ToolPolicy, agent string, resume *Parked, pending *sdktypes.AssistantMessage, provider sdktypes.Provider) sdkagent.ToolPolicy {
	if resume == nil || pending == nil {
		return policy
	}
	offered := slices.Clone(resume.Offered)
	if offered == nil {
		for _, part := range pending.Parts {
			if tc, ok := part.(sdktypes.ToolCallPart); ok && !slices.Contains(offered, tc.Name) {
				offered = append(offered, tc.Name)
			}
		}
	}
	if len(offered) == 0 {
		return policy
	}
	replayOnly := false
	if p, ok := policy.(interface{ ParkedOffersReplayOnly() bool }); ok {
		replayOnly = p.ParkedOffersReplayOnly()
	}
	return sdkagent.ToolPolicyFunc(func(ctx context.Context, owner string, defs []sdktypes.ToolDef) ([]string, error) {
		names, err := policy.Select(ctx, owner, defs)
		replay, ok := provider.(*replayFirst)
		if err != nil || owner != agent || !ok {
			return names, err
		}
		if replay.replayed() {
			if !replayOnly {
				for _, def := range defs {
					if slices.Contains(offered, def.Name) && !slices.Contains(names, def.Name) {
						names = append(names, def.Name)
					}
				}
			}
			return names, nil
		}
		// The replay must never gain newly selected tools. Intersect the
		// recorded offer with today's granted registry.
		var restored []string
		for _, def := range defs {
			if slices.Contains(offered, def.Name) {
				restored = append(restored, def.Name)
			}
		}
		return restored, nil
	})
}
