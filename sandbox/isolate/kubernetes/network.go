package kubernetes

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/urmzd/humagen-sdk/sandbox/isolate"
)

// checkNetwork refuses to start a pod with labels unless an independent
// node-level control and the namespace's NetworkPolicies together isolate it
// in both directions and allow it nothing.
// Policies add up: a pod is isolated for egress (or ingress) once any
// policy that selects it has that type, and may then reach what any
// selecting policy of that type allows. So every selecting policy must
// have no rule, and at least one of them must name each type.
//
// Kubernetes NetworkPolicy does not block traffic between a pod and its node.
// CheckNodeEgress must verify a separate CNI host policy or firewall before
// the NetworkPolicies can satisfy Network's no-route contract.
func (d *Driver) checkNetwork(ctx context.Context, labels map[string]string) error {
	if d.cfg.CheckNodeEgress == nil {
		return fmt.Errorf("%w: kubernetes: Config.CheckNodeEgress must verify that an independent node-level control blocks sandbox pod egress", isolate.ErrUnsupported)
	}
	if err := d.cfg.CheckNodeEgress(ctx); err != nil {
		return fmt.Errorf("%w: kubernetes: check node-level egress isolation: %w", isolate.ErrStart, err)
	}
	policies, err := d.api.listNetworkPolicies(ctx)
	if err != nil {
		return fmt.Errorf("%w: kubernetes: list NetworkPolicies: %w", isolate.ErrStart, err)
	}
	var ingress, egress bool
	for _, p := range policies {
		match, err := selects(p.Spec.PodSelector, labels)
		if err != nil {
			return fmt.Errorf("%w: kubernetes: NetworkPolicy %s: %w", isolate.ErrUnsupported, p.Metadata.Name, err)
		}
		if !match {
			continue
		}
		types := p.Spec.PolicyTypes
		if len(types) == 0 { // the API's default, should a server leave it out
			types = []string{"Ingress"}
			if len(p.Spec.Egress) > 0 {
				types = append(types, "Egress")
			}
		}
		if slices.Contains(types, "Ingress") {
			ingress = true
			if len(p.Spec.Ingress) > 0 {
				return fmt.Errorf("%w: kubernetes: NetworkPolicy %s lets traffic into sandbox pods", isolate.ErrUnsupported, p.Metadata.Name)
			}
		}
		if slices.Contains(types, "Egress") {
			egress = true
			if len(p.Spec.Egress) > 0 {
				return fmt.Errorf("%w: kubernetes: NetworkPolicy %s lets sandbox pods reach out", isolate.ErrUnsupported, p.Metadata.Name)
			}
		}
	}
	if !ingress || !egress {
		return fmt.Errorf("%w: kubernetes: no NetworkPolicy in namespace %s denies sandbox pods all ingress and egress", isolate.ErrUnsupported, d.cfg.Namespace)
	}
	return nil
}

// selects reports whether a label selector matches labels. An empty
// selector matches every pod.
func selects(s labelSelector, labels map[string]string) (bool, error) {
	for k, v := range s.MatchLabels {
		if got, ok := labels[k]; !ok || got != v {
			return false, nil
		}
	}
	for _, t := range s.MatchExpressions {
		v, ok := labels[t.Key]
		switch strings.ToLower(t.Operator) {
		case "in":
			if !ok || !slices.Contains(t.Values, v) {
				return false, nil
			}
		case "notin":
			if ok && slices.Contains(t.Values, v) {
				return false, nil
			}
		case "exists":
			if !ok {
				return false, nil
			}
		case "doesnotexist":
			if ok {
				return false, nil
			}
		default:
			return false, fmt.Errorf("selector operator %q", t.Operator)
		}
	}
	return true, nil
}
