package runtime

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/urmzd/humagen-sdk/orchestration/definition"
	"github.com/urmzd/humagen-sdk/orchestration/definition/definitiontest"
	"github.com/urmzd/humagen-sdk/orchestration/event"
)

// staleHash is a Source whose records carry a policy hash from another
// domain, as records written before a PolicyDomain change do.
type staleHash struct{ definition.Source }

const staleStoredHash = "sha256:stale"

func (s staleHash) Get(ctx context.Context, tenant, name, version string) (definition.Record, error) {
	r, err := s.Source.Get(ctx, tenant, name, version)
	r.PolicyHash = staleStoredHash
	return r, err
}

// capture keeps every log record at warning level or above, with its
// attributes.
type capture struct {
	mu   sync.Mutex
	seen []slog.Record
}

func (c *capture) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelWarn }
func (c *capture) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, r)
	return nil
}
func (c *capture) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *capture) WithGroup(string) slog.Handler      { return c }

func attrs(r slog.Record) map[string]string {
	out := map[string]string{}
	r.Attrs(func(a slog.Attr) bool {
		out[a.Key] = a.Value.String()
		return true
	})
	return out
}

// A record whose stored policy hash is stale still runs, and the runtime
// says which record needs migrating. A current record says nothing.
func TestPinnedWarnsOnAStalePolicyHash(t *testing.T) {
	ctx := context.Background()
	mem := definition.NewMemory()
	if _, err := mem.Put(ctx, definitiontest.Record("acme", "docs-bot", "1.0.0", "Answer.")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		src   definition.Source
		warns bool
	}{
		{"stale", staleHash{mem}, true},
		{"current", mem, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defs := definition.NewResolver(tc.src, definition.Checks{})
			pin, err := defs.ResolveAt(ctx, "acme", "docs-bot", "1.0.0")
			if err != nil {
				t.Fatal(err)
			}
			logged := &capture{}
			r := &Runtime{defs: defs, logger: slog.New(logged)}
			in := Input{Trigger: event.Envelope{Tenant: "acme"}, Subscriber: "docs-bot", Pin: pin}
			if _, err := r.pinned(ctx, in); err != nil {
				t.Fatalf("pinned: %v", err)
			}
			if !tc.warns {
				if len(logged.seen) != 0 {
					t.Errorf("a current record logged %d warnings: %v", len(logged.seen), logged.seen[0].Message)
				}
				return
			}
			if len(logged.seen) != 1 {
				t.Fatalf("logged %d warnings, want 1", len(logged.seen))
			}
			got := attrs(logged.seen[0])
			want := map[string]string{"agent": "docs-bot@1.0.0", "stored_policy_hash": staleStoredHash, "policy_hash": pin.PolicyHash}
			for k, v := range want {
				if got[k] != v {
					t.Errorf("warning %s = %q, want %q", k, got[k], v)
				}
			}
		})
	}
}
