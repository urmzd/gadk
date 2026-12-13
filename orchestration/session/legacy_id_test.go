package session

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The IDs below were computed with the session ID function of the release
// before the orchestration rename (v0.74.0, package flow/session), and with
// the current one. A changed domain or encoding fails here.
var goldenIDs = []struct {
	key            Key
	legacy, actual string
}{
	{Key{Tenant: "acme", Parent: "github://acme/repo/pull/5", Agent: "reviewer"},
		"s_f888614efeccf96c271eff0cf31008f2", "s_ed06a82ca38e4560fe619dc4d4484f64"},
	{Key{Tenant: "acme", Parent: "slack://T01/C02?thread=1700000000.000100", Agent: " Ops ", Label: "home:root"},
		"s_ed0444270eece1dad294acf447b98f84", "s_d29e278feeff6fe8cd91c9f0eca69028"},
}

func TestSessionIDsAreGolden(t *testing.T) {
	for _, g := range goldenIDs {
		if got := g.key.LegacyID(); got != g.legacy {
			t.Errorf("%+v: LegacyID = %s, want %s", g.key, got, g.legacy)
		}
		if got := g.key.ID(); got != g.actual {
			t.Errorf("%+v: ID = %s, want %s", g.key, got, g.actual)
		}
	}
}

// legacyRecord is a session as the release before the rename stored it:
// under its key's LegacyID.
func legacyRecord(k Key) Record {
	k = k.Normalize()
	id := k.LegacyID()
	return Record{ID: id, Key: k, Channel: "session://" + k.Tenant + "/" + id, CreatedAt: time.Now().UTC().Truncate(time.Microsecond)}
}

// legacySuite checks that a session opened before the rename continues:
// opening its key returns it under its LegacyID, a child opens under it,
// and a key with no session yet gets its new ID.
func legacySuite(t *testing.T, s Store, tenant string, old Record) {
	t.Helper()
	ctx := context.Background()
	got, err := s.Open(ctx, tenant, Open{Parent: old.Key.Parent, Agent: old.Key.Agent, Label: old.Key.Label})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != old.ID || got.Key != old.Key {
		t.Fatalf("opened %s (%+v), want the legacy session %s", got.ID, got.Key, old.ID)
	}
	if again, err := s.Open(ctx, tenant, Open{Parent: old.Key.Parent, Agent: old.Key.Agent, Label: old.Key.Label}); err != nil || again.ID != old.ID {
		t.Fatalf("reopened %s, %v; want %s", again.ID, err, old.ID)
	}
	child, err := s.Open(ctx, tenant, Open{Parent: old.ID, Agent: "security"})
	if err != nil {
		t.Fatal(err)
	}
	if child.Depth != 1 || child.ID != child.Key.ID() {
		t.Fatalf("child = %+v, want depth 1 under its new ID", child)
	}
	fresh, err := s.Open(ctx, tenant, Open{Parent: old.Key.Parent, Agent: "another"})
	if err != nil {
		t.Fatal(err)
	}
	if fresh.ID != fresh.Key.ID() {
		t.Fatalf("a new session got %s, want its new ID %s", fresh.ID, fresh.Key.ID())
	}
	if list, err := s.List(ctx, tenant, Filter{Parent: old.Key.Parent, Agent: old.Key.Agent}); err != nil || len(list) != 1 {
		t.Fatalf("sessions of the legacy key = %v, %v; want only the legacy one", list, err)
	}
}

func TestMemoryOpensLegacySession(t *testing.T) {
	m := NewMemory()
	tenant := t.Name()
	old := legacyRecord(Key{Tenant: tenant, Parent: "github://acme/repo/pull/5", Agent: "reviewer"})
	m.rows[scope(tenant, old.ID)] = old
	legacySuite(t, m, tenant, old)
}

func TestPostgresOpensLegacySession(t *testing.T) {
	dsn := os.Getenv("HUMAGEN_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("HUMAGEN_TEST_POSTGRES_DSN is not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	p := NewPostgres(pool)
	if err := p.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	tenant := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	old := legacyRecord(Key{Tenant: tenant, Parent: "github://acme/repo/pull/5", Agent: "reviewer", Label: "home:root"})
	if _, err := pool.Exec(ctx, `INSERT INTO orchestration_sessions(tenant,id,parent,agent,label,channel,depth,created_at) VALUES($1,$2,$3,$4,$5,$6,0,$7)`,
		tenant, old.ID, old.Key.Parent, old.Key.Agent, old.Key.Label, old.Channel, old.CreatedAt); err != nil {
		t.Fatal(err)
	}
	legacySuite(t, p, tenant, old)
}
