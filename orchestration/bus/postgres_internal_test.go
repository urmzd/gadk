package bus

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/urmzd/humagen-sdk/orchestration/event"
)

// A process listens only on the channels of the tenants it reads: a publish
// to another tenant does not wake it, and one to a tenant it reads does.
// The poll is a minute, so only a NOTIFY can wake it within the test.
func TestPostgresHubWakesOnlyForTheTenantsItReads(t *testing.T) {
	url := os.Getenv("HUMAGEN_TEST_POSTGRES_DSN")
	if url == "" {
		t.Skip("set HUMAGEN_TEST_POSTGRES_DSN")
	}
	ctx := t.Context()
	schema := fmt.Sprintf("orchestrationtest_bushub_%d", time.Now().UnixNano())
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 8
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ident := pgx.Identifier{schema}.Sanitize()
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+ident); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DROP SCHEMA "+ident+" CASCADE")
		pool.Close()
	})
	p := NewPostgres(pool, WithPollInterval(time.Minute))
	if err := p.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	wake, unsubscribe := p.hub.subscribe("acme")
	defer unsubscribe()
	deadline := time.Now().Add(5 * time.Second)
	for !p.hub.listening.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the hub never listened")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	select {
	case <-wake: // the wake every (re)connect gives
	default:
	}

	publish := func(tenant, id string) {
		t.Helper()
		e := event.Envelope{
			ID: id, Source: "orchestration://run/" + id, Type: event.TypeText, Channel: "slack://T01/C02",
			Tenant: tenant, Run: id, Seq: 1, Agent: "docs-bot", Data: event.Text{Text: "hi"},
		}
		if err := p.Publish(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	publish("globex", "run_1")
	select {
	case <-wake:
		t.Fatal("a publish to globex woke a process that reads only acme")
	case <-time.After(500 * time.Millisecond):
	}
	publish("acme", "run_2")
	select {
	case <-wake:
	case <-time.After(5 * time.Second):
		t.Fatal("a publish to acme did not wake a process that reads acme")
	}
}

// The Postgres bus picks an event's part in SQL; PartitionOf picks it in
// Go. They must agree, or a part would miss events Accepts expects.
func TestPostgresPartsAgreeWithPartitionOf(t *testing.T) {
	url := os.Getenv("HUMAGEN_TEST_POSTGRES_DSN")
	if url == "" {
		t.Skip("set HUMAGEN_TEST_POSTGRES_DSN")
	}
	ctx := t.Context()
	schema := fmt.Sprintf("orchestrationtest_busparts_%d", time.Now().UnixNano())
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ident := pgx.Identifier{schema}.Sanitize()
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+ident); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DROP SCHEMA "+ident+" CASCADE")
		pool.Close()
	})
	if err := NewPostgres(pool).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	keys := []struct{ run, channel string }{
		{"run_1", "slack://T01/C02"}, {"", "slack://T01/C02"}, {"", "github://org/repo"},
		{"01JABCDEF", "x"}, {"é ü 漢字", "y"}, {"", "control://run/r1/stop"},
	}
	for i := range 200 {
		keys = append(keys, struct{ run, channel string }{fmt.Sprintf("run_%d", i), "slack://T01/C02"})
	}
	for _, parts := range []int{2, 3, 7, 16, MaxPartitions} {
		for _, k := range keys {
			var got int
			if err := pool.QueryRow(ctx, `SELECT orchestration_event_part($1, $2, $3)`, k.run, k.channel, parts).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if want := partitionOf(k.run, k.channel, parts); got != want {
				t.Fatalf("part of (%q, %q) in %d: SQL says %d, Go says %d", k.run, k.channel, parts, got, want)
			}
		}
	}
}
