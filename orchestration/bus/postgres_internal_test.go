package bus

import (
	"context"
	"encoding/json"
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

// A partition with no event in a full page still advances over that page,
// then receives the next event assigned to it. Otherwise every wake would
// repeat the same pre-LIMIT partition scan from the stale cursor.
func TestPostgresPartitionBatchAdvancesPastOtherParts(t *testing.T) {
	url := os.Getenv("HUMAGEN_TEST_POSTGRES_DSN")
	if url == "" {
		t.Skip("set HUMAGEN_TEST_POSTGRES_DSN")
	}
	ctx := t.Context()
	schema := fmt.Sprintf("orchestrationtest_buspartscan_%d", time.Now().UnixNano())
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
	p := NewPostgres(pool)
	if err := p.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	var mine, other string
	for i := 0; mine == "" || other == ""; i++ {
		channel := fmt.Sprintf("slack://T01/C%d", i)
		if partitionOf("", channel, 2) == 0 {
			mine = channel
		} else {
			other = channel
		}
	}
	body, err := json.Marshal(event.Envelope{
		ID: "other", Tenant: "acme", Channel: other, Type: event.TypeMessagePosted, Data: event.MessagePosted{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO orchestration_events (tenant, tseq, channel, type, event_id, body)
SELECT 'acme', n, $1, $2, n::text, $3 FROM generate_series(1, $4::int) n`,
		other, event.TypeMessagePosted, string(body), readBatch); err != nil {
		t.Fatal(err)
	}
	mineBody, err := json.Marshal(event.Envelope{
		ID: "mine", Tenant: "acme", Channel: mine, Type: event.TypeMessagePosted, Data: event.MessagePosted{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO orchestration_events (tenant, tseq, channel, type, event_id, body)
VALUES ('acme', $1, $2, $3, 'mine', $4)`, readBatch+1, mine, event.TypeMessagePosted, string(mineBody)); err != nil {
		t.Fatal(err)
	}

	s := &pgStream{
		p: p,
		sub: Subscription{
			Tenant: "acme", Channels: []string{"slack://"}, Types: []string{event.TypeMessagePosted},
			Partitions: 2, Partition: 0,
		},
		ch: make(chan Delivery, 1),
	}
	var after int64
	if n, err := s.batch(ctx, &after); err != nil || n != readBatch || after != readBatch {
		t.Fatalf("foreign page: batch = %d, after = %d, err = %v; want %d, %d, nil", n, after, err, readBatch, readBatch)
	}
	if len(s.ch) != 0 {
		t.Fatal("foreign partition event was delivered")
	}
	if n, err := s.batch(ctx, &after); err != nil || n != 1 || after != readBatch+1 {
		t.Fatalf("matching page: batch = %d, after = %d, err = %v; want 1, %d, nil", n, after, err, readBatch+1)
	}
	d := <-s.ch
	if d.Event.ID != "mine" || d.Pos != readBatch+1 {
		t.Fatalf("delivery = %s at %d; want mine at %d", d.Event.ID, d.Pos, readBatch+1)
	}
}
