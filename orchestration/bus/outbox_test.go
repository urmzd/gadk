package bus_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/urmzd/humagen-sdk/orchestration/bus"
)

// newOutboxBus returns a migrated Postgres bus with a state table of the
// caller's own beside it, on a schema of the test's own.
func newOutboxBus(t *testing.T) (*bus.Postgres, *pgxpool.Pool, func(string) int) {
	t.Helper()
	url := os.Getenv(postgresEnv)
	if url == "" {
		t.Skipf("set %s", postgresEnv)
	}
	pool := newPostgresPool(t, url)
	b := bus.NewPostgres(pool, bus.WithPollInterval(25*time.Millisecond))
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `CREATE TABLE runs (id text PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	count := func(query string) int {
		var n int
		if err := pool.QueryRow(t.Context(), query).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	return b, pool, count
}

// A state change and the event announcing it commit together: once the
// transaction commits, a consumer group reads the event.
func TestPostgresPublishTxCommitsWithTheStateChange(t *testing.T) {
	b, pool, count := newOutboxBus(t)
	err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `INSERT INTO runs VALUES ('run_1')`); err != nil {
			return err
		}
		return b.PublishTx(t.Context(), tx, runEvent("run_1", 1))
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := count(`SELECT count(*) FROM runs`); n != 1 {
		t.Fatalf("runs = %d, want 1", n)
	}
	g, err := b.Consume(t.Context(), "observer", all)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	wait, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	d, err := g.Recv(wait)
	if err != nil {
		t.Fatal(err)
	}
	if d.Event.Run != "run_1" || d.Event.Seq != 1 || d.Pos != 1 {
		t.Fatalf("got %s seq %d at %d, want run_1 seq 1 at 1", d.Event.Run, d.Event.Seq, d.Pos)
	}
}

// A transaction that rolls back leaves neither the state nor the event, and
// takes no position: the next event is the tenant's first.
func TestPostgresPublishTxRollsBackWithTheStateChange(t *testing.T) {
	b, pool, count := newOutboxBus(t)
	boom := errors.New("the state change failed after the event was written")
	err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `INSERT INTO runs VALUES ('run_1')`); err != nil {
			return err
		}
		if err := b.PublishTx(t.Context(), tx, runEvent("run_1", 1)); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	if n := count(`SELECT count(*) FROM runs`) + count(`SELECT count(*) FROM orchestration_events`); n != 0 {
		t.Fatalf("a rolled back transaction left %d rows", n)
	}
	// The run's sequence was not reached either: publishing it again is
	// not a no-op.
	if err := b.Publish(t.Context(), runEvent("run_1", 1)); err != nil {
		t.Fatal(err)
	}
	if n := count(`SELECT count(*) FROM orchestration_events WHERE tseq = 1 AND seq = 1`); n != 1 {
		t.Fatalf("after the rollback the event was not the tenant's first: %d rows at position 1", n)
	}
}

// PublishTx keeps Publish's dedupe: a sequence the run has reached is a
// no-op inside a transaction too, so a retried transaction writes it once.
func TestPostgresPublishTxIsIdempotent(t *testing.T) {
	b, pool, count := newOutboxBus(t)
	if err := b.Publish(t.Context(), runEvent("run_1", 1)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error { return b.PublishTx(t.Context(), tx, runEvent("run_1", 1)) })
		if err != nil {
			t.Fatal(err)
		}
	}
	if n := count(`SELECT count(*) FROM orchestration_events`); n != 1 {
		t.Fatalf("orchestration_events = %d, want 1", n)
	}
}

// An open transaction that published holds back no other publish to the
// tenant. Its event gets the next position once it commits, after the
// events that committed first, so a reader scanning by position never
// steps over it.
func TestPostgresPublishTxPositionsInCommitOrder(t *testing.T) {
	b, pool, count := newOutboxBus(t)
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := b.PublishTx(t.Context(), tx, runEvent("run_1", 1)); err != nil {
		t.Fatal(err)
	}
	quick, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := b.Publish(quick, runEvent("run_2", 1)); err != nil {
		t.Fatalf("a publish to the same tenant waited for the open transaction: %v", err)
	}
	if n := count(`SELECT count(*) FROM orchestration_events WHERE run = 'run_2' AND tseq = 1`); n != 1 {
		t.Fatal("the event that committed first is not at position 1")
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool {
		return count(`SELECT count(*) FROM orchestration_events WHERE run = 'run_1' AND tseq = 2`) == 1
	}, "the event committed second to take position 2")
}

// Transactions of one tenant that published overlap: none waits for
// another to end. Before positions were given after commit, each waited
// for the one before it, so this took one hold per transaction.
func TestPostgresPublishTxTransactionsOfOneTenantOverlap(t *testing.T) {
	b, pool, count := newOutboxBus(t)
	const (
		txs  = 6
		hold = 400 * time.Millisecond
	)
	started := time.Now()
	errs := make(chan error, txs)
	for i := range txs {
		go func() {
			errs <- pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
				if err := b.PublishTx(t.Context(), tx, runEvent(fmt.Sprintf("run_%d", i), 1)); err != nil {
					return err
				}
				time.Sleep(hold)
				return nil
			})
		}()
	}
	for range txs {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if took := time.Since(started); took > hold*txs/2 {
		t.Fatalf("%d transactions holding %v each took %v: they waited on each other", txs, hold, took)
	}
	waitUntil(t, func() bool {
		return count(`SELECT count(*) FROM orchestration_events WHERE tseq BETWEEN 1 AND 6`) == txs
	}, "every committed event to take one of positions 1 to 6")
}

// waitUntil fails t unless cond holds within a few seconds.
func waitUntil(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPostgresPublishTxRefusesNoTransaction(t *testing.T) {
	b := bus.NewPostgres(nil)
	if err := b.PublishTx(t.Context(), nil, runEvent("run_1", 1)); !errors.Is(err, bus.ErrInvalid) {
		t.Fatalf("err = %v, want ErrInvalid", err)
	}
}

func TestPostgresPublishTxEstablishedTenantWithFullPool(t *testing.T) {
	b, pool, _ := newOutboxBus(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ev := runEvent("saturated", 1)
	if _, err := pool.Exec(ctx, "INSERT INTO orchestration_event_tenants (tenant, top) VALUES ($1, 0)", ev.Tenant); err != nil {
		t.Fatal(err)
	}
	for i := int32(1); i < pool.Config().MaxConns; i++ {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := b.PublishTx(ctx, tx, ev); err != nil {
		t.Fatal(err)
	}
}
