package bus_test

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/urmzd/humagen-sdk/orchestration/bus"
	"github.com/urmzd/humagen-sdk/orchestration/event"
)

// oldSchema is what Migrate ran in v0.81.2, the last release that published
// in one step under the tenant's lock. A process of that release starting
// during a rolling deploy runs it again.
//
//go:embed testdata/pgschema-v0.81.2.sql
var oldSchema string

// oldMigrate runs oldSchema as a process of v0.81.2 would at startup.
func oldMigrate(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `SELECT pg_advisory_xact_lock($1)`, int64(0x6d616e64)); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), oldSchema)
		return err
	})
	if err != nil {
		t.Fatalf("v0.81.2 migrate: %v", err)
	}
}

// oldPublish publishes e on q as a process of v0.81.2 does: one call of
// orchestration_event_publish, under the tenant's lock until q's
// transaction ends.
func oldPublish(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, e event.Envelope) error {
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	var stored bool
	return q.QueryRow(ctx, `SELECT orchestration_event_publish($1, $2, $3, $4, $5, $6, $7, $8)`,
		e.Tenant, e.Channel, e.Type, e.Run, int64(e.Seq), e.ID, string(body), bus.DefaultRetention).Scan(&stored)
}

// newOrderBus returns a migrated Postgres bus that polls often, on a schema
// of the test's own, and its pool.
func newOrderBus(t *testing.T, opts ...bus.Option) (*bus.Postgres, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv(postgresEnv)
	if url == "" {
		t.Skipf("set %s", postgresEnv)
	}
	pool := newPostgresPool(t, url)
	b := bus.NewPostgres(pool, append([]bus.Option{bus.WithPollInterval(25 * time.Millisecond)}, opts...)...)
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return b, pool
}

// observed is what one consumer group member read.
type observed struct {
	mu   sync.Mutex
	got  []bus.Delivery
	err  error
	done chan struct{}
}

// observe reads group from the start until it has want events or ctx ends,
// committing each event as it goes.
func observe(ctx context.Context, b bus.Bus, group string, want int) *observed {
	o := &observed{done: make(chan struct{})}
	go func() {
		defer close(o.done)
		g, err := b.Consume(ctx, group, all)
		if err != nil {
			o.err = err
			return
		}
		defer func() { _ = g.Close() }()
		for {
			d, err := g.Recv(ctx)
			if err != nil {
				o.mu.Lock()
				o.err = err
				o.mu.Unlock()
				return
			}
			if err := g.Commit(ctx, d.Pos); err != nil {
				o.mu.Lock()
				o.err = err
				o.mu.Unlock()
				return
			}
			o.mu.Lock()
			o.got = append(o.got, d)
			n := len(o.got)
			o.mu.Unlock()
			if n == want {
				return
			}
		}
	}()
	return o
}

// wantEveryEventOnceInOrder checks what a consumer read: every one of the
// runs' events exactly once, at positions 1 to n with none skipped, and each
// run's events in sequence order.
func wantEveryEventOnceInOrder(t *testing.T, got []bus.Delivery, runs map[string]uint64) {
	t.Helper()
	total := 0
	for _, n := range runs {
		total += int(n)
	}
	if len(got) != total {
		t.Fatalf("read %d events, want %d", len(got), total)
	}
	next := map[string]uint64{}
	for i, d := range got {
		if d.Pos != uint64(i+1) {
			t.Fatalf("event %d (%s#%d) is at position %d, want %d: positions must be read in order with none skipped",
				i, d.Event.Run, d.Event.Seq, d.Pos, i+1)
		}
		if _, ok := runs[d.Event.Run]; !ok {
			t.Fatalf("read an event of run %q, which was not published", d.Event.Run)
		}
		next[d.Event.Run]++
		if d.Event.Seq != next[d.Event.Run] {
			t.Fatalf("run %s: read seq %d where %d was due: each run's events must be read once, in order",
				d.Event.Run, d.Event.Seq, next[d.Event.Run])
		}
	}
	for run, n := range runs {
		if next[run] != n {
			t.Fatalf("run %s: read %d events, want %d", run, next[run], n)
		}
	}
}

// publishRun publishes seqs 1 to n of run on b, from one writer, the way
// mode says: "publish" through Publish; "tx" through PublishTx, one
// transaction per event, rolling every fourth back once and publishing it
// again; "old" as a process of v0.81.2, every third in a transaction it
// holds open a moment, as its PublishTx did.
func publishRun(ctx context.Context, b *bus.Postgres, pool *pgxpool.Pool, mode, run string, n uint64) error {
	for seq := uint64(1); seq <= n; seq++ {
		e := runEvent(run, seq)
		switch mode {
		case "publish":
			if err := b.Publish(ctx, e); err != nil {
				return err
			}
		case "tx":
			if seq%4 == 0 {
				rollback := errors.New("roll back")
				err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
					if err := b.PublishTx(ctx, tx, e); err != nil {
						return err
					}
					return rollback
				})
				if !errors.Is(err, rollback) {
					return fmt.Errorf("rolled back publish of %s#%d: %w", run, seq, err)
				}
			}
			if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return b.PublishTx(ctx, tx, e) }); err != nil {
				return err
			}
		case "old":
			if seq%3 == 0 {
				err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
					if err := oldPublish(ctx, tx, e); err != nil {
						return err
					}
					time.Sleep(20 * time.Millisecond)
					return nil
				})
				if err != nil {
					return err
				}
				continue
			}
			if err := oldPublish(ctx, pool, e); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unknown mode %q", mode)
		}
	}
	return nil
}

// publishAll runs one writer per run at once and waits for them all.
func publishAll(t *testing.T, b *bus.Postgres, pool *pgxpool.Pool, writers map[string]string, n uint64) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make(chan error, len(writers))
	for run, mode := range writers {
		wg.Go(func() {
			if err := publishRun(t.Context(), b, pool, mode, run, n); err != nil {
				errs <- fmt.Errorf("%s writer of %s: %w", mode, run, err)
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// wait blocks until o read what it wanted or failed, for at most a while.
func (o *observed) wait(t *testing.T) []bus.Delivery {
	t.Helper()
	select {
	case <-o.done:
	case <-time.After(30 * time.Second):
		o.mu.Lock()
		n := len(o.got)
		o.mu.Unlock()
		t.Fatalf("timed out with %d events read", n)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil && !errors.Is(o.err, context.Canceled) {
		t.Fatalf("consumer: %v", o.err)
	}
	return slices.Clone(o.got)
}

// Many writers of one tenant at once, each through Publish or PublishTx
// with some transactions rolled back: a consumer group reading meanwhile
// gets every committed event once, by position with none skipped, and each
// run's events in order. No rolled back event is read.
func TestPostgresConcurrentPublishersOfOneTenantAreReadOnceInOrder(t *testing.T) {
	b, pool := newOrderBus(t)
	const each = 40
	writers := map[string]string{
		"run_a": "publish", "run_b": "publish", "run_c": "publish",
		"run_d": "tx", "run_e": "tx", "run_f": "tx",
	}
	runs := map[string]uint64{}
	for run := range writers {
		runs[run] = each
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := observe(ctx, b, "observer", len(writers)*each)
	publishAll(t, b, pool, writers, each)
	wantEveryEventOnceInOrder(t, o.wait(t), runs)

	// A reader that starts afterwards reads the same order.
	s, err := b.Subscribe(t.Context(), all)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	next := map[string]uint64{}
	for range len(writers) * each {
		wait, stop := context.WithTimeout(t.Context(), 5*time.Second)
		e, err := s.Recv(wait)
		stop()
		if err != nil {
			t.Fatal(err)
		}
		next[e.Run]++
		if e.Seq != next[e.Run] {
			t.Fatalf("a later reader read %s#%d where %d was due", e.Run, e.Seq, next[e.Run])
		}
	}
}

// During a rolling deploy processes of v0.81.2 publish to a tenant through
// orchestration_event_publish while this release's publish. A v0.81.2
// process that starts again meanwhile runs its own Migrate, putting its
// publish function back, and a process of this release starting after that
// migrates once more. Through all of it, positions stay one order: a
// consumer group reads every event once, by position with none skipped,
// and each run's events in order.
func TestPostgresOldAndNewPublishersShareOneOrder(t *testing.T) {
	b, pool := newOrderBus(t)
	const each = 24
	phases := []map[string]string{
		{"old_1": "old", "old_2": "old", "new_1": "publish", "new_2": "tx"},
		{"old_3": "old", "old_4": "old", "new_3": "publish", "new_4": "tx"},
		{"old_5": "old", "new_5": "publish", "new_6": "tx"},
	}
	runs := map[string]uint64{}
	for _, writers := range phases {
		for run := range writers {
			runs[run] = each
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := observe(ctx, b, "observer", len(runs)*each)

	publishAll(t, b, pool, phases[0], each)
	oldMigrate(t, pool) // a v0.81.2 process starts again
	publishAll(t, b, pool, phases[1], each)
	if err := b.Migrate(t.Context()); err != nil { // and a process of this release after it
		t.Fatal(err)
	}
	publishAll(t, b, pool, phases[2], each)

	wantEveryEventOnceInOrder(t, o.wait(t), runs)
}

// A new publisher can stop after appending the first event of a tenant but
// before positioning it. If an old process migrates meanwhile, it must not
// derive a negative tenant top and assign position zero to its next event:
// readers start after zero and would never deliver that event.
func TestPostgresRollingDeployDoesNotAssignPositionZero(t *testing.T) {
	b, pool := newOrderBus(t)
	pending := runEvent("pending", 1)
	pending.Time = time.Now().UTC()
	body, err := json.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `SELECT orchestration_event_append($1, $2, $3, $4, $5, $6, $7)`,
		pending.Tenant, pending.Channel, pending.Type, pending.Run, int64(pending.Seq), pending.ID, string(body)); err != nil {
		t.Fatal(err)
	}
	var top int64
	if err := pool.QueryRow(t.Context(), `SELECT top FROM orchestration_event_tenants WHERE tenant = $1`, pending.Tenant).Scan(&top); err != nil || top != 0 {
		t.Fatalf("tenant top = %d, %v; want zero before the event is positioned", top, err)
	}
	// Model an event committed by the vulnerable release before this one
	// migrated: its negative event exists without a tenant counter.
	if _, err := pool.Exec(t.Context(), `DELETE FROM orchestration_event_tenants WHERE tenant = $1`, pending.Tenant); err != nil {
		t.Fatal(err)
	}
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(t.Context(), `SELECT top FROM orchestration_event_tenants WHERE tenant = $1`, pending.Tenant).Scan(&top); err != nil || top != 0 {
		t.Fatalf("migrated tenant top = %d, %v; want zero before the event is positioned", top, err)
	}

	oldMigrate(t, pool)
	if err := oldPublish(t.Context(), pool, runEvent("old", 1)); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(t.Context(), runEvent("current", 1)); err != nil {
		t.Fatal(err)
	}
	var zero int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM orchestration_events WHERE tenant = $1 AND tseq = 0`, pending.Tenant).Scan(&zero); err != nil || zero != 0 {
		t.Fatalf("events at position zero = %d, %v; want none", zero, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := observe(ctx, b, "observer", 3)
	wantEveryEventOnceInOrder(t, o.wait(t), map[string]uint64{"pending": 1, "old": 1, "current": 1})
}

// A publisher that stopped after writing its event and before positioning
// it leaves the event without a position. A process reading the tenant
// positions it within a few poll intervals.
func TestPostgresAnEventLeftWithoutAPositionGetsOne(t *testing.T) {
	b, pool := newOrderBus(t)
	s, err := b.Subscribe(t.Context(), all)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	e := runEvent("run_1", 1)
	e.Time = time.Now().UTC()
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `SELECT orchestration_event_append($1, $2, $3, $4, $5, $6, $7)`,
		e.Tenant, e.Channel, e.Type, e.Run, int64(e.Seq), e.ID, string(body)); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	got, err := s.Recv(wait)
	if err != nil {
		t.Fatalf("the event left without a position was never read: %v", err)
	}
	if got.ID != e.ID {
		t.Fatalf("read %s, want %s", got.ID, e.ID)
	}
	var tseq int64
	if err := pool.QueryRow(t.Context(), `SELECT tseq FROM orchestration_events WHERE event_id = $1`, e.ID).Scan(&tseq); err != nil || tseq != 1 {
		t.Fatalf("position = %d, %v; want 1", tseq, err)
	}
}

// Readers are woken by NOTIFY, not by their poll: with a poll of a minute a
// reader still reads at once what this release publishes and what a process
// of v0.81.2 publishes. A reader of v0.81.2, listening on the one channel it
// knows, is still told about this release's publishes, with the tenant as
// the payload.
func TestPostgresPublishesWakeReadersOfEitherRelease(t *testing.T) {
	b, pool := newOrderBus(t, bus.WithPollInterval(time.Minute))

	legacy, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = legacy.Exec(context.Background(), `UNLISTEN *`)
		legacy.Release()
	}()
	if _, err := legacy.Exec(t.Context(), `LISTEN orchestration_events`); err != nil {
		t.Fatal(err)
	}

	s, err := b.Subscribe(t.Context(), all)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	recv := func(what string) event.Envelope {
		t.Helper()
		wait, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		e, err := s.Recv(wait)
		if err != nil {
			t.Fatalf("%s was not read before the poll: %v", what, err)
		}
		return e
	}

	if err := b.Publish(t.Context(), runEvent("run_1", 1)); err != nil {
		t.Fatal(err)
	}
	if e := recv("this release's publish"); e.Run != "run_1" {
		t.Fatalf("read %s, want run_1", e.Run)
	}
	wait, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	n, err := legacy.Conn().WaitForNotification(wait)
	if err != nil {
		t.Fatalf("a v0.81.2 reader was not told: %v", err)
	}
	if n.Payload != "acme" {
		t.Fatalf("legacy payload = %q, want the tenant", n.Payload)
	}

	if err := oldPublish(t.Context(), pool, runEvent("run_2", 1)); err != nil {
		t.Fatal(err)
	}
	if e := recv("a v0.81.2 process's publish"); e.Run != "run_2" {
		t.Fatalf("read %s, want run_2", e.Run)
	}
}
