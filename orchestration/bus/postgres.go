package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/urmzd/humagen-sdk/orchestration/event"
)

// pgSchema is everything the Postgres bus owns. The tables of the agent-keyed
// bus it replaced (orchestration_bus_runs, orchestration_bus_events) are not touched or read.
//
// orchestration_event_runs holds each run's high-water mark and the time of its last
// event, which the sweep ages runs out by.
//
// orchestration_event_tenants holds each tenant's last position (top). It is never
// swept, so a position is never handed out twice, even after every event of
// the tenant has aged out.
//
// orchestration_events is the retained window, and the outbox consumer groups read.
// tseq is an event's position among its tenant's events, the cursor every
// reader scans by. id is the append order across every tenant, kept for
// retention and the sweep. A run event (seq > 0) is unique by (tenant, run,
// seq); every other event (seq = 0) by (tenant, event_id).
//
// Publishing is two steps, so that publishers of one tenant never wait on
// each other:
//
//   - orchestration_event_append writes the event with no position yet: a
//     unique negative tseq (from orchestration_events_unpositioned_seq),
//     which no reader scans, since cursors start at zero. The only row it
//     locks after the tenant's one-time counter initialization is its run's
//     high-water mark, so publishes to one tenant, from any process and in
//     any caller's transaction, commit in parallel; only publishes to the
//     same run wait on each other, and a run has one writer. The counter
//     starts at zero before a negative event can commit; PublishTx creates it
//     in a short transaction so concurrent outbox transactions do not wait.
//     It names no sequence of the table's own: a table renamed from an older
//     name keeps its id sequence under that older name.
//   - orchestration_event_position runs after the append committed, in a short
//     transaction of its own. Under the tenant's advisory lock it numbers
//     every committed event of the tenant that has no position yet, in id
//     order, from the tenant's top, and trims the rings those events joined.
//     Positions commit together and before the lock passes on, so a reader
//     scanning "tseq > cursor" never steps over a position that commits late.
//
// orchestration_event_publish is the one step publish of earlier releases,
// kept for their processes during a rolling deploy. It numbers its event
// under the same lock and from the same top, so positions stay ordered when
// old and new processes publish to one tenant together.
//
// Nothing that writes an event sends NOTIFY: a process wakes readers in a
// transaction of its own once positions committed (see Postgres.wake), and
// each tenant has its own channel (orchestration_event_channel). Only
// orchestration_event_publish still notifies inside its transaction, as
// earlier releases did.
//
// orchestration_consumers is each consumer group's cursor and lease, per tenant.
//
// orchestration_dead_events is each consumer group's dead events, per tenant
// (Groups): at most MaxDead for each, by position. They outlive the events'
// retention, since a person decides what becomes of them.
//
// A table created before positions existed gains tseq here, numbered per
// tenant in id order, which is the order its rows committed in.
const pgSchema = `
CREATE TABLE IF NOT EXISTS orchestration_event_runs (
	tenant     text        NOT NULL,
	run        text        NOT NULL,
	top        bigint      NOT NULL,
	updated_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (tenant, run)
);

CREATE TABLE IF NOT EXISTS orchestration_event_tenants (
	tenant text   PRIMARY KEY,
	top    bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS orchestration_events (
	id       bigserial   PRIMARY KEY,
	tenant   text        NOT NULL,
	tseq     bigint,
	channel  text        NOT NULL,
	type     text        NOT NULL,
	run      text        NOT NULL DEFAULT '',
	seq      bigint      NOT NULL DEFAULT 0,
	event_id text        NOT NULL,
	body     text        NOT NULL,
	at       timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE orchestration_events ADD COLUMN IF NOT EXISTS tseq bigint;
UPDATE orchestration_events e SET tseq = n.base + n.rn
	FROM (SELECT f.id,
			row_number() OVER (PARTITION BY f.tenant ORDER BY f.id) AS rn,
			COALESCE((SELECT max(x.tseq) FROM orchestration_events x WHERE x.tenant = f.tenant AND x.tseq > 0), 0) AS base
		FROM orchestration_events f WHERE f.tseq IS NULL) n
	WHERE e.id = n.id;
INSERT INTO orchestration_event_tenants (tenant, top)
	SELECT tenant, max(GREATEST(tseq, 0)) FROM orchestration_events GROUP BY tenant
	ON CONFLICT (tenant) DO UPDATE SET top = GREATEST(orchestration_event_tenants.top, EXCLUDED.top);
UPDATE orchestration_event_tenants SET top = 0 WHERE top < 0;
ALTER TABLE orchestration_events ALTER COLUMN tseq SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS orchestration_events_run_seq ON orchestration_events (tenant, run, seq) WHERE seq > 0;
CREATE UNIQUE INDEX IF NOT EXISTS orchestration_events_event_id ON orchestration_events (tenant, event_id) WHERE seq = 0;
CREATE UNIQUE INDEX IF NOT EXISTS orchestration_events_tenant_tseq ON orchestration_events (tenant, tseq);
CREATE INDEX IF NOT EXISTS orchestration_events_channel ON orchestration_events (tenant, channel, id);
CREATE INDEX IF NOT EXISTS orchestration_events_run ON orchestration_events (tenant, run, id);
CREATE INDEX IF NOT EXISTS orchestration_events_at ON orchestration_events (at);
CREATE INDEX IF NOT EXISTS orchestration_events_unpositioned ON orchestration_events (tenant, id) WHERE tseq < 0;
CREATE SEQUENCE IF NOT EXISTS orchestration_events_unpositioned_seq;

CREATE TABLE IF NOT EXISTS orchestration_consumers (
	"group"     text        NOT NULL,
	tenant      text        NOT NULL,
	cursor      bigint      NOT NULL DEFAULT 0,
	owner       text        NOT NULL DEFAULT '',
	lease_until timestamptz NOT NULL DEFAULT '-infinity',
	PRIMARY KEY ("group", tenant)
);

CREATE TABLE IF NOT EXISTS orchestration_dead_events (
	"group" text        NOT NULL,
	tenant  text        NOT NULL,
	pos     bigint      NOT NULL,
	body    text        NOT NULL,
	error   text        NOT NULL,
	tries   int         NOT NULL,
	at      timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY ("group", tenant, pos)
);

CREATE OR REPLACE FUNCTION orchestration_event_channel(p_tenant text)
RETURNS text LANGUAGE sql STABLE AS $$
	SELECT 'orchestration_events.' || to_hex(hashtextextended(current_schema() || ':' || p_tenant, 0))
$$;

CREATE OR REPLACE FUNCTION orchestration_event_part(p_run text, p_channel text, p_parts int)
RETURNS int LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
	SELECT ((('x' || encode(substr(sha256(convert_to(CASE WHEN p_run <> '' THEN p_run ELSE p_channel END, 'UTF8')), 1, 8), 'hex'))::bit(64)::bigint
		& 9223372036854775807) % p_parts)::int
$$;

CREATE OR REPLACE FUNCTION orchestration_event_append(p_tenant text, p_channel text, p_type text, p_run text, p_seq bigint, p_event_id text, p_body text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
	v_id bigint;
BEGIN
	IF p_seq > 0 THEN
		INSERT INTO orchestration_event_runs AS r (tenant, run, top, updated_at) VALUES (p_tenant, p_run, p_seq, now())
			ON CONFLICT (tenant, run) DO UPDATE SET top = EXCLUDED.top, updated_at = EXCLUDED.updated_at
			WHERE r.top < EXCLUDED.top;
		IF NOT FOUND THEN
			RETURN NULL;
		END IF;
	END IF;
	INSERT INTO orchestration_event_tenants (tenant, top) VALUES (p_tenant, 0)
		ON CONFLICT DO NOTHING;
	INSERT INTO orchestration_events (tenant, tseq, channel, type, run, seq, event_id, body)
		VALUES (p_tenant, -nextval('orchestration_events_unpositioned_seq'), p_channel, p_type, p_run, GREATEST(p_seq, 0), p_event_id, p_body)
		ON CONFLICT DO NOTHING
		RETURNING id INTO v_id;
	RETURN v_id;
END
$$;

CREATE OR REPLACE FUNCTION orchestration_event_position(p_tenant text, p_wait boolean, p_limit int, p_retention int)
RETURNS int LANGUAGE plpgsql AS $$
DECLARE
	v_key bigint := hashtextextended('orchestration_events:' || current_schema() || ':' || p_tenant, 0);
	v_ids bigint[];
	v_top bigint;
	v_n   int;
	v_run text;
	v_ch  text;
BEGIN
	IF NOT EXISTS (SELECT 1 FROM orchestration_events WHERE tenant = p_tenant AND tseq < 0) THEN
		RETURN 0;
	END IF;
	IF p_wait THEN
		PERFORM pg_advisory_xact_lock(v_key);
	ELSIF NOT pg_try_advisory_xact_lock(v_key) THEN
		RETURN 0;
	END IF;
	SELECT array_agg(s.id ORDER BY s.id) INTO v_ids FROM (
		SELECT id FROM orchestration_events WHERE tenant = p_tenant AND tseq < 0
		ORDER BY id LIMIT p_limit FOR UPDATE) s;
	IF v_ids IS NULL THEN
		RETURN 0;
	END IF;
	v_n := cardinality(v_ids);
	INSERT INTO orchestration_event_tenants AS t (tenant, top) VALUES (p_tenant, v_n)
		ON CONFLICT (tenant) DO UPDATE SET top = GREATEST(t.top, 0) + v_n
		RETURNING top INTO v_top;
	UPDATE orchestration_events e SET tseq = v_top - v_n + u.n
		FROM unnest(v_ids) WITH ORDINALITY AS u(id, n) WHERE e.id = u.id;
	FOR v_run IN SELECT DISTINCT x.run FROM orchestration_events x WHERE x.id = ANY(v_ids) AND x.seq > 0 LOOP
		DELETE FROM orchestration_events e
			WHERE e.tenant = p_tenant AND e.run = v_run AND e.seq > 0
			AND e.seq < (SELECT x.seq FROM orchestration_events x
				WHERE x.tenant = p_tenant AND x.run = v_run AND x.seq > 0
				ORDER BY x.seq DESC OFFSET p_retention - 1 LIMIT 1);
	END LOOP;
	FOR v_ch IN SELECT DISTINCT x.channel FROM orchestration_events x WHERE x.id = ANY(v_ids) AND x.seq = 0 LOOP
		DELETE FROM orchestration_events e
			WHERE e.tenant = p_tenant AND e.channel = v_ch AND e.seq = 0
			AND e.id < (SELECT x.id FROM orchestration_events x
				WHERE x.tenant = p_tenant AND x.channel = v_ch AND x.seq = 0
				ORDER BY x.id DESC OFFSET p_retention - 1 LIMIT 1);
	END LOOP;
	RETURN v_n;
END
$$;

CREATE OR REPLACE FUNCTION orchestration_event_publish(p_tenant text, p_channel text, p_type text, p_run text, p_seq bigint, p_event_id text, p_body text, p_retention int)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
	v_top  bigint;
	v_tseq bigint;
BEGIN
	PERFORM pg_advisory_xact_lock(hashtextextended('orchestration_events:' || current_schema() || ':' || p_tenant, 0));
	IF p_seq > 0 THEN
		SELECT r.top INTO v_top FROM orchestration_event_runs r WHERE r.tenant = p_tenant AND r.run = p_run;
		IF v_top IS NOT NULL AND p_seq <= v_top THEN
			RETURN false;
		END IF;
	ELSIF EXISTS (SELECT 1 FROM orchestration_events x WHERE x.tenant = p_tenant AND x.event_id = p_event_id AND x.seq = 0) THEN
		RETURN false;
	END IF;
	INSERT INTO orchestration_event_tenants AS t (tenant, top) VALUES (p_tenant, 1)
		ON CONFLICT (tenant) DO UPDATE SET top = GREATEST(t.top, 0) + 1
		RETURNING top INTO v_tseq;
	INSERT INTO orchestration_events (tenant, tseq, channel, type, run, seq, event_id, body)
		VALUES (p_tenant, v_tseq, p_channel, p_type, p_run, GREATEST(p_seq, 0), p_event_id, p_body)
		ON CONFLICT DO NOTHING;
	IF NOT FOUND THEN
		RETURN false;
	END IF;
	IF p_seq > 0 THEN
		INSERT INTO orchestration_event_runs AS r (tenant, run, top, updated_at) VALUES (p_tenant, p_run, p_seq, now())
			ON CONFLICT (tenant, run) DO UPDATE SET top = GREATEST(r.top, EXCLUDED.top), updated_at = EXCLUDED.updated_at;
		DELETE FROM orchestration_events e
			WHERE e.tenant = p_tenant AND e.run = p_run AND e.seq > 0
			AND e.seq < (SELECT x.seq FROM orchestration_events x
				WHERE x.tenant = p_tenant AND x.run = p_run AND x.seq > 0
				ORDER BY x.seq DESC OFFSET p_retention - 1 LIMIT 1);
	ELSE
		DELETE FROM orchestration_events e
			WHERE e.tenant = p_tenant AND e.channel = p_channel AND e.seq = 0
			AND e.id < (SELECT x.id FROM orchestration_events x
				WHERE x.tenant = p_tenant AND x.channel = p_channel AND x.seq = 0
				ORDER BY x.id DESC OFFSET p_retention - 1 LIMIT 1);
	END IF;
	PERFORM pg_notify('orchestration_events', p_tenant);
	PERFORM pg_notify(orchestration_event_channel(p_tenant), '');
	RETURN true;
END
$$;
`

// pgMigrateLock is the advisory lock Migrate holds, the one every orchestration store
// takes, so two processes starting together do not race on the catalog.
const pgMigrateLock = 0x6d616e64

// pgLegacyChannel is the one LISTEN/NOTIFY channel earlier releases woke
// every reader on, with the tenant as the payload. Wake still notifies it,
// so a process of an earlier release reading during a rolling deploy hears
// what this one publishes. This release listens only on each tenant's own
// channel (orchestration_event_channel).
const pgLegacyChannel = "orchestration_events"

// listeningPollFactor stretches a reader's safety poll while the LISTEN
// connection is healthy.
const listeningPollFactor = 20

// positionBatch bounds how many events one positioning transaction numbers.
const positionBatch = 1000

// Postgres is a bus on tables in the database a deployment already has.
//
// A publish writes its event with no position, locking nothing another
// run's publisher locks, so publishes to one tenant commit in parallel. Once it committed, the tenant's committed events that have no
// position yet get theirs in one short transaction under the tenant's
// advisory lock (see pgSchema). The batch orders committed events by ID.
// Lower positions are visible by the time a higher one is, so a reader
// never skips an event: the guarantee consumer group cursors rely on.
// Idempotent replay and dedupe happen in the write; retention is trimmed
// as positions are given.
//
// Readers are one goroutine per subscription. Each scans orchestration_events by
// position (tseq), narrowed in SQL to its tenant, channels and run, then
// waits for a NOTIFY on its tenant's own channel (one LISTEN connection per
// bus, held while anything is subscribed, listening to the tenants read in
// this process only) or the poll interval. A NOTIFY is sent once per
// positioning transaction, after it committed, never from inside a write.
//
// Consumer groups keep their cursors and leases in orchestration_consumers. A lease
// is timed by the database's clock, so replicas whose clocks drift agree on
// when it expires.
//
// Events are durable rows until retention trims them or a sweep finds them
// older than WithIndexTTL (24 hours by default). Those rows reach the
// database's WAL, replicas and backups like any other.
//
// It does not own the pool. Call Migrate once before first use.
type Postgres struct {
	pool      *pgxpool.Pool
	retention int
	backlog   int
	poll      time.Duration
	ttl       time.Duration
	opts      options
	hub       *pgHub
	commits   *pgCommits
	// parts holds the part leases known to have a row, so a renewal does
	// not look for one again.
	parts sync.Map

	mu    sync.Mutex
	swept time.Time
}

var (
	_ Bus         = (*Postgres)(nil)
	_ TxPublisher = (*Postgres)(nil)
	_ Groups      = (*Postgres)(nil)
)

// NewPostgres returns a bus on pool. It honours WithRetention, WithBacklog,
// WithPollInterval, WithIndexTTL, WithMaxHops and WithLease, and does not
// touch the database.
func NewPostgres(pool *pgxpool.Pool, opts ...Option) *Postgres {
	o := newOptions(opts)
	p := &Postgres{
		pool:      pool,
		retention: o.retention,
		backlog:   o.backlog,
		poll:      o.poll,
		ttl:       o.indexTTL,
		opts:      o,
		swept:     time.Now(),
	}
	p.hub = &pgHub{pool: pool, retry: o.poll, positionLeft: p.positionLeft}
	p.commits = &pgCommits{p: p, most: o.poll}
	return p
}

// Migrate creates the tables and the publish functions, and numbers the
// rows of a table created before positions existed. It is idempotent and
// safe to run from every replica at startup, while processes of the
// previous release still publish and read.
func (p *Postgres) Migrate(ctx context.Context) error {
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(pgMigrateLock)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, pgSchema)
		return err
	})
	if err != nil {
		return fmt.Errorf("bus: migrate: %w", err)
	}
	return nil
}

// Publish implements Bus. It returns once e has its position, so a reader
// that starts after it returns finds e.
func (p *Postgres) Publish(ctx context.Context, e event.Envelope) error {
	if _, err := p.append(ctx, p.pool, e, false); err != nil {
		return err
	}
	// Position even when the write was a no-op: a retry of a publish whose
	// positioning failed still finds its event there.
	if err := p.position(ctx, e.Tenant, true); err != nil {
		return err
	}
	p.sweep(ctx)
	return nil
}

// PublishTx implements TxPublisher: it writes e in tx, the caller's
// transaction, so the state change tx makes and the event announcing it
// commit together or not at all. A rollback leaves no event and hands out
// no position.
//
// It takes no lock another publisher of the tenant waits on: other
// publishes to the tenant, from any process and in any transaction, go on
// while tx is open. e gets its position after tx commits:
// this bus watches for the commit and positions e within milliseconds of
// it. If this process stops first, any process reading the tenant
// positions e within 20 poll intervals (5 seconds by default). Readers see
// e then.
//
// tx must be on the database and schema this bus was migrated in. The
// retention sweep is left to the next Publish.
func (p *Postgres) PublishTx(ctx context.Context, tx pgx.Tx, e event.Envelope) error {
	if tx == nil {
		return fmt.Errorf("%w: no transaction to publish %q in", ErrInvalid, e.ID)
	}
	xact, err := p.append(ctx, tx, e, true)
	if err != nil {
		return err
	}
	if xact != 0 {
		p.commits.watch(e.Tenant, xact)
	}
	return nil
}

// querier is what a publish runs on: the pool, or a caller's transaction.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// append validates e and writes it on q with no position. With xact set it
// returns the id of the transaction that wrote it, zero when the write was
// a no-op (an event the bus has already seen).
func (p *Postgres) append(ctx context.Context, q querier, e event.Envelope, xact bool) (int64, error) {
	if err := normalize(&e, p.opts); err != nil {
		return 0, err
	}
	if e.Seq > maxPos {
		return 0, fmt.Errorf("%w: sequence %d does not fit in a bigint", ErrInvalid, e.Seq)
	}
	body, err := json.Marshal(e)
	if err != nil {
		return 0, fmt.Errorf("bus: encode %s %q: %w", e.Type, e.ID, err)
	}
	// Keep established tenants on the caller's connection, even when
	// transactions occupy every pool slot. Only a new tenant needs an
	// independent commit so concurrent outboxes can overlap. Bound the
	// acquisition too, so saturation cannot deadlock the first publishers.
	if xact {
		var exists bool
		if err := q.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM orchestration_event_tenants WHERE tenant = $1)", e.Tenant).Scan(&exists); err != nil {
			return 0, fmt.Errorf("bus: check tenant counter: %w", err)
		}
		if !exists {
			initCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_, err := p.pool.Exec(initCtx, "INSERT INTO orchestration_event_tenants (tenant, top) VALUES ($1, 0) ON CONFLICT DO NOTHING", e.Tenant)
			cancel()
			if err != nil {
				return 0, fmt.Errorf("bus: initialize tenant counter: %w", err)
			}
		}
	}
	var (
		id  *int64
		txn int64
	)
	args := []any{e.Tenant, e.Channel, e.Type, e.Run, int64(e.Seq), e.ID, string(body)}
	if xact {
		err = q.QueryRow(ctx, `SELECT a.id, CASE WHEN a.id IS NULL THEN 0 ELSE pg_current_xact_id()::text::bigint END
FROM orchestration_event_append($1, $2, $3, $4, $5, $6, $7) AS a(id)`, args...).Scan(&id, &txn)
	} else {
		err = q.QueryRow(ctx, `SELECT orchestration_event_append($1, $2, $3, $4, $5, $6, $7)`, args...).Scan(&id)
	}
	if err != nil {
		return 0, fmt.Errorf("bus: publish %s %q on %s: %w", e.Type, e.ID, e.Channel, err)
	}
	return txn, nil
}

// position gives tenant's committed events that have no position theirs,
// in batches, then wakes the tenant's readers in every process if it
// numbered any. With wait it waits for another process positioning the
// tenant, and then positions what that one left; without, it leaves the
// tenant to that process.
func (p *Postgres) position(ctx context.Context, tenant string, wait bool) error {
	total := 0
	for {
		var n int
		err := p.pool.QueryRow(ctx, `SELECT orchestration_event_position($1, $2, $3, $4)`,
			tenant, wait, positionBatch, p.retention).Scan(&n)
		if err != nil {
			return fmt.Errorf("bus: position %s: %w", tenant, err)
		}
		total += n
		if n < positionBatch {
			break
		}
	}
	if total == 0 {
		return nil
	}
	return p.wake(ctx, []string{tenant})
}

// positionLeft positions what publishers that stopped between their write
// and its positioning left behind, for the tenants this process reads. It
// waits on no other process, and a failure is left to the next round.
func (p *Postgres) positionLeft(ctx context.Context, tenants []string) {
	rows, err := p.pool.Query(ctx, `SELECT t FROM unnest($1::text[]) AS t
WHERE orchestration_event_position(t, false, $2, $3) > 0`, tenants, positionBatch, p.retention)
	if err != nil {
		return
	}
	numbered, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(numbered) == 0 {
		return
	}
	_ = p.wake(ctx, numbered)
}

// wake tells the readers of tenants, in every process, that new positions
// committed: one NOTIFY on each tenant's own channel, and one on the legacy
// channel for processes of an earlier release. It runs in a transaction of
// its own that writes nothing. Postgres serializes the commits of every
// transaction that notifies, across the whole server; a transaction that
// writes nothing commits without waiting for its WAL to reach disk, so
// this holds that lock for far less time than a NOTIFY inside a write did.
func (p *Postgres) wake(ctx context.Context, tenants []string) error {
	_, err := p.pool.Exec(ctx, `SELECT pg_notify(orchestration_event_channel(t), ''), pg_notify('`+pgLegacyChannel+`', t)
FROM unnest($1::text[]) AS t`, tenants)
	if err != nil {
		return fmt.Errorf("bus: wake readers of %v: %w", tenants, err)
	}
	return nil
}

// sweep forgets runs and events older than the TTL. A failure is ignored:
// the next sweep tries again.
func (p *Postgres) sweep(ctx context.Context) {
	p.mu.Lock()
	due := time.Since(p.swept) >= p.ttl/4
	if due {
		p.swept = time.Now()
	}
	p.mu.Unlock()
	if !due {
		return
	}
	cutoff := time.Now().Add(-p.ttl)
	_, _ = p.pool.Exec(ctx, `DELETE FROM orchestration_events WHERE at < $1`, cutoff)
	_, _ = p.pool.Exec(ctx, `DELETE FROM orchestration_event_runs WHERE updated_at < $1`, cutoff)
}

// Subscribe implements Bus.
func (p *Postgres) Subscribe(ctx context.Context, sub Subscription) (Stream, error) {
	if err := validate(sub); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sub.From > maxPos {
		return nil, fmt.Errorf("%w: cursor %d does not fit in a bigint", ErrInvalid, sub.From)
	}
	return p.open(ctx, sub, 0), nil
}

// open starts a reader of sub after the position after.
func (p *Postgres) open(ctx context.Context, sub Subscription, after uint64) *pgStream {
	readCtx, cancel := context.WithCancel(ctx) //nolint:gosec // G118: kept on the stream and called by Close
	s := &pgStream{
		p:      p,
		sub:    sub,
		ch:     make(chan Delivery, p.backlog),
		cancel: cancel,
		closed: make(chan struct{}),
		done:   make(chan struct{}),
	}
	if sub.matchesNothing() {
		go func() {
			defer close(s.done)
			<-readCtx.Done()
			s.err = ErrClosed
		}()
	} else {
		wake, unsubscribe := p.hub.subscribe(sub.Tenant)
		go s.read(readCtx, int64(after), wake, unsubscribe) //nolint:gosec // bus positions are BIGSERIAL ids, never negative
	}
	if done := ctx.Done(); done != nil {
		go func() {
			select {
			case <-done:
				_ = s.Close()
			case <-s.closed:
			}
		}()
	}
	return s
}

// Consume implements Bus.
func (p *Postgres) Consume(ctx context.Context, group string, sub Subscription) (GroupStream, error) {
	if err := validateGroup(group, sub); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sub.From > maxPos {
		return nil, fmt.Errorf("%w: cursor %d does not fit in a bigint", ErrInvalid, sub.From)
	}
	return newGroupStream(ctx, p, group, sub, p.opts.lease), nil
}

// claim implements leases. A group seen for the first time starts at the
// oldest event retained.
func (p *Postgres) claim(ctx context.Context, group, lease, tenant, owner string, ttl time.Duration) (uint64, bool, error) {
	if lease != group {
		key := lease + "\x00" + tenant
		if _, known := p.parts.Load(key); !known {
			cursor, ok, err := p.claimNewPart(ctx, group, lease, tenant, owner, ttl)
			if err != nil {
				return 0, false, err
			}
			p.parts.Store(key, struct{}{})
			if ok {
				return cursor, true, nil
			}
		}
	}
	var cursor int64
	err := p.pool.QueryRow(ctx, `INSERT INTO orchestration_consumers ("group", tenant, cursor, owner, lease_until)
VALUES ($1, $2, 0, $3, now() + $4 * interval '1 millisecond')
ON CONFLICT ("group", tenant) DO UPDATE SET owner = EXCLUDED.owner, lease_until = EXCLUDED.lease_until
WHERE orchestration_consumers.owner = EXCLUDED.owner OR orchestration_consumers.owner = '' OR orchestration_consumers.lease_until < now()
RETURNING cursor`, lease, tenant, owner, ttl.Milliseconds()).Scan(&cursor)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return 0, false, nil
	case err != nil:
		return 0, false, fmt.Errorf("bus: claim %s for %s: %w", lease, tenant, err)
	}
	return uint64(cursor), true, nil //nolint:gosec // bus positions are BIGSERIAL ids, never negative
}

// claimNewPart takes the lease on one part of a tenant that has no row yet,
// starting it at the lowest cursor group keeps on the tenant, whole or in
// parts. ok is false when the row exists already; the ordinary claim
// decides then. The lowest cursor is looked for only when no row exists,
// once per part.
func (p *Postgres) claimNewPart(ctx context.Context, group, lease, tenant, owner string, ttl time.Duration) (uint64, bool, error) {
	var cursor int64
	err := p.pool.QueryRow(ctx, `INSERT INTO orchestration_consumers ("group", tenant, cursor, owner, lease_until)
SELECT $1, $2, COALESCE((SELECT min(c.cursor) FROM orchestration_consumers c
	WHERE c.tenant = $2 AND (c."group" = $5 OR starts_with(c."group", $5 || $6))), 0),
	$3, now() + $4 * interval '1 millisecond'
WHERE NOT EXISTS (SELECT 1 FROM orchestration_consumers WHERE "group" = $1 AND tenant = $2)
ON CONFLICT ("group", tenant) DO NOTHING
RETURNING cursor`, lease, tenant, owner, ttl.Milliseconds(), group, partSeparator).Scan(&cursor)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return 0, false, nil
	case err != nil:
		return 0, false, fmt.Errorf("bus: claim %s for %s: %w", lease, tenant, err)
	}
	return uint64(cursor), true, nil //nolint:gosec // bus positions are BIGSERIAL ids, never negative
}

// commit implements leases.
func (p *Postgres) commit(ctx context.Context, lease, tenant, owner string, pos uint64) (bool, error) {
	tag, err := p.pool.Exec(ctx, `UPDATE orchestration_consumers SET cursor = GREATEST(cursor, $4)
WHERE "group" = $1 AND tenant = $2 AND owner = $3`, lease, tenant, owner, int64(pos)) //nolint:gosec // bus positions are BIGSERIAL ids, never negative
	if err != nil {
		return false, fmt.Errorf("bus: commit %s for %s: %w", lease, tenant, err)
	}
	return tag.RowsAffected() == 1, nil
}

// release implements leases.
func (p *Postgres) release(ctx context.Context, lease, tenant, owner string) error {
	_, err := p.pool.Exec(ctx, `UPDATE orchestration_consumers SET owner = '', lease_until = '-infinity'
WHERE "group" = $1 AND tenant = $2 AND owner = $3`, lease, tenant, owner)
	if err != nil {
		return fmt.Errorf("bus: release %s for %s: %w", lease, tenant, err)
	}
	return nil
}

// read implements leases.
func (p *Postgres) read(ctx context.Context, sub Subscription, after uint64) (positioned, error) {
	return p.open(ctx, sub, after), nil
}

// pgStream is one subscription: a reader goroutine filling a bounded buffer.
type pgStream struct {
	p   *Postgres
	sub Subscription
	ch  chan Delivery

	once   sync.Once
	cancel context.CancelFunc
	closed chan struct{}
	done   chan struct{}
	err    error
}

var _ Stream = (*pgStream)(nil)

// Recv implements Stream.
func (s *pgStream) Recv(ctx context.Context) (event.Envelope, error) {
	d, err := s.next(ctx)
	return d.Event, err
}

// next returns the next event with its position.
func (s *pgStream) next(ctx context.Context) (Delivery, error) {
	return recv(ctx, s.ch, s.closed, s.done, func() error { return s.err })
}

// Close implements Stream. It waits for the reader, so nothing outlives it.
func (s *pgStream) Close() error {
	s.once.Do(func() {
		close(s.closed)
		s.cancel()
	})
	<-s.done
	return nil
}

// read scans the tenant's events after the position after, from the start
// of what is retained when it is zero, and then keeps scanning as rows
// arrive.
func (s *pgStream) read(ctx context.Context, after int64, wake <-chan struct{}, unsubscribe func()) {
	defer close(s.done)
	defer unsubscribe()

	for {
		if err := ctx.Err(); err != nil {
			s.err = ErrClosed
			return
		}
		n, err := s.batch(ctx, &after)
		if err != nil {
			if ctx.Err() != nil {
				s.err = ErrClosed
			} else {
				s.err = err
			}
			return
		}
		if n == readBatch {
			continue
		}
		wait := s.p.poll
		if s.p.hub.listening.Load() {
			wait *= listeningPollFactor
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
		case <-wake:
			t.Stop()
		case <-t.C:
		}
	}
}

// pgQuery reads a bounded page before applying the part. Keeping the part out
// of this query lets batch advance its scan cursor over rows assigned to other
// parts instead of repeating the same filtered scan on every wake. Accepts
// decides the part and the remaining subscription predicates.
var pgQuery = `SELECT tseq, body FROM orchestration_events
WHERE tseq > $1 AND tenant = $2
AND (seq = 0 OR seq > $3)
AND ($4 = '' OR run = $4)
AND EXISTS (SELECT 1 FROM unnest($5::text[]) AS p(prefix) WHERE starts_with(channel, p.prefix))
ORDER BY tseq LIMIT ` + strconv.Itoa(readBatch)

// batch reads one page after the cursor and hands what the subscription
// accepts to the consumer, advancing the cursor past every row it read.
func (s *pgStream) batch(ctx context.Context, after *int64) (int, error) {
	rows, err := s.p.pool.Query(ctx, pgQuery, *after, s.sub.Tenant, int64(s.sub.From), s.sub.Run, s.sub.Channels) //nolint:gosec // bus positions are BIGSERIAL ids, never negative
	if err != nil {
		return 0, fmt.Errorf("bus: read %s: %w", s.sub.Tenant, err)
	}
	type row struct {
		id   int64
		e    event.Envelope
		keep bool
	}
	var page []row
	for rows.Next() {
		var (
			id   int64
			body string
		)
		if err := rows.Scan(&id, &body); err != nil {
			rows.Close()
			return 0, fmt.Errorf("bus: read %s: %w", s.sub.Tenant, err)
		}
		var e event.Envelope
		if err := json.Unmarshal([]byte(body), &e); err != nil {
			rows.Close()
			return 0, fmt.Errorf("bus: decode row %d: %w", id, err)
		}
		page = append(page, row{id: id, e: e, keep: s.sub.Accepts(e)})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("bus: read %s: %w", s.sub.Tenant, err)
	}
	for _, r := range page {
		*after = r.id
		if !r.keep {
			continue
		}
		select {
		case s.ch <- Delivery{Event: r.e, Pos: uint64(r.id)}: //nolint:gosec // bus positions are BIGSERIAL ids, never negative
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return len(page), nil
}

// pgHub multiplexes one LISTEN connection across every live reader of a bus.
// It listens only while something is subscribed, and only on the channels
// of the tenants its readers read (orchestration_event_channel), so a
// process is not woken for a tenant it does not read. Every (re)connect
// wakes every reader, and a tenant's readers are woken once its channel is
// listened to, so nothing published while it was not is waited for.
//
// While it listens it also positions, every few poll intervals, what
// publishers that stopped between their write and its positioning left in
// the tenants it reads (positionLeft).
type pgHub struct {
	pool  *pgxpool.Pool
	retry time.Duration
	// positionLeft positions what stopped publishers left in tenants.
	positionLeft func(ctx context.Context, tenants []string)

	listening atomic.Bool

	mu     sync.Mutex
	subs   map[string]map[chan struct{}]struct{}
	count  int
	cancel context.CancelFunc
	// changed interrupts the wait for a notification when the set of
	// tenants read changes, so the connection listens to the new set.
	changed chan struct{}
}

// subscribe registers a reader of tenant and returns its wake channel and the
// function that removes it.
func (h *pgHub) subscribe(tenant string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	if h.subs == nil {
		h.subs = map[string]map[chan struct{}]struct{}{}
	}
	if h.changed == nil {
		h.changed = make(chan struct{}, 1)
	}
	if h.subs[tenant] == nil {
		h.subs[tenant] = map[chan struct{}]struct{}{}
		signal(h.changed)
	}
	h.subs[tenant][ch] = struct{}{}
	h.count++
	if h.count == 1 && h.pool != nil {
		ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // G118: kept on the hub and called when the last subscriber leaves
		h.cancel = cancel
		go h.listen(ctx)
	}
	h.mu.Unlock()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			delete(h.subs[tenant], ch)
			if len(h.subs[tenant]) == 0 {
				delete(h.subs, tenant)
				signal(h.changed)
			}
			h.count--
			if h.count == 0 && h.cancel != nil {
				h.cancel()
				h.cancel = nil
			}
		})
	}
}

// tenants returns the tenants read now.
func (h *pgHub) tenants() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.subs))
	for t := range h.subs {
		out = append(out, t)
	}
	return out
}

// wake signals the readers of tenant.
func (h *pgHub) wake(tenant string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs[tenant] {
		signal(ch)
	}
}

func (h *pgHub) wakeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, set := range h.subs {
		for ch := range set {
			signal(ch)
		}
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// listen holds a LISTEN connection until ctx ends, taking a new one retry
// after it fails, and positions what stopped publishers left meanwhile.
func (h *pgHub) listen(ctx context.Context) {
	go h.positionLoop(ctx)
	for ctx.Err() == nil {
		h.session(ctx)
		h.listening.Store(false)
		t := time.NewTimer(h.retry)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// positionLoop runs positionLeft for the tenants read, every
// listeningPollFactor poll intervals, until ctx ends.
func (h *pgHub) positionLoop(ctx context.Context) {
	tick := time.NewTicker(h.retry * listeningPollFactor)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if tenants := h.tenants(); len(tenants) > 0 && h.positionLeft != nil {
			h.positionLeft(ctx, tenants)
		}
	}
}

// session holds one LISTEN connection until it fails or ctx ends, keeping
// it listening to the channels of the tenants read.
func (h *pgHub) session(ctx context.Context) {
	pc, err := h.pool.Acquire(ctx)
	if err != nil {
		return
	}
	conn := pc.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()

	listened := map[string]string{} // tenant to channel
	tenantOf := map[string]string{} // channel to tenant
	first, stale := true, true
	for {
		if stale {
			added, err := h.relisten(ctx, conn, listened, tenantOf)
			if err != nil {
				return
			}
			stale = false
			h.listening.Store(true)
			if first {
				first = false
				h.wakeAll()
			} else {
				for _, t := range added {
					h.wake(t)
				}
			}
		}
		n, changed, err := h.wait(ctx, conn)
		stale = stale || changed
		if err != nil {
			if changed && ctx.Err() == nil && !conn.IsClosed() {
				continue
			}
			return
		}
		if t, ok := tenantOf[n.Channel]; ok {
			h.wake(t)
		}
	}
}

// relisten makes conn listen to the channels of the tenants read now and to
// no others, and returns the tenants it started listening to.
func (h *pgHub) relisten(ctx context.Context, conn *pgx.Conn, listened, tenantOf map[string]string) ([]string, error) {
	want := map[string]bool{}
	var added []string
	for _, t := range h.tenants() {
		want[t] = true
		if _, ok := listened[t]; !ok {
			added = append(added, t)
		}
	}
	var sql strings.Builder
	for t, ch := range listened {
		if !want[t] {
			sql.WriteString("UNLISTEN " + pgx.Identifier{ch}.Sanitize() + ";")
			delete(listened, t)
			delete(tenantOf, ch)
		}
	}
	if len(added) > 0 {
		rows, err := conn.Query(ctx, `SELECT t, orchestration_event_channel(t) FROM unnest($1::text[]) AS t`, added)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var t, ch string
			if err := rows.Scan(&t, &ch); err != nil {
				rows.Close()
				return nil, err
			}
			listened[t], tenantOf[ch] = ch, t
			sql.WriteString("LISTEN " + pgx.Identifier{ch}.Sanitize() + ";")
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	if sql.Len() == 0 {
		return added, nil
	}
	// The simple protocol runs them in one round trip and caches no
	// statement per channel.
	if _, err := conn.PgConn().Exec(ctx, sql.String()).ReadAll(); err != nil {
		return nil, err
	}
	return added, nil
}

// wait waits for one notification on conn. changed reports that the set of
// tenants read changed meanwhile, which also ends the wait early; conn is
// still usable then.
func (h *pgHub) wait(ctx context.Context, conn *pgx.Conn) (*pgconn.Notification, bool, error) {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop, done := make(chan struct{}), make(chan struct{})
	var changed bool
	go func() {
		defer close(done)
		select {
		case <-h.changed:
			if ctx.Err() != nil {
				// This connection is closing; the one listening after
				// it needs the news.
				signal(h.changed)
				return
			}
			changed = true
			cancel()
		case <-stop:
		}
	}()
	n, err := conn.WaitForNotification(waitCtx)
	close(stop)
	<-done
	if err == nil && n == nil {
		err = errors.New("bus: no notification")
	}
	return n, changed, err
}

// pgListen holds one LISTEN connection on channel until ctx ends, taking a
// new one retry after it fails. connected runs on every new connection once
// it listens, notified on every notification's payload. listening is true
// while a connection listens.
func pgListen(ctx context.Context, pool *pgxpool.Pool, retry time.Duration, channel string, listening *atomic.Bool, connected func(context.Context, *pgx.Conn) error, notified func(string)) {
	for ctx.Err() == nil {
		pgSession(ctx, pool, channel, listening, connected, notified)
		listening.Store(false)
		t := time.NewTimer(retry)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// pgSession holds one LISTEN connection until it fails or ctx ends.
func pgSession(ctx context.Context, pool *pgxpool.Pool, channel string, listening *atomic.Bool, connected func(context.Context, *pgx.Conn) error, notified func(string)) {
	pc, err := pool.Acquire(ctx)
	if err != nil {
		return
	}
	conn := pc.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return
	}
	listening.Store(true)
	if err := connected(ctx, conn); err != nil {
		return
	}
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return
		}
		notified(n.Payload)
	}
}

// readBatch bounds how many rows one read asks for.
const readBatch = 128

// recv is the Recv of a stream fed by a reader goroutine.
func recv(ctx context.Context, ch <-chan Delivery, closed, done <-chan struct{}, err func() error) (Delivery, error) {
	for {
		if e := ctx.Err(); e != nil {
			return Delivery{}, e
		}
		select {
		case <-closed:
			return Delivery{}, ErrClosed
		default:
		}
		select {
		case d := <-ch:
			return d, nil
		default:
		}
		select {
		case <-done:
			if err() == nil {
				return Delivery{}, ErrClosed
			}
			return Delivery{}, err()
		default:
		}
		select {
		case d := <-ch:
			return d, nil
		case <-done:
		case <-closed:
		case <-ctx.Done():
			return Delivery{}, ctx.Err()
		}
	}
}
