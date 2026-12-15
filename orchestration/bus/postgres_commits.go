package bus

import (
	"context"
	"sync"
	"time"
)

// Bounds on how pgCommits waits for a caller's transaction.
const (
	// commitsFirstWait is the first wait before pgCommits asks whether the
	// transactions it watches have ended. Each wait without news doubles
	// it, up to the bus's poll interval.
	commitsFirstWait = time.Millisecond
	// commitsGiveUp is how long pgCommits watches one transaction. A
	// transaction still open after it is left to the readers' own
	// positioning (pgHub.positionLeft).
	commitsGiveUp = 30 * time.Second
	// commitsMost bounds how many transactions pgCommits watches at once.
	// Past it the oldest is left to the readers' own positioning.
	commitsMost = 10_000
	// commitsQueryTimeout bounds one round of questions to Postgres.
	commitsQueryTimeout = 5 * time.Second
)

// pgCommits positions the events PublishTx wrote once the caller's
// transaction commits. PublishTx cannot position its event itself: the
// event is not committed, so not visible, until the caller commits, and
// pgx has no hook that runs after a commit. So pgCommits remembers the
// transaction's id, asks Postgres whether it ended (pg_xact_status), and
// positions the tenant once it committed. A transaction that rolled back
// left no event and is forgotten.
//
// One goroutine runs while anything is watched and stops when nothing is.
// What it never gets to, because this process stopped first, is positioned
// by any process reading the tenant (pgHub.positionLeft).
type pgCommits struct {
	p *Postgres
	// most is the longest wait between two rounds.
	most time.Duration

	mu      sync.Mutex
	watched []watchedTx
	running bool
}

// watchedTx is one caller's transaction that wrote an event.
type watchedTx struct {
	tenant string
	xact   int64
	since  time.Time
}

// key names what one watch waits for: one tenant's events in one
// transaction.
func (w watchedTx) key() watchKey { return watchKey{w.tenant, w.xact} }

type watchKey struct {
	tenant string
	xact   int64
}

// watch remembers that the transaction xact wrote an event of tenant.
func (c *pgCommits) watch(tenant string, xact int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.watched) >= commitsMost {
		c.watched = c.watched[1:]
	}
	c.watched = append(c.watched, watchedTx{tenant: tenant, xact: xact, since: time.Now()})
	if !c.running {
		c.running = true
		go c.run()
	}
}

// run asks after the watched transactions until none is left.
func (c *pgCommits) run() {
	wait := commitsFirstWait
	for {
		t := time.NewTimer(wait)
		<-t.C
		c.mu.Lock()
		round := append([]watchedTx(nil), c.watched...)
		c.mu.Unlock()

		settled, progressed := c.round(round)

		c.mu.Lock()
		kept := c.watched[:0]
		for _, w := range c.watched {
			if !settled[w.key()] && time.Since(w.since) < commitsGiveUp {
				kept = append(kept, w)
			}
		}
		clear(c.watched[len(kept):])
		c.watched = kept
		if len(c.watched) == 0 {
			c.running = false
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
		if progressed {
			wait = commitsFirstWait
		} else {
			wait = min(wait*2, max(c.most, commitsFirstWait))
		}
	}
}

// round asks Postgres which of the watched transactions ended and
// positions the tenants of those that committed. It returns the watches it
// is done with, and whether there was any.
func (c *pgCommits) round(watched []watchedTx) (map[watchKey]bool, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commitsQueryTimeout)
	defer cancel()
	ids := make([]int64, 0, len(watched))
	seen := map[int64]bool{}
	for _, w := range watched {
		if !seen[w.xact] {
			seen[w.xact] = true
			ids = append(ids, w.xact)
		}
	}
	rows, err := c.p.pool.Query(ctx, `SELECT x, COALESCE(pg_xact_status(x::text::xid8), 'committed')
FROM unnest($1::bigint[]) AS x`, ids)
	if err != nil {
		return nil, false
	}
	status := map[int64]string{}
	for rows.Next() {
		var (
			x int64
			s string
		)
		if err := rows.Scan(&x, &s); err != nil {
			rows.Close()
			return nil, false
		}
		status[x] = s
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, false
	}

	settled := map[watchKey]bool{}
	committed := map[string][]watchKey{}
	for _, w := range watched {
		switch status[w.xact] {
		case "committed":
			committed[w.tenant] = append(committed[w.tenant], w.key())
		case "aborted":
			settled[w.key()] = true
		}
	}
	for tenant, keys := range committed {
		if c.p.position(ctx, tenant, true) != nil {
			continue
		}
		for _, k := range keys {
			settled[k] = true
		}
	}
	return settled, len(settled) > 0
}
