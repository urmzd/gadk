package workflow

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dt "github.com/urmzd/humagen-sdk/durable"
	"github.com/urmzd/humagen-sdk/durable/ledger"
	"github.com/urmzd/humagen-sdk/durable/queue"
	"github.com/urmzd/humagen-sdk/durable/run"
	"github.com/urmzd/humagen-sdk/durable/worker"

	"github.com/urmzd/humagen-sdk/agent"
	"github.com/urmzd/humagen-sdk/agent/batch"
	"github.com/urmzd/humagen-sdk/agent/types"
	"github.com/urmzd/humagen-sdk/internal/must"
)

// This release records a run of DefaultWorkflow under LegacyDefaultWorkflow,
// the one name a worker of an older release knows, and serves both names.
// Start accepts a run the next release recorded under DefaultWorkflow.
func TestDefaultWorkflowWritesTheLegacyNameThisRelease(t *testing.T) {
	ctx := testContext(t)
	e := newEngine()
	wf := e.Register("", func(string) *agent.Agent { return nil })
	input := []types.Message{types.UserMsg(types.Text("hi"))}
	if err := e.Start(ctx, wf, "run-1", input); err != nil {
		t.Fatal(err)
	}
	r, err := e.getRun(ctx, "run-1")
	if err != nil {
		t.Fatal(err)
	}
	if r.Name != LegacyDefaultWorkflow {
		t.Fatalf("run workflow = %q, want %q", r.Name, LegacyDefaultWorkflow)
	}
	for _, name := range []string{DefaultWorkflow, LegacyDefaultWorkflow} {
		if _, ok := e.registry.Lookup(name); !ok {
			t.Fatalf("%s is not registered", name)
		}
	}
	raw, _, err := normalize(input)
	if err != nil {
		t.Fatal(err)
	}
	in, _ := json.Marshal(runInput{Messages: raw})
	if err := e.lgr.Accept(ctx, run.Run{ID: "run-2", Name: DefaultWorkflow, Input: in, Status: run.StatusPending, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx, wf, "run-2", input); err != nil {
		t.Fatalf("a run recorded under %s: %v", DefaultWorkflow, err)
	}
}

// batchFixture is one AwaitBatch run over a gated vendor batch.
type batchFixture struct {
	model  *gatedModel
	vendor *countingLocal
	jobs   *batch.Runner
	reqs   []types.BatchRequest
	bodies atomic.Int32
}

func newBatchFixture(t *testing.T) *batchFixture {
	f := &batchFixture{model: &gatedModel{release: make(chan struct{})}}
	f.vendor = &countingLocal{Local: batch.NewLocal(f.model, 2)}
	f.jobs = must.Get(batch.NewRunner(batch.RunnerConfig{Provider: f.vendor, Store: batch.NewMemoryStore()},
		batch.WithPollInterval(5*time.Millisecond, 5*time.Millisecond)))
	f.reqs = []types.BatchRequest{
		{CustomID: "a", Messages: types.ForModel([]types.Message{types.UserMsg(types.Text("one"))})},
		{CustomID: "b", Messages: types.ForModel([]types.Message{types.UserMsg(types.Text("two"))})},
	}
	return f
}

// register adds the workflow that awaits the fixture's batch to e.
func (f *batchFixture) register(e *Engine) *dt.ActivityFn[string, []string] {
	return dt.ActivityIn(e.registry, "batch.test", func(ctx context.Context, _ string) ([]string, error) {
		f.bodies.Add(1)
		results, err := e.AwaitBatch(ctx, f.jobs, "job-1", f.reqs)
		if err != nil {
			return nil, err
		}
		out := make([]string, len(results))
		for i, r := range results {
			out[i] = r.CustomID + "=" + r.Text()
		}
		return out, nil
	})
}

// waitForOwner waits until the run has submitted the job and taken it.
func (f *batchFixture) waitForOwner(t *testing.T, ctx context.Context) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if job, err := f.jobs.Get(ctx, "job-1"); err == nil && job.Owner == "run-1" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("job was not submitted by the workflow")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// renamed returns the run's records with their names rewritten by r: the
// same history as a release that records the other names would write.
// keep selects the records to carry over.
func renamed(t *testing.T, lgr ledger.Ledger, r *strings.Replacer, keep func(run.Record) bool) []run.Record {
	t.Helper()
	_, records, err := lgr.Load(context.Background(), "run-1")
	if err != nil {
		t.Fatal(err)
	}
	var out []run.Record
	for _, rec := range records {
		if !keep(rec) {
			continue
		}
		rec.Key, rec.Name = r.Replace(rec.Key), r.Replace(rec.Name)
		out = append(out, rec)
	}
	return out
}

// toNext maps the names this release records to those the next release
// records.
var toNext = strings.NewReplacer(legacyBatchSubmit, batchSubmit, legacyBatchResults, batchResults, legacyBatchEvent, batchEvent)

func all(run.Record) bool { return true }

func recordNames(t *testing.T, lgr ledger.Ledger) []string {
	t.Helper()
	_, records, err := lgr.Load(context.Background(), "run-1")
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, r := range records {
		keys = append(keys, r.Key)
	}
	slices.Sort(keys)
	return keys
}

// startWith starts run-1 on a new engine of this release whose ledger
// holds records, a history another release recorded, and a worker.
func startWith(t *testing.T, ctx context.Context, f *batchFixture, records []run.Record) (*Engine, *dt.Handle[[]string]) {
	t.Helper()
	e := newEngine()
	wf := f.register(e)
	if err := e.lgr.Accept(ctx, run.Run{ID: "run-1", Name: wf.Name(), Input: []byte(`"go"`), Status: run.StatusPending, MaxAttempts: 5, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		if _, err := e.lgr.Record(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	startWorker(t, e)
	h, err := dt.Start(ctx, e.client, wf, "go", dt.WithRunID("run-1"))
	if err != nil {
		t.Fatal(err)
	}
	return e, h
}

// recordComplete runs the fixture's AwaitBatch to its end on a fresh engine
// of this release and returns that engine and the results.
func recordComplete(t *testing.T, ctx context.Context, f *batchFixture) (*Engine, []string) {
	t.Helper()
	first := newEngine()
	wf := f.register(first)
	startWorker(t, first)
	h, err := dt.Start(ctx, first.client, wf, "go", dt.WithRunID("run-1"))
	if err != nil {
		t.Fatal(err)
	}
	f.waitForOwner(t, ctx)
	watchCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = first.WatchBatches(watchCtx, f.jobs, 5*time.Millisecond) }()
	close(f.model.release)
	got, err := h.Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return first, got
}

// TestAwaitBatchWritesTheLegacyNamesThisRelease checks what this release
// records: the legacy step names, which a worker of an older release
// replays, and the job's end under both event names, so a worker of an
// older release waiting on the legacy one wakes.
func TestAwaitBatchWritesTheLegacyNamesThisRelease(t *testing.T) {
	ctx := testContext(t)
	f := newBatchFixture(t)
	first, _ := recordComplete(t, ctx, f)
	keys := recordNames(t, first.lgr)
	for _, want := range []string{legacyBatchSubmit + "job-1#0", legacyBatchResults + "job-1#0", "event:" + legacyBatchEvent + "job-1#0", "event:" + batchEvent + "job-1#0"} {
		if !slices.Contains(keys, want) {
			t.Fatalf("records = %v, want %s among them", keys, want)
		}
	}
	for _, k := range keys {
		if strings.HasPrefix(k, batchSubmit) || strings.HasPrefix(k, batchResults) {
			t.Fatalf("records = %v: this release records no new step name", keys)
		}
	}
}

// TestAwaitBatchReplaysEitherNames resumes a complete history on a new
// engine of this release: as this release records it, as an older release
// recorded it (legacy names, the legacy event only) and as the next release
// records it (new names, the new event only). Nothing runs or records again.
func TestAwaitBatchReplaysEitherNames(t *testing.T) {
	oneEvent := func(r run.Record) bool { return !strings.HasPrefix(r.Name, batchEvent) }
	for _, c := range []struct {
		name   string
		rename *strings.Replacer
		keep   func(run.Record) bool
	}{
		{"this release", strings.NewReplacer(), all},
		{"older release", strings.NewReplacer(), oneEvent},
		{"next release", toNext, oneEvent},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := testContext(t)
			f := newBatchFixture(t)
			first, want := recordComplete(t, ctx, f)
			history := renamed(t, first.lgr, c.rename, c.keep)
			wantKeys := make([]string, 0, len(history))
			for _, r := range history {
				wantKeys = append(wantKeys, r.Key)
			}
			slices.Sort(wantKeys)

			e, h := startWith(t, ctx, f, history)
			f.bodies.Store(0)
			got, err := h.Result(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("results = %v, want %v", got, want)
			}
			if n := f.vendor.submits.Load(); n != 1 {
				t.Fatalf("vendor submits = %d, want 1: the recorded submit replays", n)
			}
			if n := f.model.calls.Load(); n != 2 {
				t.Fatalf("model calls = %d, want 2: the recorded results replay", n)
			}
			if n := f.bodies.Load(); n != 1 {
				t.Fatalf("workflow bodies = %d, want 1: the recorded event is read, no park", n)
			}
			if keys := recordNames(t, e.lgr); !slices.Equal(keys, wantKeys) {
				t.Fatalf("records = %v, want %v: nothing is recorded again", keys, wantKeys)
			}
		})
	}
}

// TestAwaitBatchResumesNextReleaseParkedRun resumes a run the next release
// left parked, its submit recorded under the new name, on this release.
func TestAwaitBatchResumesNextReleaseParkedRun(t *testing.T) {
	ctx := testContext(t)
	f := newBatchFixture(t)

	// Submit and park, and stop there.
	first := newEngine()
	wf := f.register(first)
	startWorker(t, first)
	if _, err := dt.Start(ctx, first.client, wf, "go", dt.WithRunID("run-1")); err != nil {
		t.Fatal(err)
	}
	f.waitForOwner(t, ctx)

	parked := renamed(t, first.lgr, toNext, func(r run.Record) bool { return strings.HasPrefix(r.Name, legacyBatchSubmit) })
	if len(parked) != 1 {
		t.Fatalf("submit records = %d, want 1", len(parked))
	}
	e, h := startWith(t, ctx, f, parked)
	watchCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = e.WatchBatches(watchCtx, f.jobs, 5*time.Millisecond) }()
	time.Sleep(50 * time.Millisecond)
	close(f.model.release)

	got, err := h.Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "a=done: one" || got[1] != "b=done: two" {
		t.Fatalf("results = %v", got)
	}
	if n := f.vendor.submits.Load(); n != 1 {
		t.Fatalf("vendor submits = %d, want 1: the next release's submit replays", n)
	}
	keys := recordNames(t, e.lgr)
	if !slices.Contains(keys, batchSubmit+"job-1#0") || slices.Contains(keys, legacyBatchSubmit+"job-1#0") || !slices.Contains(keys, legacyBatchResults+"job-1#0") {
		t.Fatalf("records = %v, want the new submit replayed and the results recorded under the legacy name", keys)
	}
}

// nextRelease makes e behave as the next release of the rename: it writes
// the new names and still reads both (legacyWrites = false).
func nextRelease(e *Engine) *Engine {
	e.legacyWrites = false
	return e
}

// runWorker runs a worker for e until the returned stop is called.
func runWorker(e *Engine) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	w := e.Worker(worker.WithLeaseTTL(300*time.Millisecond), worker.WithJanitorEvery(20*time.Millisecond),
		worker.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	done := make(chan struct{})
	go func() { defer close(done); _ = w.Run(ctx) }()
	return func() { cancel(); <-done }
}

// The next release beside this one, on one ledger: a run parked by one
// release resumes on the other. Its submit replays, so the vendor sees one
// batch and the run records one submit step, and the results are recorded
// under the resuming release's name.
func TestAwaitBatchNextReleaseBesideThisRelease(t *testing.T) {
	for _, c := range []struct {
		name          string
		parks, resume bool // legacyWrites of each side
	}{
		{"this parks, next resumes", true, false},
		{"next parks, this resumes", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := testContext(t)
			f := newBatchFixture(t)
			lgr, q := ledger.NewMemory(), queue.NewMemory()
			side := func(writesLegacy bool) *Engine {
				e := New(lgr, q)
				e.legacyWrites = writesLegacy
				return e
			}

			a := side(c.parks)
			wf := f.register(a)
			stopA := runWorker(a)
			if _, err := dt.Start(ctx, a.client, wf, "go", dt.WithRunID("run-1")); err != nil {
				t.Fatal(err)
			}
			f.waitForOwner(t, ctx)
			stopA()

			b := side(c.resume)
			f.register(b)
			defer runWorker(b)()
			watchCtx, stop := context.WithCancel(ctx)
			defer stop()
			go func() { _ = b.WatchBatches(watchCtx, f.jobs, 5*time.Millisecond) }()
			close(f.model.release)
			got, err := dt.HandleFor[[]string](b.client, "run-1").Result(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 2 || got[0] != "a=done: one" || got[1] != "b=done: two" {
				t.Fatalf("results = %v", got)
			}
			if n := f.vendor.submits.Load(); n != 1 {
				t.Fatalf("vendor submits = %d, want 1", n)
			}
			var submits []string
			for _, k := range recordNames(t, lgr) {
				if strings.Contains(k, "batch.submit:") {
					submits = append(submits, k)
				}
			}
			if len(submits) != 1 {
				t.Fatalf("submit records = %v, want one: the resuming release replays it", submits)
			}
			results, _ := b.renamed(batchResults, legacyBatchResults, "job-1")
			if keys := recordNames(t, lgr); !slices.Contains(keys, results+"#0") {
				t.Fatalf("records = %v, want the results under %s", keys, results)
			}
		})
	}
}

// The next release records DefaultWorkflow, and this release accepts it.
func TestNextReleaseRecordsDefaultWorkflow(t *testing.T) {
	ctx := testContext(t)
	lgr, q := ledger.NewMemory(), queue.NewMemory()
	next := nextRelease(New(lgr, q))
	input := []types.Message{types.UserMsg(types.Text("hi"))}
	if err := next.Start(ctx, next.Register("", func(string) *agent.Agent { return nil }), "run-1", input); err != nil {
		t.Fatal(err)
	}
	if r, err := next.getRun(ctx, "run-1"); err != nil || r.Name != DefaultWorkflow {
		t.Fatalf("next release recorded %q, %v; want %q", r.Name, err, DefaultWorkflow)
	}
	this := New(lgr, q)
	if err := this.Start(ctx, this.Register("", func(string) *agent.Agent { return nil }), "run-1", input); err != nil {
		t.Fatalf("this release on the next release's run: %v", err)
	}
}
