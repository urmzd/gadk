package workflow

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dt "github.com/urmzd/humagen-sdk/durable"
	"github.com/urmzd/humagen-sdk/durable/ledger"
	"github.com/urmzd/humagen-sdk/durable/run"

	"github.com/urmzd/humagen-sdk/agent"
	"github.com/urmzd/humagen-sdk/agent/batch"
	"github.com/urmzd/humagen-sdk/agent/types"
	"github.com/urmzd/humagen-sdk/internal/must"
)

// A run started after the Humagen rename records DefaultWorkflow.
func TestDefaultWorkflowRecordsTheNewName(t *testing.T) {
	ctx := testContext(t)
	e := newEngine()
	wf := e.Register("", func(string) *agent.Agent { return nil })
	if err := e.Start(ctx, wf, "run-1", []types.Message{types.UserMsg(types.Text("hi"))}); err != nil {
		t.Fatal(err)
	}
	r, err := e.getRun(ctx, "run-1")
	if err != nil {
		t.Fatal(err)
	}
	if r.Name != DefaultWorkflow {
		t.Fatalf("run workflow = %q, want %q", r.Name, DefaultWorkflow)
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

// toLegacy rewrites records AwaitBatch wrote to the names the release
// before the Humagen rename wrote: the same records under the legacy names.
// keep selects the records to carry over.
func toLegacy(t *testing.T, lgr ledger.Ledger, keep func(run.Record) bool) []run.Record {
	t.Helper()
	_, records, err := lgr.Load(context.Background(), "run-1")
	if err != nil {
		t.Fatal(err)
	}
	legacy := strings.NewReplacer(batchSubmit, legacyBatchSubmit, batchResults, legacyBatchResults, batchEvent, legacyBatchEvent)
	var out []run.Record
	for _, r := range records {
		if !keep(r) {
			continue
		}
		r.Key, r.Name = legacy.Replace(r.Key), legacy.Replace(r.Name)
		out = append(out, r)
	}
	return out
}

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

// startLegacy starts run-1 on a new engine whose ledger holds records, the
// history of a run recorded before the Humagen rename, and a worker.
func startLegacy(t *testing.T, ctx context.Context, f *batchFixture, records []run.Record) (*Engine, *dt.Handle[[]string]) {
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

// TestAwaitBatchReplaysLegacyNames resumes a run whose history the release
// before the Humagen rename recorded: the submit, the job's end and the
// results under the legacy names. Nothing runs again.
func TestAwaitBatchReplaysLegacyNames(t *testing.T) {
	ctx := testContext(t)
	f := newBatchFixture(t)

	// Record a complete history under the current names.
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
	want, err := h.Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stop()

	legacy := toLegacy(t, first.lgr, func(run.Record) bool { return true })
	e, h := startLegacy(t, ctx, f, legacy)
	f.bodies.Store(0)
	got, err := h.Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("results = %v, want %v", got, want)
	}
	if n := f.vendor.submits.Load(); n != 1 {
		t.Fatalf("vendor submits = %d, want 1: the legacy submit replays", n)
	}
	if n := f.model.calls.Load(); n != 2 {
		t.Fatalf("model calls = %d, want 2: the legacy results replay", n)
	}
	if n := f.bodies.Load(); n != 1 {
		t.Fatalf("workflow bodies = %d, want 1: the legacy event is read, no park", n)
	}
	wantKeys := []string{"event:" + legacyBatchEvent + "job-1#0", legacyBatchResults + "job-1#0", legacyBatchSubmit + "job-1#0"}
	slices.Sort(wantKeys)
	if keys := recordNames(t, e.lgr); !slices.Equal(keys, wantKeys) {
		t.Fatalf("records = %v, want %v: nothing is recorded again", keys, wantKeys)
	}
}

// TestAwaitBatchResumesLegacyParkedRun resumes a run the release before the
// Humagen rename left parked: its submit is recorded under the legacy name,
// and its job ends after the upgrade, signaled under the new name.
func TestAwaitBatchResumesLegacyParkedRun(t *testing.T) {
	ctx := testContext(t)
	f := newBatchFixture(t)

	// Submit and park under the current names, and stop there.
	first := newEngine()
	wf := f.register(first)
	startWorker(t, first)
	if _, err := dt.Start(ctx, first.client, wf, "go", dt.WithRunID("run-1")); err != nil {
		t.Fatal(err)
	}
	f.waitForOwner(t, ctx)

	legacy := toLegacy(t, first.lgr, func(r run.Record) bool { return strings.HasPrefix(r.Name, batchSubmit) })
	if len(legacy) != 1 {
		t.Fatalf("submit records = %d, want 1", len(legacy))
	}
	e, h := startLegacy(t, ctx, f, legacy)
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
		t.Fatalf("vendor submits = %d, want 1: the legacy submit replays", n)
	}
	names := recordNames(t, e.lgr)
	want := []string{"event:" + batchEvent + "job-1#0", batchResults + "job-1#0", legacyBatchSubmit + "job-1#0"}
	slices.Sort(want)
	if !slices.Equal(names, want) {
		t.Fatalf("records = %v, want %v", names, want)
	}
}
