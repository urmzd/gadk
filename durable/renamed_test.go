package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/urmzd/humagen-sdk/durable"
	"github.com/urmzd/humagen-sdk/durable/ledger"
	"github.com/urmzd/humagen-sdk/durable/queue"
	"github.com/urmzd/humagen-sdk/durable/replay"
	"github.com/urmzd/humagen-sdk/durable/run"
)

func recordKeys(t *testing.T, lgr ledger.Ledger, runID string) []string {
	t.Helper()
	_, records, err := lgr.Load(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(records))
	for _, r := range records {
		keys = append(keys, r.Key)
	}
	slices.Sort(keys)
	return keys
}

// A run recorded before a step was renamed replays the old record, and a
// call the old history never reached records the new name.
func TestStepRenamed_ReplaysTheLegacyRecord(t *testing.T) {
	lgr := ledger.NewMemory()
	newRun(t, lgr, "r1")
	calls := 0
	charge := func(context.Context) (int, error) { calls++; return calls, nil }

	// The release before the rename recorded the first call as "old".
	if err := inRun(t, lgr, nil, "r1", 1, func(ctx context.Context) error {
		_, err := durable.Step(ctx, "old", charge)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for attempt := 2; attempt <= 3; attempt++ {
		var first, second int
		if err := inRun(t, lgr, nil, "r1", attempt, func(ctx context.Context) error {
			var err error
			if first, err = durable.StepRenamed(ctx, "new", "old", charge); err != nil {
				return err
			}
			second, err = durable.StepRenamed(ctx, "new", "old", charge)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if first != 1 || second != 2 || calls != 2 {
			t.Fatalf("attempt %d: first=%d second=%d calls=%d, want 1, 2, 2", attempt, first, second, calls)
		}
	}
	// Call 2 takes occurrence 1 under either name.
	if got, want := recordKeys(t, lgr, "r1"), []string{"new#1", "old#0"}; !slices.Equal(got, want) {
		t.Fatalf("records = %v, want %v", got, want)
	}
}

// A run that starts after the rename records only the new name.
func TestStepRenamed_NewRunRecordsTheNewName(t *testing.T) {
	lgr := ledger.NewMemory()
	newRun(t, lgr, "r1")
	if err := inRun(t, lgr, nil, "r1", 1, func(ctx context.Context) error {
		_, err := durable.StepRenamed(ctx, "new", "old", func(context.Context) (string, error) { return "v", nil })
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got, want := recordKeys(t, lgr, "r1"), []string{"new#0"}; !slices.Equal(got, want) {
		t.Fatalf("records = %v, want %v", got, want)
	}
}

// A run parked on an event before the rename resumes on a signal under
// either name: an old process signals the old name, a new one the new.
func TestEventRenamed_ResumesOnEitherName(t *testing.T) {
	for _, signaled := range []string{"old", "new"} {
		t.Run(signaled, func(t *testing.T) {
			lgr := ledger.NewMemory()
			q := queue.NewMemory()
			c := durable.New(lgr, q)
			newRun(t, lgr, "r1")
			// The release before the rename parked on "old".
			err := inRun(t, lgr, q, "r1", 1, func(ctx context.Context) error {
				_, err := durable.Event[string](ctx, "old")
				return err
			})
			if !errors.Is(err, run.ErrParked) {
				t.Fatalf("want park, got %v", err)
			}
			if err := c.Signal(context.Background(), "r1", signaled, "done"); err != nil {
				t.Fatal(err)
			}
			var got string
			if err := inRun(t, lgr, q, "r1", 2, func(ctx context.Context) error {
				var err error
				got, err = durable.EventRenamed[string](ctx, "new", "old")
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if got != "done" {
				t.Fatalf("event = %q", got)
			}
		})
	}
}

// Outside a run, StepRenamed runs its function like Step.
func TestStepRenamed_PassThroughOutsideRun(t *testing.T) {
	v, err := durable.StepRenamed(context.Background(), "new", "old", func(context.Context) (int, error) { return 7, nil })
	if err != nil || v != 7 {
		t.Fatalf("v=%d err=%v", v, err)
	}
}

// record writes a step or event record with its own recording time, as a
// process of either release would have.
func record(t *testing.T, lgr ledger.Ledger, kind run.Kind, name, value string, at time.Time) {
	t.Helper()
	key := name + "#0"
	if kind == run.KindEvent {
		key = "event:" + key
	}
	out, _ := json.Marshal(value)
	if _, err := lgr.Record(context.Background(), run.Record{RunID: "r1", Key: key, Kind: kind, Name: name,
		Codec: run.JSONCodec{}.ContentType(), Status: run.RecordOK, Output: out, RecordedAt: at}); err != nil {
		t.Fatal(err)
	}
}

// When a run holds a record under both names, the one recorded first is
// replayed, whichever name it is under, and a record that arrives later
// under the other name does not change a replay.
func TestRenamed_FirstRecordWins(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name          string
		kind          run.Kind
		first, second string // names, in recording order
	}{
		{"step, alias first", run.KindStep, "old", "new"},
		{"step, name first", run.KindStep, "new", "old"},
		{"event, alias first", run.KindEvent, "old", "new"},
		{"event, name first", run.KindEvent, "new", "old"},
	} {
		t.Run(c.name, func(t *testing.T) {
			lgr := ledger.NewMemory()
			newRun(t, lgr, "r1")
			record(t, lgr, c.kind, c.first, "first", t0)
			read := func(attempt int) string {
				var got string
				if err := inRun(t, lgr, nil, "r1", attempt, func(ctx context.Context) error {
					var err error
					if c.kind == run.KindEvent {
						got, err = durable.EventRenamed[string](ctx, "new", "old")
					} else {
						got, err = durable.StepRenamed(ctx, "new", "old", func(context.Context) (string, error) { return "ran", nil })
					}
					return err
				}); err != nil {
					t.Fatal(err)
				}
				return got
			}
			if got := read(1); got != "first" {
				t.Fatalf("replayed %q, want the first record", got)
			}
			record(t, lgr, c.kind, c.second, "late", t0.Add(time.Minute))
			if got := read(2); got != "first" {
				t.Fatalf("after a late record, replayed %q, want the first record", got)
			}
		})
	}
}

// An event awaited twice and signaled once under both names: the first
// wait reads it and the second parks. Both names share one occurrence
// number, so the second wait does not read the first's duplicate.
func TestEventRenamed_DuplicateSignalServesOneWait(t *testing.T) {
	lgr := ledger.NewMemory()
	q := queue.NewMemory()
	c := durable.New(lgr, q)
	newRun(t, lgr, "r1")
	for _, name := range []string{"new", "old"} {
		if err := c.Signal(context.Background(), "r1", name, "first"); err != nil {
			t.Fatal(err)
		}
	}
	var first string
	err := inRun(t, lgr, q, "r1", 1, func(ctx context.Context) error {
		var err error
		if first, err = durable.EventRenamed[string](ctx, "old", "new"); err != nil {
			return err
		}
		_, err = durable.EventRenamed[string](ctx, "old", "new")
		return err
	})
	if first != "first" || !errors.Is(err, run.ErrParked) {
		t.Fatalf("first = %q, second err = %v; want the second wait to park", first, err)
	}
}

// Two calls of a renamed step recorded by two releases: call 1 by the next
// release under the new name, call 2 by this release under the old one.
// Each call keeps its own occurrence number, so a replay returns each
// call's own output even when the hosts' clocks disagree.
func TestStepRenamed_CallsKeepTheirOwnRecordsAcrossReleases(t *testing.T) {
	lgr := ledger.NewMemory()
	newRun(t, lgr, "r1")
	step := func(ctx context.Context, name, alias, out string) (string, error) {
		return durable.StepRenamed(ctx, name, alias, func(context.Context) (string, error) { return out, nil })
	}
	// The next release writes the new name and runs call 1.
	if err := inRun(t, lgr, nil, "r1", 1, func(ctx context.Context) error {
		_, err := step(ctx, "new", "old", "call1")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// This release writes the old name, replays call 1 and runs call 2.
	if err := inRun(t, lgr, nil, "r1", 2, func(ctx context.Context) error {
		if _, err := step(ctx, "old", "new", "wrong"); err != nil {
			return err
		}
		_, err := step(ctx, "old", "new", "call2")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got, want := recordKeys(t, lgr, "r1"), []string{"new#0", "old#1"}; !slices.Equal(got, want) {
		t.Fatalf("records = %v, want %v: one occurrence number per call", got, want)
	}

	// The same keys with call 2 stamped before call 1, as a host whose
	// clock runs behind would write them.
	skewed := ledger.NewMemory()
	if err := skewed.Accept(context.Background(), run.Run{ID: "r1", Name: "wf", Status: run.StatusPending, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for _, r := range []struct {
		key, name, out string
		at             time.Time
	}{{"new#0", "new", "call1", t0}, {"old#1", "old", "call2", t0.Add(-time.Second)}} {
		out, _ := json.Marshal(r.out)
		if _, err := skewed.Record(context.Background(), run.Record{RunID: "r1", Key: r.key, Kind: run.KindStep, Name: r.name,
			Codec: run.JSONCodec{}.ContentType(), Status: run.RecordOK, Output: out, RecordedAt: r.at}); err != nil {
			t.Fatal(err)
		}
	}
	for _, release := range [][2]string{{"old", "new"}, {"new", "old"}} {
		var a, b string
		if err := inRun(t, skewed, nil, "r1", 3, func(ctx context.Context) error {
			var err error
			if a, err = step(ctx, release[0], release[1], "ran"); err != nil {
				return err
			}
			b, err = step(ctx, release[0], release[1], "ran")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if a != "call1" || b != "call2" {
			t.Fatalf("writing %s: replayed %q, %q; want call1, call2", release[0], a, b)
		}
	}
}

// The other name's record for a call is a duplicate, not a removed call:
// the frame does not report it unconsumed, so the worker does not warn.
func TestRenamed_DuplicateIsNotUnconsumed(t *testing.T) {
	lgr := ledger.NewMemory()
	q := queue.NewMemory()
	c := durable.New(lgr, q)
	newRun(t, lgr, "r1")
	for _, name := range []string{"new", "old"} {
		if err := c.Signal(context.Background(), "r1", name, "done"); err != nil {
			t.Fatal(err)
		}
	}
	_, records, err := lgr.Load(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	f := replay.NewFrame("r1", 1, lgr, run.JSONCodec{}, records, nil)
	if _, err := durable.EventRenamed[string](replay.WithFrame(context.Background(), f), "old", "new"); err != nil {
		t.Fatal(err)
	}
	if keys := f.Unconsumed(); len(keys) != 0 {
		t.Fatalf("unconsumed = %v, want none", keys)
	}
}

// A plain step that uses one of a renamed step's names under the same
// parent fails the run in either order, instead of shifting a key.
func TestRenamed_PlainCallOnARenamedNameFails(t *testing.T) {
	plain := func(ctx context.Context) error {
		_, err := durable.Step(ctx, "new", func(context.Context) (string, error) { return "plain", nil })
		return err
	}
	renamed := func(ctx context.Context) error {
		_, err := durable.StepRenamed(ctx, "old", "new", func(context.Context) (string, error) { return "renamed", nil })
		return err
	}
	for _, c := range []struct {
		name        string
		first, then func(context.Context) error
	}{
		{"plain then renamed", plain, renamed},
		{"renamed then plain", renamed, plain},
	} {
		t.Run(c.name, func(t *testing.T) {
			lgr := ledger.NewMemory()
			newRun(t, lgr, "r1")
			err := inRun(t, lgr, nil, "r1", 1, func(ctx context.Context) error {
				if err := c.first(ctx); err != nil {
					t.Fatalf("first call: %v", err)
				}
				return c.then(ctx)
			})
			if !errors.Is(err, run.ErrNonDeterministic) {
				t.Fatalf("err = %v, want run.ErrNonDeterministic", err)
			}
		})
	}
}
