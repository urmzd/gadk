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
	if got, want := recordKeys(t, lgr, "r1"), []string{"new#0", "old#0"}; !slices.Equal(got, want) {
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
