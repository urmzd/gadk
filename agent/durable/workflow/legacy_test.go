package workflow

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/urmzd/humagen-sdk/durable/ledger"
	"github.com/urmzd/humagen-sdk/durable/queue"
	"github.com/urmzd/humagen-sdk/durable/run"

	"github.com/urmzd/humagen-sdk/agent"
	"github.com/urmzd/humagen-sdk/agent/durable/internal/legacyrun"
	"github.com/urmzd/humagen-sdk/agent/types"
)

const legacyDir = "../../internal/testdata/legacy/durable/"

// TestLegacyLedgerResumes loads the ledger of a run the release before
// typed parts recorded and left parked on an approval, and resumes it. The
// run was recorded under LegacyDefaultWorkflow, the name before the Humagen
// rename, so this also checks that the old name still resumes and replays
// its recorded steps.
func TestLegacyLedgerResumes(t *testing.T) {
	ctx := testContext(t)
	raw, err := os.ReadFile(legacyDir + "workflow/v1_ledger.json")
	if err != nil {
		t.Fatal(err)
	}
	var dump struct {
		Run     run.Run      `json:"run"`
		Records []run.Record `json:"records"`
	}
	if err := json.Unmarshal(raw, &dump); err != nil {
		t.Fatal(err)
	}
	if dump.Run.Name != LegacyDefaultWorkflow {
		t.Fatalf("fixture workflow = %q, want %q", dump.Run.Name, LegacyDefaultWorkflow)
	}
	lgr := ledger.NewMemory()
	if err := lgr.Accept(ctx, dump.Run); err != nil {
		t.Fatal(err)
	}
	for _, rec := range dump.Records {
		if rec.Name == interruptPrefix+legacyrun.Interrupt {
			// Refresh only the captured approval deadline, preserving the
			// historical wire payload and all recorded step encodings.
			var fixture struct {
				Interrupt struct {
					ExpiresAt string
				} `json:"interrupt"`
			}
			if err := json.Unmarshal(rec.Output, &fixture); err != nil {
				t.Fatal(err)
			}
			if fixture.Interrupt.ExpiresAt == "" {
				t.Fatal("fixture approval has no expiry")
			}
			old, err := json.Marshal(fixture.Interrupt.ExpiresAt)
			if err != nil {
				t.Fatal(err)
			}
			fresh, err := json.Marshal(time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339Nano))
			if err != nil {
				t.Fatal(err)
			}
			rec.Output = bytes.ReplaceAll(rec.Output, old, fresh)
		}
		if _, err := lgr.Record(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	e := New(lgr, queue.NewMemory())
	var c legacyrun.Counters
	wf := e.Register("", func(string) *agent.Agent { return legacyrun.Agent(&c) })
	if wf.Name() != DefaultWorkflow {
		t.Fatalf("workflow = %q, want %q", wf.Name(), DefaultWorkflow)
	}
	startWorker(t, e)

	state, err := e.Inspect(ctx, legacyrun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 1 || state.Pending[0].ID != legacyrun.Interrupt {
		t.Fatalf("pending = %+v", state.Pending)
	}
	// The recorded input still matches the input this release builds.
	if err := e.Start(ctx, wf, legacyrun.RunID, legacyrun.Input()); err != nil {
		t.Fatal(err)
	}
	if err := e.Decide(ctx, legacyrun.RunID, legacyrun.Interrupt, "key", legacyrun.Approve); err != nil {
		t.Fatal(err)
	}
	final, err := e.Wait(ctx, legacyrun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range legacyrun.Check(&c, final) {
		t.Error(p)
	}
}

// TestLegacyBatchResults decodes batch results the previous release
// recorded.
func TestLegacyBatchResults(t *testing.T) {
	raw, err := os.ReadFile(legacyDir + "gob/batch_results.gob")
	if err != nil {
		t.Fatal(err)
	}
	var recorded []recordedResult
	if err := decode(raw, &recorded); err != nil {
		t.Fatal(err)
	}
	if len(recorded) != 2 || recorded[1].Err != "bad" || recorded[0].FinishReason != "stop" {
		t.Fatalf("recorded = %+v", recorded)
	}
	msg, err := recorded[0].Message.Message()
	if err != nil {
		t.Fatal(err)
	}
	if types.TextOf(msg) != "Looking." || len(msg.Parts) != 10 {
		t.Fatalf("message = %#v", msg)
	}
	empty, err := recorded[1].Message.Message()
	if err != nil || len(empty.Parts) != 0 {
		t.Fatalf("errored result message = %#v, %v", empty, err)
	}

}
