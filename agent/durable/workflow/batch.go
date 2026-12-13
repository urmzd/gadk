package workflow

import (
	"context"
	"errors"
	"fmt"
	"time"

	dt "github.com/urmzd/humagen-sdk/durable"

	"github.com/urmzd/humagen-sdk/agent/batch"
	"github.com/urmzd/humagen-sdk/agent/internal/durablecodec"
	"github.com/urmzd/humagen-sdk/agent/types"
)

// BatchEvent is the event a batch job's end is signaled on. In this
// release WatchBatches also signals the event's legacy name, which workers
// of an older release wait on (legacyWrites).
func BatchEvent(jobID string) string { return batchEvent + jobID }

// The names AwaitBatch records under and reads, each followed by the job
// ID. Engine.renamed picks which of each pair is written; both are read.
const (
	batchEvent         = "humagen.batch:"
	batchSubmit        = "humagen.batch.submit:"
	batchResults       = "humagen.batch.results:"
	legacyBatchEvent   = "saige.batch:"
	legacyBatchSubmit  = "saige.batch.submit:"
	legacyBatchResults = "saige.batch.results:"
)

// AwaitBatch submits (or resumes) batch job jobID from a workflow body and
// parks the run until the job ends, so a batch that takes hours holds no
// worker. Run WatchBatches next to the workers: it polls the vendor and
// signals the run when its job ends.
//
// The submit and the results are recorded steps. A replay neither submits
// again nor reads the results again, and the runner's job record makes a
// crash inside the submit step resume the same batch (see batch.Runner).
// Results are settled against the runner's budget once, in the results
// step. A result error is kept as its message.
//
// An indeterminate submit returns an error matching ErrIndeterminate; under
// an Engine-registered agent workflow the run parks until the job is
// reconciled with batch.Runner.Reconcile.
func (e *Engine) AwaitBatch(ctx context.Context, jobs *batch.Runner, jobID string, reqs []types.BatchRequest) ([]types.BatchResult, error) {
	info, ok := dt.FromContext(ctx)
	if !ok {
		return nil, errors.New("AwaitBatch called outside a durable run")
	}
	submit, submitAlias := e.renamed(batchSubmit, legacyBatchSubmit, jobID)
	if _, err := dt.StepRenamed(ctx, submit, submitAlias, func(ctx context.Context) (string, error) {
		if _, err := jobs.Submit(ctx, jobID, reqs); err != nil {
			if errors.Is(err, batch.ErrIndeterminate) {
				return "", fmt.Errorf("%w: %w", ErrIndeterminate, err)
			}
			return "", err
		}
		job, err := jobs.SetOwner(ctx, jobID, info.RunID)
		if err != nil {
			return "", err
		}
		if job.State.Open() {
			return string(job.State), nil
		}
		// Already ended: no watcher will see it end, so wake the run here.
		return string(job.State), e.signalBatch(ctx, info.RunID, jobID, job.Status)
	}); err != nil {
		return nil, err
	}
	event, eventAlias := e.renamed(batchEvent, legacyBatchEvent, jobID)
	if _, err := dt.EventRenamed[types.BatchStatus](ctx, event, eventAlias); err != nil {
		return nil, err
	}
	results, resultsAlias := e.renamed(batchResults, legacyBatchResults, jobID)
	raw, err := dt.StepRenamed(ctx, results, resultsAlias, func(ctx context.Context) ([]byte, error) {
		results, err := jobs.Collect(ctx, jobID, reqs)
		if err != nil {
			return nil, err
		}
		recorded := make([]recordedResult, len(results))
		for i, r := range results {
			msg, err := durablecodec.NewAssistant(r.Message)
			if err != nil {
				return nil, err
			}
			recorded[i] = recordedResult{CustomID: r.CustomID, Outcome: r.Outcome, Message: msg,
				FinishReason: r.FinishReason, Usage: r.Usage}
			if r.Err != nil {
				recorded[i].Err = r.Err.Error()
			}
		}
		return encode(recorded)
	})
	if err != nil {
		return nil, err
	}
	var recorded []recordedResult
	if err := decode(raw, &recorded); err != nil {
		return nil, dt.NonRetryable(fmt.Errorf("decode batch results: %w", err))
	}
	out := make([]types.BatchResult, len(recorded))
	for i, r := range recorded {
		msg, err := r.Message.Message()
		if err != nil {
			return nil, dt.NonRetryable(fmt.Errorf("decode batch results: %w", err))
		}
		out[i] = types.BatchResult{CustomID: r.CustomID, Outcome: r.Outcome, Message: msg,
			FinishReason: r.FinishReason, Usage: r.Usage}
		if r.Err != "" {
			out[i].Err = &types.BatchRequestError{Outcome: r.Outcome, Message: r.Err}
		}
	}
	return out, nil
}

// recordedResult is the gob form of a result in the ledger. Message reads
// the form earlier releases wrote too.
type recordedResult struct {
	CustomID     string
	Outcome      types.BatchOutcome
	Message      durablecodec.Assistant
	FinishReason string
	Usage        types.UsageDelta
	Err          string
}

// WatchBatches polls the runner's open jobs every interval until ctx ends
// and signals each ended job's owner run, which AwaitBatch parked. It is
// safe to run in several processes: a run awaits each job's event once, and
// a second signal is ignored.
func (e *Engine) WatchBatches(ctx context.Context, jobs *batch.Runner, every time.Duration) error {
	return jobs.Watch(ctx, every, func(ctx context.Context, j batch.Job) {
		if j.Owner == "" {
			return
		}
		_ = e.signalBatch(ctx, j.Owner, j.ID, j.Status)
	})
}

// signalBatch wakes runID on job jobID's end under BatchEvent and, while
// legacyWrites holds, under the legacy name too, which a worker of an older
// release waits on. The run reads whichever was recorded first.
func (e *Engine) signalBatch(ctx context.Context, runID, jobID string, st types.BatchStatus) error {
	err := e.client.Signal(ctx, runID, BatchEvent(jobID), st)
	if e.legacyWrites {
		err = errors.Join(err, e.client.Signal(ctx, runID, legacyBatchEvent+jobID, st))
	}
	return err
}
