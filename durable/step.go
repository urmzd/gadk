package durable

import (
	"context"

	"github.com/urmzd/humagen-sdk/durable/replay"
	"github.com/urmzd/humagen-sdk/durable/run"
)

// Step records inline non-determinism: time, random values, generated IDs,
// one-off reads. Inside a run it executes once ever — the first recorded
// value is the value forever. Outside a run it just runs fn.
//
//	at, err := durable.Step(ctx, "completed-at",
//	    func(context.Context) (time.Time, error) { return time.Now(), nil })
//
// Give distinct names to steps whose program order may vary: steps carry no
// input hash, so a same-name reorder cannot be detected the way it is for
// activities.
func Step[O any](ctx context.Context, name string, fn func(context.Context) (O, error)) (O, error) {
	var zero O
	f, ok := replay.FromContext(ctx)
	if !ok {
		return fn(ctx)
	}
	codec := f.Codec()
	outB, err := f.Do(ctx, run.KindStep, name, "", nil, func(ctx context.Context) ([]byte, error) {
		v, err := fn(ctx)
		if err != nil {
			return nil, err
		}
		b, merr := codec.Marshal(v)
		if merr != nil {
			return nil, run.NonRetryable(&DecodeError{Name: name, Err: merr})
		}
		return b, nil
	})
	if err != nil {
		return zero, err
	}
	var out O
	if err := codec.Unmarshal(outB, &out); err != nil {
		return zero, run.NonRetryable(&DecodeError{Name: name, Err: err})
	}
	return out, nil
}

// StepRenamed is Step for a step known by two names while it is renamed.
// Each call takes one occurrence number shared by both names, and replays
// its record under name or alias, whichever the run recorded first, so it
// does not run again; with neither, it records name. See
// replay.Frame.Renamed.
//
// A rename takes two releases, so that processes of both releases share
// runs during a rolling deploy or a rollback. In the first, name is the old
// name and alias the new one: older processes replay what this one records,
// and this one replays what the next one records. In the second, name is
// the new name and alias the old one. Drop alias once no run recorded under
// it can resume.
//
// No other step under the same parent may use name or alias: such a call
// fails the run with run.ErrNonDeterministic.
func StepRenamed[O any](ctx context.Context, name, alias string, fn func(context.Context) (O, error)) (O, error) {
	n, err := recordedName(ctx, run.KindStep, name, alias)
	if err != nil {
		var zero O
		return zero, err
	}
	return Step(ctx, n, fn)
}

// recordedName prepares the next call of kind under name and alias and
// returns the name to make it under.
func recordedName(ctx context.Context, kind run.Kind, name, alias string) (string, error) {
	f, ok := replay.FromContext(ctx)
	if !ok || alias == "" {
		return name, nil
	}
	return f.Renamed(kind, name, alias)
}
