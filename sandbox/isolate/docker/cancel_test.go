package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/urmzd/humagen-sdk/sandbox/isolate"
)

// slowDaemon is a docker CLI whose daemon finishes creating a volume or a
// container 0.2 s after it is asked, even when the CLI that asked was
// killed first, as a real daemon does: the request already left. A killed
// CLI returns at once: the command's wait is the CLI's own process (exec
// sleep), and the daemon's work holds none of its output. Each thing
// created is a file in state, and rm removes it.
type slowDaemon struct {
	d     *Driver
	state string // what the daemon created
	asked string // a file per command asked for: "volume-<name>", "run-<name>"
}

// newSlowDaemon returns a driver on a slowDaemon whose create commands take
// seconds to answer.
func newSlowDaemon(t *testing.T, seconds string) *slowDaemon {
	t.Helper()
	dir := t.TempDir()
	s := &slowDaemon{state: filepath.Join(dir, "state"), asked: filepath.Join(dir, "asked")}
	for _, d := range []string{s.state, s.asked} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	bin := filepath.Join(dir, "docker")
	const script = `#!/bin/sh
last() { for a in "$@"; do l="$a"; done; printf '%s' "$l"; }
name() { while [ $# -gt 0 ]; do [ "$1" = "--name" ] && { printf '%s' "$2"; return; }; shift; done; }
daemon() { ( sleep 0.2; touch "$STATE/$1" ) </dev/null >/dev/null 2>&1 & }
case "$1" in
info) echo '{"memory":true,"swap":true,"pids":true,"cpu":true,"runsc":null}' ;;
volume)
  case "$2" in
  create) n=$(last "$@"); touch "$ASKED/volume-$n"; daemon "$n"; exec sleep "$CREATE" ;;
  rm) n=$(last "$@"); [ -e "$STATE/$n" ] || { echo "Error: No such volume: $n" >&2; exit 1; }; rm -f "$STATE/$n" ;;
  esac ;;
run) n=$(name "$@"); cat >/dev/null; touch "$ASKED/run-$n"; daemon "$n"; exec sleep "$CREATE" ;;
rm) shift 2; for n in "$@"; do rm -f "$STATE/$n"; done ;;
esac
exit 0
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	s.d = &Driver{bin: bin, runtime: RuntimeRunc, remote: true, idle: []string{"sleep", "infinity"},
		env: []string{"STATE=" + s.state, "ASKED=" + s.asked, "CREATE=" + seconds}}
	return s
}

// cancelWhenAsked cancels once the daemon is asked for a command whose
// file name in asked satisfies match.
func (s *slowDaemon) cancelWhenAsked(t *testing.T, cancel context.CancelFunc, match func(string) bool) {
	t.Helper()
	go func() {
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			entries, _ := os.ReadDir(s.asked)
			for _, e := range entries {
				if match(e.Name()) {
					cancel()
					return
				}
			}
		}
	}()
}

// leftBehind waits for whatever the daemon may still finish, then reports
// what it created that nothing removed.
func (s *slowDaemon) leftBehind(t *testing.T) []string {
	t.Helper()
	time.Sleep(500 * time.Millisecond)
	entries, err := os.ReadDir(s.state)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// A start whose caller gives up while the daemon creates a volume, the
// storage pin container or the workload container leaves nothing behind:
// the command runs to its end, so the cleanup finds what it created, and
// the caller gets its cancellation, before the next command or, after the
// last one, instead of the instance.
func TestACancelledStartLeavesNothingBehind(t *testing.T) {
	for name, match := range map[string]func(string) bool{
		"during a volume create":       func(f string) bool { return strings.HasPrefix(f, "volume-") },
		"during the storage pin's run": func(f string) bool { return strings.HasPrefix(f, "run-") && strings.HasSuffix(f, "-storage") },
		"during the workload's run": func(f string) bool {
			return strings.HasPrefix(f, "run-") && !strings.HasSuffix(f, "-storage")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSlowDaemon(t, "0.4")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s.cancelWhenAsked(t, cancel, match)
			inst, err := s.d.Start(ctx, isolate.Spec{Image: "img"})
			if err == nil {
				_ = inst.Close(context.Background())
				t.Fatal("a cancelled start returned an instance")
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("the start failed with %v, want the cancellation", err)
			}
			for _, n := range s.leftBehind(t) {
				t.Errorf("left behind: %s", n)
			}
		})
	}
}

// A create its caller does not give up on runs as long as it takes, as it
// did under the caller's context: the grace limit starts only once the
// caller is done.
func TestAnUncancelledCreateIsNotCut(t *testing.T) {
	s := newSlowDaemon(t, "0.6")
	s.d.grace = 100 * time.Millisecond
	inst, err := s.d.Start(context.Background(), isolate.Spec{Image: "img"})
	if err != nil {
		t.Fatalf("a start whose creates outlast the grace failed: %v", err)
	}
	if err := inst.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if left := s.leftBehind(t); len(left) != 0 {
		t.Errorf("a closed instance left %v behind", left)
	}
}

// A create its caller gave up on has the grace and no more: a command that
// would take far longer is ended, and the start returns soon after.
func TestACancelledCreateEndsAfterTheGrace(t *testing.T) {
	s := newSlowDaemon(t, "20")
	s.d.grace = 300 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.cancelWhenAsked(t, cancel, func(f string) bool { return strings.HasPrefix(f, "volume-") })
	begun := time.Now()
	if inst, err := s.d.Start(ctx, isolate.Spec{Image: "img"}); err == nil {
		_ = inst.Close(context.Background())
		t.Fatal("a cancelled start returned an instance")
	}
	if took := time.Since(begun); took > 10*time.Second {
		t.Fatalf("the start took %s, want it ended soon after the grace", took)
	}
	// The cleanup knew the volume's name before it was asked for, and the
	// daemon created it before the cleanup ran.
	if left := s.leftBehind(t); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
}

// A start that is not cancelled completes, and its instance closes clean.
func TestAStartThatIsNotCancelledCompletes(t *testing.T) {
	s := newSlowDaemon(t, "0.4")
	inst, err := s.d.Start(context.Background(), isolate.Spec{Image: "img"})
	if err != nil {
		t.Fatal(err)
	}
	if err := inst.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if left := s.leftBehind(t); len(left) != 0 {
		t.Errorf("a closed instance left %v behind", left)
	}
}
