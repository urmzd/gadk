package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/urmzd/humagen-sdk/sandbox/isolate"
)

// slowDaemonDocker is a docker CLI whose daemon finishes creating a volume
// or container shortly after it is asked, even when the CLI that asked was
// killed first, as a real daemon does: the request already left. Each
// thing created is a file in the state directory, and rm removes it.
func slowDaemonDocker(t *testing.T) (*Driver, string, string) {
	t.Helper()
	dir := t.TempDir()
	state := filepath.Join(dir, "state")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "docker")
	const script = `#!/bin/sh
last() { for a in "$@"; do l="$a"; done; printf '%s' "$l"; }
name() { while [ $# -gt 0 ]; do [ "$1" = "--name" ] && { printf '%s' "$2"; return; }; shift; done; }
case "$1" in
info) echo '{"memory":true,"swap":true,"pids":true,"cpu":true,"runsc":null}' ;;
volume)
  case "$2" in
  create) n=$(last "$@"); touch "$MARK"; ( sleep 0.2; touch "$STATE/$n" ) & sleep 0.4 ;;
  rm) n=$(last "$@"); [ -e "$STATE/$n" ] || { echo "Error: No such volume: $n" >&2; exit 1; }; rm -f "$STATE/$n" ;;
  esac ;;
run) n=$(name "$@"); cat >/dev/null; ( sleep 0.2; touch "$STATE/$n" ) & sleep 0.4 ;;
rm) shift 2; for n in "$@"; do rm -f "$STATE/$n"; done ;;
esac
exit 0
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	mark := filepath.Join(dir, "creating")
	return &Driver{bin: bin, runtime: RuntimeRunc, remote: true, idle: []string{"sleep", "infinity"}, env: []string{"STATE=" + state, "MARK=" + mark}}, state, mark
}

// A start whose caller gives up while the daemon is creating something
// leaves nothing behind: each command that creates a volume or container
// runs to its end, so the cleanup knows what to remove and finds it there,
// and the caller's cancellation is honored before the next one.
func TestACancelledStartLeavesNothingBehind(t *testing.T) {
	d, state, mark := slowDaemonDocker(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The caller gives up once the first command that creates something
	// is under way.
	go func() {
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			if _, err := os.Stat(mark); err == nil {
				cancel()
				return
			}
		}
	}()
	inst, err := d.Start(ctx, isolate.Spec{Image: "img"})
	if err == nil {
		_ = inst.Close(context.Background())
		t.Fatal("a cancelled start returned an instance")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("the start failed with %v, want the cancellation", err)
	}
	// Give anything a killed command left the daemon to finish time to
	// appear.
	time.Sleep(500 * time.Millisecond)
	left, err := os.ReadDir(state)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range left {
		t.Errorf("left behind: %s", e.Name())
	}
}

// A start that completes is not affected: the caller gets its instance.
func TestAStartThatIsNotCancelledCompletes(t *testing.T) {
	d, state, _ := slowDaemonDocker(t)
	inst, err := d.Start(context.Background(), isolate.Spec{Image: "img"})
	if err != nil {
		t.Fatal(err)
	}
	if err := inst.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if left, _ := os.ReadDir(state); len(left) != 0 {
		t.Errorf("closed instance left %d things behind", len(left))
	}
}
