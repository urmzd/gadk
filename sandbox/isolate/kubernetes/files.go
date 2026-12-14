package kubernetes

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/urmzd/humagen-sdk/sandbox/isolate"
	"github.com/urmzd/humagen-sdk/sandbox/workspace"
)

// Exit codes the file scripts use.
const exitNotFound = 3

// File scripts, as in the docker driver's remote mode. Each starts in its
// directory ($1) and gets the key as $2 after the shift; keys reach them as
// arguments, never in the script text. A key must be a regular file, not a
// link, as with workspace.Local.
const (
	enterDir = `cd -- "$1" || exit 125; shift; `
	// Files the host writes are readable by the workload whatever the
	// image's umask.
	writeScript  = enterDir + `umask 022 && mkdir -p -- "$(dirname -- "$1")" && rm -f -- "$1" && exec cat > "$1"`
	readScript   = enterDir + `[ -f "$1" ] && [ ! -L "$1" ] || exit 3; exec cat -- "$1"`
	deleteScript = enterDir + `[ -f "$1" ] && [ ! -L "$1" ] || exit 3; exec rm -f -- "$1"`
	statScript   = enterDir + `[ -f "$1" ] && [ ! -L "$1" ] || exit 3; exec stat -c %s -- "$1"`
	listScript   = enterDir + `exec find . -type f -print0`
)

// Bounds on the file calls.
const (
	filesTimeout = isolate.DefaultTimeout
	maxListBytes = 16 << 20
)

// execFiles is a directory of an instance reached through one of its
// containers: each call is one exec of a shell script in dir. The host
// never opens the files, so a link the workload plants is followed, if at
// all, inside the sandbox.
type execFiles struct {
	i         *instance
	container string
	dir       string
}

var _ workspace.Workspace = execFiles{}

// run runs script with args, stdin and stdout and returns the script's exit
// code. A failure of the stream or the API is an error.
func (f execFiles) run(ctx context.Context, stdin io.Reader, stdout io.Writer, script string, args ...string) (int, error) {
	i := f.i
	ctx, release, err := i.enter(ctx)
	if err != nil {
		return 0, err
	}
	defer release()

	ctx, cancel := context.WithTimeout(ctx, filesTimeout)
	defer cancel()
	errTail := &tailBuffer{max: 4096}
	argv := append([]string{shell, "-c", script, "sh", f.dir}, args...)
	code, err := i.d.api.exec(ctx, execRequest{pod: i.pod, container: f.container, argv: argv, stdin: stdin, stdout: stdout, stderr: errTail})
	if i.isClosed() {
		return 0, isolate.ErrClosed
	}
	if err != nil {
		return 0, err
	}
	if code != 0 && code != exitNotFound {
		if msg := lastLine(errTail.String()); msg != "" {
			return code, fmt.Errorf("exit %d: %s", code, msg)
		}
		return code, fmt.Errorf("exit %d", code)
	}
	return code, nil
}

func validKey(key string) error {
	if !workspace.ValidKey(key) {
		return fmt.Errorf("%w: %q", workspace.ErrInvalidKey, key)
	}
	return nil
}

// Read implements workspace.Workspace. The file is copied to a temporary
// file on this machine first, so a missing key is known before Read
// returns; closing the reader removes the copy.
func (f execFiles) Read(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := validKey(key); err != nil {
		return nil, err
	}
	tmp, err := os.CreateTemp("", "sandbox-read-")
	if err != nil {
		return nil, fmt.Errorf("workspace: read %q: %w", key, err)
	}
	code, err := f.run(ctx, nil, tmp, readScript, key)
	if err == nil && code == exitNotFound {
		err = fmt.Errorf("%w: %q", workspace.ErrNotFound, key)
	} else if err != nil {
		err = fmt.Errorf("workspace: read %q: %w", key, err)
	}
	if err == nil {
		_, err = tmp.Seek(0, io.SeekStart)
	}
	if err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return nil, err
	}
	return tempFile{tmp}, nil
}

// tempFile is a temporary file removed when closed.
type tempFile struct{ *os.File }

func (t tempFile) Close() error {
	return errors.Join(t.File.Close(), os.Remove(t.Name()))
}

// Size implements workspace.Sizer without copying the file to the host.
func (f execFiles) Size(ctx context.Context, key string) (int64, error) {
	if err := validKey(key); err != nil {
		return 0, err
	}
	out := &limitBuffer{max: 32}
	code, err := f.run(ctx, nil, out, statScript, key)
	if err != nil {
		return 0, fmt.Errorf("workspace: size %q: %w", key, err)
	}
	if code == exitNotFound {
		return 0, fmt.Errorf("%w: %q", workspace.ErrNotFound, key)
	}
	size, err := strconv.ParseInt(strings.TrimSpace(out.buf.String()), 10, 64)
	if err != nil || out.over || size < 0 {
		return 0, fmt.Errorf("workspace: invalid size for %q", key)
	}
	return size, nil
}

// Write implements workspace.Workspace. A link at key is replaced, not
// written through.
func (f execFiles) Write(ctx context.Context, key string, r io.Reader) error {
	if err := validKey(key); err != nil {
		return err
	}
	if r == nil {
		r = strings.NewReader("")
	}
	if _, err := f.run(ctx, r, nil, writeScript, key); err != nil {
		return fmt.Errorf("workspace: write %q: %w", key, err)
	}
	return nil
}

// List implements workspace.Workspace: regular files only, as with
// workspace.Local.
func (f execFiles) List(ctx context.Context, prefix string) ([]string, error) {
	if prefix != "" && !workspace.ValidKey(prefix) {
		return nil, fmt.Errorf("%w: %q", workspace.ErrInvalidKey, prefix)
	}
	out := &limitBuffer{max: maxListBytes}
	if _, err := f.run(ctx, nil, out, listScript); err != nil {
		return nil, fmt.Errorf("workspace: list %q: %w", prefix, err)
	}
	if out.over {
		return nil, fmt.Errorf("workspace: list %q: more than %d bytes of names", prefix, maxListBytes)
	}
	keys := []string{}
	for _, name := range bytes.Split(out.buf.Bytes(), []byte{0}) {
		key, ok := strings.CutPrefix(string(name), "./")
		if !ok || !workspace.ValidKey(key) {
			continue
		}
		if prefix == "" || key == prefix || strings.HasPrefix(key, prefix+"/") {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys, nil
}

// Delete implements workspace.Workspace.
func (f execFiles) Delete(ctx context.Context, key string) error {
	if err := validKey(key); err != nil {
		return err
	}
	code, err := f.run(ctx, nil, nil, deleteScript, key)
	if err != nil {
		return fmt.Errorf("workspace: delete %q: %w", key, err)
	}
	if code == exitNotFound {
		return fmt.Errorf("%w: %q", workspace.ErrNotFound, key)
	}
	return nil
}

// limitBuffer keeps up to max bytes and notes whether more were written.
type limitBuffer struct {
	max  int
	buf  bytes.Buffer
	over bool
}

func (l *limitBuffer) Write(p []byte) (int, error) {
	if room := l.max - l.buf.Len(); len(p) > room {
		l.over = true
		l.buf.Write(p[:max(room, 0)])
		return len(p), nil
	}
	return l.buf.Write(p)
}

// tailBuffer keeps the last max bytes written to it.
type tailBuffer struct {
	max int
	buf []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - t.max; over > 0 {
		t.buf = t.buf[over:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string { return string(t.buf) }

func lastLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.LastIndexByte(s, '\n'); i >= 0 {
		return s[i+1:]
	}
	return s
}
