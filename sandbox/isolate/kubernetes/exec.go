package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/coder/websocket"
)

// The exec stream: a WebSocket on the pod's exec subresource, under the
// v5.channel.k8s.io protocol (Kubernetes 1.30 and later). Every binary
// message starts with its channel's byte. v5 adds the close message, which
// ends the command's standard input; without it a command that reads its
// input to the end would never finish, so the driver asks for v5 alone.
const (
	protocolV5 = "v5.channel.k8s.io"

	channelStdin  = 0
	channelStdout = 1
	channelStderr = 2
	channelError  = 3
	channelClose  = 255
)

// Bounds on one exec stream.
const (
	// maxMessage bounds one message the API server sends.
	maxMessage = 16 << 20
	// stdinChunk is the most standard input sent in one message.
	stdinChunk = 32 << 10
)

// errNoV5 is an API server that does not offer v5.channel.k8s.io.
var errNoV5 = errors.New("the API server does not offer the " + protocolV5 + " exec protocol (Kubernetes 1.30 or later)")

// execRequest is one command to run in a container of a pod.
type execRequest struct {
	pod, container string
	argv           []string
	// stdin, when set, is the command's standard input, closed at its
	// end. Nil gives the command no standard input.
	stdin          io.Reader
	stdout, stderr io.Writer
}

// execFailed is an exec the API server or the runtime refused, or a
// command that ended without an exit code (it could not start).
type execFailed struct{ msg string }

func (e *execFailed) Error() string { return e.msg }

// exec runs r and returns the command's exit code. An error is a stream
// that could not be opened or broke, an execFailed, or ctx's end; on ctx's
// end the command may still be running in the container.
func (c *client) exec(ctx context.Context, r execRequest) (int, error) {
	q := url.Values{"container": {r.container}, "stdout": {"true"}, "stderr": {"true"}}
	if r.stdin != nil {
		q.Set("stdin", "true")
	}
	for _, a := range r.argv {
		q.Add("command", a)
	}
	token, err := c.bearer()
	if err != nil {
		return 0, err
	}
	header := http.Header{"Authorization": {"Bearer " + token}}
	conn, resp, err := websocket.Dial(ctx, c.url(c.podsPath()+"/"+url.PathEscape(r.pod)+"/exec", q), &websocket.DialOptions{
		HTTPClient:   c.http,
		HTTPHeader:   header,
		Subprotocols: []string{protocolV5},
	})
	if err != nil {
		if resp != nil && resp.StatusCode/100 != 1 && resp.StatusCode/100 != 2 {
			raw, _ := io.ReadAll(resp.Body)
			return 0, decodeError(resp.StatusCode, raw)
		}
		return 0, fmt.Errorf("exec stream: %w", err)
	}
	defer func() { _ = conn.CloseNow() }()
	if conn.Subprotocol() != protocolV5 {
		return 0, errNoV5
	}
	conn.SetReadLimit(maxMessage)

	if r.stdin != nil {
		go sendStdin(ctx, conn, r.stdin)
	}

	var st []byte
	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			if st != nil {
				break // the server closes the stream after the status
			}
			return 0, fmt.Errorf("exec stream: %w", err)
		}
		if len(msg) < 1 {
			continue
		}
		data := msg[1:]
		switch msg[0] {
		case channelStdout:
			if r.stdout != nil && len(data) > 0 {
				_, _ = r.stdout.Write(data)
			}
		case channelStderr:
			if r.stderr != nil && len(data) > 0 {
				_, _ = r.stderr.Write(data)
			}
		case channelError:
			st = append(st, data...)
		}
	}
	return exitCode(st)
}

// sendStdin sends in on the stdin channel, then closes the channel. It
// stops at the first failed write: the stream has ended.
func sendStdin(ctx context.Context, conn *websocket.Conn, in io.Reader) {
	buf := make([]byte, 1+stdinChunk)
	buf[0] = channelStdin
	for {
		n, err := in.Read(buf[1:])
		if n > 0 {
			if conn.Write(ctx, websocket.MessageBinary, buf[:1+n]) != nil {
				return
			}
		}
		if err != nil {
			break
		}
	}
	_ = conn.Write(ctx, websocket.MessageBinary, []byte{channelClose, channelStdin})
}

// exitCode reads the status an exec stream ends with: success, a non-zero
// exit code, or a failure without one.
func exitCode(raw []byte) (int, error) {
	var st status
	if err := json.Unmarshal(raw, &st); err != nil {
		return 0, fmt.Errorf("exec stream: status %q: %w", raw, err)
	}
	if st.Status == "Success" {
		return 0, nil
	}
	if st.Reason == "NonZeroExitCode" && st.Details != nil {
		for _, cause := range st.Details.Causes {
			if cause.Reason == "ExitCode" {
				code, err := strconv.Atoi(cause.Message)
				if err == nil {
					return code, nil
				}
			}
		}
	}
	msg := st.Message
	if msg == "" {
		msg = string(raw)
	}
	return 0, &execFailed{msg: msg}
}

// wrapper runs a command the way docker exec would: in its directory, with
// its environment, and reports whether it started. The exec API has no
// working directory or environment of its own, and its URL (the argv) is
// in the API server's request logs, so the variables come on standard
// input, ahead of the command's own input: one line each, every byte
// outside a small safe set written as a printf %b octal escape. A shell's
// read builtin takes one byte at a time from a pipe, so it leaves the rest
// of the input to the command.
//
// The first byte on standard output is the wrapper's: S when the command
// is about to start, F when it cannot (no directory, or no such
// executable). The driver strips it, so the command cannot forge it.
//
// Arguments: $1 the directory, $2 the number of variables, then the argv.
// The image needs sh with printf and read builtins, and env.
const wrapper = `set -f
d=$1 n=$2
shift 2
c=$1
cd -- "$d" 2>/dev/null || { printf F; printf 'sandbox: no directory %s\n' "$d" >&2; exit 126; }
p=$PATH
while [ "$n" -gt 0 ]; do
	IFS= read -r l || { printf F; echo 'sandbox: the environment was cut short' >&2; exit 126; }
	v=$(printf '%bx' "$l")
	v=${v%x}
	case $v in PATH=*) p=${v#PATH=} ;; esac
	set -- "$v" "$@"
	n=$((n - 1))
done
case $c in
*/*) [ -f "$c" ] && [ -x "$c" ] ;;
*)
	f=
	IFS=:
	for e in $p; do
		[ -f "${e:-.}/$c" ] && [ -x "${e:-.}/$c" ] && { f=1; break; }
	done
	unset IFS
	[ -n "$f" ]
	;;
esac || { printf F; printf 'sandbox: %s: no such executable\n' "$c" >&2; exit 127; }
printf S
exec env -- "$@"`

// Wrapper reports, as the first byte of standard output.
const (
	headerStarted = 'S'
	headerFailed  = 'F'
)

// wrapped is the argv that runs argv in dir with env through wrapper, and
// the standard input prelude that carries env.
func wrapped(dir string, env map[string]string, argv []string) ([]string, string) {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var prelude strings.Builder
	for _, k := range keys {
		prelude.WriteString(escapeLine(k + "=" + env[k]))
		prelude.WriteByte('\n')
	}
	out := append([]string{shell, "-c", wrapper, "sandbox", dir, strconv.Itoa(len(keys))}, argv...)
	return out, prelude.String()
}

// escapeLine writes s for printf %b on one line: bytes outside a safe set
// become \0NNN octal escapes, so no newline, backslash or quote remains.
func escapeLine(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			strings.IndexByte("_-.=/:,+@", c) >= 0:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, `\0%03o`, c)
		}
	}
	return b.String()
}

// headerWriter strips the wrapper's first byte from standard output and
// keeps it.
type headerWriter struct {
	mu     sync.Mutex
	w      io.Writer
	header byte
}

func (h *headerWriter) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := len(p)
	if h.header == 0 && len(p) > 0 {
		h.header, p = p[0], p[1:]
	}
	if h.w != nil && len(p) > 0 {
		_, _ = h.w.Write(p)
	}
	return n, nil
}

func (h *headerWriter) got() byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.header
}
