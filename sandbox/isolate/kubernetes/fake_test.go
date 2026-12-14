//go:build unix

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/urmzd/humagen-sdk/sandbox/isolate"
)

// fakeCluster is the part of the Kubernetes API the driver uses, served
// over TLS: pods, NetworkPolicies, Leases and exec over v5.channel.k8s.io.
// Exec runs the command as a host process in a directory per pod, with the
// instance paths (/work, /me, /project, /tmp) in its arguments mapped to
// that directory, so the driver's own scripts and protocol run end to end.
// It isolates nothing.
type fakeCluster struct {
	t         *testing.T
	srv       *httptest.Server
	root      string
	tokenFile string

	mu       sync.Mutex
	pods     map[string]*fakePod
	policies []networkPolicy
	leases   map[string]*lease
	created  []json.RawMessage // every pod body the driver posted
	deleted  []string

	// Knobs, set before use.
	quotaRefusals int          // refuse this many creates with an exceeded quota, -1 for all
	mutate        func(p *pod) // admission: changes the pod before it is stored
	waiting       string       // a waiting reason every container reports
	pendingGets   int          // GETs that see the pod Pending before it runs
	offerV4Only   bool         // the server negotiates no v5 exec
}

type fakePod struct {
	obj   pod
	dir   string
	gets  int
	dead  string // the workload's terminated reason, once it ended
	procs map[*exec.Cmd]string
}

const fakeToken = "fake-token"

// denyAll is the namespace's default-deny NetworkPolicy.
func denyAll() networkPolicy {
	var p networkPolicy
	p.Metadata.Name = "sandbox-deny-all"
	p.Spec.PolicyTypes = []string{"Ingress", "Egress"}
	return p
}

func newFakeCluster(t *testing.T) *fakeCluster {
	t.Helper()
	dir := t.TempDir()
	fc := &fakeCluster{
		t: t, root: dir, tokenFile: filepath.Join(dir, "token"),
		pods: map[string]*fakePod{}, leases: map[string]*lease{},
		policies: []networkPolicy{denyAll()},
	}
	if err := os.WriteFile(fc.tokenFile, []byte(fakeToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fc.srv = httptest.NewTLSServer(http.HandlerFunc(fc.serve))
	t.Cleanup(func() {
		fc.srv.Close()
		fc.mu.Lock()
		defer fc.mu.Unlock()
		for _, p := range fc.pods {
			p.killAll("")
		}
	})
	return fc
}

func (fc *fakeCluster) serve(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+fakeToken {
		fc.fail(w, http.StatusUnauthorized, "Unauthorized", "bad token")
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	case len(parts) == 5 && parts[0] == "api" && parts[4] == "pods":
		if r.Method == http.MethodPost {
			fc.createPod(w, r)
		} else {
			fc.listPods(w, r)
		}
	case len(parts) == 6 && parts[0] == "api" && parts[4] == "pods":
		if r.Method == http.MethodDelete {
			fc.deletePod(w, parts[5])
		} else {
			fc.getPod(w, parts[5])
		}
	case len(parts) == 7 && parts[0] == "api" && parts[6] == "exec":
		fc.exec(w, r, parts[5])
	case len(parts) == 6 && parts[1] == "networking.k8s.io" && parts[5] == "networkpolicies":
		fc.mu.Lock()
		fc.write(w, networkPolicyList{Items: fc.policies})
		fc.mu.Unlock()
	case len(parts) == 6 && parts[1] == "coordination.k8s.io" && parts[5] == "leases":
		fc.leaseCollection(w, r)
	case len(parts) == 7 && parts[1] == "coordination.k8s.io" && parts[5] == "leases":
		fc.leaseItem(w, r, parts[6])
	default:
		fc.fail(w, http.StatusNotFound, "NotFound", "no route "+r.URL.Path)
	}
}

func (fc *fakeCluster) write(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (fc *fakeCluster) fail(w http.ResponseWriter, code int, reason, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(status{Status: "Failure", Code: code, Reason: reason, Message: msg})
}

func (fc *fakeCluster) createPod(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	var p pod
	if err := json.Unmarshal(raw, &p); err != nil {
		fc.fail(w, http.StatusBadRequest, "BadRequest", err.Error())
		return
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.created = append(fc.created, raw)
	if fc.quotaRefusals != 0 {
		if fc.quotaRefusals > 0 {
			fc.quotaRefusals--
		}
		fc.fail(w, http.StatusForbidden, "Forbidden", `pods "`+p.Metadata.Name+`" is forbidden: exceeded quota: sandbox, requested: pods=1, used: pods=8, limited: pods=8`)
		return
	}
	if _, ok := fc.pods[p.Metadata.Name]; ok {
		fc.fail(w, http.StatusConflict, "AlreadyExists", "exists")
		return
	}
	if fc.mutate != nil {
		fc.mutate(&p)
	}
	// The API server stores quantities in canonical form.
	for n := range p.Spec.Containers {
		for _, m := range []map[string]string{p.Spec.Containers[n].Resources.Requests, p.Spec.Containers[n].Resources.Limits} {
			if q, ok := m["memory"]; ok && q == "536870912" {
				m["memory"] = "512Mi"
			}
			if q, ok := m["cpu"]; ok && q == "1000m" {
				m["cpu"] = "1"
			}
		}
	}
	p.Metadata.CreationTimestamp = time.Now().UTC().Format(time.RFC3339)
	p.Status = &podStatus{Phase: "Pending"}
	dir := filepath.Join(fc.root, p.Metadata.Name)
	for _, sub := range []string{"work", "me", "project", "tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			fc.fail(w, http.StatusInternalServerError, "InternalError", err.Error())
			return
		}
	}
	fc.pods[p.Metadata.Name] = &fakePod{obj: p, dir: dir, procs: map[*exec.Cmd]string{}}
	w.WriteHeader(http.StatusCreated)
	fc.write(w, p)
}

// addPod stores a pod the driver did not create, for the sweep.
func (fc *fakeCluster) addPod(name, owner, phase string, age time.Duration) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	p := pod{Metadata: objectMeta{
		Name:              name,
		Labels:            map[string]string{DriverLabel: driverValue, OwnerLabel: owner},
		CreationTimestamp: time.Now().Add(-age).UTC().Format(time.RFC3339),
	}, Status: &podStatus{Phase: phase}}
	fc.pods[name] = &fakePod{obj: p, procs: map[*exec.Cmd]string{}}
}

func (fc *fakeCluster) addLease(owner string, renewed time.Time) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	holder, secs, at := owner, int32(60), renewed.UTC().Format(microTime)
	fc.leases[leaseNamePrefix+owner] = &lease{
		Metadata: objectMeta{Name: leaseNamePrefix + owner, Labels: map[string]string{DriverLabel: driverValue}},
		Spec:     leaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &secs, RenewTime: &at},
	}
}

func (fc *fakeCluster) markDead(name, reason string) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.pods[name].dead = reason
}

func (fc *fakeCluster) podNames() []string {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	var names []string
	for n := range fc.pods {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// status is the pod's status as the kubelet would report it now.
func (fc *fakeCluster) status(p *fakePod) {
	st := &podStatus{Phase: "Pending"}
	p.obj.Status = st
	if p.obj.Spec.Containers == nil {
		st.Phase = "Running"
		return
	}
	if fc.waiting != "" {
		for _, c := range p.obj.Spec.Containers {
			st.ContainerStatuses = append(st.ContainerStatuses, containerStatus{Name: c.Name, State: containerState{Waiting: &stateDetail{Reason: fc.waiting, Message: "pull failed"}}})
		}
		return
	}
	if p.gets <= fc.pendingGets {
		st.Conditions = []podCondition{{Type: "PodScheduled", Status: "False", Reason: "Unschedulable", Message: "0/3 nodes are available"}}
		return
	}
	st.Phase = "Running"
	for _, c := range p.obj.Spec.Containers {
		cs := containerStatus{Name: c.Name, Ready: true, State: containerState{Running: &stateDetail{}}}
		if c.Name == workloadContainer && p.dead != "" {
			cs = containerStatus{Name: c.Name, State: containerState{Terminated: &stateDetail{Reason: p.dead, ExitCode: 137}}}
		}
		st.ContainerStatuses = append(st.ContainerStatuses, cs)
	}
}

func (fc *fakeCluster) getPod(w http.ResponseWriter, name string) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	p, ok := fc.pods[name]
	if !ok {
		fc.fail(w, http.StatusNotFound, "NotFound", `pods "`+name+`" not found`)
		return
	}
	p.gets++
	if p.obj.Status == nil || (p.obj.Status.Phase != "Failed" && p.obj.Status.Phase != "Succeeded") {
		fc.status(p)
	}
	fc.write(w, p.obj)
}

func (fc *fakeCluster) listPods(w http.ResponseWriter, r *http.Request) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	want := map[string]string{}
	for _, term := range strings.Split(r.URL.Query().Get("labelSelector"), ",") {
		if k, v, ok := strings.Cut(term, "="); ok {
			want[k] = v
		}
	}
	var out podList
	for _, name := range slices.Sorted(func(yield func(string) bool) {
		for n := range fc.pods {
			if !yield(n) {
				return
			}
		}
	}) {
		p := fc.pods[name]
		match := true
		for k, v := range want {
			match = match && p.obj.Metadata.Labels[k] == v
		}
		if match {
			out.Items = append(out.Items, p.obj)
		}
	}
	fc.write(w, out)
}

func (fc *fakeCluster) deletePod(w http.ResponseWriter, name string) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	p, ok := fc.pods[name]
	if !ok {
		fc.fail(w, http.StatusNotFound, "NotFound", `pods "`+name+`" not found`)
		return
	}
	p.killAll("")
	delete(fc.pods, name)
	fc.deleted = append(fc.deleted, name)
	if p.dir != "" {
		_ = os.RemoveAll(p.dir)
	}
	fc.write(w, p.obj)
}

func (fc *fakeCluster) leaseCollection(w http.ResponseWriter, r *http.Request) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if r.Method == http.MethodPost {
		var l lease
		if err := json.NewDecoder(r.Body).Decode(&l); err != nil {
			fc.fail(w, http.StatusBadRequest, "BadRequest", err.Error())
			return
		}
		if _, ok := fc.leases[l.Metadata.Name]; ok {
			fc.fail(w, http.StatusConflict, "AlreadyExists", "exists")
			return
		}
		fc.leases[l.Metadata.Name] = &l
		w.WriteHeader(http.StatusCreated)
		fc.write(w, l)
		return
	}
	var out leaseList
	for _, l := range fc.leases {
		out.Items = append(out.Items, *l)
	}
	fc.write(w, out)
}

func (fc *fakeCluster) leaseItem(w http.ResponseWriter, r *http.Request, name string) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	l, ok := fc.leases[name]
	if !ok {
		fc.fail(w, http.StatusNotFound, "NotFound", `leases "`+name+`" not found`)
		return
	}
	switch r.Method {
	case http.MethodDelete:
		delete(fc.leases, name)
		fc.write(w, status{Status: "Success"})
	case http.MethodPatch:
		if r.Header.Get("Content-Type") != "application/merge-patch+json" {
			fc.fail(w, http.StatusUnsupportedMediaType, "UnsupportedMediaType", "want a merge patch")
			return
		}
		var patch struct {
			Spec leaseSpec `json:"spec"`
		}
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			fc.fail(w, http.StatusBadRequest, "BadRequest", err.Error())
			return
		}
		if patch.Spec.RenewTime != nil {
			l.Spec.RenewTime = patch.Spec.RenewTime
		}
		if patch.Spec.HolderIdentity != nil {
			l.Spec.HolderIdentity = patch.Spec.HolderIdentity
		}
		fc.write(w, l)
	default:
		fc.write(w, l)
	}
}

// hostPath maps an instance path in an exec argument to the pod's
// directory.
func (p *fakePod) hostPath(arg string) string {
	for _, dir := range []string{isolate.WorkDir, isolate.MeDir, isolate.ProjectDir, "/tmp"} {
		if arg == dir || strings.HasPrefix(arg, dir+"/") {
			return filepath.Join(p.dir, strings.TrimPrefix(dir, "/")) + strings.TrimPrefix(arg, dir)
		}
	}
	return arg
}

// killAll ends every process of container ("" for all), as kill -9 -1 in
// the container would.
func (p *fakePod) killAll(container string) {
	for cmd, c := range p.procs {
		if (container == "" || c == container) && cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
	}
}

func (fc *fakeCluster) exec(w http.ResponseWriter, r *http.Request, name string) {
	q := r.URL.Query()
	container, argv := q.Get("container"), q["command"]
	protocols := []string{protocolV5}
	if fc.offerV4Only {
		protocols = []string{"v4.channel.k8s.io"}
	}
	fc.mu.Lock()
	p, ok := fc.pods[name]
	var dead string
	if ok {
		dead = p.dead
	}
	fc.mu.Unlock()
	if !ok {
		fc.fail(w, http.StatusNotFound, "NotFound", `pods "`+name+`" not found`)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: protocols})
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	if conn.Subprotocol() != protocolV5 {
		return
	}
	ctx := context.Background()
	var wmu sync.Mutex
	send := func(channel byte, data []byte) {
		wmu.Lock()
		defer wmu.Unlock()
		_ = conn.Write(ctx, websocket.MessageBinary, append([]byte{channel}, data...))
	}
	sendStatus := func(st status) {
		raw, _ := json.Marshal(st)
		send(channelError, raw)
		_ = conn.Close(websocket.StatusNormalClosure, "")
	}
	if dead != "" {
		return // the container is gone: the stream breaks
	}
	if slices.Equal(argv, killArgv) {
		fc.mu.Lock()
		p.killAll(container)
		fc.mu.Unlock()
		sendStatus(status{Status: "Success"})
		return
	}
	for _, a := range argv {
		if strings.Contains(a, "kill -9") {
			fc.t.Errorf("fake exec: refusing to run a kill on the host: %q", argv)
			sendStatus(status{Status: "Failure", Message: "refused"})
			return
		}
	}
	mapped := make([]string, len(argv))
	for n, a := range argv {
		mapped[n] = p.hostPath(a)
	}
	cmd := exec.Command(mapped[0], mapped[1:]...) //nolint:gosec // the test's own commands
	cmd.Dir = filepath.Join(p.dir, "work")
	if container == projectContainer {
		cmd.Dir = filepath.Join(p.dir, "project")
	}
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stdout = writerFunc(func(b []byte) { send(channelStdout, b) })
	cmd.Stderr = writerFunc(func(b []byte) { send(channelStderr, b) })
	var stdin *io.PipeWriter
	if q.Get("stdin") == "true" {
		var pr *io.PipeReader
		pr, stdin = io.Pipe()
		cmd.Stdin = pr
	}
	if err := cmd.Start(); err != nil {
		sendStatus(status{Status: "Failure", Reason: "InternalError", Message: "failed to exec in container: " + err.Error()})
		return
	}
	fc.mu.Lock()
	p.procs[cmd] = container
	fc.mu.Unlock()
	go func() {
		for {
			_, msg, err := conn.Read(ctx)
			if err != nil {
				if stdin != nil {
					_ = stdin.Close()
				}
				return
			}
			switch {
			case stdin == nil || len(msg) == 0:
			case msg[0] == channelStdin:
				_, _ = stdin.Write(msg[1:])
			case msg[0] == channelClose && len(msg) == 2 && msg[1] == channelStdin:
				_ = stdin.Close()
			}
		}
	}()
	err = cmd.Wait()
	fc.mu.Lock()
	delete(p.procs, cmd)
	fc.mu.Unlock()
	code := cmd.ProcessState.ExitCode()
	if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		code = 128 + int(ws.Signal())
	}
	if err == nil || code == 0 {
		sendStatus(status{Status: "Success"})
		return
	}
	st := status{Status: "Failure", Reason: "NonZeroExitCode", Message: fmt.Sprintf("command terminated with non-zero exit code: exit status %d", code)}
	st.Details = &struct {
		Causes []struct {
			Reason  string `json:"reason,omitempty"`
			Message string `json:"message,omitempty"`
		} `json:"causes,omitempty"`
	}{Causes: []struct {
		Reason  string `json:"reason,omitempty"`
		Message string `json:"message,omitempty"`
	}{{Reason: "ExitCode", Message: fmt.Sprint(code)}}}
	sendStatus(st)
}

type writerFunc func([]byte)

func (f writerFunc) Write(b []byte) (int, error) {
	f(slices.Clone(b))
	return len(b), nil
}

// newTestDriver returns a driver on fc with its owner Lease renewed.
func newTestDriver(t *testing.T, fc *fakeCluster, mod func(*Config)) *Driver {
	t.Helper()
	cfg := Config{
		Namespace: "sandbox", Owner: "server-0",
		APIServer: fc.srv.URL, TokenFile: fc.tokenFile, HTTPClient: fc.srv.Client(),
		PodPIDsLimit: 64, StartTimeout: 20 * time.Second, Log: io.Discard,
	}
	if mod != nil {
		mod(&cfg)
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = d.Run(ctx, func(err error) { t.Logf("run: %v", err) })
	}()
	t.Cleanup(func() { cancel(); <-done })
	for deadline := time.Now().Add(5 * time.Second); !d.leaseFresh(); {
		if time.Now().After(deadline) {
			t.Fatal("the owner Lease was not renewed")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return d
}

// startErr starts an instance of spec on d and returns Start's error,
// closing an instance that should not have started.
func startErr(t *testing.T, d *Driver, spec isolate.Spec) error {
	t.Helper()
	if spec.Image == "" {
		spec.Image = "host"
	}
	inst, err := d.Start(context.Background(), spec)
	if inst != nil {
		_ = inst.Close(context.Background())
	}
	if err == nil {
		return errors.New("started")
	}
	return err
}
