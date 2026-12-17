//go:build unix

package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/urmzd/humagen-sdk/sandbox/isolate"
	"github.com/urmzd/humagen-sdk/sandbox/isolate/isolatetest"
)

// The conformance suite runs end to end against the fake API server: the
// driver's REST calls, its exec protocol, its wrapper and its file scripts.
// The fake runs commands on the host, so the boundary checks need a real
// cluster (Isolated stays false here).
func TestConformance(t *testing.T) {
	fc := newFakeCluster(t)
	d := newTestDriver(t, fc, nil)
	isolatetest.Run(t, d, isolatetest.Options{
		Image:             "host",
		Env:               map[string]string{"PATH": os.Getenv("PATH")},
		RefusesConnectors: true,
	})
}

// The pod carries the whole boundary, so its fields are checked as the API
// server received them.
func TestPodLocksTheInstanceDown(t *testing.T) {
	fc := newFakeCluster(t)
	d := newTestDriver(t, fc, func(c *Config) {
		c.NodeSelector = map[string]string{"pool": "sandbox"}
		c.Tolerations = []Toleration{{Key: "sandbox.gke.io/runtime", Operator: "Equal", Value: "gvisor", Effect: "NoSchedule"}}
	})
	inst, err := d.Start(context.Background(), isolate.Spec{
		Image:     "registry.example/sandbox:1",
		Resources: isolate.Resources{CPUMillis: 250, MemoryBytes: 1 << 30},
		Labels:    map[string]string{"humagen.deployment": "prod", "bad key!": "x"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inst.Close(context.Background()) }()

	fc.mu.Lock()
	raw := fc.created[0]
	fc.mu.Unlock()
	var p pod
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	s := p.Spec
	check := func(name string, ok bool) {
		t.Helper()
		if !ok {
			t.Errorf("%s:\n%s", name, raw)
		}
	}
	check("runtime class gvisor", deref(s.RuntimeClassName) == "gvisor")
	check("no service account token", isFalse(s.AutomountServiceAccountToken))
	check("no service links", isFalse(s.EnableServiceLinks))
	check("restart never", s.RestartPolicy == "Never")
	check("deadline", deref(s.ActiveDeadlineSeconds) == int64(DefaultMaxLifetime/time.Second))
	check("no shared process namespace", isFalse(s.ShareProcessNamespace) && !s.HostNetwork && !s.HostPID && !s.HostIPC)
	check("service account", s.ServiceAccountName == DefaultServiceAccount)
	check("node selector", s.NodeSelector["pool"] == "sandbox")
	check("tolerations", len(s.Tolerations) == 1 && s.Tolerations[0].Value == "gvisor")
	check("pod non-root", isTrue(s.SecurityContext.RunAsNonRoot) && deref(s.SecurityContext.RunAsUser) == int64(65532))
	check("seccomp RuntimeDefault", s.SecurityContext.SeccompProfile != nil && s.SecurityContext.SeccompProfile.Type == "RuntimeDefault")
	check("two containers", len(s.Containers) == 2)
	for _, c := range s.Containers {
		sc := c.SecurityContext
		check(c.Name+" read-only root", isTrue(sc.ReadOnlyRootFilesystem))
		check(c.Name+" no escalation", isFalse(sc.AllowPrivilegeEscalation) && isFalse(sc.Privileged))
		check(c.Name+" drops all capabilities", sc.Capabilities != nil && len(sc.Capabilities.Drop) == 1 && sc.Capabilities.Drop[0] == "ALL" && len(sc.Capabilities.Add) == 0)
		check(c.Name+" requests are limits", c.Resources.Requests["cpu"] == c.Resources.Limits["cpu"] && c.Resources.Requests["memory"] == c.Resources.Limits["memory"])
	}
	w := s.Containers[0]
	check("workload limits", w.Name == workloadContainer && w.Resources.Limits["cpu"] == "250m" && w.Resources.Limits["memory"] == "1073741824")
	check("workload mounts project read only", len(w.VolumeMounts) == 4 && w.VolumeMounts[2].MountPath == isolate.ProjectDir && w.VolumeMounts[2].ReadOnly)
	pc := s.Containers[1]
	check("project container mounts only the project", len(pc.VolumeMounts) == 2 && pc.VolumeMounts[0].MountPath == isolate.ProjectDir && !pc.VolumeMounts[0].ReadOnly && pc.VolumeMounts[1].MountPath == "/tmp")
	sizes := map[string]emptyDir{}
	for _, v := range s.Volumes {
		check(v.Name+" is an emptyDir", v.EmptyDir != nil && v.Other == nil)
		if v.EmptyDir != nil {
			sizes[v.Name] = *v.EmptyDir
		}
	}
	check("work in memory, bounded", sizes["work"] == emptyDir{Medium: "Memory", SizeLimit: strconv.Itoa(isolate.DefaultWorkBytes)})
	check("me in memory, bounded", sizes["me"] == emptyDir{Medium: "Memory", SizeLimit: strconv.Itoa(isolate.DefaultPersonBytes)})
	check("tmp in memory, bounded", sizes["tmp"] == emptyDir{Medium: "Memory", SizeLimit: strconv.Itoa(isolate.DefaultDiskBytes)})
	check("project bounded", sizes["project"] == emptyDir{SizeLimit: strconv.Itoa(DefaultProjectBytes)})
	l := p.Metadata.Labels
	check("labels", l[DriverLabel] == "kubernetes" && l[InstanceLabel] == inst.ID() && l[OwnerLabel] == "server-0" && l["humagen.deployment"] == "prod")
	check("an invalid label key stays out of labels", l["bad key!"] == "")
	check("every spec label in the annotation", strings.Contains(p.Metadata.Annotations[LabelsAnnotation], `"bad key!":"x"`))
}

func TestStartRefusesWhatItCannotEnforce(t *testing.T) {
	fc := newFakeCluster(t)
	d := newTestDriver(t, fc, nil)
	for name, spec := range map[string]isolate.Spec{
		"connectors":         {Connectors: &isolate.ConnectorSpec{}},
		"proxy":              {Network: isolate.Network{Proxy: "10.0.0.2:3128"}},
		"PIDs below the pod": {Resources: isolate.Resources{PIDs: 32}},
	} {
		if err := startErr(t, d, spec); !errors.Is(err, isolate.ErrUnsupported) {
			t.Errorf("%s: err = %v, want ErrUnsupported", name, err)
		}
	}
	if got := fc.podNames(); len(got) != 0 {
		t.Errorf("refused specs left pods: %v", got)
	}
}

func TestPIDsNeedANodeLimitOrConsent(t *testing.T) {
	for _, tc := range []struct {
		name       string
		pod        int64
		unenforced bool
		spec       int64
		ok         bool
	}{
		{"unknown node limit", 0, false, 256, false},
		{"node limit at the spec", 256, false, 256, true},
		{"node limit under the spec", 128, false, 256, true},
		{"node limit over the spec", 512, false, 256, false},
		{"consent to no limit", 0, true, 256, true},
		{"a node limit wins over consent", 512, true, 256, false},
	} {
		d := &Driver{cfg: Config{PodPIDsLimit: tc.pod, UnenforcedPIDs: tc.unenforced}}
		err := d.checkPIDs(tc.spec)
		if (err == nil) != tc.ok || (err != nil && !errors.Is(err, isolate.ErrUnsupported)) {
			t.Errorf("%s: err = %v", tc.name, err)
		}
	}
}

func TestStartNeedsTheNamespaceToDenyAllTraffic(t *testing.T) {
	allowDNS := denyAll()
	allowDNS.Metadata.Name = "allow-dns"
	allowDNS.Spec.PolicyTypes = []string{"Egress"}
	allowDNS.Spec.Egress = []json.RawMessage{json.RawMessage(`{"ports":[{"port":53,"protocol":"UDP"}]}`)}
	egressOnly := denyAll()
	egressOnly.Spec.PolicyTypes = []string{"Egress"}
	ingressOnly := denyAll()
	ingressOnly.Spec.PolicyTypes = nil // the API's default: Ingress alone
	webOnly := allowDNS
	webOnly.Spec.PodSelector = labelSelector{MatchLabels: map[string]string{"app": "web"}}
	sandboxOnly := allowDNS
	sandboxOnly.Spec.PodSelector = labelSelector{MatchExpressions: []selectorTerm{{Key: DriverLabel, Operator: "In", Values: []string{"kubernetes"}}}}
	badOperator := denyAll()
	badOperator.Spec.PodSelector = labelSelector{MatchExpressions: []selectorTerm{{Key: "a", Operator: "Gt", Values: []string{"1"}}}}

	for _, tc := range []struct {
		name     string
		policies []networkPolicy
		ok       bool
	}{
		{"none", nil, false},
		{"deny all", []networkPolicy{denyAll()}, true},
		{"egress only", []networkPolicy{egressOnly}, false},
		{"ingress only", []networkPolicy{ingressOnly}, false},
		{"deny all and an allow for every pod", []networkPolicy{denyAll(), allowDNS}, false},
		{"deny all and an allow for other pods", []networkPolicy{denyAll(), webOnly}, true},
		{"deny all and an allow selecting sandboxes", []networkPolicy{denyAll(), sandboxOnly}, false},
		{"a selector the driver cannot read", []networkPolicy{denyAll(), badOperator}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeCluster(t)
			fc.policies = tc.policies
			d := newTestDriver(t, fc, nil)
			err := startErr(t, d, isolate.Spec{})
			if tc.ok && err.Error() != "started" {
				t.Fatalf("err = %v, want a start", err)
			}
			if !tc.ok && !errors.Is(err, isolate.ErrUnsupported) {
				t.Fatalf("err = %v, want ErrUnsupported", err)
			}
		})
	}
}

func TestStartNeedsIndependentNodeEgressIsolation(t *testing.T) {
	checkFailed := errors.New("host firewall unavailable")
	for _, tc := range []struct {
		name  string
		check func(context.Context) error
		want  error
	}{
		{"no check", nil, isolate.ErrUnsupported},
		{"failed check", func(context.Context) error { return checkFailed }, checkFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeCluster(t)
			d := newTestDriver(t, fc, func(c *Config) { c.CheckNodeEgress = tc.check })
			err := startErr(t, d, isolate.Spec{})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if got := fc.podNames(); len(got) != 0 {
				t.Fatalf("pods started without node egress isolation: %v", got)
			}
		})
	}
}

// Admission can change a pod (Autopilot raises resources to its ratios, a
// webhook can add a sidecar or a volume). The driver refuses a pod weaker
// than the one it asked for, and deletes it.
func TestStartRefusesAPodAdmissionChanged(t *testing.T) {
	for name, mutate := range map[string]func(*pod){
		"memory raised": func(p *pod) {
			p.Spec.Containers[0].Resources.Limits["memory"] = "1Gi"
			p.Spec.Containers[0].Resources.Requests["memory"] = "1Gi"
		},
		"sidecar added": func(p *pod) {
			p.Spec.Containers = append(p.Spec.Containers, container{Name: "proxy", Image: "proxy"})
		},
		"secret volume added": func(p *pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, volume{Name: "token", Other: map[string]json.RawMessage{"secret": json.RawMessage(`{}`)}})
		},
		"token mounted": func(p *pod) { p.Spec.AutomountServiceAccountToken = ptr(true) },
		"capability added": func(p *pod) {
			p.Spec.Containers[0].SecurityContext.Capabilities.Add = []string{"NET_RAW"}
		},
		"runtime class dropped": func(p *pod) { p.Spec.RuntimeClassName = nil },
	} {
		t.Run(name, func(t *testing.T) {
			fc := newFakeCluster(t)
			fc.mutate = mutate
			d := newTestDriver(t, fc, nil)
			if err := startErr(t, d, isolate.Spec{}); !errors.Is(err, isolate.ErrUnsupported) {
				t.Fatalf("err = %v, want ErrUnsupported", err)
			}
			if got := fc.podNames(); len(got) != 0 {
				t.Fatalf("the refused pod is still there: %v", got)
			}
		})
	}
}

func TestStartWaitsForQuota(t *testing.T) {
	fc := newFakeCluster(t)
	fc.quotaRefusals = 2
	d := newTestDriver(t, fc, nil)
	inst, err := d.Start(context.Background(), isolate.Spec{Image: "host"})
	if err != nil {
		t.Fatalf("start after the quota freed: %v", err)
	}
	_ = inst.Close(context.Background())

	fc.quotaRefusals = -1
	d2 := newTestDriver(t, fc, func(c *Config) { c.Owner = "server-1"; c.StartTimeout = time.Second })
	err = startErr(t, d2, isolate.Spec{})
	if !errors.Is(err, ErrCapacity) || !errors.Is(err, isolate.ErrStart) {
		t.Fatalf("err = %v, want ErrCapacity and ErrStart", err)
	}
}

func TestStartWaitsForANodeThenReportsCapacity(t *testing.T) {
	fc := newFakeCluster(t)
	fc.pendingGets = 3
	d := newTestDriver(t, fc, nil)
	inst, err := d.Start(context.Background(), isolate.Spec{Image: "host"})
	if err != nil {
		t.Fatalf("start once a node took the pod: %v", err)
	}
	_ = inst.Close(context.Background())

	fc.pendingGets = 1 << 30
	d2 := newTestDriver(t, fc, func(c *Config) { c.Owner = "server-1"; c.StartTimeout = time.Second })
	if err := startErr(t, d2, isolate.Spec{}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("err = %v, want ErrCapacity", err)
	}
	if got := fc.podNames(); len(got) != 0 {
		t.Fatalf("the pending pod is still there: %v", got)
	}
}

func TestStartFailsFastOnAnImageThatDoesNotPull(t *testing.T) {
	fc := newFakeCluster(t)
	fc.waiting = "ErrImagePull"
	d := newTestDriver(t, fc, nil)
	begin := time.Now()
	err := startErr(t, d, isolate.Spec{})
	if !errors.Is(err, isolate.ErrStart) || !strings.Contains(err.Error(), "ErrImagePull") {
		t.Fatalf("err = %v", err)
	}
	if time.Since(begin) > 5*time.Second {
		t.Fatalf("took %s", time.Since(begin))
	}
}

func TestCheckSaysWhyStartWouldRefuse(t *testing.T) {
	fc := newFakeCluster(t)
	d := newTestDriver(t, fc, nil)
	if err := d.Check(context.Background()); err != nil {
		t.Fatalf("ready: %v", err)
	}
	fc.mu.Lock()
	fc.policies = nil
	fc.mu.Unlock()
	if err := d.Check(context.Background()); !errors.Is(err, isolate.ErrUnsupported) {
		t.Fatalf("no policy: %v", err)
	}
	if got := fc.podNames(); len(got) != 0 {
		t.Fatalf("Check started pods: %v", got)
	}
}

func TestStartNeedsRun(t *testing.T) {
	fc := newFakeCluster(t)
	d, err := New(Config{Namespace: "sandbox", Owner: "server-0", APIServer: fc.srv.URL, TokenFile: fc.tokenFile, HTTPClient: fc.srv.Client(), PodPIDsLimit: 64})
	if err != nil {
		t.Fatal(err)
	}
	if err := startErr(t, d, isolate.Spec{}); !errors.Is(err, isolate.ErrStart) || !strings.Contains(err.Error(), "Run") {
		t.Fatalf("err = %v", err)
	}
}

func TestExecReportsADeadInstance(t *testing.T) {
	fc := newFakeCluster(t)
	d := newTestDriver(t, fc, nil)
	inst, err := d.Start(context.Background(), isolate.Spec{Image: "host"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inst.Close(context.Background()) }()
	fc.markDead(namePrefix+inst.ID(), "OOMKilled")
	_, err = inst.Exec(context.Background(), isolate.Command{Argv: []string{"true"}}, isolate.Stdio{})
	if !errors.Is(err, isolate.ErrInstanceDied) || !strings.Contains(err.Error(), "memory limit") {
		t.Fatalf("err = %v, want ErrInstanceDied at the memory limit", err)
	}
}

// Close ends the calls in flight at once: it does not wait for their
// commands' timeouts.
func TestCloseEndsCallsInFlight(t *testing.T) {
	fc := newFakeCluster(t)
	d := newTestDriver(t, fc, nil)
	inst, err := d.Start(context.Background(), isolate.Spec{Image: "host"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := inst.Exec(context.Background(), isolate.Command{Argv: []string{"sleep", "30"}, Env: map[string]string{"PATH": os.Getenv("PATH")}}, isolate.Stdio{})
		done <- err
	}()
	time.Sleep(300 * time.Millisecond)
	begin := time.Now()
	if err := inst.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, isolate.ErrClosed) {
		t.Fatalf("exec in flight = %v, want ErrClosed", err)
	}
	if took := time.Since(begin); took > 5*time.Second {
		t.Fatalf("close took %s", took)
	}
}

func TestExecNeedsV5(t *testing.T) {
	fc := newFakeCluster(t)
	fc.offerV4Only = true
	d := newTestDriver(t, fc, nil)
	inst, err := d.Start(context.Background(), isolate.Spec{Image: "host"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inst.Close(context.Background()) }()
	_, err = inst.Exec(context.Background(), isolate.Command{Argv: []string{"true"}}, isolate.Stdio{})
	if !errors.Is(err, isolate.ErrUnsupported) {
		t.Fatalf("err = %v, want ErrUnsupported", err)
	}
}

func TestSweepRemovesWhatNoLiveProcessHolds(t *testing.T) {
	fc := newFakeCluster(t)
	d := newTestDriver(t, fc, func(c *Config) { c.LeaseDuration = 30 * time.Second })
	inst, err := d.Start(context.Background(), isolate.Spec{Image: "host"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inst.Close(context.Background()) }()
	mine := namePrefix + inst.ID()
	old := 10 * time.Minute
	fc.addLease("live", time.Now())
	fc.addLease("gone", time.Now().Add(-time.Hour))
	fc.addPod("sandbox-ended", "live", phaseFailed, old)
	fc.addPod("sandbox-live", "live", phaseRunning, old)
	fc.addPod("sandbox-gone", "gone", phaseRunning, old)
	fc.addPod("sandbox-unknown-owner", "never-leased", phaseRunning, old)
	fc.addPod("sandbox-gone-but-new", "gone", phaseRunning, time.Second)
	fc.addPod("sandbox-mine-earlier", "server-0", phaseRunning, old)

	removed, err := d.Sweep(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(fc.podNames(), ",")
	want := []string{mine, "sandbox-gone-but-new", "sandbox-live"}
	slices.Sort(want)
	if got != strings.Join(want, ",") || removed != 4 {
		t.Fatalf("after the sweep: %s (removed %d), want %s", got, removed, want)
	}
	fc.mu.Lock()
	_, goneLease := fc.leases[leaseNamePrefix+"gone"]
	_, liveLease := fc.leases[leaseNamePrefix+"live"]
	_, myLease := fc.leases[leaseNamePrefix+"server-0"]
	fc.mu.Unlock()
	if !goneLease || !liveLease || !myLease {
		t.Fatalf("leases: gone %v (held by a new pod), live %v, mine %v", goneLease, liveLease, myLease)
	}
}

// The wrapper carries every byte of a variable through standard input and
// still hands the rest of the input to the command.
func TestWrapperCarriesTheEnvironment(t *testing.T) {
	bin := t.TempDir()
	script := filepath.Join(bin, "show")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nprintf '%s|' \"$TRICKY\" \"$EQ\" \"$EMPTY\"\ncat\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{
		"TRICKY": "a\\b 100% it's \"q\" $HOME `x` \x01 ü\nline\n\n",
		"EQ":     "=x=",
		"EMPTY":  "",
		"PATH":   bin + ":" + os.Getenv("PATH"),
	}
	argv, prelude := wrapped(t.TempDir(), env, []string{"show"})
	cmd := exec.Command(argv[0], argv[1:]...) //nolint:gosec // the test's own wrapper
	cmd.Env = []string{"PATH=/usr/bin:/bin"}
	cmd.Stdin = io.MultiReader(strings.NewReader(prelude), strings.NewReader("rest of stdin"))
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("%v: %s", err, errb.String())
	}
	want := "S" + env["TRICKY"] + "|=x=||rest of stdin"
	if out.String() != want {
		t.Fatalf("stdout\n%q, want\n%q", out.String(), want)
	}
}

func TestWrapperReportsACommandThatCannotStart(t *testing.T) {
	for name, tc := range map[string]struct{ dir, cmd string }{
		"no directory":  {"/no/such/dir", "true"},
		"no executable": {t.TempDir(), "no-such-command-anywhere"},
		"no file":       {t.TempDir(), "/no/such/binary"},
	} {
		argv, prelude := wrapped(tc.dir, nil, []string{tc.cmd})
		cmd := exec.Command(argv[0], argv[1:]...) //nolint:gosec // the test's own wrapper
		cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
		cmd.Stdin = strings.NewReader(prelude)
		out, _ := cmd.Output()
		if string(out) != "F" {
			t.Errorf("%s: stdout %q, want F", name, out)
		}
	}
}

func TestParseQuantity(t *testing.T) {
	for in, want := range map[string]int64{
		"1": 1000, "250m": 250, "0.5": 500, "1000m": 1000, "512Mi": 512 << 20 * 1000,
		"536870912": 536870912 * 1000, "1Gi": 1 << 30 * 1000, "2k": 2_000_000, "1e3": 1_000_000, "1G": 1e12,
	} {
		got, err := parseQuantity(in)
		if err != nil || got != want {
			t.Errorf("parseQuantity(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "x", "1Q", "-1", "0.0001m"} {
		if _, err := parseQuantity(bad); err == nil {
			t.Errorf("parseQuantity(%q) accepted", bad)
		}
	}
}

func TestNewRefusesAWeakOrBadConfig(t *testing.T) {
	base := Config{Namespace: "sandbox", Owner: "server-0", HTTPClient: &http.Client{}}
	for name, mod := range map[string]func(*Config){
		"no namespace":                       func(c *Config) { c.Namespace = "" },
		"no owner":                           func(c *Config) { c.Owner = "" },
		"owner not a label value":            func(c *Config) { c.Owner = "Server_0" },
		"insecure with a runtime class":      func(c *Config) { c.InsecureDevelopmentRuntime = true; c.RuntimeClass = "gvisor" },
		"seccomp unconfined":                 func(c *Config) { c.SeccompProfile = "Unconfined" },
		"seccomp path escapes":               func(c *Config) { c.SeccompProfile = "localhost/../x" },
		"plain http API server":              func(c *Config) { c.APIServer = "http://kubernetes" },
		"negative PIDs":                      func(c *Config) { c.PodPIDsLimit = -1 },
		"node selector not a label":          func(c *Config) { c.NodeSelector = map[string]string{"a b": "c"} },
		"runtime class not a name":           func(c *Config) { c.RuntimeClass = "Not A Name" },
		"service account not a name":         func(c *Config) { c.ServiceAccount = "../x" },
		"priority class not a name":          func(c *Config) { c.PriorityClassName = "Not A Name" },
		"namespace longer than a label (64)": func(c *Config) { c.Namespace = strings.Repeat("a", 64) },
	} {
		c := base
		mod(&c)
		if _, err := New(c); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	var log bytes.Buffer
	c := base
	c.InsecureDevelopmentRuntime, c.Log = true, &log
	d, err := New(c)
	if err != nil || d.runtimeClass != nil || !strings.Contains(log.String(), "NOT a boundary") {
		t.Fatalf("insecure runtime: %v, class %v, log %q", err, d.runtimeClass, log.String())
	}
}
