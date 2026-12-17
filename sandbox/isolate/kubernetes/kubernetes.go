// Package kubernetes is an isolate.Driver that runs each instance as a pod,
// created through the Kubernetes API with the service account of the
// program that drives it. Capacity grows with the cluster: a pod runs on
// any node that has room, and a namespace ResourceQuota, which the API
// server enforces for every process at once, is the one limit on how many
// run. A Start the quota refuses waits for room until Config.StartTimeout,
// then fails with ErrCapacity.
//
// The pod's runtime is the RuntimeClass Config.RuntimeClass names, gvisor
// by default (GKE Sandbox's name). Without one the pod runs on the node's
// default runtime, which shares the node's kernel, so New accepts that only
// with Config.InsecureDevelopmentRuntime.
//
// Every pod runs as a non-root user with a read-only root filesystem, all
// capabilities dropped, no privilege escalation, the RuntimeDefault seccomp
// profile (or Config.SeccompProfile), no service account token, no service
// links, and CPU and memory requests equal to its limits. /tmp, /work and
// /me are memory-backed emptyDir volumes whose size limits are the spec's
// DiskBytes, WorkBytes and PersonBytes. /project is mounted read only; a
// second container of the pod, which mounts nothing else, writes it for the
// host. After the API server admits the pod, the driver reads it back and
// refuses it (isolate.ErrUnsupported) if admission changed a limit or a
// security field, or added a container or a volume.
//
// # What Kubernetes cannot express
//
// A driver never starts an instance weaker than its spec, so Start returns
// isolate.ErrUnsupported for these:
//
//   - Network. A pod always has an interface, and Kubernetes NetworkPolicy
//     does not block traffic between a pod and its node. The driver refuses
//     to start a pod unless Config.CheckNodeEgress verifies an independent
//     node-level control and the namespace's NetworkPolicies isolate the pod
//     in both directions with no allow rule. Together those controls give no
//     route, not the docker driver's loopback-only network. A spec with a
//     proxy (Network.Proxy) is refused, as in the docker driver.
//   - Connectors. The containers of a pod share one network namespace, so
//     a connectors compartment would share loopback with the workload.
//   - PIDs. Kubernetes has no per-pod PIDs field; the kubelet's
//     podPidsLimit is the node's. Start accepts a spec only when
//     Config.PodPIDsLimit, the operator's statement of that node limit, is
//     at most the spec's limit, or when Config.UnenforcedPIDs accepts that
//     nothing enforces it.
//
// # Commands and files
//
// Commands run through the exec subresource over a WebSocket
// (v5.channel.k8s.io, Kubernetes 1.30 or later), wrapped in a small shell
// script that enters the directory and sets the environment, which reaches
// it on standard input, never in the request's URL. A command that times
// out or whose ctx ends is stopped with kill -9 -1 in the workload
// container: every process of the workload but its first ends, other
// running commands included; the files are kept. Files, Project and Me are
// one exec of a shell script per call, as in the docker driver's remote
// mode, so the image needs sh, env, cat, mkdir, dirname, rm, find and stat
// (busybox has them).
//
// # Orphans
//
// Every pod carries its owner (Config.Owner) as a label, and Run keeps a
// Lease named for the owner renewed. Sweep, which Run calls, deletes pods
// that have ended, pods whose owner's Lease expired, and pods of this owner
// that this process did not start. Start refuses while Run is not renewing
// the Lease, so peers never mistake a live owner for a dead one. Each pod
// also ends on its own after Config.MaxLifetime (activeDeadlineSeconds).
//
// Orthogonality boundary: this package owns pods and their owner Leases in
// one namespace; it knows nothing about pools or runs.
package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/urmzd/humagen-sdk/sandbox/isolate"
	"github.com/urmzd/humagen-sdk/sandbox/workspace"
)

// In-cluster defaults: the API server's service name and the files the
// kubelet mounts for a pod's service account.
const (
	DefaultAPIServer = "https://kubernetes.default.svc"
	DefaultTokenFile = "/var/run/secrets/kubernetes.io/serviceaccount/token" //nolint:gosec // a path, not a credential
	DefaultCAFile    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
)

// Defaults for the zero Config fields.
const (
	// DefaultRuntimeClass is GKE Sandbox's RuntimeClass, gVisor.
	DefaultRuntimeClass   = "gvisor"
	DefaultServiceAccount = "sandbox"
	DefaultStartTimeout   = 5 * time.Minute
	DefaultMaxLifetime    = 24 * time.Hour
	DefaultLeaseDuration  = time.Minute
	DefaultProjectBytes   = 2 << 30
	// DefaultUser is the user a pod runs as when the spec names none.
	DefaultUser = "65532:65532"
)

// Labels the driver sets on every pod and Lease.
const (
	// DriverLabel marks what the driver manages; Sweep lists by it.
	DriverLabel = isolate.LabelPrefix + "driver"
	// InstanceLabel holds the instance ID.
	InstanceLabel = isolate.LabelPrefix + "instance"
	// OwnerLabel holds Config.Owner.
	OwnerLabel = isolate.LabelPrefix + "owner"
	// LabelsAnnotation holds the spec's labels as a JSON object, since
	// not every isolate label is a valid Kubernetes label.
	LabelsAnnotation = isolate.LabelPrefix + "labels"

	driverValue = "kubernetes"
)

// Container names in a sandbox pod.
const (
	workloadContainer = "workload"
	// projectContainer holds the project directory writable, for the host
	// to fill; the workload mounts it read only.
	projectContainer = "project"
)

const (
	shell          = "/bin/sh"
	mediumMemory   = "Memory"
	projectVolume  = "project"
	phaseRunning   = "Running"
	phaseFailed    = "Failed"
	phaseSucceeded = "Succeeded"
	// maxLeaseDuration bounds Config.LeaseDuration.
	maxLeaseDuration = time.Hour

	namePrefix = "sandbox-"
	// cleanupTimeout bounds a kill or a delete after the caller's ctx ended.
	cleanupTimeout = 30 * time.Second
	// deathGrace is how long the kubelet has to report the end of a
	// container whose command the stream lost.
	deathGrace = 5 * time.Second
	// The project container's own limits: it runs a file script at a
	// time.
	projectCPUMillis   = 50
	projectMemoryBytes = 64 << 20
	projectTmpBytes    = 1 << 20
)

var (
	// ErrCapacity is a Start that found no room within StartTimeout: the
	// namespace's ResourceQuota was used up, or no node could take the
	// pod. It comes with isolate.ErrStart.
	ErrCapacity = errors.New("isolate: kubernetes: no capacity")
)

// Config configures a Driver. Namespace and Owner are required.
type Config struct {
	// Namespace is where sandbox pods run. Give them a namespace of their
	// own, with the ResourceQuota that bounds them and a default-deny
	// NetworkPolicy.
	Namespace string
	// Owner names this process among the drivers that share Namespace,
	// such as its pod's name. It must be unique among live processes, held
	// by one Driver, and a valid label value: a Driver deletes the pods of
	// its owner that it did not start itself.
	Owner string

	// APIServer is the API server's URL; empty is DefaultAPIServer.
	APIServer string
	// TokenFile holds the bearer token, read again each minute; empty is
	// DefaultTokenFile.
	TokenFile string
	// CAFile holds the API server's certificate authority; empty is
	// DefaultCAFile. Unused with HTTPClient.
	CAFile string
	// HTTPClient, when set, carries every API call instead of a client
	// built from CAFile. It must speak HTTP/1.1 for exec streams.
	HTTPClient *http.Client

	// RuntimeClass names the pods' RuntimeClass; empty is
	// DefaultRuntimeClass. The driver cannot see which runtime a
	// RuntimeClass selects: name one that gives each pod a kernel of its
	// own.
	RuntimeClass string
	// InsecureDevelopmentRuntime starts pods with no RuntimeClass, on the
	// node's default runtime, which shares the node's kernel. Set it only
	// where the code that runs is your own, such as a kind cluster in
	// tests. RuntimeClass must then be empty. New warns on Log.
	InsecureDevelopmentRuntime bool
	// ServiceAccount is the pods' service account; empty is
	// DefaultServiceAccount. Its token is never mounted; give it no
	// roles and no cloud identity.
	ServiceAccount string
	// SeccompProfile is "RuntimeDefault" (empty) or "localhost/PATH", a
	// profile the operator installed on every node. Under gVisor the
	// runtime applies a profile only when it is configured to.
	SeccompProfile string
	// NodeSelector and Tolerations place the pods, for example on a node
	// pool kept for sandboxes.
	NodeSelector map[string]string
	Tolerations  []Toleration
	// PriorityClassName is the pods' PriorityClass, when set.
	PriorityClassName string
	// CheckNodeEgress verifies that a control independent of Kubernetes
	// NetworkPolicy, such as a CNI host policy or node firewall, currently
	// blocks sandbox pods from node-local and host-network endpoints. It must
	// cover every node on which NodeSelector and Tolerations let these pods
	// run. Check and Start call it every time they check the network boundary;
	// nil makes both refuse with isolate.ErrUnsupported.
	CheckNodeEgress func(context.Context) error

	// PodPIDsLimit is the kubelet's per-pod PIDs limit on the nodes the
	// pods run on, as the operator configured it; zero is unknown. Under
	// gVisor it counts the sandbox's host threads, so the workload gets
	// fewer processes than the limit, and one that reaches it ends its
	// instance (isolate.ErrInstanceDied) rather than seeing a failed fork.
	PodPIDsLimit int64
	// UnenforcedPIDs starts specs whose PIDs limit nothing enforces: the
	// pod's memory limit is then the only bound on its processes. New
	// warns on Log.
	UnenforcedPIDs bool

	// StartTimeout bounds a Start, waiting for quota and a node included;
	// zero is DefaultStartTimeout.
	StartTimeout time.Duration
	// MaxLifetime ends a pod this long after it starts, whatever holds
	// it; zero is DefaultMaxLifetime.
	MaxLifetime time.Duration
	// LeaseDuration is how long the owner Lease holds without a renewal;
	// zero is DefaultLeaseDuration. Run renews it three times as often.
	LeaseDuration time.Duration
	// ProjectBytes bounds the project directory (an emptyDir on the
	// node's disk; the kubelet evicts a pod past it); zero is
	// DefaultProjectBytes.
	ProjectBytes int64
	// IdleCommand keeps a container running between commands; empty
	// means ["sleep", "infinity"]. The image must have it.
	IdleCommand []string

	// Log receives New's warnings; nil means os.Stderr.
	Log io.Writer
}

// Driver starts pod-backed instances. It is safe for concurrent use.
type Driver struct {
	api          *client
	cfg          Config
	runtimeClass *string
	seccomp      seccompProfile
	live         sync.Map     // pod names this process started and has not closed
	renewed      atomic.Int64 // UnixNano of the last owner Lease renewal
	newID        func() string
}

var _ isolate.Driver = (*Driver)(nil)

var (
	// ownerName is a lowercase label value, which Owner must be: it
	// also names the owner's Lease.
	ownerName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,61}[a-z0-9])?$`)
	// qualifiedName is a label key's name part.
	qualifiedName = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`)
	dnsSubdomain  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)
)

// New returns a driver. It reads the CA file but does not contact the API
// server.
func New(cfg Config) (*Driver, error) {
	log := cfg.Log
	if log == nil {
		log = os.Stderr
	}
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	d := &Driver{cfg: cfg, newID: isolate.NewID}
	if cfg.InsecureDevelopmentRuntime {
		fmt.Fprintln(log, "sandbox: isolate/kubernetes: pods run without a RuntimeClass, on the node's kernel: instances are NOT a boundary for untrusted code (InsecureDevelopmentRuntime is set)")
	} else {
		d.runtimeClass = &d.cfg.RuntimeClass
	}
	if cfg.UnenforcedPIDs && cfg.PodPIDsLimit == 0 {
		fmt.Fprintln(log, "sandbox: isolate/kubernetes: no PIDs limit is enforced: the pod's memory limit is the only bound on its processes (UnenforcedPIDs is set)")
	}
	d.seccomp = seccompProfile{Type: "RuntimeDefault"}
	if local, ok := strings.CutPrefix(cfg.SeccompProfile, "localhost/"); ok {
		d.seccomp = seccompProfile{Type: "Localhost", LocalhostProfile: &local}
	}
	api, err := newClient(cfg.APIServer, cfg.Namespace, cfg.TokenFile, cfg.CAFile, cfg.HTTPClient)
	if err != nil {
		return nil, err
	}
	d.api = api
	return d, nil
}

// withDefaults returns c with every zero field that has a default set.
func (c Config) withDefaults() Config {
	if c.APIServer == "" {
		c.APIServer = DefaultAPIServer
	}
	if c.TokenFile == "" {
		c.TokenFile = DefaultTokenFile
	}
	if c.CAFile == "" {
		c.CAFile = DefaultCAFile
	}
	if c.RuntimeClass == "" && !c.InsecureDevelopmentRuntime {
		c.RuntimeClass = DefaultRuntimeClass
	}
	if c.ServiceAccount == "" {
		c.ServiceAccount = DefaultServiceAccount
	}
	if c.StartTimeout == 0 {
		c.StartTimeout = DefaultStartTimeout
	}
	if c.MaxLifetime == 0 {
		c.MaxLifetime = DefaultMaxLifetime
	}
	if c.LeaseDuration == 0 {
		c.LeaseDuration = DefaultLeaseDuration
	}
	if c.ProjectBytes == 0 {
		c.ProjectBytes = DefaultProjectBytes
	}
	if len(c.IdleCommand) == 0 {
		c.IdleCommand = []string{"sleep", "infinity"}
	}
	return c
}

// validate checks a Config after withDefaults.
func (c Config) validate() error {
	switch {
	case !dnsSubdomain.MatchString(c.Namespace) || len(c.Namespace) > 63:
		return fmt.Errorf("isolate: kubernetes: namespace %q", c.Namespace)
	case !ownerName.MatchString(c.Owner):
		return fmt.Errorf("isolate: kubernetes: owner %q: want a lowercase label value, such as the pod's name", c.Owner)
	case c.InsecureDevelopmentRuntime && c.RuntimeClass != "":
		return errors.New("isolate: kubernetes: InsecureDevelopmentRuntime runs without a RuntimeClass; leave RuntimeClass empty")
	case !c.InsecureDevelopmentRuntime && !dnsSubdomain.MatchString(c.RuntimeClass):
		return fmt.Errorf("isolate: kubernetes: runtime class %q", c.RuntimeClass)
	case !validSeccomp(c.SeccompProfile):
		return fmt.Errorf("isolate: kubernetes: seccomp profile %q: want RuntimeDefault or localhost/PATH", c.SeccompProfile)
	case !dnsSubdomain.MatchString(c.ServiceAccount):
		return fmt.Errorf("isolate: kubernetes: service account %q", c.ServiceAccount)
	case c.PriorityClassName != "" && !dnsSubdomain.MatchString(c.PriorityClassName):
		return fmt.Errorf("isolate: kubernetes: priority class %q", c.PriorityClassName)
	case c.PodPIDsLimit < 0 || c.StartTimeout < 0 || c.MaxLifetime < time.Second || c.ProjectBytes < 0:
		return errors.New("isolate: kubernetes: negative limit")
	case c.LeaseDuration < 3*time.Second || c.LeaseDuration > maxLeaseDuration:
		return fmt.Errorf("isolate: kubernetes: lease duration %s: want 3s to %s", c.LeaseDuration, maxLeaseDuration)
	}
	for k, v := range c.NodeSelector {
		if !validLabel(k, v) {
			return fmt.Errorf("isolate: kubernetes: node selector %q=%q", k, v)
		}
	}
	return nil
}

func validSeccomp(p string) bool {
	local, ok := strings.CutPrefix(p, "localhost/")
	return p == "" || p == "RuntimeDefault" || (ok && local != "" && !strings.Contains(local, ".."))
}

// validLabel reports whether k and v are a valid Kubernetes label.
func validLabel(k, v string) bool {
	name := k
	if prefix, rest, ok := strings.Cut(k, "/"); ok {
		if !dnsSubdomain.MatchString(prefix) {
			return false
		}
		name = rest
	}
	return qualifiedName.MatchString(name) && (v == "" || qualifiedName.MatchString(v))
}

// Start implements isolate.Driver.
func (d *Driver) Start(ctx context.Context, spec isolate.Spec) (isolate.Instance, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if spec.Connectors != nil {
		return nil, fmt.Errorf("%w: kubernetes: a pod's containers share one network namespace, so a connectors compartment would share loopback with the workload", isolate.ErrUnsupported)
	}
	if spec.Network.Proxy != "" {
		return nil, fmt.Errorf("%w: kubernetes: proxy networking is not supported; sandbox pods get no route", isolate.ErrUnsupported)
	}
	res := spec.Resources.WithDefaults()
	if err := d.checkPIDs(res.PIDs); err != nil {
		return nil, err
	}
	uid, gid, err := podUser(spec.User)
	if err != nil {
		return nil, err
	}
	if !d.leaseFresh() {
		return nil, fmt.Errorf("%w: kubernetes: the owner Lease is not renewed: call Driver.Run", isolate.ErrStart)
	}
	ctx, cancel := context.WithTimeout(ctx, d.cfg.StartTimeout)
	defer cancel()

	id := d.newID()
	want := d.podFor(namePrefix+id, id, spec, res, uid, gid)
	if err := d.checkNetwork(ctx, want.Metadata.Labels); err != nil {
		return nil, err
	}
	inst := &instance{d: d, id: id, pod: want.Metadata.Name}
	inst.life, inst.end = context.WithCancel(context.Background()) //nolint:gosec // G118: kept on the instance and called by Close
	inst.files = execFiles{i: inst, container: workloadContainer, dir: isolate.WorkDir}
	inst.me = execFiles{i: inst, container: workloadContainer, dir: isolate.MeDir}
	inst.project = execFiles{i: inst, container: projectContainer, dir: isolate.ProjectDir}

	d.live.Store(inst.pod, struct{}{})
	got, err := d.create(ctx, want)
	if err != nil {
		d.live.Delete(inst.pod)
		return nil, err
	}
	if err := verify(want, got); err != nil {
		d.discard(ctx, inst)
		return nil, fmt.Errorf("%w: kubernetes: admission changed the pod: %w", isolate.ErrUnsupported, err)
	}
	if err := d.waitRunning(ctx, inst.pod); err != nil {
		d.discard(ctx, inst)
		return nil, err
	}
	return inst, nil
}

// Check says why Start would refuse now, without starting anything: Run is
// not renewing the owner Lease, the API server does not answer, the
// node-level egress check fails, or the namespace's NetworkPolicies do
// not deny sandbox pods all traffic.
// Readiness checks call it.
func (d *Driver) Check(ctx context.Context) error {
	if !d.leaseFresh() {
		return fmt.Errorf("%w: kubernetes: the owner Lease is not renewed: call Driver.Run", isolate.ErrStart)
	}
	return d.checkNetwork(ctx, map[string]string{DriverLabel: driverValue, OwnerLabel: d.cfg.Owner})
}

// checkPIDs refuses a PIDs limit the driver cannot meet.
func (d *Driver) checkPIDs(pids int64) error {
	switch {
	case d.cfg.PodPIDsLimit > 0 && d.cfg.PodPIDsLimit <= pids:
		return nil
	case d.cfg.PodPIDsLimit > 0:
		return fmt.Errorf("%w: kubernetes: the spec's PIDs limit %d is below the nodes' per-pod limit %d", isolate.ErrUnsupported, pids, d.cfg.PodPIDsLimit)
	case d.cfg.UnenforcedPIDs:
		return nil
	}
	return fmt.Errorf("%w: kubernetes: Kubernetes has no per-pod PIDs limit: set Config.PodPIDsLimit to the nodes' podPidsLimit, or Config.UnenforcedPIDs", isolate.ErrUnsupported)
}

// podUser returns the uid and gid a spec's user runs as.
func podUser(user string) (int64, int64, error) {
	if user == "" {
		user = DefaultUser
	}
	uid, gid, err := isolate.ParseUser(user)
	if err != nil {
		return 0, 0, err
	}
	if gid < 0 {
		gid = uid
	}
	return int64(uid), int64(gid), nil
}

func ptr[T any](v T) *T { return &v }

func millis(m int64) string { return strconv.FormatInt(m, 10) + "m" }
func bytesQ(b int64) string { return strconv.FormatInt(b, 10) }

// podFor is the pod an instance runs as.
func (d *Driver) podFor(name, id string, spec isolate.Spec, res isolate.Resources, uid, gid int64) *pod {
	labels := map[string]string{}
	for k, v := range spec.Labels {
		if validLabel(k, v) {
			labels[k] = v
		}
	}
	labels[DriverLabel] = driverValue
	labels[InstanceLabel] = id
	labels[OwnerLabel] = d.cfg.Owner
	annotations := map[string]string{}
	if len(spec.Labels) > 0 {
		raw, _ := json.Marshal(spec.Labels) // a map of strings always marshals
		annotations[LabelsAnnotation] = string(raw)
	}
	locked := func() securityContext {
		return securityContext{
			RunAsNonRoot: ptr(true), RunAsUser: ptr(uid), RunAsGroup: ptr(gid),
			ReadOnlyRootFilesystem: ptr(true), AllowPrivilegeEscalation: ptr(false), Privileged: ptr(false),
			Capabilities: &capabilities{Drop: []string{"ALL"}},
		}
	}
	workloadRes := map[string]string{"cpu": millis(res.CPUMillis), "memory": bytesQ(res.MemoryBytes)}
	projectRes := map[string]string{
		"cpu": millis(projectCPUMillis), "memory": bytesQ(projectMemoryBytes),
		"ephemeral-storage": bytesQ(d.cfg.ProjectBytes),
	}
	return &pod{
		APIVersion: "v1", Kind: "Pod",
		Metadata: objectMeta{Name: name, Namespace: d.cfg.Namespace, Labels: labels, Annotations: annotations},
		Spec: podSpec{
			RuntimeClassName:              d.runtimeClass,
			ServiceAccountName:            d.cfg.ServiceAccount,
			AutomountServiceAccountToken:  ptr(false),
			EnableServiceLinks:            ptr(false),
			RestartPolicy:                 "Never",
			ActiveDeadlineSeconds:         ptr(int64(d.cfg.MaxLifetime / time.Second)),
			TerminationGracePeriodSeconds: ptr(int64(1)),
			ShareProcessNamespace:         ptr(false),
			NodeSelector:                  d.cfg.NodeSelector,
			Tolerations:                   d.cfg.Tolerations,
			PriorityClassName:             d.cfg.PriorityClassName,
			SecurityContext: podSecurityContext{
				RunAsNonRoot: ptr(true), RunAsUser: ptr(uid), RunAsGroup: ptr(gid),
				SeccompProfile: &d.seccomp,
			},
			Containers: []container{
				{
					Name: workloadContainer, Image: spec.Image, ImagePullPolicy: "IfNotPresent",
					Command: d.cfg.IdleCommand, WorkingDir: isolate.WorkDir,
					Resources:       resources{Requests: workloadRes, Limits: maps.Clone(workloadRes)},
					SecurityContext: locked(),
					VolumeMounts: []volumeMount{
						{Name: "work", MountPath: isolate.WorkDir},
						{Name: "me", MountPath: isolate.MeDir},
						{Name: projectVolume, MountPath: isolate.ProjectDir, ReadOnly: true},
						{Name: "tmp", MountPath: "/tmp"},
					},
				},
				{
					Name: projectContainer, Image: spec.Image, ImagePullPolicy: "IfNotPresent",
					Command: d.cfg.IdleCommand, WorkingDir: isolate.ProjectDir,
					Resources:       resources{Requests: projectRes, Limits: maps.Clone(projectRes)},
					SecurityContext: locked(),
					VolumeMounts: []volumeMount{
						{Name: projectVolume, MountPath: isolate.ProjectDir},
						{Name: "project-tmp", MountPath: "/tmp"},
					},
				},
			},
			Volumes: []volume{
				{Name: "work", EmptyDir: &emptyDir{Medium: mediumMemory, SizeLimit: bytesQ(res.WorkBytes)}},
				{Name: "me", EmptyDir: &emptyDir{Medium: mediumMemory, SizeLimit: bytesQ(res.PersonBytes)}},
				{Name: "tmp", EmptyDir: &emptyDir{Medium: mediumMemory, SizeLimit: bytesQ(res.DiskBytes)}},
				{Name: projectVolume, EmptyDir: &emptyDir{SizeLimit: bytesQ(d.cfg.ProjectBytes)}},
				{Name: "project-tmp", EmptyDir: &emptyDir{Medium: mediumMemory, SizeLimit: bytesQ(projectTmpBytes)}},
			},
		},
	}
}

// create creates p, waiting for quota until ctx ends.
func (d *Driver) create(ctx context.Context, p *pod) (*pod, error) {
	wait := 500 * time.Millisecond
	for {
		got, err := d.api.createPod(ctx, p)
		if err == nil {
			return got, nil
		}
		if !isQuota(err) {
			return nil, fmt.Errorf("%w: kubernetes: create pod: %w", isolate.ErrStart, err)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, fmt.Errorf("%w: %w: the namespace's quota stayed full for %s: %w", isolate.ErrStart, ErrCapacity, d.cfg.StartTimeout, err)
		case <-t.C:
		}
		wait = min(2*wait, 10*time.Second)
	}
}

// fatalWaiting are the reasons a container waits that no amount of waiting
// fixes.
var fatalWaiting = map[string]bool{
	"ErrImagePull": true, "ImagePullBackOff": true, "InvalidImageName": true, "ErrImageNeverPull": true,
	"CreateContainerConfigError": true, "CreateContainerError": true, "RunContainerError": true,
}

// waitRunning waits until every container of the pod name runs.
func (d *Driver) waitRunning(ctx context.Context, name string) error {
	wait := 100 * time.Millisecond
	var last string
	unschedulable := false
	for {
		p, err := d.api.getPod(ctx, name)
		switch {
		case err != nil && ctx.Err() == nil:
			last = err.Error()
		case err == nil && p.Status != nil:
			st := p.Status
			if ended(p) {
				return fmt.Errorf("%w: kubernetes: the pod ended while starting: %s", isolate.ErrStart, describe(p))
			}
			running := 0
			for _, c := range st.ContainerStatuses {
				if w := c.State.Waiting; w != nil && fatalWaiting[w.Reason] {
					return fmt.Errorf("%w: kubernetes: container %s: %s: %s", isolate.ErrStart, c.Name, w.Reason, w.Message)
				}
				if c.State.Terminated != nil {
					return fmt.Errorf("%w: kubernetes: the pod ended while starting: %s", isolate.ErrStart, describe(p))
				}
				if c.State.Running != nil {
					running++
				}
			}
			if st.Phase == phaseRunning && running == len(p.Spec.Containers) {
				return nil
			}
			unschedulable = false
			for _, c := range st.Conditions {
				if c.Type == "PodScheduled" && c.Status == "False" && c.Reason == "Unschedulable" {
					unschedulable = true
				}
			}
			last = describe(p)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			if unschedulable {
				return fmt.Errorf("%w: %w: no node took the pod within %s: %s", isolate.ErrStart, ErrCapacity, d.cfg.StartTimeout, last)
			}
			return fmt.Errorf("%w: kubernetes: the pod did not start within %s: %s", isolate.ErrStart, d.cfg.StartTimeout, last)
		case <-t.C:
		}
		wait = min(2*wait, 2*time.Second)
	}
}

// ended reports whether a pod has ended: none of its containers runs again.
func ended(p *pod) bool {
	return p.Status != nil && (p.Status.Phase == phaseFailed || p.Status.Phase == phaseSucceeded)
}

// describe says where a pod is, for an error.
func describe(p *pod) string {
	if p.Status == nil {
		return "no status"
	}
	parts := []string{"phase " + p.Status.Phase}
	if p.Status.Reason != "" {
		parts = append(parts, p.Status.Reason+": "+p.Status.Message)
	}
	for _, c := range p.Status.Conditions {
		if c.Status == "False" && c.Message != "" {
			parts = append(parts, c.Type+" "+c.Reason+": "+c.Message)
		}
	}
	for _, c := range p.Status.ContainerStatuses {
		switch s := c.State; {
		case s.Waiting != nil:
			parts = append(parts, c.Name+" waiting: "+s.Waiting.Reason)
		case s.Terminated != nil:
			parts = append(parts, fmt.Sprintf("%s ended: %s, exit code %d", c.Name, s.Terminated.Reason, s.Terminated.ExitCode))
		}
	}
	return strings.Join(parts, "; ")
}

// discard deletes a pod Start will not hand out.
func (d *Driver) discard(ctx context.Context, i *instance) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	_ = d.api.deletePod(cctx, i.pod)
	d.live.Delete(i.pod)
}

type instance struct {
	d       *Driver
	id, pod string
	files   workspace.Workspace
	me      workspace.Workspace
	project workspace.Workspace

	// life ends when Close begins, which ends every call in flight.
	life context.Context
	end  context.CancelFunc

	mu      sync.Mutex
	closed  bool
	kills   int // the kills of the workload's processes so far, guarded by mu
	running sync.WaitGroup
	once    sync.Once
	err     error
}

func (i *instance) ID() string                   { return i.id }
func (i *instance) Files() workspace.Workspace   { return i.files }
func (i *instance) Project() workspace.Workspace { return i.project }
func (i *instance) Me() workspace.Workspace      { return i.me }

// enter counts a call in, or returns ErrClosed. The call runs on the
// returned context, which Close ends, and calls release when it ends.
func (i *instance) enter(ctx context.Context) (context.Context, func(), error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed {
		return nil, nil, isolate.ErrClosed
	}
	i.running.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(i.life, cancel)
	return ctx, func() { stop(); cancel(); i.running.Done() }, nil
}

func (i *instance) isClosed() bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.closed
}

func (i *instance) killCount() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.kills
}

// killArgv ends every process of the workload but its first and itself:
// kill(-1) reaches every process the caller may signal, which is every
// process of the container's user, and skips the PID namespace's init.
var killArgv = []string{shell, "-c", "kill -9 -1 2>/dev/null; exit 0"}

// Exec implements isolate.Instance. A command that times out or whose ctx
// ends is stopped with every other process of the workload (killArgv); the
// files and the mounts are kept.
func (i *instance) Exec(ctx context.Context, c isolate.Command, stdio isolate.Stdio) (isolate.ExitStatus, error) {
	if err := c.Validate(); err != nil {
		return isolate.ExitStatus{}, err
	}
	if c.In == isolate.Connectors {
		return isolate.ExitStatus{}, fmt.Errorf("%w: the instance has no connectors compartment", isolate.ErrInvalidCommand)
	}
	if strings.Contains(c.Argv[0], "=") {
		return isolate.ExitStatus{}, fmt.Errorf("%w: kubernetes: argv[0] %q contains =", isolate.ErrUnsupported, c.Argv[0])
	}
	ctx, release, err := i.enter(ctx)
	if err != nil {
		return isolate.ExitStatus{}, err
	}
	defer release()
	kills := i.killCount()

	argv, prelude := wrapped(path.Join(isolate.WorkDir, c.Dir), c.Env, c.Argv)
	var stdin io.Reader
	switch {
	case stdio.Stdin != nil:
		stdin = io.MultiReader(strings.NewReader(prelude), stdio.Stdin)
	case prelude != "":
		stdin = strings.NewReader(prelude)
	}
	var mu sync.Mutex
	errTail := &tailBuffer{max: 4096}
	header := &headerWriter{w: &lockedWriter{mu: &mu, w: orDiscard(stdio.Stdout)}}
	stderr := &lockedWriter{mu: &mu, w: io.MultiWriter(orDiscard(stdio.Stderr), errTail)}

	timeout := c.TimeoutOrDefault()
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	code, err := i.d.api.exec(runCtx, execRequest{pod: i.pod, container: workloadContainer, argv: argv, stdin: stdin, stdout: header, stderr: stderr})
	if i.isClosed() {
		return isolate.ExitStatus{}, isolate.ErrClosed
	}
	if runCtx.Err() != nil {
		if kerr := i.kill(ctx); kerr != nil && !i.isClosed() {
			return isolate.ExitStatus{}, fmt.Errorf("isolate: kubernetes: ending a stopped command: %w", kerr)
		}
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
			return isolate.ExitStatus{}, fmt.Errorf("%w: after %s", isolate.ErrTimeout, timeout)
		}
		return isolate.ExitStatus{}, fmt.Errorf("isolate: kubernetes: %w", ctx.Err())
	}
	if errors.Is(err, errNoV5) {
		return isolate.ExitStatus{}, fmt.Errorf("%w: kubernetes: %w", isolate.ErrUnsupported, err)
	}
	// An end the command may not have chosen: a broken stream, a wrapper
	// that never reported, or a code a shell keeps for a command that could
	// not run or was killed. Ask whether the workload still runs before
	// calling it the command's result, unless a kill this instance made
	// explains it.
	started := header.got() == headerStarted
	lost := err != nil || (!started && header.got() != headerFailed) || (started && (code >= 125 || code < 0))
	if lost && i.killCount() == kills {
		grace := time.Duration(0)
		if err != nil || code == 137 {
			grace = deathGrace
		}
		if why, dead := i.died(ctx, grace); dead {
			if i.isClosed() {
				return isolate.ExitStatus{}, isolate.ErrClosed
			}
			return isolate.ExitStatus{}, fmt.Errorf("%w: kubernetes: %s", isolate.ErrInstanceDied, why)
		}
	}
	switch {
	case err != nil:
		return isolate.ExitStatus{}, fmt.Errorf("%w: kubernetes exec: %w", isolate.ErrStart, err)
	case header.got() == headerFailed:
		return isolate.ExitStatus{}, fmt.Errorf("%w: kubernetes exec: %s", isolate.ErrStart, lastLine(errTail.String()))
	case header.got() != headerStarted:
		return isolate.ExitStatus{}, fmt.Errorf("%w: kubernetes exec: the command did not start (exit %d): %s", isolate.ErrStart, code, lastLine(errTail.String()))
	}
	return isolate.ExitStatus{Code: code}, nil
}

// kill ends every process of the workload but its first (killArgv).
func (i *instance) kill(ctx context.Context) error {
	i.mu.Lock()
	i.kills++
	i.mu.Unlock()
	kctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	_, err := i.d.api.exec(kctx, execRequest{pod: i.pod, container: workloadContainer, argv: killArgv})
	return err
}

// died asks the API server whether the workload has ended, and why. It asks
// again for up to grace while the kubelet says the workload runs. Only the
// API server's word makes an instance dead.
func (i *instance) died(ctx context.Context, grace time.Duration) (string, bool) {
	deadline := time.Now().Add(grace)
	wait := 100 * time.Millisecond
	for {
		sctx, cancel := context.WithTimeout(ctx, cleanupTimeout)
		p, err := i.d.api.getPod(sctx, i.pod)
		cancel()
		switch {
		case isNotFound(err):
			return "the pod is gone", true
		case err == nil:
			if why, dead := deadPod(p); dead {
				return why, true
			}
		}
		left := time.Until(deadline)
		if left <= 0 || ctx.Err() != nil {
			return "", false
		}
		t := time.NewTimer(min(wait, left))
		select {
		case <-ctx.Done():
			t.Stop()
			return "", false
		case <-t.C:
		}
		wait = min(2*wait, time.Second)
	}
}

// deadPod reports whether a pod's workload has ended, with how.
func deadPod(p *pod) (string, bool) {
	if p.Metadata.DeletionTimestamp != nil {
		return "the pod is being deleted", true
	}
	if p.Status == nil {
		return "", false
	}
	if ended(p) {
		return describe(p), true
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.Name == workloadContainer && c.State.Terminated != nil {
			t := c.State.Terminated
			msg := fmt.Sprintf("the workload ended: %s, exit code %d", t.Reason, t.ExitCode)
			if t.Reason == "OOMKilled" {
				msg += ", killed at its memory limit"
			}
			return msg, true
		}
	}
	return "", false
}

// Close implements isolate.Instance: it deletes the pod, which removes its
// volumes with it.
func (i *instance) Close(ctx context.Context) error {
	i.once.Do(func() {
		i.mu.Lock()
		i.closed = true
		i.mu.Unlock()
		i.end()
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		if err := i.d.api.deletePod(dctx, i.pod); err != nil {
			i.err = fmt.Errorf("isolate: kubernetes: close %s: %w", i.id, err)
		}
		i.d.live.Delete(i.pod)
		i.running.Wait()
	})
	return i.err
}

func orDiscard(w io.Writer) io.Writer {
	if w == nil {
		return io.Discard
	}
	return w
}

// lockedWriter serializes writes through a mutex shared by a command's
// stdout and stderr, which may be the same writer.
type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// verify compares the pod the API server admitted with the pod the driver
// asked for, and lists each difference that would weaken the instance.
func verify(want, got *pod) error {
	var diffs []string
	add := func(format string, args ...any) { diffs = append(diffs, fmt.Sprintf(format, args...)) }
	ws, gs := want.Spec, got.Spec
	if !equalPtr(ws.RuntimeClassName, gs.RuntimeClassName) {
		add("runtime class %v", deref(gs.RuntimeClassName))
	}
	if gs.ServiceAccountName != ws.ServiceAccountName {
		add("service account %q", gs.ServiceAccountName)
	}
	if !isFalse(gs.AutomountServiceAccountToken) {
		add("the service account token is mounted")
	}
	if gs.HostNetwork || gs.HostPID || gs.HostIPC || isTrue(gs.ShareProcessNamespace) {
		add("host or shared namespaces")
	}
	if len(gs.InitContainers) > 0 {
		add("init containers added")
	}
	if !isTrue(gs.SecurityContext.RunAsNonRoot) || !equalPtr(gs.SecurityContext.RunAsUser, ws.SecurityContext.RunAsUser) {
		add("the pod's user")
	}
	if p := gs.SecurityContext.SeccompProfile; p == nil || p.Type != ws.SecurityContext.SeccompProfile.Type || !equalPtr(p.LocalhostProfile, ws.SecurityContext.SeccompProfile.LocalhostProfile) {
		add("the seccomp profile")
	}
	if len(gs.Containers) != len(ws.Containers) {
		add("%d containers, not %d", len(gs.Containers), len(ws.Containers))
	} else {
		for n, wc := range ws.Containers {
			verifyContainer(wc, gs.Containers[n], add)
		}
	}
	wantVolumes := map[string]volume{}
	for _, v := range ws.Volumes {
		wantVolumes[v.Name] = v
	}
	for _, v := range gs.Volumes {
		w, ok := wantVolumes[v.Name]
		switch {
		case !ok:
			add("volume %s added", v.Name)
		case v.Other != nil || v.EmptyDir == nil || v.EmptyDir.Medium != w.EmptyDir.Medium || !sameQuantity(v.EmptyDir.SizeLimit, w.EmptyDir.SizeLimit):
			add("volume %s changed", v.Name)
		}
	}
	if len(gs.Volumes) != len(ws.Volumes) {
		add("%d volumes, not %d", len(gs.Volumes), len(ws.Volumes))
	}
	if len(diffs) > 0 {
		return errors.New(strings.Join(diffs, "; "))
	}
	return nil
}

func verifyContainer(w, g container, add func(string, ...any)) {
	if g.Name != w.Name || g.Image != w.Image {
		add("container %s is %s with image %s", w.Name, g.Name, g.Image)
		return
	}
	if !slices.Equal(g.Command, w.Command) || len(g.Env) > 0 || len(g.EnvFrom) > 0 {
		add("container %s: command or environment", w.Name)
	}
	for _, kind := range []struct {
		name      string
		want, got map[string]string
	}{{"requests", w.Resources.Requests, g.Resources.Requests}, {"limits", w.Resources.Limits, g.Resources.Limits}} {
		for r, q := range kind.want {
			if !sameQuantity(kind.got[r], q) {
				add("container %s: %s.%s is %q, not %q", w.Name, kind.name, r, kind.got[r], q)
			}
		}
	}
	sc := g.SecurityContext
	if !isTrue(sc.ReadOnlyRootFilesystem) || !isFalse(sc.AllowPrivilegeEscalation) || isTrue(sc.Privileged) {
		add("container %s: root filesystem or privileges", w.Name)
	}
	if sc.Capabilities == nil || len(sc.Capabilities.Add) > 0 || !slices.Contains(sc.Capabilities.Drop, "ALL") {
		add("container %s: capabilities", w.Name)
	}
	if !equalPtr(sc.RunAsUser, w.SecurityContext.RunAsUser) || !equalPtr(sc.RunAsGroup, w.SecurityContext.RunAsGroup) {
		add("container %s: user", w.Name)
	}
	if !slices.Equal(g.VolumeMounts, w.VolumeMounts) {
		add("container %s: mounts", w.Name)
	}
}

func sameQuantity(a, b string) bool {
	x, err1 := parseQuantity(a)
	y, err2 := parseQuantity(b)
	return err1 == nil && err2 == nil && x == y
}

func equalPtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func deref[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

func isTrue(b *bool) bool  { return b != nil && *b }
func isFalse(b *bool) bool { return b != nil && !*b }
