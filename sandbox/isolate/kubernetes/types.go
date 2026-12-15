package kubernetes

import "encoding/json"

// The few Kubernetes API objects the driver reads and writes, with only the
// fields it uses. Pointers mark fields whose zero value must still be sent
// (false is not the API's default for every one of them).

type objectMeta struct {
	Name              string            `json:"name,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	ResourceVersion   string            `json:"resourceVersion,omitempty"`
	CreationTimestamp string            `json:"creationTimestamp,omitempty"`
	DeletionTimestamp *string           `json:"deletionTimestamp,omitempty"`
}

type pod struct {
	APIVersion string     `json:"apiVersion"`
	Kind       string     `json:"kind"`
	Metadata   objectMeta `json:"metadata"`
	Spec       podSpec    `json:"spec"`
	Status     *podStatus `json:"status,omitempty"`
}

type podList struct {
	Items []pod `json:"items"`
}

type podSpec struct {
	RuntimeClassName              *string            `json:"runtimeClassName,omitempty"`
	ServiceAccountName            string             `json:"serviceAccountName,omitempty"`
	AutomountServiceAccountToken  *bool              `json:"automountServiceAccountToken,omitempty"`
	EnableServiceLinks            *bool              `json:"enableServiceLinks,omitempty"`
	RestartPolicy                 string             `json:"restartPolicy,omitempty"`
	ActiveDeadlineSeconds         *int64             `json:"activeDeadlineSeconds,omitempty"`
	TerminationGracePeriodSeconds *int64             `json:"terminationGracePeriodSeconds,omitempty"`
	HostNetwork                   bool               `json:"hostNetwork,omitempty"`
	HostPID                       bool               `json:"hostPID,omitempty"`
	HostIPC                       bool               `json:"hostIPC,omitempty"`
	ShareProcessNamespace         *bool              `json:"shareProcessNamespace,omitempty"`
	NodeSelector                  map[string]string  `json:"nodeSelector,omitempty"`
	Tolerations                   []Toleration       `json:"tolerations,omitempty"`
	PriorityClassName             string             `json:"priorityClassName,omitempty"`
	SecurityContext               podSecurityContext `json:"securityContext"`
	InitContainers                []container        `json:"initContainers,omitempty"`
	Containers                    []container        `json:"containers"`
	Volumes                       []volume           `json:"volumes,omitempty"`
}

// Toleration lets sandbox pods onto tainted nodes, as the Kubernetes
// field of the same name.
type Toleration struct {
	Key      string `json:"key,omitempty"`
	Operator string `json:"operator,omitempty"`
	Value    string `json:"value,omitempty"`
	Effect   string `json:"effect,omitempty"`
}

type podSecurityContext struct {
	RunAsNonRoot   *bool           `json:"runAsNonRoot,omitempty"`
	RunAsUser      *int64          `json:"runAsUser,omitempty"`
	RunAsGroup     *int64          `json:"runAsGroup,omitempty"`
	SeccompProfile *seccompProfile `json:"seccompProfile,omitempty"`
}

type seccompProfile struct {
	Type             string  `json:"type"`
	LocalhostProfile *string `json:"localhostProfile,omitempty"`
}

type container struct {
	Name            string            `json:"name"`
	Image           string            `json:"image"`
	ImagePullPolicy string            `json:"imagePullPolicy,omitempty"`
	Command         []string          `json:"command,omitempty"`
	WorkingDir      string            `json:"workingDir,omitempty"`
	Env             []json.RawMessage `json:"env,omitempty"`
	EnvFrom         []json.RawMessage `json:"envFrom,omitempty"`
	Resources       resources         `json:"resources"`
	SecurityContext securityContext   `json:"securityContext"`
	VolumeMounts    []volumeMount     `json:"volumeMounts,omitempty"`
}

type resources struct {
	Requests map[string]string `json:"requests,omitempty"`
	Limits   map[string]string `json:"limits,omitempty"`
}

type securityContext struct {
	RunAsNonRoot             *bool         `json:"runAsNonRoot,omitempty"`
	RunAsUser                *int64        `json:"runAsUser,omitempty"`
	RunAsGroup               *int64        `json:"runAsGroup,omitempty"`
	ReadOnlyRootFilesystem   *bool         `json:"readOnlyRootFilesystem,omitempty"`
	AllowPrivilegeEscalation *bool         `json:"allowPrivilegeEscalation,omitempty"`
	Privileged               *bool         `json:"privileged,omitempty"`
	Capabilities             *capabilities `json:"capabilities,omitempty"`
}

type capabilities struct {
	Add  []string `json:"add,omitempty"`
	Drop []string `json:"drop,omitempty"`
}

type volumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

type volume struct {
	Name     string    `json:"name"`
	EmptyDir *emptyDir `json:"emptyDir,omitempty"`
	// Any other volume source decodes here, so a volume the driver did
	// not ask for is seen on read back.
	Other map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON keeps every volume source, so verify can refuse one the
// driver did not ask for.
func (v *volume) UnmarshalJSON(b []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	if n, ok := raw["name"]; ok {
		if err := json.Unmarshal(n, &v.Name); err != nil {
			return err
		}
		delete(raw, "name")
	}
	if e, ok := raw["emptyDir"]; ok {
		v.EmptyDir = &emptyDir{}
		if err := json.Unmarshal(e, v.EmptyDir); err != nil {
			return err
		}
		delete(raw, "emptyDir")
	}
	if len(raw) > 0 {
		v.Other = raw
	}
	return nil
}

// MarshalJSON writes the volume with every source it holds.
func (v volume) MarshalJSON() ([]byte, error) {
	m := map[string]any{"name": v.Name}
	if v.EmptyDir != nil {
		m["emptyDir"] = v.EmptyDir
	}
	for k, raw := range v.Other {
		m[k] = raw
	}
	return json.Marshal(m)
}

type emptyDir struct {
	Medium    string `json:"medium,omitempty"`
	SizeLimit string `json:"sizeLimit,omitempty"`
}

type podStatus struct {
	Phase             string            `json:"phase,omitempty"`
	Reason            string            `json:"reason,omitempty"`
	Message           string            `json:"message,omitempty"`
	Conditions        []podCondition    `json:"conditions,omitempty"`
	ContainerStatuses []containerStatus `json:"containerStatuses,omitempty"`
}

type podCondition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

type containerStatus struct {
	Name         string         `json:"name"`
	Ready        bool           `json:"ready"`
	RestartCount int32          `json:"restartCount"`
	State        containerState `json:"state"`
}

type containerState struct {
	Waiting    *stateDetail `json:"waiting,omitempty"`
	Running    *stateDetail `json:"running,omitempty"`
	Terminated *stateDetail `json:"terminated,omitempty"`
}

type stateDetail struct {
	Reason   string `json:"reason,omitempty"`
	Message  string `json:"message,omitempty"`
	ExitCode int32  `json:"exitCode,omitempty"`
}

type networkPolicyList struct {
	Items []networkPolicy `json:"items"`
}

type networkPolicy struct {
	Metadata objectMeta `json:"metadata"`
	Spec     struct {
		PodSelector labelSelector     `json:"podSelector"`
		PolicyTypes []string          `json:"policyTypes,omitempty"`
		Ingress     []json.RawMessage `json:"ingress,omitempty"`
		Egress      []json.RawMessage `json:"egress,omitempty"`
	} `json:"spec"`
}

type labelSelector struct {
	MatchLabels      map[string]string `json:"matchLabels,omitempty"`
	MatchExpressions []selectorTerm    `json:"matchExpressions,omitempty"`
}

type selectorTerm struct {
	Key      string   `json:"key"`
	Operator string   `json:"operator"`
	Values   []string `json:"values,omitempty"`
}

type lease struct {
	APIVersion string     `json:"apiVersion,omitempty"`
	Kind       string     `json:"kind,omitempty"`
	Metadata   objectMeta `json:"metadata"`
	Spec       leaseSpec  `json:"spec"`
}

type leaseSpec struct {
	HolderIdentity       *string `json:"holderIdentity,omitempty"`
	LeaseDurationSeconds *int32  `json:"leaseDurationSeconds,omitempty"`
	RenewTime            *string `json:"renewTime,omitempty"`
}

type leaseList struct {
	Items []lease `json:"items"`
}

// status is the API's metav1.Status: the body of every error, and what an
// exec stream's error channel carries when the command ends.
type status struct {
	Status  string `json:"status,omitempty"`
	Message string `json:"message,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Code    int    `json:"code,omitempty"`
	Details *struct {
		Causes []struct {
			Reason  string `json:"reason,omitempty"`
			Message string `json:"message,omitempty"`
		} `json:"causes,omitempty"`
	} `json:"details,omitempty"`
}
