// Package nodemigrate moves K3s workloads and local volumes with resumable cutovers.
package nodemigrate

import (
	"context"
	"io"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

const (
	phasePreparing    = "preparing"
	phasePrepared     = "prepared"
	phasePrecopying   = "precopying"
	phasePrecopyReady = "precopy-ready"
	phaseStopping     = "stopping"
	phaseStopped      = "stopped"
	phaseCopying      = "copying"
	phaseCopied       = "copied"
	phaseVerified     = "verified"
	phaseSwitching    = "switching"
	phaseSwitched     = "switched"
	phaseStarting     = "starting"
	phaseValidated    = "validated"
	kindDeployment    = "Deployment"
	kindStatefulSet   = "StatefulSet"
	kindDaemonSet     = "DaemonSet"
	kindAlertmanager  = "Alertmanager"
	systemNamespace   = "kube-system"
	linuxOS           = "linux"
	stateVersion      = 14
	labelKey          = "kube-migrate.io/operation"
	MigrationLabel    = "kube-migrate.io/migration"
	leaseName         = "kube-migrate"
	phasePlanned      = "planned"
	phaseStarted      = "started"
	sha256HexLength   = 64
)

// NodePaths sets the allowed parent of local PV directories for a node scan.
type NodePaths struct {
	HostPath string `json:"hostPath"`
}

type Nodes struct {
	NodePaths
	Overrides map[string]NodePaths `json:"overrides,omitempty"`
}

// Options identifies the source, destination, offline dependencies and timeouts.
type Options struct {
	Namespaces        []string `json:"namespaces,omitempty"`
	ExcludeNamespaces []string `json:"excludeNamespaces,omitempty"`
	Pod               string   `json:"pod,omitempty"`

	Source             string `json:"source"`
	Target             string `json:"target"`
	StatePath          string `json:"statePath"`
	Kubeconfig         string `json:"kubeconfig"`
	Context            string `json:"context"`
	HelperImage        string `json:"helperImage"`
	MoverImage         string `json:"moverImage,omitempty"`
	RegistryRepository string `json:"registryRepository,omitempty"`
	HelperPullSecret   string `json:"helperPullSecret,omitempty"`
	MoverPullSecret    string `json:"moverPullSecret,omitempty"`
	RegistryConfig     string `json:"registryConfig,omitempty"`

	WaitTimeout         time.Duration `json:"waitTimeout"`
	CopyTimeout         time.Duration `json:"copyTimeout"`
	ReserveCPU          string        `json:"reserveCPU,omitempty"`
	ReserveMemory       string        `json:"reserveMemory,omitempty"`
	ReservePods         int64         `json:"reservePods,omitempty"`
	HealthChecks        []HealthCheck `json:"healthChecks,omitempty"`
	RsyncCompress       bool          `json:"rsyncCompress,omitempty"`
	RsyncBandwidthLimit int64         `json:"rsyncBandwidthLimit,omitempty"`
	// VerificationMode 是停写后校验档位；计划期把 auto/空值归档为 fast 或 strict
	// 并持久化，检查点中只允许出现归档后的值。
	VerificationMode string        `json:"verificationMode,omitempty"`
	Precopy          bool          `json:"precopy,omitempty"`
	PrecopyRounds    int           `json:"precopyRounds,omitempty"`
	PrecopyThreshold time.Duration `json:"precopyThreshold,omitempty"`
	PrecopyMinBytes  int64         `json:"precopyMinBytes,omitempty"`
	PrecopyMinFiles  int64         `json:"precopyMinFiles,omitempty"`

	HelperResources *corev1.ResourceRequirements `json:"helperResources,omitempty"`
	SourceResources *corev1.ResourceRequirements `json:"sourceResources,omitempty"`
	TargetResources *corev1.ResourceRequirements `json:"targetResources,omitempty"`

	Nodes Nodes `json:"nodes"`
}

// NodeIdentity prevents a resumed operation from acting on a replacement object.
type NodeIdentity struct {
	Name     string    `json:"name"`
	UID      types.UID `json:"uid"`
	Hostname string    `json:"hostname"`
}

// WorkloadIdentity identifies a controller across namespaces.
type WorkloadIdentity struct {
	Namespace string    `json:"namespace"`
	Name      string    `json:"name"`
	UID       types.UID `json:"uid"`
}

// Digest records a complete stopped filesystem scan without storing file contents.
type Digest = filesystem.Digest

// StateVersion returns the current executable checkpoint format.
func StateVersion() int { return stateVersion }

// Volume retains both binding identities until an explicit later cleanup.
type Volume struct {
	NewPVCUID         types.UID                    `json:"newPVCUID,omitempty"`
	PVC               corev1.PersistentVolumeClaim `json:"pvc"`
	PV                corev1.PersistentVolume      `json:"pv"`
	TemporaryPVC      string                       `json:"temporaryPVC"`
	TemporaryUID      types.UID                    `json:"temporaryUID,omitempty"`
	TargetPV          *corev1.PersistentVolume     `json:"targetPV,omitempty"`
	CopyID            string                       `json:"copyID"`
	CopySucceeded     bool                         `json:"copySucceeded,omitempty"`
	CopyRuntimeMillis *int64                       `json:"copyRuntimeMillis,omitempty"`
	CopyAttempt       *CopyAttempt                 `json:"copyAttempt,omitempty"`
	CopyCleanup       *CopyCleanupIntent           `json:"copyCleanup,omitempty"`
	FinalSyncRetry    bool                         `json:"finalSyncRetry,omitempty"`
	SourceDigest      *Digest                      `json:"sourceDigest,omitempty"`
	TargetDigest      *Digest                      `json:"targetDigest,omitempty"`
	// SourceTree/TargetTree record structural agreement after a fast final sync.
	// An already aligned manifest records the full digests instead.
	SourceTree     *Digest          `json:"sourceTree,omitempty"`
	TargetTree     *Digest          `json:"targetTree,omitempty"`
	SourceBytes    *uint64          `json:"sourceBytes,omitempty"`
	SourceEntries  *uint64          `json:"sourceEntries,omitempty"`
	PrecopySkipped bool             `json:"precopySkipped,omitempty"`
	Phase          string           `json:"phase"`
	Precopy        *PrecopyProgress `json:"precopy,omitempty"`
}

// CopyAttempt persists the deterministic object names and claimed UIDs for one
// single copy round before any Kubernetes helper object is created.
type CopyAttempt struct {
	ID           string    `json:"id"`
	SecretName   string    `json:"secretName"`
	SourceName   string    `json:"sourceName"`
	ServiceName  string    `json:"serviceName"`
	TargetName   string    `json:"targetName"`
	SourcePVCUID types.UID `json:"sourcePVCUID"`
	TargetPVCUID types.UID `json:"targetPVCUID"`
	SecretUID    types.UID `json:"secretUID,omitempty"`
	SourceUID    types.UID `json:"sourceUID,omitempty"`
	ServiceUID   types.UID `json:"serviceUID,omitempty"`
	TargetUID    types.UID `json:"targetUID,omitempty"`
}

// CopyCleanupIntent authorizes recovery of an already verified cleanup only.
type CopyCleanupIntent struct {
	Resources []CopyCleanupResource `json:"resources"`
}

type CopyCleanupResource struct {
	Kind            string    `json:"kind"`
	Name            string    `json:"name"`
	UID             types.UID `json:"uid"`
	ResourceVersion string    `json:"resourceVersion"`
}

// PrecopyProgress 仅记录在线预同步是否完成既定策略，不证明数据一致。
// Ready 允许进入停写；切换卷仍要求源写进程退出、最终同步及摘要校验通过。
type PrecopyProgress struct {
	RoundStartedAt time.Time      `json:"roundStartedAt,omitempty"`
	Rounds         []PrecopyRound `json:"rounds,omitempty"`
	// Ready 表示成功轮数或显式阈值策略完成，允许重新检查后进入停写。
	Ready bool `json:"ready"`
}

// PrecopyRound includes copy setup and cleanup time, not just network transfer.
type PrecopyRound struct {
	StartedAt     time.Time `json:"startedAt"`
	FinishedAt    time.Time `json:"finishedAt"`
	ElapsedMillis int64     `json:"elapsedMillis"`
	// SyncMillis 来自成功 rsync 容器的运行时间，含扫描、连接及传输，
	// 不含 Pod 调度、镜像拉取和清理；nil 表示未知，不能当作 0 或达标。
	SyncMillis *int64 `json:"syncMillis,omitempty"`
}

// Workload stores the original desired state for drift checks and safe recovery.
type Workload struct {
	Instance  *Instance              `json:"instance,omitempty"`
	Volumes   []*Volume              `json:"volumes,omitempty"`
	Kind      string                 `json:"kind"`
	Namespace string                 `json:"namespace"`
	Name      string                 `json:"name"`
	UID       types.UID              `json:"uid"`
	Replicas  int32                  `json:"replicas"`
	Template  corev1.PodTemplateSpec `json:"template"`
	Owner     *metav1.OwnerReference `json:"owner,omitempty"`
	Volume    *Volume                `json:"-"` // Transient copy view into Volumes.
	Phase     string                 `json:"phase"`

	// Keep storage movers and their scans on the nodes whose image was checked.
	SourceNodeSelector map[string]string `json:"-"`
	TargetNodeSelector map[string]string `json:"-"`
}

// Instance records one original Pod, not an entire controller's desired state.
// Controller specs and Pod snapshots are private checkpoint data.
type Instance struct {
	Pod                     corev1.Pod              `json:"pod"`
	ReplicaSet              *appsv1.ReplicaSet      `json:"replicaSet,omitempty"`
	DeploymentSpec          *appsv1.DeploymentSpec  `json:"deploymentSpec,omitempty"`
	StatefulSetSpec         *appsv1.StatefulSetSpec `json:"statefulSetSpec,omitempty"`
	PolicyUID               types.UID               `json:"policyUID,omitempty"`
	BindingUID              types.UID               `json:"bindingUID,omitempty"`
	ReplacementName         string                  `json:"replacementName,omitempty"`
	ReplacementUID          types.UID               `json:"replacementUID,omitempty"`
	EvictedAt               time.Time               `json:"evictedAt,omitempty"`
	EvictionResourceVersion string                  `json:"evictionResourceVersion,omitempty"`
	EvictionRequestedAt     time.Time               `json:"evictionRequestedAt,omitempty"`
	StoppedAt               time.Time               `json:"stoppedAt,omitempty"`
	ReadyAt                 time.Time               `json:"readyAt,omitempty"`
}

// State is private operational data: controller snapshots may contain inline env.
// Store it only in a 0700 directory and a 0600 file; never print the full value.
type State struct {
	ActiveStage         *StageEvent        `json:"activeStage,omitempty"`
	ExecutorUser        string             `json:"executorUser,omitempty"`
	SourceRoles         map[string]string  `json:"sourceRoles,omitempty"`
	SourceUnschedulable bool               `json:"sourceUnschedulable,omitempty"`
	SourceRestored      bool               `json:"sourceRestored,omitempty"`
	Version             int                `json:"version"`
	ID                  string             `json:"id"`
	ClusterUID          types.UID          `json:"clusterUID"`
	CreatedAt           time.Time          `json:"createdAt"`
	UpdatedAt           time.Time          `json:"updatedAt"`
	Source              NodeIdentity       `json:"source"`
	Target              NodeIdentity       `json:"target"`
	SourceConfig        Host               `json:"sourceConfig"`
	TargetConfig        Host               `json:"targetConfig"`
	Options             Options            `json:"options"`
	Workloads           []*Workload        `json:"workloads"`
	DaemonSets          []WorkloadIdentity `json:"daemonSets"`
	SourceTaints        []corev1.Taint     `json:"sourceTaints,omitempty"`
	TargetTaints        []corev1.Taint     `json:"targetTaints,omitempty"`
	// TargetLabelPatches 是计划期从工作负载模板 nodeSelector 汇总的、目标
	// 节点缺失且允许工具写入的标签；apply 首个阶段幂等补齐。
	TargetLabelPatches  map[string]string `json:"targetLabelPatches,omitempty"`
	TargetLabelsApplied bool              `json:"targetLabelsApplied,omitempty"`
	Phase               string            `json:"phase"`
	Capacity            *CapacityReport   `json:"capacity,omitempty"`
	Events              []StageEvent      `json:"events,omitempty"`
}

// Hosts inspects a single read-only volume inside a temporary Pod.
type Hosts interface {
	Filesystem(context.Context, Host, string, string) (string, error)
}

// Copier starts or rejoins a persisted PVC copy and cleans up only its own helpers.
// Custom implementations must permit concurrent calls on distinct volumes.
type Copier interface {
	Copy(context.Context, *State, *Workload) error
}

// PodLogStream follows timestamped logs, optionally starting at the last observed time.
type PodLogStream func(ctx context.Context, namespace, podName, container string, since *metav1.Time) (io.ReadCloser, error)

// Engine shares the installation client's authentication and namespace selection.
type Engine struct {
	Client client.Client
	// AdmissionProbe uses a different, impersonated identity for server dry-runs.
	// It never creates a real Pod or PVC and must not bypass admission.
	AdmissionProbe client.Client
	// AdmissionProbes refreshes the directly addressed HA API server clients.
	// Every client must observe the hold before the original instance is evicted.
	AdmissionProbes func(context.Context) ([]client.Client, error)
	Hosts           Hosts
	Copier          Copier
	LogStream       PodLogStream
	Output          io.Writer
	outputMu        sync.Mutex
	Progress        progress.Sink
	State           *State
	Save            func(*State) error
	// LoadRegistryAuth is called only when an apply attempt needs a temporary pull Secret.
	LoadRegistryAuth func() ([]byte, error)

	// AllowPrecopyUsers identifies the workload Pods permitted to keep the source mounted.
	AllowPrecopyUsers func(context.Context, *Workload) (map[types.UID]bool, error)
	// MetaManifestReader returns a raw gzip manifest for source or target.
	// It may be called concurrently. Its caller must ensure stopped volumes
	// can be safely scanned and that any scan helpers release their mounts.
	MetaManifestReader func(ctx context.Context, w *Workload, side, mode string) (string, error)
	fastMetaMu         sync.Mutex
	fastMetaClean      map[string]*filesystem.CleanMetaArtifact
}
