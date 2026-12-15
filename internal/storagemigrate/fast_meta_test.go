package storagemigrate

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func TestStorageMetaCleansUpPodAfterUncertainCreate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*corev1.Pod)
	}{
		{name: "owned scan"},
		{name: "other operation", mutate: func(p *corev1.Pod) { p.Labels[nodemigrate.OperationLabel] = "other" }},
		{name: "not a scan", mutate: func(p *corev1.Pod) { delete(p.Labels, storageMetaLabel) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, options, owner := storageFixture(t, kindDeployment)
			s, err := PlanStorage(t.Context(), c, options)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var key client.ObjectKey
			wrapped := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					pod := obj.(*corev1.Pod).DeepCopy()
					key = client.ObjectKeyFromObject(pod)
					pod.UID = "created-without-response"
					if tc.mutate != nil {
						tc.mutate(pod)
					}
					require.NoError(t, c.Create(ctx, pod, opts...))
					cancel()
					return ctx.Err()
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					require.NoError(t, ctx.Err())
					options := (&client.DeleteOptions{}).ApplyOptions(opts)
					require.NotNil(t, options.Preconditions)
					require.NotNil(t, options.Preconditions.UID)
					require.EqualValues(t, "created-without-response", *options.Preconditions.UID)
					return c.Delete(ctx, obj, opts...)
				},
			})
			r := testStorageRunner(wrapped, s, owner)
			w := r.volumeWorkload(&s.Volumes[0])
			_, err = r.runStorageScan(ctx, w, "source", "meta-manifest")
			require.ErrorIs(t, err, context.Canceled)
			require.NotEmpty(t, key.Name)
			err = c.Get(t.Context(), key, &corev1.Pod{})
			if tc.mutate == nil {
				require.True(t, apierrors.IsNotFound(err), "scan Pod remained after canceled Create: %v", err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestStorageVerificationModePlan(t *testing.T) {
	for _, tc := range []struct {
		name, mode, secondSize, want string
	}{
		{name: "total at threshold", mode: "auto", secondSize: "4Gi", want: "strict"},
		{name: "total one byte above threshold", mode: "auto", secondSize: "4294967297", want: "fast"},
		{name: "explicit strict", mode: "strict", secondSize: "5Gi", want: "strict"},
		{name: "explicit fast", mode: "fast", secondSize: "1Gi", want: "fast"},
		{name: "invalid mode", mode: "invalid", secondSize: "1Gi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDaemonSet)
			ds := owner.(*appsv1.DaemonSet)
			ds.Spec.Template.Spec.Volumes = append(ds.Spec.Template.Spec.Volumes, testClaimVolume("unrelated"))
			require.NoError(t, c.Update(ctx, ds))
			for name, size := range map[string]string{"data": "6Gi", "unrelated": tc.secondSize} {
				var pvc corev1.PersistentVolumeClaim
				require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: options.Namespace, Name: name}, &pvc))
				pvc.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse(size)
				require.NoError(t, c.Update(ctx, &pvc))
			}
			options.VerificationMode = tc.mode
			plan, err := PlanStorage(ctx, c, options)
			if tc.want == "" {
				require.ErrorContains(t, err, "--verification-mode")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, plan.Selection.VerificationMode)
			loaded, err := LoadStorageMigration(options.StatePath)
			require.NoError(t, err)
			require.Equal(t, storageStateVersion, loaded.Version)
			require.Equal(t, tc.want, loaded.Selection.VerificationMode)
		})
	}
}

func TestDecodeStorageMetaLogBudget(t *testing.T) {
	const limit = 8 << 20
	maxEncoded := (limit - len(moverproto.MetaScanPrefix) - 1) / 4 * 4
	const timestamp = "2026-12-13T00:00:00.000000001Z "
	log := timestamp + moverproto.MetaScanPrefix + strings.Repeat("AAAA", maxEncoded/4)
	manifest, err := nodemigrate.DecodeMetaLog(strings.NewReader(log + "\n"))
	require.NoError(t, err)
	require.Len(t, manifest, maxEncoded/4*3)

	_, err = nodemigrate.DecodeMetaLog(strings.NewReader(log + "AAAA\n"))
	require.ErrorIs(t, err, filesystem.ErrManifestLimit)
	_, err = nodemigrate.DecodeMetaLog(strings.NewReader(strings.Repeat("x", nodemigrate.MetaLogLimit+1)))
	require.ErrorContains(t, err, "元数据扫描日志超过")
}

func TestStorageFastMetaCutover(t *testing.T) {
	for _, tc := range []struct {
		name, mode, kind                  string
		resume, missingSidecar            bool
		aligned, remounted                bool
		podFailed, missingLog, overBudget bool
		wantOnlineScans, wantFinalScans   int
		wantFinalFlag, wantFallback       string
	}{
		{name: "filtered sync", wantOnlineScans: 2, wantFinalScans: 2, wantFinalFlag: "--manifest-excludes"},
		{name: "already aligned", kind: kindDeployment, aligned: true, wantOnlineScans: 2, wantFinalScans: 2},
		{name: "resume from sidecar", resume: true, wantOnlineScans: 2, wantFinalScans: 2, wantFinalFlag: "--manifest-excludes"},
		{name: "missing sidecar", resume: true, missingSidecar: true, wantOnlineScans: 2, wantFinalFlag: "--checksum",
			wantFallback: "缺少有效的预同步元数据证据"},
		{name: "scan failed", podFailed: true, wantOnlineScans: 1, wantFinalFlag: "--checksum",
			wantFallback: "UnsupportedCommand"},
		{name: "missing manifest", missingLog: true, wantOnlineScans: 1, wantFinalFlag: "--checksum",
			wantFallback: "缺少清单输出行"},
		{name: "manifest exceeds log budget", overBudget: true, wantOnlineScans: 1, wantFinalFlag: "--checksum",
			wantFallback: filesystem.ErrManifestLimit.Error()},
		{name: "source device changed", remounted: true, wantOnlineScans: 2, wantFinalScans: 2, wantFinalFlag: "--checksum",
			wantFallback: "source device changed after online precopy"},
		{name: "strict", mode: "strict", wantFinalFlag: "--checksum"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			kind := tc.kind
			if kind == "" {
				kind = kindDaemonSet
			}
			base, options := newPrecopyCluster(t, kind, corev1.ReadWriteOnce, true)
			options.CopyTimeout = 5 * time.Second
			options.PrecopyRounds = 1
			if tc.podFailed || tc.missingLog {
				options.PrecopyRounds = 2
			}
			options.VerificationMode = "fast"
			if tc.mode == "strict" {
				options.VerificationMode = tc.mode
			}
			s, err := PlanStorage(ctx, base, options)
			require.NoError(t, err)
			const first = int64(10 * time.Second)
			var ctime int64
			if !tc.aligned {
				ctime = 1 // Round 1 overlaps a same-size rewrite of data.
			}
			device := 1
			if tc.remounted {
				device++
			}
			c := &storageMetaCluster{
				precopyCluster: base, stopBeforeHold: tc.resume, podFailed: tc.podFailed, overBudget: tc.overBudget,
				beforeLog:      storageTestManifestLog(t, 1, first, 0),
				afterLog:       storageTestManifestLog(t, 1, first+2, ctime),
				sourceLog:      storageTestManifestLog(t, device, first+4, ctime),
				targetLog:      storageTestManifestLog(t, 2, first, 0),
				bothFinalScans: make(chan struct{}),
			}
			if tc.missingLog {
				c.beforeLog = "missing manifest\n"
			}
			var output bytes.Buffer
			if tc.resume {
				require.ErrorIs(t, ApplyStorage(ctx, c, s, &output, c.logs, true, nil), errTestBeforeHold)
				s, err = LoadStorageMigration(options.StatePath)
				require.NoError(t, err)
				require.Equal(t, phasePrecopyReady, s.Volumes[0].Phase)
				sidecars := storageTestSidecars(t, options.StatePath)
				require.Len(t, sidecars, 1)
				info, err := os.Stat(sidecars[0])
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
				if tc.missingSidecar {
					require.NoError(t, os.Remove(sidecars[0]))
				} else {
					// Simulate a scan Pod left behind by a process that could not run its defer.
					stale := c.scans[0].pod.DeepCopy()
					stale.ResourceVersion = ""
					require.NoError(t, c.precopyCluster.Create(ctx, stale))
				}
				c.stopBeforeHold = false
			}
			require.ErrorIs(t, ApplyStorage(ctx, c, s, &output, c.logs, true, nil), errTestBeforeSwitch, output.String())
			verified, err := LoadStorageMigration(options.StatePath)
			require.NoError(t, err)
			require.Equal(t, phaseVerified, verified.Volumes[0].Phase)
			require.True(t, verified.Volumes[0].CopySucceeded)
			require.Empty(t, storageTestSidecars(t, options.StatePath))
			require.Len(t, c.scans, tc.wantOnlineScans+tc.wantFinalScans)
			require.EqualValues(t, tc.wantFinalScans, c.finalLogCalls.Load())
			for i, scan := range c.scans {
				online := i < tc.wantOnlineScans
				assertStorageMetaPod(t, scan, s, online)
				require.Equal(t, !online, scan.held)
				if online {
					require.Equal(t, i, scan.copies, "online scans bracket the first copy")
				} else {
					require.Equal(t, options.PrecopyRounds, scan.copies)
				}
			}
			var pods corev1.PodList
			require.NoError(t, c.List(ctx, &pods, client.InNamespace(options.Namespace), client.MatchingLabels{storageMetaLabel: "true"}))
			require.Empty(t, pods.Items)
			if tc.wantFallback != "" {
				require.Contains(t, output.String(), tc.wantFallback)
			}
			if tc.wantFinalFlag == "" {
				require.Len(t, c.targets, options.PrecopyRounds)
				return
			}
			require.Len(t, c.targets, options.PrecopyRounds+1)
			command := c.targets[options.PrecopyRounds].Spec.Containers[0].Command
			require.Subset(t, command, []string{tc.wantFinalFlag, "--fsync", "--delete"})
			if tc.wantFinalFlag == "--manifest-excludes" {
				require.NotContains(t, command, "--checksum")
				require.Equal(t, "/stable\x00", string(c.finalExclusions))
			} else {
				require.NotContains(t, command, "--manifest-excludes")
			}
		})
	}
}

type storageScanRecord struct {
	pod    *corev1.Pod
	copies int
	held   bool
}

type storageMetaCluster struct {
	*precopyCluster
	scanMu                                    sync.Mutex
	scans                                     []storageScanRecord
	stopBeforeHold, podFailed, overBudget     bool
	beforeLog, afterLog, sourceLog, targetLog string
	bothFinalScans                            chan struct{}
	finalLogCalls                             atomic.Int32
	finalExclusions                           []byte
}

var (
	errTestBeforeHold   = errors.New("test interruption before hold")
	errTestBeforeSwitch = errors.New("test interruption before switching PVC")
)

func (c *storageMetaCluster) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if secret, ok := obj.(*corev1.Secret); ok && secret.Data[moverproto.ManifestExcludeKey] != nil {
		c.finalExclusions = secret.Data[moverproto.ManifestExcludeKey]
	}
	if err := c.precopyCluster.Create(ctx, obj, opts...); err != nil {
		return err
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod.Labels[storageMetaLabel] == "" || pod.Spec.Containers[0].Command[1] == "verify" || pod.Spec.Containers[0].Command[1] == "protocol" {
		return nil
	}
	c.scanMu.Lock()
	c.scans = append(c.scans, storageScanRecord{pod: pod.DeepCopy(), copies: len(c.targets), held: len(c.atHold) > 0})
	c.scanMu.Unlock()
	pod.Status.Phase = corev1.PodSucceeded
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: storageMetaContainer, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}}}
	if c.podFailed {
		pod.Status.Phase, pod.Status.Reason = corev1.PodFailed, "UnsupportedCommand"
	}
	if c.overBudget {
		pod.Status.Phase = corev1.PodFailed
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: storageMetaContainer, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: filesystem.ManifestLimitExitCode,
			}},
		}}
	}
	return c.Status().Update(ctx, pod)
}

func (c *storageMetaCluster) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if c.stopBeforeHold && obj.GetAnnotations()[storageHoldKey] != "" {
		return errTestBeforeHold
	}
	if pv, ok := obj.(*corev1.PersistentVolume); ok && pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
		return errTestBeforeSwitch
	}
	return c.precopyCluster.Update(ctx, obj, opts...)
}

func (c *storageMetaCluster) logs(ctx context.Context, namespace, name, container string, _ *metav1.Time) (io.ReadCloser, error) {
	read := func(log string) io.ReadCloser { return io.NopCloser(strings.NewReader(log)) }
	if container != storageMetaContainer {
		return read(""), nil
	}
	var pod corev1.Pod
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &pod); err != nil {
		return nil, err
	}
	if slices.Contains(pod.Spec.Containers[0].Command, "--mode=meta-manifest") {
		if len(c.targets) == 0 {
			return read(c.beforeLog), nil
		}
		return read(c.afterLog), nil
	}
	// Both stopped scans must reach the log reader before either can finish.
	if c.finalLogCalls.Add(1) == 2 {
		close(c.bothFinalScans)
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.bothFinalScans:
	}
	if strings.HasSuffix(name, "-source") {
		return read(c.sourceLog), nil
	}
	return read(c.targetLog), nil
}

func assertStorageMetaPod(t *testing.T, scan storageScanRecord, s *StorageMigration, online bool) {
	t.Helper()
	pod := scan.pod
	require.Equal(t, s.ID, pod.Labels[nodemigrate.OperationLabel])
	require.Equal(t, corev1.RestartPolicyNever, pod.Spec.RestartPolicy)
	require.Len(t, pod.Spec.Containers, 1)
	container := pod.Spec.Containers[0]
	require.Equal(t, s.Selection.MoverImage, container.Image)
	require.False(t, *container.SecurityContext.Privileged)
	require.NotEmpty(t, container.Resources.Requests)
	require.NotEmpty(t, container.Resources.Limits)
	require.Equal(t, []corev1.VolumeMount{{Name: "data", MountPath: "/volume", ReadOnly: true}}, container.VolumeMounts)
	require.Len(t, pod.Spec.Volumes, 1)
	claim := pod.Spec.Volumes[0].PersistentVolumeClaim
	require.NotNil(t, claim)
	require.True(t, claim.ReadOnly)
	mode := "final-meta-manifest"
	if online {
		mode = "meta-manifest"
		require.Equal(t, "source-host", pod.Spec.NodeSelector[hostnameLabel])
		require.Equal(t, s.Volumes[0].PVC.Name, claim.ClaimName)
	} else {
		if strings.HasSuffix(pod.Name, "-source") {
			require.Equal(t, "source-host", pod.Spec.NodeSelector[hostnameLabel])
			require.Equal(t, s.Volumes[0].PVC.Name, claim.ClaimName)
		} else {
			require.Equal(t, "worker", pod.Spec.NodeSelector[hostnameLabel])
			require.Equal(t, s.Volumes[0].TemporaryPVC, claim.ClaimName)
		}
	}
	require.Equal(t, []string{"kube-migrate-mover", "meta-scan", "--path=/volume", "--mode=" + mode, "--base64"}, container.Command)
}

func storageTestManifestLog(t *testing.T, device int, start, ctime int64) string {
	t.Helper()
	var buffer bytes.Buffer
	w := gzip.NewWriter(&buffer)
	for _, record := range []string{
		`{"entry":{"path":"Lg==","type":16384,"mode":448,"ino":1}}`,
		fmt.Sprintf(`{"entry":{"path":"ZGF0YQ==","type":32768,"mode":384,"size":4,"ino":2,"mtimeSec":1,"ctimeSec":1,"ctimeNsec":%d}}`, ctime),
		`{"entry":{"path":"c3RhYmxl","type":32768,"mode":384,"size":5,"ino":3,"mtimeSec":1,"ctimeSec":1}}`,
		fmt.Sprintf(`{"footer":{"metaManifestVersion":%d,"device":%d,"entries":3,"bytes":9,"startedAtUnixNano":%d,"finishedAtUnixNano":%d}}`,
			filesystem.MetaManifestVersion, device, start, start+1),
	} {
		_, err := fmt.Fprintln(w, record)
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	return "2026-12-13T00:00:00.000000001Z " + moverproto.MetaScanPrefix + base64.StdEncoding.EncodeToString(buffer.Bytes()) + "\n"
}

func storageTestSidecars(t *testing.T, path string) []string {
	t.Helper()
	files, err := filepath.Glob(path + ".fast-meta.*.gz")
	require.NoError(t, err)
	return files
}

func TestStaleStorageScansRequirePlannedSpec(t *testing.T) {
	for _, tc := range []string{"owned", "other-name", "other-image", "other-pvc", "writable"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			s, err := PlanStorage(ctx, c, options)
			require.NoError(t, err)
			r := testStorageRunner(c, s, owner)
			p, err := r.storageMetaPod(ctx, r.volumeWorkload(&s.Volumes[0]), "source", "tree")
			require.NoError(t, err)
			p.UID = "interrupted"
			switch tc {
			case "other-name":
				p.Name = "business"
			case "other-image":
				p.Spec.Containers[0].Image = "other"
			case "other-pvc":
				p.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = "other"
			case "writable":
				p.Spec.Containers[0].VolumeMounts[0].ReadOnly = false
			}
			require.NoError(t, c.Create(ctx, p))
			err = r.removeStaleStorageMetaPods(ctx)
			got := c.Get(ctx, client.ObjectKeyFromObject(p), &corev1.Pod{})
			if tc == "owned" {
				require.NoError(t, err)
				require.True(t, apierrors.IsNotFound(got))
			} else {
				require.Error(t, err)
				require.NoError(t, got)
			}
		})
	}
}

func TestCapacityProbeTimeoutAfterCreate(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	s, err := PlanStorage(ctx, c, options)
	require.NoError(t, err)
	wrapped := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			p := obj.(*corev1.Pod).DeepCopy()
			p.UID = "timeout"
			require.NoError(t, c.Create(ctx, p, opts...))
			return context.DeadlineExceeded
		},
	})
	r := testStorageRunner(wrapped, s, owner)
	v := &s.Volumes[0]
	p := r.spaceProbePod(v, "-source", sourceSpaceProbe, spaceProbeMount{name: "source", claim: v.PVC.Name})
	_, err = r.measureSpace(ctx, p)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(p), &corev1.Pod{})))
}
