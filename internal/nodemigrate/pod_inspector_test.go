package nodemigrate

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestNodeScanUsesOnlyExactLocalVolume(t *testing.T) {
	e, w, _ := fixture(t)
	r := &podInspector{e: e}
	s := e.State
	s.Options.Nodes = Nodes{NodePaths: NodePaths{HostPath: "/data"}, Overrides: map[string]NodePaths{"new": {HostPath: "/mnt/local"}}}
	s.SourceConfig.HostPath = s.Options.Nodes.root("old")
	s.TargetConfig.HostPath = s.Options.Nodes.root("new")
	w.Volume.TargetPV.Spec.HostPath.Path = "/mnt/local/new-pv"
	for _, h := range []Host{s.SourceConfig, s.TargetConfig} {
		p, err := r.scanPod(t.Context(), w, h, "inventory")
		require.NoError(t, err)
		require.Equal(t, h.Name, p.Spec.NodeSelector[hostnameLabel])
		require.False(t, *p.Spec.AutomountServiceAccountToken)
		require.Len(t, p.Spec.Volumes, 1)
		data := p.Spec.Volumes[0]
		require.Nil(t, data.PersistentVolumeClaim)
		require.Equal(t, h.HostPath+"/"+h.Name+"-pv", data.HostPath.Path)
		require.Equal(t, corev1.HostPathDirectory, *data.HostPath.Type)
		c := p.Spec.Containers[0]
		require.True(t, c.VolumeMounts[0].ReadOnly)
		require.False(t, *c.SecurityContext.Privileged)
		require.False(t, *c.SecurityContext.AllowPrivilegeEscalation)
		live := p.DeepCopy()
		live.UID = "scan-uid"
		require.True(t, SameScanPod(live, p))
		live.Spec.Volumes[0].HostPath.Path = "/"
		require.False(t, SameScanPod(live, p))
	}
	for _, path := range []string{"/data", "/data-old/pv", "/data/../etc", "/data//pv", "/var/run/containerd.sock", "/"} {
		w.Volume.PV.Spec.HostPath.Path = path
		_, err := r.scanPod(t.Context(), w, s.SourceConfig, "inventory")
		require.Error(t, err, path)
	}
	w.Volume.PV.Spec.HostPath.Path = "/data/old-pv"
	_, err := r.scanPod(t.Context(), w, Host{Name: "old"}, "inventory")
	require.Error(t, err)
	s.Options.Pod = w.Instance.Pod.Name
	s.SourceConfig.HostPath = ""
	s.TargetConfig.HostPath = ""
	for _, pod := range []string{s.Options.Pod, ""} {
		s.Options.Pod = pod
		for _, h := range []Host{s.SourceConfig, s.TargetConfig} {
			p, err := r.scanPod(t.Context(), w, h, "inventory")
			require.NoError(t, err)
			require.Nil(t, p.Spec.Volumes[0].HostPath)
			require.True(t, p.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly)
		}
	}
}

func markTerminated(p *corev1.Pod) {
	p.Status.Phase = corev1.PodSucceeded
	p.Status.ContainerStatuses = nil
	for _, c := range p.Spec.Containers {
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: c.Name, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Completed"}}})
	}
}

func TestEvictionWatchRequiresTerminalEvidence(t *testing.T) {
	e, w := instanceFixture(t)
	_, rv, err := e.evictionSnapshot(t.Context(), w)
	require.NoError(t, err)
	require.Equal(t, "9900", rv)
	for _, reason := range []string{"normal", "forced", "running", "NodeLost", "Evicted", "expired", "different-uid", "closed", "no-status", "waiting", "regression"} {
		t.Run(reason, func(t *testing.T) {
			p := w.Instance.Pod.DeepCopy()
			markTerminated(p)
			events := watch.NewRaceFreeFake()
			switch reason {
			case "expired":
				events.Error(&metav1.Status{Status: "Failure", Reason: metav1.StatusReasonExpired, Code: 410})
			case "different-uid":
				p.UID = "replacement"
			case "no-status":
				p.Status.ContainerStatuses = nil
			case "waiting":
				p.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
			case "regression":
				events.Modify(p.DeepCopy())
				p.Status.Phase = corev1.PodRunning
			case "forced":
				p.Spec.RestartPolicy = corev1.RestartPolicyAlways
				p.Status.Phase = corev1.PodRunning
			case "NodeLost", "Evicted":
				p.Status.Reason = reason
			case "running":
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
			}
			if reason != "closed" {
				events.Delete(p)
			}
			events.Stop()
			err := e.waitForExit(t.Context(), w, events)
			if reason == "normal" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestWatchAndLogRBACBeforeEviction(t *testing.T) {
	for _, deny := range []string{"watch", "log", "eviction"} {
		e, w := instanceFixture(t)
		e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			review := obj.(*authorizationv1.SelfSubjectAccessReview)
			a := review.Spec.ResourceAttributes
			review.Status.Allowed = a.Verb != deny && a.Subresource != deny
			return nil
		}})
		require.ErrorContains(t, e.checkNodeAccess(t.Context()), deny)
		require.True(t, w.Instance.EvictionRequestedAt.IsZero())
		if deny == "log" {
			w.Volumes = nil
			require.NoError(t, e.checkNodeAccess(t.Context()))
		}
	}
}

func TestDefiniteEvictionDenialReleasesHold(t *testing.T) {
	for _, refusal := range []error{apierrors.NewTooManyRequests("PDB", 2), apierrors.NewForbidden(corev1.Resource("pods/eviction"), "db-0", fmt.Errorf("denied"))} {
		e, w := instanceFixture(t)
		e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
			SubResourceCreate: func(context.Context, client.Client, string, client.Object, client.Object, ...client.SubResourceCreateOption) error {
				return refusal
			},
		})
		require.ErrorIs(t, e.Apply(t.Context(), true), refusal)
		require.Empty(t, w.Instance.BindingUID)
		require.Empty(t, w.Instance.PolicyUID)
		require.Empty(t, w.Instance.EvictionResourceVersion)
		require.True(t, w.Instance.StoppedAt.IsZero())
		var original corev1.Pod
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &original))
		require.Equal(t, w.Instance.Pod.UID, original.UID)
	}
}

// Simulate an API server that mutates, persists or loses the response to Create.
func TestPodInspectorAdmissionAndUncertainCreate(t *testing.T) {
	for _, tc := range []string{"timezone", "two-paths", "evicted", "signal", "unknown", "timeout", "foreign", "writable", "overlap", "wrong-protocol", "missing-protocol", "lost-log"} {
		t.Run(tc, func(t *testing.T) {
			e, w, _ := fixture(t)
			e.UsePodInspector()
			e.State.SourceConfig.HostPath = "/data"
			e.State.Options.Nodes.HostPath = "/data"
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				p := obj.(*corev1.Pod).DeepCopy()
				require.Equal(t, []string{"kube-migrate-mover", "inventory", "--path=/volume"}, p.Spec.Containers[0].Command)
				p.UID = "test-scanner"
				p.Spec.NodeName = "old"
				p.Status.Phase = corev1.PodSucceeded
				msg := string(moverproto.RuntimeInfo())
				if tc == "wrong-protocol" {
					msg = "{}"
				}
				if tc == "missing-protocol" {
					msg = ""
				}
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "scan", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: msg}}}}
				switch tc {
				case "evicted":
					p.Status.Reason = "Evicted"
				case "signal":
					p.Status.ContainerStatuses[0].State.Terminated.Signal = 9
				case "unknown":
					p.Status.ContainerStatuses[0].State.Terminated.Reason = "ContainerStatusUnknown"
				}
				p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "tz", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "timezone"}}}})
				mount := corev1.VolumeMount{Name: "tz", MountPath: "/etc/localtime", ReadOnly: tc != "writable"}
				if tc == "two-paths" {
					mount.SubPath = "localtime"
					p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "tz", MountPath: "/etc/timezone", ReadOnly: true, SubPath: "timezone"})
				}
				if tc == "overlap" {
					mount.MountPath = "/volume"
				}
				p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, mount)
				if tc == "foreign" {
					p.Labels[labelKey] = "other"
				}
				if err := c.Create(ctx, p, opts...); err != nil {
					return err
				}
				if tc == "timeout" || tc == "foreign" {
					return context.DeadlineExceeded
				}
				*obj.(*corev1.Pod) = *p
				return nil
			}, Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				o := (&client.DeleteOptions{}).ApplyOptions(opts)
				require.NotNil(t, o.Preconditions)
				require.EqualValues(t, "test-scanner", *o.Preconditions.UID)
				return c.Delete(ctx, obj, opts...)
			}})
			e.LogStream = func(_ context.Context, ns, pod, container string, _ *metav1.Time) (io.ReadCloser, error) {
				var logs bytes.Buffer
				if tc != "lost-log" {
					require.NoError(t, moverproto.WriteInventory(&logs, map[string]int{"entries": 1}))
				}
				return io.NopCloser(&logs), nil
			}
			out, err := e.Hosts.Filesystem(t.Context(), e.State.SourceConfig, "/data/old-pv", "inventory")
			if tc == "timezone" || tc == "two-paths" {
				require.NoError(t, err)
				require.JSONEq(t, `{"entries":1}`, out)
			} else {
				require.Error(t, err)
			}
			if tc == "timeout" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			var p corev1.Pod
			err = e.Client.Get(t.Context(), client.ObjectKey{Namespace: w.Namespace, Name: "km-scan-" + w.Volume.CopyID + "-source"}, &p)
			if tc == "foreign" {
				require.NoError(t, err)
			} else {
				require.True(t, apierrors.IsNotFound(err))
			}
		})
	}
}

func TestWatchNeedsSidecarAndEphemeralExit(t *testing.T) {
	for _, missing := range []string{"", "sidecar", "ephemeral"} {
		t.Run("missing-"+missing, func(t *testing.T) {
			e, w := instanceFixture(t)
			original := &w.Instance.Pod
			original.Spec.InitContainers = []corev1.Container{{Name: "logger", RestartPolicy: pointer(corev1.ContainerRestartPolicyAlways)}}
			original.Spec.EphemeralContainers = []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug"}}}
			p := original.DeepCopy()
			markTerminated(p)
			stopped := corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
			if missing != "sidecar" {
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "logger", State: stopped}}
			}
			if missing != "ephemeral" {
				p.Status.EphemeralContainerStatuses = []corev1.ContainerStatus{{Name: "debug", State: stopped}}
			}
			events := watch.NewRaceFreeFake()
			events.Delete(p)
			events.Stop()
			err := e.waitForExit(t.Context(), w, events)
			if missing == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "终止记录")
			}
		})
	}
}

func TestScanPreflightChecksEveryPendingVolumeBeforeEviction(t *testing.T) {
	e, w := instanceFixture(t)
	e.UsePodInspector()
	ctx := t.Context()
	require.ErrorContains(t, e.Preflight(ctx), "缺少卷扫描 Pod 日志读取器")
	e.LogStream = func(context.Context, string, string, string, *metav1.Time) (io.ReadCloser, error) {
		return nil, fmt.Errorf("preflight cannot stream a dry-run Pod")
	}
	denied := w.Volumes[1].PVC.Name
	var checked []string
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if p, ok := obj.(*corev1.Pod); ok && p.Labels[scanLabel] != "" {
				require.Equal(t, []string{metav1.DryRunAll}, (&client.CreateOptions{}).ApplyOptions(opts).DryRun)
				claim := p.Spec.Volumes[0].PersistentVolumeClaim
				require.NotNil(t, claim)
				require.True(t, claim.ReadOnly)
				checked = append(checked, claim.ClaimName)
				if claim.ClaimName == denied {
					return apierrors.NewForbidden(corev1.Resource("pods"), p.Name, fmt.Errorf("blocked by policy"))
				}
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	err := e.Apply(ctx, true)
	require.ErrorContains(t, err, "扫描 Pod 准入预检失败")
	require.True(t, apierrors.IsForbidden(err))
	require.ElementsMatch(t, []string{w.Volumes[0].PVC.Name, denied}, checked)
	denied, checked = "", nil
	require.NoError(t, e.Preflight(ctx))
	require.ElementsMatch(t, []string{w.Volumes[0].PVC.Name, w.Volumes[1].PVC.Name}, checked)
	var scans corev1.PodList
	require.NoError(t, e.Client.List(ctx, &scans, client.MatchingLabels{labelKey: e.State.ID}))
	require.Empty(t, scans.Items)
	require.True(t, w.Instance.EvictionRequestedAt.IsZero())
}

func TestScanCleanupOnlyRemovesMatchingPods(t *testing.T) {
	ctx := t.Context()
	e, w, _ := fixture(t)
	r := &podInspector{e: e}
	source, err := r.scanPod(ctx, w, e.State.SourceConfig, "inventory")
	require.NoError(t, err)
	target, err := r.scanPod(ctx, w, e.State.TargetConfig, "digest")
	require.NoError(t, err)
	source.UID = "pending-scan"
	target.UID, target.Spec.NodeName = "running-scan", e.State.Target.Name
	unrelated := businessPod(w, e.State.Source.Name)
	unrelated.Name, unrelated.UID = "copy-helper", "copy-helper-uid"
	unrelated.Labels = map[string]string{labelKey: e.State.ID}
	for _, p := range []*corev1.Pod{source, target, unrelated} {
		require.NoError(t, e.Client.Create(ctx, p))
	}
	require.NoError(t, r.cleanup(ctx))
	require.NoError(t, r.cleanup(ctx))
	var live corev1.Pod
	for _, p := range []*corev1.Pod{source, target} {
		require.True(t, apierrors.IsNotFound(e.Client.Get(ctx, client.ObjectKeyFromObject(p), &live)))
	}
	require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(unrelated), &live))
	require.Equal(t, unrelated.UID, live.UID)
}

func TestApplyPreservesDriftedScanPod(t *testing.T) {
	for _, change := range []string{"node", "writable", "command", "sidecar", "name"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			e, w := singleVolumeInstanceFixture(t)
			e.UsePodInspector()
			p, err := e.Hosts.(*podInspector).scanPod(ctx, volumeView(w, w.Volumes[0]), e.State.TargetConfig, "digest")
			require.NoError(t, err)
			switch change {
			case "node":
				p.Spec.NodeName = e.State.Source.Name
			case "writable":
				p.Spec.Containers[0].VolumeMounts[0].ReadOnly = false
			case "command":
				p.Spec.Containers[0].Command = []string{"sleep", "3600"}
			case "sidecar":
				p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "sidecar", Image: "extra:v1"})
			case "name":
				p.Name += "-other"
			}
			require.NoError(t, e.Client.Create(ctx, p))
			err = e.Apply(ctx, true)
			var live corev1.Pod
			require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(p), &live))
			require.Equal(t, p.UID, live.UID)
			require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(&w.Instance.Pod), &live))
			require.Equal(t, w.Instance.Pod.UID, live.UID)
			require.True(t, w.Instance.EvictionRequestedAt.IsZero())
			require.ErrorContains(t, err, "遗留扫描 Pod 与计划不符，拒绝删除")
		})
	}
}
