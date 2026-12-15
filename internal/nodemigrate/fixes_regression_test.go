package nodemigrate

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/watch"

	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestInspectorPreflightStopsBeforeClaimingNodes(t *testing.T) {
	e, _ := instanceFixture(t)
	e.Hosts = nil
	require.ErrorContains(t, e.Preflight(t.Context()), "卷扫描器未初始化")
	require.ErrorContains(t, e.Apply(t.Context(), true), "卷扫描器未初始化")
	for _, name := range []string{e.State.Source.Name, e.State.Target.Name} {
		var node corev1.Node
		require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Name: name}, &node))
		require.Empty(t, node.Annotations[labelKey])
	}
}

func TestNotReadyPodMigrationWithoutPrecopyAndHoldCleanup(t *testing.T) {
	t.Run("not-ready stateful pod with precopy=false succeeds", func(t *testing.T) {
		e, w := instanceFixture(t)
		e.State.Options.Precopy = false
		var pod corev1.Pod
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &pod))
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		require.NoError(t, e.Client.Status().Update(t.Context(), &pod))

		require.NoError(t, e.Apply(t.Context(), true))
		require.Equal(t, phaseStarted, w.Phase)
	})

	t.Run("eviction failure on not-ready pod removes hold", func(t *testing.T) {
		e, w := instanceFixture(t)
		e.State.Options.Precopy = false
		var pod corev1.Pod
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &pod))
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		require.NoError(t, e.Client.Status().Update(t.Context(), &pod))
		w.Instance.Pod = pod

		e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
			Watch: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) (watch.Interface, error) {
				return nil, errors.New("watch refused")
			},
		})
		require.ErrorContains(t, e.Apply(t.Context(), true), "watch refused")
		var policy admissionv1.ValidatingAdmissionPolicy
		getErr := e.Client.Get(t.Context(), types.NamespacedName{Name: holdName(e.State, w)}, &policy)
		require.True(t, apierrors.IsNotFound(getErr), "hold must be removed when stopInstance fails before eviction on a not-ready pod")
	})

	t.Run("refreshOnlinePrecopy skips stateless not-ready pod", func(t *testing.T) {
		e, w := instanceFixture(t)
		w.Volumes = nil
		w.Phase = phaseStopping
		var pod corev1.Pod
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &pod))
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		require.NoError(t, e.Client.Status().Update(t.Context(), &pod))
		require.NoError(t, e.refreshOnlinePrecopy(t.Context(), w))
	})
}

func TestLeasePermanentLossCancelsImmediately(t *testing.T) {
	oldInterval, oldGrace := leaseRenewInterval, leaseRenewGrace
	leaseRenewInterval = 15 * time.Millisecond
	leaseRenewGrace = 30 * time.Second
	t.Cleanup(func() {
		leaseRenewInterval = oldInterval
		leaseRenewGrace = oldGrace
	})

	e, _ := instanceFixture(t)
	started := time.Now()
	err := e.WithLease(t.Context(), func(runCtx context.Context) error {
		var lease coordinationv1.Lease
		require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: systemNamespace, Name: leaseName}, &lease))
		stolen := "another-migration/holder"
		lease.Spec.HolderIdentity = &stolen
		require.NoError(t, e.Client.Update(t.Context(), &lease))
		<-runCtx.Done()
		return runCtx.Err()
	})
	require.ErrorContains(t, err, "迁移锁所有权已改变")
	require.Less(t, time.Since(started), 2*time.Second, "permanent lease loss must cancel immediately without waiting 30s grace")
}

func TestEngineLogfConcurrentSafe(t *testing.T) {
	var buf bytes.Buffer
	e := &Engine{Output: &buf, State: &State{ID: "0123456789abcdef"}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 50 {
				e.logf("line=%d", i)
			}
		}()
	}
	wg.Wait()
	require.NotEmpty(t, buf.String())
}

func TestValidateInstanceAllowsRecreatedCompletedStatefulSetPod(t *testing.T) {
	e, w := instanceFixture(t)
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, phaseStarted, w.Phase)

	var pod corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: w.Namespace, Name: w.Instance.Pod.Name}, &pod))
	require.NoError(t, e.Client.Delete(t.Context(), &pod))
	recreated := pod.DeepCopy()
	recreated.ResourceVersion = ""
	recreated.UID = types.UID("recreated-sts-pod-uid")
	require.NoError(t, e.Client.Create(t.Context(), recreated))

	require.NoError(t, e.validateInstance(t.Context(), w))
}

func TestCleanupPodDeleteRetriesOnConflict(t *testing.T) {
	e, w := instanceFixture(t)
	v := w.Volumes[0]
	v.Phase = phasePrecopying
	view := volumeView(w, v)
	attemptID := "bbbb2222"
	prefix := "km-" + v.CopyID + "-" + attemptID
	helperPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: w.Namespace, Name: prefix + "-dst", UID: "pod-uid",
			Labels: nativeLabels(e.State, v.CopyID, attemptID, "target"),
		},
	}
	v.CopyAttempt = &CopyAttempt{
		ID: attemptID, SecretName: prefix + "-tls", SourceName: prefix + "-src", ServiceName: prefix + "-src", TargetName: prefix + "-dst",
		TargetUID: helperPod.UID,
	}
	require.NoError(t, e.Client.Create(t.Context(), helperPod))

	conflicts := 0
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if p, ok := obj.(*corev1.Pod); ok && p.Name == helperPod.Name && conflicts == 0 {
				conflicts++
				return apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, p.Name, errors.New("rv changed"))
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	copier := &nativeCopier{engine: e}
	require.NoError(t, copier.cleanup(t.Context(), e.State, view))
	require.Equal(t, 1, conflicts)
}

func TestHostnameLabelDifferentFromNodeName(t *testing.T) {
	source := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-old", UID: "old-uid", Labels: map[string]string{hostnameLabel: "old.internal.example"}},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			NodeInfo:   corev1.NodeSystemInfo{Architecture: "amd64", OperatingSystem: "linux"},
		},
	}
	target := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-new", UID: "new-uid", Labels: map[string]string{hostnameLabel: "new.internal.example"}},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			NodeInfo:   corev1.NodeSystemInfo{Architecture: "amd64", OperatingSystem: "linux"},
		},
	}
	require.NoError(t, validatePlanNodes(source, target))
	id := NodeIdentity{Name: target.Name, UID: target.UID, Hostname: nodeHostname(target)}
	require.Equal(t, "new.internal.example", id.Hostname)
	delete(target.Labels, hostnameLabel)
	require.Error(t, validatePlanNodes(source, target))
}
