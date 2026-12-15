//go:build e2e

package e2e

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsapi "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"

	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

type fixture struct{ owner, claim types.UID }

func (r *run) createApp(t *testing.T, name string) fixture {
	t.Helper()
	label := map[string]string{"app": name}
	claim := core.PersistentVolumeClaim{
		ObjectMeta: meta.ObjectMeta{Name: "data"},
		Spec: core.PersistentVolumeClaimSpec{AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce}, StorageClassName: ptr.To(localClass),
			Resources: core.VolumeResourceRequirements{Requests: core.ResourceList{core.ResourceStorage: resource.MustParse("1Gi")}}},
	}
	// Only the initial claim selects a node. A nodeSelector on the template would prevent the move.
	first := claim.DeepCopy()
	first.Name = "data-" + name + "-0"
	first.Annotations = map[string]string{"volume.kubernetes.io/selected-node": *source}
	first, err := r.client.CoreV1().PersistentVolumeClaims(r.ns.Name).Create(r.ctx, first, meta.CreateOptions{})
	require.NoError(t, err)
	sts := &appsapi.StatefulSet{ObjectMeta: meta.ObjectMeta{Name: name}, Spec: appsapi.StatefulSetSpec{
		ServiceName: name, Replicas: ptr.To(int32(1)), Selector: &meta.LabelSelector{MatchLabels: label},
		VolumeClaimTemplates: []core.PersistentVolumeClaim{claim},
		Template: core.PodTemplateSpec{ObjectMeta: meta.ObjectMeta{Labels: label}, Spec: core.PodSpec{
			TerminationGracePeriodSeconds: ptr.To(int64(2)),
			Containers: []core.Container{{
				Name: "app", Image: toolassets.DefaultHelperImage, Command: []string{"sleep", "86400"},
				VolumeMounts: []core.VolumeMount{{Name: "data", MountPath: "/data"}},
				Resources:    core.ResourceRequirements{Requests: core.ResourceList{core.ResourceCPU: resource.MustParse("10m"), core.ResourceMemory: resource.MustParse("16Mi")}},
			}},
		}},
	}}
	sts, err = r.client.AppsV1().StatefulSets(r.ns.Name).Create(r.ctx, sts, meta.CreateOptions{})
	require.NoError(t, err)
	return fixture{sts.UID, first.UID}
}

func (r *run) ready(t *testing.T, name string) *core.Pod {
	t.Helper()
	var pod *core.Pod
	err := wait.PollUntilContextTimeout(r.ctx, time.Second, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		p, err := r.client.CoreV1().Pods(r.ns.Name).Get(ctx, name+"-0", meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		pod = p
		return p.DeletionTimestamp == nil && slices.ContainsFunc(p.Status.Conditions, func(c core.PodCondition) bool { return c.Type == core.PodReady && c.Status == core.ConditionTrue }), nil
	})
	require.NoError(t, err, "%s-0 not Ready in %s", name, r.ns.Name)
	return pod
}

// Run on the same node as the live RWO consumer. Only the initial check may
// seed a newly provisioned test volume. Subsequent checks are read-only.
func (r *run) checksum(t *testing.T, app *core.Pod, claim, file string, seed bool) string {
	t.Helper()
	node, err := r.client.CoreV1().Nodes().Get(r.ctx, app.Spec.NodeName, meta.GetOptions{})
	require.NoError(t, err)
	host := node.Labels[core.LabelHostname]
	require.NotEmpty(t, host)
	resources := core.ResourceRequirements{
		Requests: core.ResourceList{core.ResourceCPU: resource.MustParse("10m"), core.ResourceMemory: resource.MustParse("16Mi")},
		Limits:   core.ResourceList{core.ResourceCPU: resource.MustParse("250m"), core.ResourceMemory: resource.MustParse("64Mi")},
	}
	p := &core.Pod{ObjectMeta: meta.ObjectMeta{GenerateName: "checksum-"}, Spec: core.PodSpec{
		AutomountServiceAccountToken: ptr.To(false), RestartPolicy: core.RestartPolicyNever,
		NodeSelector: map[string]string{core.LabelHostname: host}, ActiveDeadlineSeconds: ptr.To(int64(120)),
		Volumes: []core.Volume{{Name: "data", VolumeSource: core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: claim, ReadOnly: !seed}}}},
		Containers: []core.Container{{
			Name: "checksum", Image: toolassets.DefaultHelperImage, Command: []string{"sha256sum", file}, Resources: resources,
			VolumeMounts: []core.VolumeMount{{Name: "data", MountPath: "/data", ReadOnly: true}},
		}},
	}}
	if seed {
		p.Spec.InitContainers = []core.Container{{
			Name: "seed", Image: toolassets.DefaultHelperImage, Command: []string{"dd", "if=/dev/urandom", "of=" + file, "bs=1M", "count=4"}, Resources: resources,
			VolumeMounts: []core.VolumeMount{{Name: "data", MountPath: "/data"}},
		}}
	}
	pods := r.client.CoreV1().Pods(r.ns.Name)
	p, err = pods.Create(r.ctx, p, meta.CreateOptions{})
	require.NoError(t, err)
	err = wait.PollUntilContextTimeout(r.ctx, time.Second, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		live, err := pods.Get(ctx, p.Name, meta.GetOptions{})
		if err != nil {
			return false, err
		}
		if live.UID != p.UID || live.Status.Phase == core.PodFailed || (live.Spec.NodeName != "" && live.Spec.NodeName != node.Name) {
			return false, fmt.Errorf("checksum pod %s changed or failed: %s", p.Name, live.Status.Message)
		}
		return live.Status.Phase == core.PodSucceeded, nil
	})
	require.NoError(t, err)
	raw, err := pods.GetLogs(p.Name, &core.PodLogOptions{Container: "checksum"}).DoRaw(r.ctx)
	require.NoError(t, err)
	require.NoError(t, pods.Delete(r.ctx, p.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &p.UID}}))
	require.NoError(t, wait.PollUntilContextTimeout(r.ctx, time.Second, time.Minute, true, func(ctx context.Context) (bool, error) {
		_, err := pods.Get(ctx, p.Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}))
	sum, _, _ := strings.Cut(string(raw), " ")
	return sum
}

type snapshot struct {
	pod, claim, pv types.UID
	node, sum      string
}

type binding struct {
	pv, claim   types.UID
	name, class string
}

func (r *run) inspect(t *testing.T, name, node, class string, initial *fixture) snapshot {
	t.Helper()
	p := r.ready(t, name)
	if node != "" {
		require.Equal(t, node, p.Spec.NodeName, name)
	}
	sts, err := r.client.AppsV1().StatefulSets(r.ns.Name).Get(r.ctx, name, meta.GetOptions{})
	require.NoError(t, err)
	require.True(t, meta.IsControlledBy(p, sts))
	require.Len(t, sts.Spec.VolumeClaimTemplates, 1)
	require.Equal(t, class, ptr.Deref(sts.Spec.VolumeClaimTemplates[0].Spec.StorageClassName, ""))
	claim, err := r.client.CoreV1().PersistentVolumeClaims(r.ns.Name).Get(r.ctx, "data-"+p.Name, meta.GetOptions{})
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(p.Spec.Volumes, func(v core.Volume) bool {
		return v.Name == "data" && v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim.Name
	}))
	require.Equal(t, core.ClaimBound, claim.Status.Phase)
	require.Equal(t, class, ptr.Deref(claim.Spec.StorageClassName, ""))
	pv, err := r.client.CoreV1().PersistentVolumes().Get(r.ctx, claim.Spec.VolumeName, meta.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, core.VolumeBound, pv.Status.Phase)
	b := binding{pv.UID, claim.UID, claim.Name, class}
	require.True(t, b.matches(pv, r.ns.Name), "unexpected binding for %s", pv.Name)
	require.False(t, pv.CreationTimestamp.Before(&r.ns.CreationTimestamp))
	provisioner := "rancher.io/local-path"
	if class == r.dest.Name {
		provisioner = r.dest.Provisioner
	}
	require.Equal(t, provisioner, pv.Annotations["pv.kubernetes.io/provisioned-by"])
	r.volumes[pv.Name] = b
	file := "/data/" + r.ns.Name + "-" + name
	// Write only once to the verified, newly created fixture. Restarts must never recreate data.
	if initial != nil {
		require.Equal(t, initial.owner, sts.UID)
		require.Equal(t, initial.claim, claim.UID)
		require.Equal(t, core.PersistentVolumeReclaimDelete, pv.Spec.PersistentVolumeReclaimPolicy)
	}
	sum := r.checksum(t, p, claim.Name, file, initial != nil)
	digest, err := hex.DecodeString(sum)
	require.NoError(t, err)
	require.Len(t, digest, 32)
	fmt.Printf("%s  node=%s  class=%s  pv=%s  sha256=%s\n", p.Name, p.Spec.NodeName, class, pv.Name, sum)
	return snapshot{p.UID, claim.UID, pv.UID, p.Spec.NodeName, sum}
}

func (b binding) matches(pv *core.PersistentVolume, ns string) bool {
	ref := pv.Spec.ClaimRef
	return pv.UID == b.pv && pv.Spec.StorageClassName == b.class && ref != nil && ref.Namespace == ns && ref.Name == b.name && ref.UID == b.claim
}

// Migration retains old data by design. Restore Delete only on this run's witnessed dynamic PVs.
func (r *run) cleanup(t *testing.T) {
	require.Len(t, r.volumes, 7)
	c := r.client.CoreV1()
	ns, err := c.Namespaces().Get(r.ctx, r.ns.Name, meta.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, r.ns.UID, ns.UID)
	var checked []*core.PersistentVolume
	for name, b := range r.volumes {
		pv, err := c.PersistentVolumes().Get(r.ctx, name, meta.GetOptions{})
		require.NoError(t, err)
		require.True(t, b.matches(pv, ns.Name), "refuse to reclaim changed PV %s", name)
		checked = append(checked, pv)
	}
	for _, pv := range checked {
		if pv.Spec.PersistentVolumeReclaimPolicy == core.PersistentVolumeReclaimDelete {
			continue
		}
		pv.Spec.PersistentVolumeReclaimPolicy = core.PersistentVolumeReclaimDelete
		_, err = c.PersistentVolumes().Update(r.ctx, pv, meta.UpdateOptions{})
		require.NoError(t, err)
	}
	require.NoError(t, c.Namespaces().Delete(r.ctx, ns.Name, meta.DeleteOptions{Preconditions: meta.NewUIDPreconditions(string(ns.UID))}))
	err = wait.PollUntilContextTimeout(r.ctx, 2*time.Second, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		_, err := c.Namespaces().Get(ctx, ns.Name, meta.GetOptions{})
		if !apierrors.IsNotFound(err) {
			return false, err
		}
		for name := range r.volumes {
			_, err = c.PersistentVolumes().Get(ctx, name, meta.GetOptions{})
			if !apierrors.IsNotFound(err) {
				return false, err
			}
		}
		return true, nil
	})
	require.NoError(t, err, "wait for namespace and test PVs to disappear")
	if *to == "" {
		require.NoError(t, r.client.StorageV1().StorageClasses().Delete(r.ctx, r.dest.Name, meta.DeleteOptions{Preconditions: meta.NewUIDPreconditions(string(r.dest.UID))}))
	}
}
