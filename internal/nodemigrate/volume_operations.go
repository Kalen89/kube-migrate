package nodemigrate

import (
	"context"

	corev1 "k8s.io/api/core/v1"
)

// OperationLabel identifies resources created by a specific migration.
const OperationLabel = labelKey

// BindReplacement writes the replacement class and resources without changing
// the source snapshot.
func (o *Engine) BindReplacement(ctx context.Context, w *Workload, pv *corev1.PersistentVolume, class string, resources corev1.VolumeResourceRequirements) error {
	engine := &Engine{
		Client:          o.Client,
		AdmissionProbe:  o.AdmissionProbe,
		AdmissionProbes: o.AdmissionProbes,
		Hosts:           o.Hosts,
		Copier:          o.Copier,
		Output:          o.Output,
		Progress:        o.Progress,
		State:           o.State,
	}
	original := w.Volume
	volume := *original
	volume.PVC.Spec.StorageClassName = &class
	volume.PVC.Spec.Resources = resources
	workload := *w
	workload.Volume = &volume
	engine.Save = func(state *State) error {
		original.NewPVCUID = volume.NewPVCUID
		return o.Save(state)
	}
	return engine.bindClaimOnPV(ctx, &workload, pv, true)
}

// ResetStorageCopy discards a previous copy result before storage migration retries.
func (o *Engine) ResetStorageCopy(ctx context.Context, w *Workload) error {
	v := w.Volume
	c := &nativeCopier{engine: o}
	if err := c.cleanup(ctx, o.State, w); err != nil {
		return err
	}
	v.CopyRuntimeMillis, v.CopyCleanup, v.CopyAttempt = nil, nil, nil
	v.CopySucceeded = false
	v.SourceTree, v.TargetTree, v.SourceDigest, v.TargetDigest = nil, nil, nil, nil
	return nil
}

func WritePrivateCheckpoint(path string, state any) error {
	return writePrivateJSON(path, state)
}

func BindingPodMountsOnly(pod *corev1.Pod, claim string) bool {
	return safeHelperVolumes(pod, claim)
}

func PVMatchesNode(pv *corev1.PersistentVolume, node *corev1.Node) bool {
	if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
		return true
	}
	affinity := &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: pv.Spec.NodeAffinity.Required}}
	return nodeAffinitySelects(affinity, node.Labels, node.Name)
}

func PersistentVolumePath(pv *corev1.PersistentVolume) (string, error) {
	return volumePath(pv)
}
