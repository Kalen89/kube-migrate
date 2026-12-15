package storagemigrate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

func TestStoragePlanSelectsWorkloadClaims(t *testing.T) {
	for _, kind := range []string{kindDeployment, kindDaemonSet, kindStatefulSet} {
		t.Run(kind, func(t *testing.T) {
			c, options, _ := storageFixture(t, kind)
			plan, err := PlanStorage(t.Context(), c, options)
			if err != nil {
				t.Fatal(err)
			}
			loaded, err := LoadStorageMigration(options.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			if loaded.ID != plan.ID || loaded.Phase != phasePlanned || loaded.Volumes[0].PVC.Namespace != "app" {
				t.Fatalf("unexpected saved plan: %+v", loaded)
			}
			if kind == kindStatefulSet {
				if len(loaded.Volumes) != 2 || loaded.Volumes[0].PVC.Name != "data-service-0" ||
					loaded.Volumes[1].PVC.Name != "data-service-3" || len(loaded.Templates) != 1 || loaded.Templates[0] != "data" {
					t.Fatalf("active and dormant StatefulSet PVCs and template were expected")
				}
			} else if len(loaded.Volumes) != 1 || loaded.Volumes[0].PVC.Name != "data" {
				t.Fatalf("only the referenced claim should be selected")
			}
			var claims corev1.PersistentVolumeClaimList
			if err := c.List(t.Context(), &claims, client.InNamespace("app")); err != nil || len(claims.Items) != 6 {
				t.Fatalf("plan changed API objects: %v, PVC count %d", err, len(claims.Items))
			}
		})
	}
}

func TestStorageRejectsInvalidPullSecretNames(t *testing.T) {
	for _, tc := range []struct{ field, helper, mover string }{
		{field: "helper.pullSecret", helper: "app/secret", mover: "existing.mover"},
		{field: "mover.pullSecret", helper: "existing-helper", mover: "INVALID"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			c, o, _ := storageFixture(t, kindDeployment)
			invalid := o
			invalid.HelperPullSecret, invalid.MoverPullSecret = tc.helper, tc.mover
			_, err := PlanStorage(t.Context(), c, invalid)
			require.ErrorContains(t, err, tc.field)

			s, err := PlanStorage(t.Context(), c, o)
			require.NoError(t, err)
			s.Selection.HelperPullSecret, s.Selection.MoverPullSecret = tc.helper, tc.mover
			require.NoError(t, s.save())
			_, err = LoadStorageMigration(o.StatePath)
			require.ErrorContains(t, err, tc.field)
		})
	}
}

func TestStorageResumeAfterCopySkipsRegistryCredentials(t *testing.T) {
	for _, tc := range []struct{ phase, kind string }{
		{phase: phaseRecreating, kind: kindStatefulSet},
		{phase: phaseStarting, kind: kindDeployment},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			ctx := t.Context()
			c, o := newPrecopyCluster(t, tc.kind, corev1.ReadWriteOnce, false)
			o.Precopy = false
			s, err := PlanStorage(ctx, c, o)
			require.NoError(t, err)
			interrupted := errors.New("simulated interruption before resuming the controller")
			pausingClient := interceptor.NewClient(c, interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*appsv1.StatefulSet); ok && s.Phase == tc.phase {
						return interrupted
					}
					return c.Create(ctx, obj, opts...)
				},
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if _, ok := obj.(*appsv1.Deployment); ok && s.Phase == tc.phase {
						return interrupted
					}
					return c.Update(ctx, obj, opts...)
				},
			})
			require.ErrorIs(t, ApplyStorage(ctx, pausingClient, s, nil, nil, true, nil), interrupted)
			require.Equal(t, tc.phase, s.Phase)
			s.Selection.RegistryConfig = "unavailable.yaml"
			require.NoError(t, s.save())
			s, err = LoadStorageMigration(o.StatePath)
			require.NoError(t, err)
			loadAuth := func() ([]byte, error) {
				t.Fatal("a completed cutover must not load registry credentials")
				return nil, nil
			}
			var output bytes.Buffer
			stale := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Namespace: s.Selection.Namespace, Name: "km-pull-" + s.ID, Labels: map[string]string{labelKey: s.ID},
			}}
			require.NoError(t, c.Create(t.Context(), stale))
			require.NoError(t, ApplyStorage(ctx, c, s, &output, nil, true, loadAuth))
			require.Contains(t, output.String(), "发现任务残留的临时拉取 Secret "+stale.Namespace+"/"+stale.Name)
			require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(stale), &corev1.Secret{}))
			require.Equal(t, phaseValidated, s.Phase)
			require.NoError(t, ApplyStorage(ctx, c, s, nil, nil, true, loadAuth))
			require.NoError(t, VerifyStorage(ctx, c, s))
		})
	}
}

func TestStoragePlanRejectsForeignConsumer(t *testing.T) {
	c, options, _ := storageFixture(t, kindDeployment)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: "app", UID: "foreign"},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{testClaimVolume("data")}}}
	if err := c.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	if _, err := PlanStorage(t.Context(), c, options); err == nil {
		t.Fatal("plan accepted a PVC shared with another workload")
	}
}

func TestStoragePlanInfersSourceClass(t *testing.T) {
	for _, kind := range []string{kindDeployment, kindDaemonSet, kindStatefulSet} {
		t.Run(kind, func(t *testing.T) {
			c, options, _ := storageFixture(t, kind)
			options.From = ""
			_, err := PlanStorage(t.Context(), c, options)
			require.NoError(t, err)
			loaded, err := LoadStorageMigration(options.StatePath)
			require.NoError(t, err)
			require.Equal(t, "slow", loaded.Selection.From)
			require.Equal(t, types.UID("slow"), loaded.SourceClassUID)
			var names []string
			for _, volume := range loaded.Volumes {
				names = append(names, volume.PVC.Name)
			}
			if kind == kindStatefulSet {
				require.Equal(t, []string{"data-service-0", "data-service-3"}, names)
				require.Equal(t, []string{"data"}, loaded.Templates)
			} else {
				require.Equal(t, []string{"data"}, names)
			}
		})
	}
}

func TestStoragePlanHandlesAmbiguousOrMissingSourceClass(t *testing.T) {
	for _, tc := range []struct {
		name, explicit, wantError string
		dataClass, otherClass     *string
		noPVC                     bool
	}{
		{name: "all target", dataClass: pointer("fast"), otherClass: pointer("fast"), wantError: `所有 PVC 已使用目标 StorageClass "fast"`},
		{name: "no PVC", noPVC: true, wantError: "工作负载没有 PVC"},
		{name: "nil class", otherClass: pointer("fast"), wantError: "PVC app/data 未设置 StorageClass"},
		{name: "empty class", dataClass: pointer(""), otherClass: pointer("fast"), wantError: "PVC app/data 未设置 StorageClass"},
		{name: "distinct classes sorted", dataClass: pointer("z-class"), otherClass: pointer("a-class"), wantError: "多个源 StorageClass（a-class, z-class），请通过 --from"},
		{name: "explicit source ignores other class", explicit: "slow", dataClass: pointer("slow"), otherClass: pointer("different")},
		{name: "explicit source ignores unset class", explicit: "slow", dataClass: pointer("slow")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			options.From = tc.explicit
			if tc.noPVC {
				storageTemplate(owner).Spec.Volumes = nil
				require.NoError(t, c.Update(ctx, owner))
			} else {
				for name, class := range map[string]*string{"data": tc.dataClass, "already-fast": tc.otherClass} {
					var claim corev1.PersistentVolumeClaim
					require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: options.Namespace, Name: name}, &claim))
					claim.Spec.StorageClassName = class
					require.NoError(t, c.Update(ctx, &claim))
				}
			}
			state, err := PlanStorage(ctx, c, options)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Nil(t, state)
				require.NoFileExists(t, options.StatePath)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.explicit, state.Selection.From)
			require.Len(t, state.Volumes, 1)
			require.Equal(t, "data", state.Volumes[0].PVC.Name)
		})
	}
}

func TestStoragePlanInfersClassOfPodOnlyClaim(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	options.From = ""
	storageTemplate(owner).Spec.Volumes = []corev1.Volume{testClaimVolume("already-fast")}
	require.NoError(t, c.Update(ctx, owner))
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: options.Namespace, Name: "service-rs", UID: "service-rs-uid",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(owner, appsv1.SchemeGroupVersion.WithKind(kindDeployment))}}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: options.Namespace, Name: "service-pod", UID: "service-pod-uid",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))}},
		Spec: corev1.PodSpec{NodeName: "worker", Volumes: []corev1.Volume{testClaimVolume("data")}}}
	require.NoError(t, c.Create(ctx, rs))
	require.NoError(t, c.Create(ctx, pod))
	state, err := PlanStorage(ctx, c, options)
	require.NoError(t, err)
	require.Equal(t, "slow", state.Selection.From)
	require.Len(t, state.Volumes, 1)
	require.Equal(t, []string{"worker"}, state.Volumes[0].Nodes)
}

func TestStorageWorkflowPausesAndRestoresControllers(t *testing.T) {
	for _, kind := range []string{kindDeployment, kindDaemonSet, kindStatefulSet} {
		t.Run(kind, func(t *testing.T) {
			c, options, owner := storageFixture(t, kind)
			plan, err := PlanStorage(t.Context(), c, options)
			if err != nil {
				t.Fatal(err)
			}
			r := testStorageRunner(&simulatedStorageClient{Client: c}, plan, owner)
			r.Copier = testStorageCopier(func(ctx context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
				if err := r.assertStopped(ctx); err != nil {
					return err
				}
				w.Volume.CopySucceeded = true
				return nil
			})
			if err := r.run(t.Context()); err != nil {
				t.Fatal(err)
			}
			if plan.Phase != phaseValidated || r.verifyStorageClaims(t.Context()) != nil {
				t.Fatal("migration did not finish with the original PVC names in the target class")
			}
			require.NoError(t, VerifyStorage(t.Context(), c, plan))
			live, err := r.getController(t.Context())
			if err != nil || live.GetAnnotations()[storageHoldKey] != "" {
				t.Fatalf("controller did not resume: %v", err)
			}
			if kind != kindStatefulSet && live.GetUID() != owner.GetUID() {
				t.Fatal("controller should keep its original UID")
			}
		})
	}
}

type testStorageCopier func(context.Context, *nodemigrate.State, *nodemigrate.Workload) error

func (f testStorageCopier) Copy(ctx context.Context, state *nodemigrate.State, workload *nodemigrate.Workload) error {
	return f(ctx, state, workload)
}

func TestStorageSwitchAndResumeKeepOriginalPV(t *testing.T) {
	c, options, owner := storageFixture(t, kindDeployment)
	binder := &simulatedStorageClient{Client: c}
	s, err := PlanStorage(t.Context(), c, options)
	if err != nil {
		t.Fatal(err)
	}
	r := testStorageRunner(binder, s, owner)
	if err := r.pauseStorageController(t.Context()); err != nil {
		t.Fatal(err)
	}
	volume := &s.Volumes[0]
	target, pv := testClaim(volume.TemporaryPVC, options.To)
	target.Labels = map[string]string{labelKey: s.ID}
	if err := c.Create(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	target.Status.Phase = corev1.ClaimBound
	if err := c.Status().Update(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(t.Context(), pv); err != nil {
		t.Fatal(err)
	}
	volume.TargetPV, volume.TemporaryUID, volume.Phase = pv, target.UID, phaseVerified
	volume.BindingNode = "worker"
	if err := r.switchStorageVolume(t.Context(), volume); err == nil {
		t.Fatal("switch succeeded without copy completion")
	}
	var original corev1.PersistentVolumeClaim
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(&volume.PVC), &original); err != nil || original.UID != volume.PVC.UID {
		t.Fatalf("uncopied original PVC was removed: %v", err)
	}

	volume.CopySucceeded, s.Phase = true, phaseSwitching
	require.ErrorContains(t, r.switchStorageVolume(t.Context(), volume), "停写校验")
	record := &nodemigrate.Digest{Entries: 1, SHA256: strings.Repeat("a", 64)}
	volume.SourceDigest, volume.TargetDigest = record, record
	s.PodResourceVersion = "1" // The direct switch below represents a checkpoint after an observed copy.
	binder.failReplacement = true
	if err := r.switchStorageVolume(t.Context(), volume); err == nil {
		t.Fatal("simulated interruption did not stop the cutover")
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(&original), &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected the old PVC to be deleted before resuming: %v", err)
	}
	s, err = LoadStorageMigration(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	r = testStorageRunner(binder, s, owner)
	if err := r.run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := r.verifyStorageClaims(t.Context()); err != nil {
		t.Fatal(err)
	}
	var oldPV corev1.PersistentVolume
	if err := c.Get(t.Context(), client.ObjectKey{Name: s.Volumes[0].PV.Name}, &oldPV); err != nil {
		t.Fatal(err)
	}
	if oldPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || oldPV.Spec.ClaimRef.UID != original.UID {
		t.Fatal("original PV was not retained independently of the target")
	}
	if !claimInClass(&s.Volumes[0].PVC, options.From) {
		t.Fatal("checkpoint lost original PVC storage class")
	}
}

func TestStatefulSetRecreationChangesOnlySelectedClaimTemplates(t *testing.T) {
	c, options, owner := storageFixture(t, kindStatefulSet)
	s, err := PlanStorage(t.Context(), c, options)
	if err != nil {
		t.Fatal(err)
	}
	r := testStorageRunner(&simulatedStorageClient{Client: c}, s, owner)
	if err := r.pauseStorageController(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Phase = phaseRecreating
	if err := r.recreateStatefulSet(t.Context()); err != nil {
		t.Fatal(err)
	}
	if s.ReplacementUID == owner.GetUID() || !s.RecreateStarted {
		t.Fatal("expected a new controller UID and a durable recreation intent")
	}
	var replacement appsv1.StatefulSet
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(owner), &replacement); err != nil {
		t.Fatal(err)
	}
	if *replacement.Spec.Replicas != 0 || !claimInClass(&replacement.Spec.VolumeClaimTemplates[0], options.To) ||
		!claimInClass(&replacement.Spec.VolumeClaimTemplates[1], "different") {
		t.Fatalf("unexpected recreated StatefulSet: %+v", replacement.Spec)
	}
	if err := r.recreateStatefulSet(t.Context()); err != nil {
		t.Fatalf("retry should adopt the already recreated StatefulSet: %v", err)
	}
}

func TestStorageRejectsNewSourcePVCBeforeCopy(t *testing.T) {
	for _, phase := range []string{phasePlanned, phaseStopping, phaseStopped} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindStatefulSet)
			owner.(*appsv1.StatefulSet).Spec.Replicas = pointer(int32(2))
			if err := c.Update(ctx, owner); err != nil {
				t.Fatal(err)
			}
			s, err := PlanStorage(ctx, c, options)
			if err != nil {
				t.Fatal(err)
			}
			r := testStorageRunner(&simulatedStorageClient{Client: c}, s, owner)
			if phase != phasePlanned {
				if err := r.prepareStorage(ctx); err != nil {
					t.Fatal(err)
				}
				if err := r.setPhase(phaseStopping); err != nil {
					t.Fatal(err)
				}
			}
			if phase == phaseStopped {
				if err := r.pauseStorageController(ctx); err != nil {
					t.Fatal(err)
				}
				if err := r.setPhase(phaseStopped); err != nil {
					t.Fatal(err)
				}
			}
			claim, pv := testClaim("data-service-1", options.From)
			if err := c.Create(ctx, pv); err != nil {
				t.Fatal(err)
			}
			if err := c.Create(ctx, claim); err != nil {
				t.Fatal(err)
			}
			if err := r.run(ctx); err == nil || !strings.Contains(err.Error(), claim.Name) {
				t.Fatalf("expected changed source PVC inventory to be rejected: %v", err)
			}
			live, err := r.getController(ctx)
			wantHold, wantReplicas := "", int32(2)
			if phase == phaseStopped {
				wantHold, wantReplicas = s.ID, 0
			}
			if err != nil || live.GetAnnotations()[storageHoldKey] != wantHold || *live.(*appsv1.StatefulSet).Spec.Replicas != wantReplicas {
				t.Fatalf("PVC drift should leave the original replicas and hold unchanged: %v", err)
			}
		})
	}
}

func TestStorageResumeRejectsCopyWhenStopGenerationChanged(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	s, err := PlanStorage(ctx, c, options)
	if err != nil {
		t.Fatal(err)
	}
	binder := &simulatedStorageClient{Client: c}
	r := testStorageRunner(binder, s, owner)
	if err := r.prepareStorage(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.pauseStorageController(ctx); err != nil {
		t.Fatal(err)
	}
	r.Copier = testStorageCopier(func(_ context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
		w.Volume.CopySucceeded = true
		return nil
	})
	if err := r.copyStorageVolume(ctx, &s.Volumes[0]); err != nil {
		t.Fatal(err)
	}
	if err := r.setPhase(phaseSwitching); err != nil {
		t.Fatal(err)
	}
	var deployment appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKeyFromObject(owner), &deployment); err != nil {
		t.Fatal(err)
	}
	for _, replicas := range []int32{1, 0} {
		deployment.Spec.Replicas = &replicas
		deployment.Generation++
		if err := binder.Update(ctx, &deployment); err != nil {
			t.Fatal(err)
		}
		deployment.Status.ObservedGeneration = deployment.Generation
		if err := c.Status().Update(ctx, &deployment); err != nil {
			t.Fatal(err)
		}
	}
	reloaded, err := LoadStorageMigration(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.StoppedGeneration == nil || *reloaded.StoppedGeneration != *s.StoppedGeneration {
		t.Fatal("stop generation was not persisted")
	}
	r = testStorageRunner(binder, reloaded, owner)
	if err := r.run(ctx); err == nil || !strings.Contains(err.Error(), "generation") {
		t.Fatalf("expected resume to reject stale copy: %v", err)
	}
	for _, key := range []client.ObjectKey{client.ObjectKeyFromObject(&s.Volumes[0].PVC), {Namespace: options.Namespace, Name: s.Volumes[0].TemporaryPVC}} {
		if err := c.Get(ctx, key, &corev1.PersistentVolumeClaim{}); err != nil {
			t.Fatalf("stale-copy resume should leave both claims in place: %v", err)
		}
	}
}

func TestStorageRejectsStatefulSetWithOldRevisions(t *testing.T) {
	for _, staleStatus := range []bool{false, true} {
		name := "mixed revisions in status"
		if staleStatus {
			name = "old Pod despite converged status"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindStatefulSet)
			sts := owner.(*appsv1.StatefulSet)
			sts.Spec.UpdateStrategy = appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.RollingUpdateStatefulSetStrategyType, RollingUpdate: &appsv1.RollingUpdateStatefulSetStrategy{Partition: pointer(int32(1))},
			}
			if err := c.Update(ctx, sts); err != nil {
				t.Fatal(err)
			}
			sts.Status = appsv1.StatefulSetStatus{CurrentRevision: "old", UpdateRevision: "new", Replicas: 1}
			if staleStatus {
				sts.Status.CurrentRevision, sts.Status.UpdatedReplicas = "new", 1
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "service-0", Namespace: sts.Namespace, UID: "old-pod",
					OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind(kindStatefulSet))},
					Labels:          map[string]string{appsv1.ControllerRevisionHashLabelKey: "old"}}}
				if err := c.Create(ctx, pod); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Status().Update(ctx, sts); err != nil {
				t.Fatal(err)
			}
			if _, err := PlanStorage(ctx, c, options); err == nil || !strings.Contains(err.Error(), "版本") {
				t.Fatalf("expected recreation with an old revision to be rejected: %v", err)
			}
		})
	}
}

func TestStorageValidatesCopyImagesBeforeMigration(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	invalid := options
	invalid.MoverImage = " "
	if _, err := PlanStorage(ctx, c, invalid); err == nil || !strings.Contains(err.Error(), "--mover-image") {
		t.Fatalf("expected missing mover image to prevent planning: %v", err)
	}
	s, err := PlanStorage(ctx, c, options)
	if err != nil {
		t.Fatal(err)
	}
	for _, image := range []string{"", "bad image ref with spaces"} {
		s.Selection.MoverImage = image
		if err := ApplyStorage(ctx, c, s, nil, nil, true, nil); err == nil || !strings.Contains(err.Error(), "--mover-image") {
			t.Fatalf("expected an existing plan to validate image %q before execution: %v", image, err)
		}
	}
	var live appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKeyFromObject(owner), &live); err != nil || *live.Spec.Replicas != 1 || s.Phase != phasePlanned {
		t.Fatalf("invalid image should leave the workload and plan unchanged: %v", err)
	}
}

func TestStorageTargetSizePersistsAndAppliesToClaimsAndTemplates(t *testing.T) {
	for _, tc := range []struct {
		name, override, firstSize, secondSize, templateSize string
	}{
		{name: "keep each size", firstSize: "1Gi", secondSize: "4Gi", templateSize: "2Gi"},
		{name: "shrink and grow", override: "2Gi", firstSize: "2Gi", secondSize: "2Gi", templateSize: "2Gi"},
		{name: "shrink", override: "512Mi", firstSize: "512Mi", secondSize: "512Mi", templateSize: "512Mi"},
		{name: "grow", override: "5Gi", firstSize: "5Gi", secondSize: "5Gi", templateSize: "5Gi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindStatefulSet)
			if tc.override != "" {
				options.TargetSize = pointer(resource.MustParse(tc.override))
			}
			sts := owner.(*appsv1.StatefulSet)
			sts.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")}
			sts.Spec.VolumeClaimTemplates[1].Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("3Gi")}
			if err := c.Update(ctx, sts); err != nil {
				t.Fatal(err)
			}
			var second corev1.PersistentVolumeClaim
			secondName := client.ObjectKey{Namespace: options.Namespace, Name: "data-service-3"}
			if err := c.Get(ctx, secondName, &second); err != nil {
				t.Fatal(err)
			}
			second.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("4Gi")
			if err := c.Update(ctx, &second); err != nil {
				t.Fatal(err)
			}
			if _, err := PlanStorage(ctx, c, options); err != nil {
				t.Fatal(err)
			}
			state, err := LoadStorageMigration(options.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			if tc.override == "" {
				if state.Selection.TargetSize != nil || state.Version != storageStateVersion {
					t.Fatalf("unexpected checkpoint size override or version: %v, %d", state.Selection.TargetSize, state.Version)
				}
			} else if state.Selection.TargetSize == nil || state.Selection.TargetSize.String() != tc.override ||
				state.Version != storageStateVersion {
				t.Fatalf("unexpected checkpoint size override or version: %v, %d", state.Selection.TargetSize, state.Version)
			}
			r := testStorageRunner(&simulatedStorageClient{Client: c}, state, owner)
			expectedSizes := map[string]string{"data-service-0": tc.firstSize, "data-service-3": tc.secondSize}
			r.Copier = testStorageCopier(func(ctx context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
				var target corev1.PersistentVolumeClaim
				if err := c.Get(ctx, client.ObjectKey{Namespace: w.Namespace, Name: w.Volume.TemporaryPVC}, &target); err != nil {
					return err
				}
				if size := target.Spec.Resources.Requests.Storage().String(); size != expectedSizes[w.Volume.PVC.Name] {
					t.Fatalf("unexpected temporary PVC size: %s", size)
				}
				w.Volume.CopySucceeded = true
				return nil
			})
			if err := r.run(ctx); err != nil {
				t.Fatal(err)
			}
			for name, size := range expectedSizes {
				var claim corev1.PersistentVolumeClaim
				if err := c.Get(ctx, client.ObjectKey{Namespace: options.Namespace, Name: name}, &claim); err != nil {
					t.Fatal(err)
				}
				if got := claim.Spec.Resources.Requests.Storage().String(); got != size {
					t.Fatalf("PVC %s restored with size %s, want %s", name, got, size)
				}
			}
			live, err := r.getController(ctx)
			if err != nil {
				t.Fatal(err)
			}
			templates := live.(*appsv1.StatefulSet).Spec.VolumeClaimTemplates
			if templates[0].Spec.Resources.Requests.Storage().String() != tc.templateSize ||
				templates[1].Spec.Resources.Requests.Storage().String() != "3Gi" {
				t.Fatal("unexpected StatefulSet volume template sizes")
			}
			if state.Volumes[0].PVC.Spec.Resources.Requests.Storage().String() != "1Gi" ||
				state.Volumes[1].PVC.Spec.Resources.Requests.Storage().String() != "4Gi" {
				t.Fatal("source PVC snapshots were changed")
			}
		})
	}
}

func TestStorageKeepsWorkloadOnlineWhenProvisionedCapacityIsTooSmall(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	options.TargetSize = pointer(resource.MustParse("5Gi"))
	state, err := PlanStorage(ctx, c, options)
	if err != nil {
		t.Fatal(err)
	}
	binder := &simulatedStorageClient{Client: c, provisionedCapacity: pointer(resource.MustParse("4Gi"))}
	r := testStorageRunner(binder, state, owner)
	if err := r.run(ctx); err == nil || !strings.Contains(err.Error(), "容量 4Gi 小于请求的 5Gi") {
		t.Fatalf("expected target PV capacity to be rejected: %v", err)
	}
	var live appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKeyFromObject(owner), &live); err != nil {
		t.Fatal(err)
	}
	if state.Phase != phasePlanned || *live.Spec.Replicas != 1 || live.Annotations[storageHoldKey] != "" {
		t.Fatal("an undersized provisioned volume should leave the selected workload running")
	}
}

func TestStorageRejectsInsufficientMeasuredSpaceBeforeDowntime(t *testing.T) {
	for _, tc := range []struct {
		name, source, target, wantError string
	}{
		{"bytes", "2500000 2300000000 8", "0 0 1900000 100", "目标可用空间 1900000 KiB"},
		{"inodes", "100 1024 9", "0 0 200 8", "目标可用 inode 8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			options.TargetSize = pointer(resource.MustParse("2Gi"))
			state, err := PlanStorage(ctx, c, options)
			if err != nil {
				t.Fatal(err)
			}
			binder := &simulatedStorageClient{Client: c, sourceSpace: tc.source, targetSpace: tc.target}
			r := testStorageRunner(binder, state, owner)
			if err := r.run(ctx); err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("expected measured space to be rejected before stopping: %v", err)
			}
			var live appsv1.Deployment
			if err := c.Get(ctx, client.ObjectKeyFromObject(owner), &live); err != nil {
				t.Fatal(err)
			}
			if *live.Spec.Replicas != 1 || live.Annotations[storageHoldKey] != "" || state.StoppedGeneration != nil {
				t.Fatal("insufficient space should leave the workload running")
			}
			for _, suffix := range []string{"-source", "-target"} {
				key := client.ObjectKey{Namespace: options.Namespace, Name: "space-" + state.Volumes[0].TemporaryPVC + suffix}
				if err := c.Get(ctx, key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
					t.Fatalf("capacity probe Pod should be cleaned up: %v", err)
				}
			}
		})
	}
}

func TestMeasuredSpaceIncludesSparseFileLogicalSizeAndInodes(t *testing.T) {
	for _, tc := range []struct {
		name, source, target string
		wantError            bool
	}{
		{"fits in empty target", "1 1024 1", "0 0 1 1", false},
		{"6 GiB already copied into 10 GiB", "6291456 6442450944 600", "6291456 600 4194304 5", false},
		{"used and free bytes insufficient", "6291456 6442450944 600", "3145728 300 2097152 400", true},
		{"used and free inodes insufficient", "6291456 6442450944 600", "6291456 300 4194304 299", true},
		{"logical exceeds space", "1 1025 1", "0 0 1 1", true},
		{"allocated exceeds space", "2 1 1", "0 0 1 1", true},
		{"inodes exhausted", "1 1 3", "0 0 2 2", true},
		{"unknown inodes", "1 1 3", "0 0 2 unknown", false},
		{"invalid free inodes", "1 1 3", "0 0 2 -", true},
		{"invalid logical size", "1 -1 1", "0 0 1 1", true},
		{"missing measurements", "1 1 1", "1 1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkMeasuredSpace(tc.source, tc.target); (err != nil) != tc.wantError {
				t.Fatalf("unexpected capacity result: %v", err)
			}
		})
	}
}

func TestStorageResumeClearsItsLeftoverSpaceProbes(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	options.TargetSize = pointer(resource.MustParse("512Mi"))
	state, err := PlanStorage(ctx, c, options)
	if err != nil {
		t.Fatal(err)
	}
	binder := &simulatedStorageClient{Client: c}
	r := testStorageRunner(binder, state, owner)
	if err := r.prepareStorage(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.setPhase(phaseStopping); err != nil {
		t.Fatal(err)
	}
	v := &state.Volumes[0]
	source := spaceProbeMount{name: "source", claim: v.PVC.Name}
	target := spaceProbeMount{name: "target", claim: v.TemporaryPVC}
	stale := []*corev1.Pod{
		r.spaceProbePod(v, "-source", sourceSpaceProbe, source),
		r.spaceProbePod(v, "-target", targetSpaceProbe, target),
	}
	for _, pod := range stale {
		pod.UID = types.UID(pod.Name + "-interrupted")
		pod.Spec.NodeSelector = map[string]string{hostnameLabel: "previous-node"}
		if err := c.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	saved, err := LoadStorageMigration(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	r = testStorageRunner(binder, saved, owner)
	r.Copier = testStorageCopier(func(_ context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
		w.Volume.CopySucceeded = true
		return nil
	})
	if err := r.run(ctx); err != nil {
		t.Fatalf("resume failed to recover the interrupted capacity check: %v", err)
	}
	if saved.Phase != phaseValidated {
		t.Fatalf("resume stopped in phase %s", saved.Phase)
	}
	for _, pod := range stale {
		if err := c.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("leftover capacity probe %s should be cleaned up: %v", pod.Name, err)
		}
	}
}

func TestStorageMeasuresVolumesOnSeparateNodes(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDaemonSet)
	options.TargetSize = pointer(resource.MustParse("512Mi"))
	sourceNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "source-only", Labels: map[string]string{hostnameLabel: "source-hostname"}}}
	if err := c.Create(ctx, sourceNode); err != nil {
		t.Fatal(err)
	}
	sourcePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "source-consumer", Namespace: options.Namespace, UID: "source-consumer-uid",
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(owner, appsv1.SchemeGroupVersion.WithKind(kindDaemonSet))},
		},
		Spec: corev1.PodSpec{NodeName: sourceNode.Name, Volumes: []corev1.Volume{testClaimVolume("data")}},
	}
	if err := c.Create(ctx, sourcePod); err != nil {
		t.Fatal(err)
	}
	state, err := PlanStorage(ctx, c, options)
	if err != nil {
		t.Fatal(err)
	}
	binder := &simulatedStorageClient{Client: c}
	r := testStorageRunner(binder, state, owner)
	v := &state.Volumes[0]
	binder.scheduleProbe = func(pod *corev1.Pod) (string, error) {
		if len(pod.Spec.Volumes) != 1 || !pod.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly ||
			!pod.Spec.Containers[0].VolumeMounts[0].ReadOnly {
			return "", errors.New("expected exactly one read-only claim mount")
		}
		switch pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName {
		case v.PVC.Name:
			if pod.Spec.NodeSelector[hostnameLabel] != "source-hostname" {
				return "", errors.New("source probe must run on the actual RWO consumer node")
			}
			return sourceNode.Name, nil
		case v.TemporaryPVC:
			if len(pod.Spec.NodeSelector) != 0 {
				return "", errors.New("target probe must be free to schedule on the target PV node")
			}
			return "target-only", nil
		default:
			return "", errors.New("unexpected capacity probe claim")
		}
	}
	if err := r.checkVolumeSpace(ctx, v); err != nil {
		t.Fatalf("failed to measure source and target separately: %v", err)
	}
}

type reservationConflictClient struct {
	*simulatedStorageClient
	temporary   string
	targetPV    string
	originalPVC string
	after       string
}

func (c *reservationConflictClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if err := c.Client.Delete(ctx, obj, opts...); err != nil {
		return err
	}
	if _, ok := obj.(*corev1.PersistentVolumeClaim); !ok || obj.GetName() != c.temporary || c.after != "temporary delete" {
		return nil
	}
	return c.takeoverTarget(ctx, obj.GetNamespace())
}

func (c *reservationConflictClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if err := c.Client.Update(ctx, obj, opts...); err != nil {
		return err
	}
	pv, ok := obj.(*corev1.PersistentVolume)
	if !ok || pv.Name != c.targetPV || c.after != "reservation" {
		return nil
	}
	ref := pv.Spec.ClaimRef
	if ref == nil || ref.Name != c.originalPVC || ref.UID != "" {
		return nil
	}
	return c.takeoverTarget(ctx, ref.Namespace)
}

func (c *reservationConflictClient) takeoverTarget(ctx context.Context, namespace string) error {
	var pv corev1.PersistentVolume
	if err := c.Client.Get(ctx, client.ObjectKey{Name: c.targetPV}, &pv); err != nil {
		return err
	}
	pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: namespace, Name: "other", UID: "other"}
	return c.Client.Update(ctx, &pv)
}

func TestStorageChecksReservationBeforeDeletingOriginalPVC(t *testing.T) {
	for _, tc := range []struct {
		after, want string
	}{
		{"temporary delete", "目标 PV 已绑定到其他 PVC"},
		{"reservation", "目标 PV 未为原名 PVC 预留，或预留已改变"},
	} {
		t.Run(tc.after, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			state, err := PlanStorage(ctx, c, options)
			if err != nil {
				t.Fatal(err)
			}
			binder := &reservationConflictClient{simulatedStorageClient: &simulatedStorageClient{Client: c}, after: tc.after}
			r := testStorageRunner(binder, state, owner)
			if err := r.prepareStorage(ctx); err != nil {
				t.Fatal(err)
			}
			if err := r.pauseStorageController(ctx); err != nil {
				t.Fatal(err)
			}
			r.Copier = testStorageCopier(func(_ context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
				w.Volume.CopySucceeded = true
				return nil
			})
			v := &state.Volumes[0]
			if err := r.copyStorageVolume(ctx, v); err != nil {
				t.Fatal(err)
			}
			binder.temporary, binder.targetPV, binder.originalPVC = v.TemporaryPVC, v.TargetPV.Name, v.PVC.Name
			if err := r.switchStorageVolume(ctx, v); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected a target reservation conflict: %v", err)
			}
			var original corev1.PersistentVolumeClaim
			if err := c.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &original); err != nil {
				t.Fatal(err)
			}
			if original.UID != v.PVC.UID || original.Spec.VolumeName != v.PV.Name {
				t.Fatal("a target reservation conflict changed the original PVC")
			}
		})
	}
}

func TestStoragePreservesSourceIfCopyCannotFit(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	options.TargetSize = pointer(resource.MustParse("512Mi"))
	state, err := PlanStorage(ctx, c, options)
	if err != nil {
		t.Fatal(err)
	}
	r := testStorageRunner(&simulatedStorageClient{Client: c}, state, owner)
	copyErr := errors.New("copy failed: no space left")
	r.Copier = testStorageCopier(func(ctx context.Context, state *nodemigrate.State, volume *nodemigrate.Workload) error {
		return copyErr
	})
	if err := r.run(ctx); !errors.Is(err, copyErr) {
		t.Fatalf("expected a copy failure, got %v", err)
	}
	volume := &state.Volumes[0]
	var claim corev1.PersistentVolumeClaim
	if err := c.Get(ctx, client.ObjectKeyFromObject(&volume.PVC), &claim); err != nil {
		t.Fatal(err)
	}
	if state.Phase != phaseStopped || claim.UID != volume.PVC.UID || claim.Spec.VolumeName != volume.PV.Name ||
		claim.Spec.Resources.Requests.Storage().String() != "1Gi" {
		t.Fatal("failed copy changed the original PVC binding")
	}
}

func storageFixture(t *testing.T, kind string) (client.Client, StorageOptions, client.Object) {
	t.Helper()
	o := StorageOptions{Options: nodemigrate.Options{
		StatePath: filepath.Join(t.TempDir(), "storage.json"), MoverImage: toolassets.DefaultMoverImage,
	},
		Namespace: "app", Kind: kind, Name: "service", From: "slow", To: "fast"}
	meta := metav1.ObjectMeta{Name: o.Name, Namespace: o.Namespace, UID: "service-uid", Labels: map[string]string{"app": "test"}}
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{Volumes: []corev1.Volume{testClaimVolume("data"), testClaimVolume("already-fast")}}}
	var owner client.Object
	switch kind {
	case kindDeployment:
		owner = &appsv1.Deployment{ObjectMeta: meta, Spec: appsv1.DeploymentSpec{Replicas: pointer(int32(1)), Template: template}}
	case kindDaemonSet:
		owner = &appsv1.DaemonSet{ObjectMeta: meta, Spec: appsv1.DaemonSetSpec{Template: template}}
	case kindStatefulSet:
		owner = &appsv1.StatefulSet{ObjectMeta: meta, Spec: appsv1.StatefulSetSpec{Replicas: pointer(int32(1)),
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
				{ObjectMeta: metav1.ObjectMeta{Name: "data"}, Spec: corev1.PersistentVolumeClaimSpec{StorageClassName: &o.From}},
				{ObjectMeta: metav1.ObjectMeta{Name: "cache"}, Spec: corev1.PersistentVolumeClaimSpec{StorageClassName: pointer("different")}},
			}}}
	}
	objects := []client.Object{owner,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system", UID: "cluster"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: o.Namespace, UID: "namespace"}},
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: o.Namespace}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", Labels: map[string]string{hostnameLabel: "worker"}}},
	}
	for _, class := range []string{o.From, o.To} {
		objects = append(objects, &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: class, UID: types.UID(class)}, Provisioner: "example.test/driver"})
	}
	for _, name := range []string{"data", "data-service-0", "data-service-3", "data-service-01", "unrelated", "already-fast"} {
		class := o.From
		if name == "already-fast" {
			class = o.To
		}
		pvc, pv := testClaim(name, class)
		objects = append(objects, pvc, pv)
	}
	return fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(objects...).Build(), o, owner
}

func testClaim(name, class string) (*corev1.PersistentVolumeClaim, *corev1.PersistentVolume) {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "app", UID: types.UID("pvc-" + name)},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-" + name, StorageClassName: &class,
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}}},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: pvc.Spec.VolumeName, UID: types.UID("pv-" + name)},
		Spec: corev1.PersistentVolumeSpec{StorageClassName: class, PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
			ClaimRef: &corev1.ObjectReference{Name: pvc.Name, Namespace: pvc.Namespace, UID: pvc.UID}}}
	return pvc, pv
}

func testClaimVolume(name string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: name}}}
}

func testStorageRunner(c client.Client, s *StorageMigration, owner client.Object) *storageRunner {
	return newStorageRunner(c, s, owner.DeepCopyObject().(client.Object))
}

type simulatedStorageClient struct {
	verifyMessage   func(*corev1.Pod) string
	protocolMessage func(*corev1.Pod) string
	client.Client
	failReplacement     bool
	provisionedCapacity *resource.Quantity
	sourceSpace         string
	targetSpace         string
	scheduleProbe       func(*corev1.Pod) (string, error)
}

func (c *simulatedStorageClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if pods, ok := list.(*corev1.PodList); ok && pods.ResourceVersion == "" {
		pods.ResourceVersion = "1"
	}
	return nil
}

func (c *simulatedStorageClient) Watch(ctx context.Context, list client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
	return c.Client.(client.WithWatch).Watch(ctx, list, opts...)
}

func (c *simulatedStorageClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	switch obj := obj.(type) {
	case *corev1.PersistentVolumeClaim:
		if c.failReplacement {
			c.failReplacement = false
			return context.DeadlineExceeded
		}
		obj.UID = types.UID("new-" + obj.Name)
		if obj.Spec.VolumeName == "" {
			return c.provision(ctx, obj, opts...)
		}
	case *appsv1.StatefulSet:
		obj.UID = "replacement"
	case *corev1.Pod:
		obj.UID = types.UID(obj.Name)
		if len(obj.Spec.SchedulingGates) != 0 {
			return c.Client.Create(ctx, obj, opts...)
		}
		obj.Spec.NodeName = "worker"
		protocol := len(obj.Spec.Containers[0].Command) > 1 && obj.Spec.Containers[0].Command[1] == "protocol"
		if protocol {
			var nodes corev1.NodeList
			if err := c.Client.List(ctx, &nodes, client.MatchingLabels(obj.Spec.NodeSelector)); err != nil {
				return err
			}
			if len(nodes.Items) != 1 {
				return errors.New("protocol probe expected exactly one worker")
			}
			obj.Spec.NodeName = nodes.Items[0].Name
		}
		probe := obj.Spec.Containers[0].Name == "space"
		if probe && c.scheduleProbe != nil {
			node, err := c.scheduleProbe(obj)
			if err != nil {
				return err
			}
			obj.Spec.NodeName = node
		}
		if err := c.Client.Create(ctx, obj, opts...); err != nil {
			return err
		}
		obj.Status.Phase = corev1.PodRunning
		if protocol {
			obj.Status.Phase = corev1.PodSucceeded
			message := string(moverproto.RuntimeInfo())
			if c.protocolMessage != nil {
				message = c.protocolMessage(obj)
			}
			obj.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: storageMetaContainer, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: message}}}}
		}
		if cmd := obj.Spec.Containers[0].Command; len(cmd) > 1 && cmd[1] == "verify" {
			message := fmt.Sprintf(`{"version":%d,"entries":1,"sha256":"%s"}`, filesystem.Version, strings.Repeat("a", 64))
			if c.verifyMessage != nil {
				message = c.verifyMessage(obj)
			}
			obj.Status.Phase = corev1.PodSucceeded
			obj.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: storageMetaContainer, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: message}}}}
		}
		if probe {
			message := c.sourceSpace
			if message == "" {
				message = "100 1024 1"
			}
			if strings.HasSuffix(obj.Name, "-target") {
				message = c.targetSpace
				if message == "" {
					message = "0 0 200 10"
				}
			}
			obj.Status.Phase = corev1.PodSucceeded
			obj.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: "space", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: message}},
			}}
		}
		return c.Client.Status().Update(ctx, obj)
	}
	return c.Client.Create(ctx, obj, opts...)
}

func (c *simulatedStorageClient) provision(ctx context.Context, claim *corev1.PersistentVolumeClaim, opts ...client.CreateOption) error {
	if err := c.Client.Create(ctx, claim, opts...); err != nil {
		return err
	}
	_, pv := testClaim(claim.Name, *claim.Spec.StorageClassName)
	pv.Annotations = map[string]string{provisionedBy: "example.test/driver"}
	pv.Spec.ClaimRef.UID = claim.UID
	pv.Spec.Capacity = claim.Spec.Resources.Requests.DeepCopy()
	if c.provisionedCapacity != nil {
		pv.Spec.Capacity[corev1.ResourceStorage] = c.provisionedCapacity.DeepCopy()
	}
	pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: "example.test/driver", VolumeHandle: pv.Name}
	if err := c.Client.Create(ctx, pv); err != nil {
		return err
	}
	claim.Spec.VolumeName = pv.Name
	if err := c.Client.Update(ctx, claim); err != nil {
		return err
	}
	claim.Status.Phase = corev1.ClaimBound
	return c.Client.Status().Update(ctx, claim)
}

func (c *simulatedStorageClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if err := c.Client.Update(ctx, obj, opts...); err != nil {
		return err
	}
	if volume, ok := obj.(*corev1.PersistentVolume); ok && volume.Spec.ClaimRef != nil {
		ref := volume.Spec.ClaimRef
		var claim corev1.PersistentVolumeClaim
		if err := c.Client.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, &claim); err == nil && claim.UID == ref.UID {
			claim.Status.Phase = corev1.ClaimBound
			return c.Client.Status().Update(ctx, &claim)
		}
	}
	switch w := obj.(type) {
	case *appsv1.Deployment:
		w.Status.Replicas, w.Status.ReadyReplicas = *w.Spec.Replicas, *w.Spec.Replicas
		return c.Client.Status().Update(ctx, w)
	case *appsv1.StatefulSet:
		w.Status.Replicas, w.Status.ReadyReplicas = *w.Spec.Replicas, *w.Spec.Replicas
		return c.Client.Status().Update(ctx, w)
	}
	return nil
}

func TestStorageVerificationBlocksRebindUntilRetry(t *testing.T) {
	for _, tc := range []struct{ mode, failure, want string }{
		{"strict", "mismatch", "文件摘要不一致"},
		{"fast", "mismatch", "卷结构不一致"},
		{"strict", "empty", "未返回校验摘要"},
		{"fast", "invalid", "格式无效"},
	} {
		t.Run(tc.mode+"-"+tc.failure, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			options.VerificationMode = tc.mode
			plan, err := PlanStorage(ctx, c, options)
			require.NoError(t, err)
			fake := &simulatedStorageClient{Client: c}
			fake.verifyMessage = func(pod *corev1.Pod) string {
				d := "a"
				if strings.HasSuffix(pod.Name, "-target") {
					switch tc.failure {
					case "empty":
						return ""
					case "invalid":
						return "{}"
					case "mismatch":
						d = "b"
					}
				}
				return fmt.Sprintf(`{"version":%d,"entries":1,"sha256":"%s"}`, filesystem.Version, strings.Repeat(d, 64))
			}
			copies := 0
			copier := testStorageCopier(func(_ context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
				copies++
				w.Volume.CopySucceeded = true
				return nil
			})
			r := testStorageRunner(fake, plan, owner)
			r.Copier = copier
			require.ErrorContains(t, r.run(ctx), tc.want)
			var original corev1.PersistentVolumeClaim
			v := &plan.Volumes[0]
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &original))
			require.Equal(t, v.PVC.UID, original.UID)
			require.False(t, v.CopySucceeded)
			require.Empty(t, v.NewPVCUID)
			require.NoError(t, r.assertStopped(ctx))
			resumed, err := LoadStorageMigration(options.StatePath)
			require.NoError(t, err)
			fake.verifyMessage = nil
			r = testStorageRunner(fake, resumed, owner)
			r.Copier = copier
			require.NoError(t, r.run(ctx))
			require.Equal(t, 2, copies)
			require.True(t, resumed.Volumes[0].Verified(tc.mode))
			require.Equal(t, phaseValidated, resumed.Phase)
		})
	}
}

func TestStorageRejectsIncompatibleCheckpointsBeforeConnecting(t *testing.T) {
	for _, version := range []int{0, 1, 2, 3, storageStateVersion + 1} {
		s := &StorageMigration{Version: version}
		require.ErrorContains(t, ApplyStorage(t.Context(), nil, s, nil, nil, true, nil), "不支持")
		require.ErrorContains(t, VerifyStorage(t.Context(), nil, s), "不支持")
	}
}

func (r *storageRunner) switchStorageVolume(ctx context.Context, v *StorageVolume) error {
	return r.switchStorageVolumeChecked(ctx, v, func(context.Context) error { return nil })
}

func TestStorageRejectsStaleMoverBeforeHold(t *testing.T) {
	for _, tc := range []struct {
		node, message string
		online        bool
	}{
		{"source-id", "", true},
		{"worker", `{"io.kube-migrate.protocol":"3","io.kube-migrate.transport":"mtls"}`, false},
	} {
		t.Run(tc.node, func(t *testing.T) {
			c, options := newPrecopyCluster(t, kindDeployment, corev1.ReadWriteOnce, true)
			options.Precopy = tc.online
			options.MoverImage = "registry.example.com/test/mover:v0.2.0"
			var failed int
			c.protocolMessage = func(pod *corev1.Pod) string {
				require.Empty(t, pod.Spec.Volumes)
				require.Empty(t, pod.Spec.Containers[0].VolumeMounts)
				require.Equal(t, options.MoverImage, pod.Spec.Containers[0].Image)
				if pod.Spec.NodeName == tc.node {
					failed++
					return tc.message
				}
				return string(moverproto.RuntimeInfo())
			}
			s, err := PlanStorage(t.Context(), c, options)
			require.NoError(t, err)
			for attempt := 1; attempt <= 2; attempt++ {
				err := ApplyStorage(t.Context(), c, s, nil, nil, true, nil)
				require.ErrorContains(t, err, "mover 协议预检失败")
				require.Equal(t, attempt, failed)
				require.Empty(t, c.scales)
				require.Empty(t, c.atHold)
				require.Empty(t, c.targets)
				s, err = LoadStorageMigration(options.StatePath)
				require.NoError(t, err)
			}
		})
	}
}

func TestIdleVolumeProbesPVTopologyBeforeCopy(t *testing.T) {
	c, options := newPrecopyCluster(t, kindDeployment, corev1.ReadWriteOnce, false)
	ctx := t.Context()
	var pvc corev1.PersistentVolumeClaim
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: options.Namespace, Name: "data"}, &pvc))
	var pv corev1.PersistentVolume
	require.NoError(t, c.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, &pv))
	pv.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
		MatchExpressions: []corev1.NodeSelectorRequirement{{Key: hostnameLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{"worker"}}},
	}}}}
	require.NoError(t, c.Update(ctx, &pv))
	probed := false
	c.protocolMessage = func(p *corev1.Pod) string {
		if p.Spec.Affinity != nil {
			require.Equal(t, pv.Spec.NodeAffinity.Required, p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
			require.Empty(t, p.Spec.Volumes)
			probed = true
		}
		return string(moverproto.RuntimeInfo())
	}
	s, err := PlanStorage(ctx, c, options)
	require.NoError(t, err)
	require.NoError(t, ApplyStorage(ctx, c, s, nil, nil, true, nil))
	require.True(t, probed)
	require.Len(t, c.sources, 1)
	require.Equal(t, "worker", c.sources[0].Spec.NodeSelector[hostnameLabel])
}

func TestConsumerMoveBeforeHoldWithPrecopyOff(t *testing.T) {
	ctx := t.Context()
	c, options := newPrecopyCluster(t, kindDeployment, corev1.ReadWriteOnce, true)
	options.Precopy = false
	s, err := PlanStorage(ctx, c, options)
	require.NoError(t, err)
	c.protocolMessage = func(*corev1.Pod) string { return "" }
	require.ErrorContains(t, ApplyStorage(ctx, c, s, nil, nil, true, nil), "mover 协议预检失败")
	c.protocolMessage = nil
	s, err = LoadStorageMigration(options.StatePath)
	require.NoError(t, err)
	require.NoError(t, c.Delete(ctx, c.consumer))
	next := c.consumer.DeepCopy()
	next.Name, next.ResourceVersion, next.UID, next.Spec.NodeName = "replacement", "", "replacement", "worker"
	require.NoError(t, c.Client.Create(ctx, next))
	require.ErrorContains(t, ApplyStorage(ctx, c, s, nil, nil, true, nil), "消费者节点已改变")
	require.Empty(t, c.scales)
	require.Empty(t, c.atHold)
}

func TestStorageUsesExistingSecretForMigrationPods(t *testing.T) {
	c, o := newPrecopyCluster(t, kindDeployment, corev1.ReadWriteOnce, true)
	o.MoverPullSecret = "km-read"
	o.HelperPullSecret = "km-helper"
	want := []corev1.LocalObjectReference{{Name: o.MoverPullSecret}}
	o.MoverImage = "reg.example/team/mover:v0.4.0"
	c.protocolMessage = func(p *corev1.Pod) string {
		require.Equal(t, want, p.Spec.ImagePullSecrets)
		return string(moverproto.RuntimeInfo())
	}
	s, err := PlanStorage(t.Context(), c, o)
	require.NoError(t, err)
	require.NoError(t, ApplyStorage(t.Context(), c, s, nil, nil, true, nil))
	require.NotEmpty(t, c.sources)
	require.NotEmpty(t, c.targets)
	for _, pods := range [][]*corev1.Pod{c.sources, c.targets} {
		for _, p := range pods {
			require.Equal(t, want, p.Spec.ImagePullSecrets)
			require.Equal(t, o.MoverImage, p.Spec.Containers[0].Image)
		}
	}
}
