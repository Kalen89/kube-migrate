package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/storagemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

func TestStoragePlanInfersSourceAndPrintsNextStep(t *testing.T) {
	for _, tc := range []struct {
		name, stateFlag, wantPath string
	}{
		{name: "default", wantPath: ".kube-migrate/storage.json"},
		{name: "custom", stateFlag: "private plans/storage.json", wantPath: "private plans/storage.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			pvc, pv := storageCLIBinding("slow")
			cmd := storageCLIWithClient(storageCLIClient(pvc, pv))
			var out, stderr bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&stderr)
			args := []string{"storage", "plan", "-n", "app", "--workload", "deployment/db", "--to", "fast", "--kubeconfig", "unused"}
			if tc.stateFlag != "" {
				args = append(args, "--state", tc.stateFlag)
			}
			cmd.SetArgs(args)
			require.NoError(t, cmd.Execute(), stderr.String())

			path, err := filepath.Abs(tc.wantPath)
			require.NoError(t, err)
			state, err := storagemigrate.LoadStorageMigration(path)
			require.NoError(t, err)
			require.Equal(t, 4, state.Version)
			require.True(t, state.Selection.Precopy)
			require.Equal(t, 1, state.Selection.PrecopyRounds)
			require.Equal(t, int64(262144), state.Selection.RsyncBandwidthLimit)
			require.Equal(t, "slow", state.Selection.From)
			require.Contains(t, out.String(), "Deployment app/db  slow → fast  planned\n")
			require.Contains(t, out.String(), "状态文件："+path+"\n")
			require.Contains(t, out.String(), "检查点已自动生成："+path+"\n")
			next := "下一步：" + cli.ShellArg(os.Args[0]) + " storage apply --allow-downtime"
			if tc.stateFlag != "" {
				next += " --state " + cli.ShellArg(path)
			}
			require.Contains(t, out.String(), next+"\n")
		})
	}
}

func TestStorageStatusRejectsPreviousVersions(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int
	}{
		{"original", 1},
		{"target size", 2},
		{"precopy", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "storage.json")
			pvc, pv := storageCLIBinding("slow")
			state := saveStorageCLIPlan(t, path, storageCLIClient(pvc, pv))
			state.Version = tc.version
			switch tc.version {
			case 2:
				state.Selection.TargetSize = ptr.To(resource.MustParse("2Gi"))
			case 3:
				state.Selection.Precopy, state.Selection.PrecopyRounds = true, 2
			}
			require.NoError(t, nodemigrate.WritePrivateCheckpoint(path, state))
			cmd := storageCLIWithClient(nil)
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetArgs([]string{"storage", "status", "--state", path})
			require.ErrorContains(t, cmd.Execute(), "检查点")
			require.Empty(t, out.String())
		})
	}
}

func TestStorageVerifyRequiresValidatedCheckpoint(t *testing.T) {
	for _, phase := range []string{"planned", "validated"} {
		t.Run(phase, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "private", "storage.json")
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
			pvc, pv := storageCLIBinding("slow")
			c := storageCLIClient(pvc, pv)
			state := saveStorageCLIPlan(t, path, c)
			if phase == "validated" {
				replacement, targetPV := storageCLIBinding("fast")
				c = storageCLIClient(replacement, targetPV)
				state.Phase = phase
				volume := &state.Volumes[0]
				volume.Phase = "switched"
				volume.CopySucceeded = true
				d := &nodemigrate.Digest{Entries: 1, SHA256: fmt.Sprintf("%064x", 1)}
				if state.Selection.VerificationMode == "fast" {
					volume.SourceTree, volume.TargetTree = d, d
				} else {
					volume.SourceDigest, volume.TargetDigest = d, d
				}
				volume.TargetPV = targetPV
				volume.TemporaryUID = "temporary-pvc-uid"
				volume.BindingNode = "worker"
				volume.NewPVCUID = replacement.UID
				require.NoError(t, nodemigrate.WritePrivateCheckpoint(path, state))
			}

			var out, stderr bytes.Buffer
			cmd := storageCLIWithClient(c)
			cmd.SetOut(&out)
			cmd.SetErr(&stderr)
			cmd.SetArgs([]string{"storage", "verify", "--state", path})
			err := cmd.Execute()
			require.Empty(t, stderr.String())
			if phase == "planned" {
				require.ErrorContains(t, err, "StorageClass 迁移尚未完成（阶段 planned），请先执行 resume")
				require.ErrorContains(t, err, path)
				require.Empty(t, out.String())
				return
			}
			require.NoError(t, err)
			require.Contains(t, out.String(), "Deployment app/db  slow → fast  validated\n")
			require.Contains(t, out.String(), "状态文件："+path+"\n")
		})
	}
}

func storageCLIWithClient(c client.WithWatch) *cobra.Command {
	fakeConnect := func(storagemigrate.StorageOptions) (client.WithWatch, *rest.Config, error) {
		return c, nil, nil
	}
	root := &cobra.Command{Use: "kube-migrate", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(newStorageCommand(fakeConnect))
	return root
}

func saveStorageCLIPlan(t *testing.T, path string, c client.Client) *storagemigrate.StorageMigration {
	t.Helper()
	state, err := storagemigrate.PlanStorage(t.Context(), c, storagemigrate.StorageOptions{
		Options:   nodemigrate.Options{StatePath: path, MoverImage: toolassets.DefaultMoverImage, WaitTimeout: time.Second},
		Namespace: "app", Kind: "Deployment", Name: "db", From: "slow", To: "fast",
	})
	require.NoError(t, err)
	return state
}

func storageCLIClient(pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) client.WithWatch {
	labels := map[string]string{"app": "db"}
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "db", UID: "db-uid", Generation: 1},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "db", Image: "db:v1"}},
					Volumes: []corev1.Volume{{
						Name: "data",
						VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"},
						},
					}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, ReadyReplicas: 1},
	}
	return fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(
		deployment, pvc, pv,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system", UID: "cluster"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "app", UID: "app-uid"}},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "slow", UID: "slow-uid"}, Provisioner: "example.test/driver"},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "fast", UID: "fast-uid"}, Provisioner: "example.test/driver"},
	).Build()
}

func storageCLIBinding(class string) (*corev1.PersistentVolumeClaim, *corev1.PersistentVolume) {
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "data", UID: types.UID("pvc-" + class)},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &class,
			VolumeName:       "pv-" + class,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvc.Spec.VolumeName, UID: types.UID("pv-" + class)},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: class,
			ClaimRef:         &corev1.ObjectReference{Namespace: pvc.Namespace, Name: pvc.Name, UID: pvc.UID},
		},
	}
	return pvc, pv
}

func TestStoragePlanPersistsOfflineImagesAndSecretNames(t *testing.T) {
	t.Chdir(t.TempDir())
	pvc, pv := storageCLIBinding("slow")
	cmd := storageCLIWithClient(storageCLIClient(pvc, pv))
	require.NoError(t, os.WriteFile("migration.yaml", []byte("registry: {repository: reg.example:5443/team}\nhelper: {pullSecret: helper-read}\nmover: {pullSecret: mover-read}\n"), 0600))
	cmd.SetArgs([]string{"storage", "plan", "-n", "app", "--workload", "deployment/db", "--to", "fast", "--kubeconfig", "unused", "--config", "migration.yaml"})
	require.NoError(t, cmd.Execute())
	state, err := storagemigrate.LoadStorageMigration(defaultStorageStatePath)
	require.NoError(t, err)
	require.Equal(t, "reg.example:5443/team/busybox:1.36.1", state.Selection.HelperImage)
	require.Equal(t, "reg.example:5443/team/kube-migrate-mover:v0.4.0", state.Selection.MoverImage)
	require.Equal(t, "helper-read", state.Selection.HelperPullSecret)
	require.Equal(t, "mover-read", state.Selection.MoverPullSecret)
}
