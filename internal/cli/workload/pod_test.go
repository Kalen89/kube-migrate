package workload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func TestPodCommandTree(t *testing.T) {
	root := testRoot(kubeclient.ConnectMigrationEngine)
	pod, _, err := root.Find([]string{"pod"})
	require.NoError(t, err)
	require.False(t, pod.Hidden)
	var actions []string
	for _, cmd := range pod.Commands() {
		actions = append(actions, cmd.Name())
		require.False(t, cmd.Hidden)
		require.Equal(t, ".kube-migrate/state.json", cmd.Flags().Lookup("state").DefValue)
		if cmd.Name() != "plan" {
			require.Nil(t, cmd.Flags().Lookup("pod"))
		}
	}
	require.ElementsMatch(t, []string{"plan", "apply", "resume", "status", "verify"}, actions)
	plan, _, err := root.Find([]string{"pod", "plan"})
	require.NoError(t, err)
	require.Nil(t, plan.Flags().Lookup("exclude-namespace"))
	root.SetArgs([]string{"pod", "plan", "--exclude-namespace", "other"})
	require.ErrorContains(t, root.Execute(), "unknown flag: --exclude-namespace")
}

func TestNodePlanRejectsPodSelection(t *testing.T) {
	config := filepath.Join(t.TempDir(), "pod.yaml")
	require.NoError(t, os.WriteFile(config, []byte("namespaces: [app]\npod: db-0\n"), 0600))
	for _, arg := range [][]string{{"--pod", "db-0"}, {"--config", config}} {
		cmd := testRoot(kubeclient.ConnectMigrationEngine)
		cmd.SetArgs(append([]string{"node", "plan", "-n", "app", "--source", "old", "--target", "new"}, arg...))
		require.ErrorContains(t, cmd.Execute(), "pod")
	}
}

func TestPodConfigPreservesDefaultsAndExplicitCLISelection(t *testing.T) {
	for _, tc := range []struct {
		name, config, explicit, want string
	}{
		{"omitted", "namespaces: [infra]\n", "", ""},
		{"configured", "namespaces: [infra]\npod: postgres-0\n", "", "postgres-0"},
		{"cli-overrides-config", "namespaces: [infra]\npod: postgres-0\n", "redis-0", "redis-0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "migration.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.config), 0o600))
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"pod", "plan"})
			require.NoError(t, err)
			var o nodemigrate.Options
			if tc.explicit != "" {
				require.NoError(t, plan.Flags().Parse([]string{"--pod", tc.explicit}))
				o.Pod, err = plan.Flags().GetString("pod")
				require.NoError(t, err)
			}
			require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
			require.Equal(t, tc.want, o.Pod)
			require.Equal(t, []string{"infra"}, o.Namespaces)
		})
	}
}

func TestInvalidPodSelectionFailsBeforeOpeningState(t *testing.T) {
	for _, tc := range []struct {
		name, config string
		flags        []string
	}{
		{"empty-cli", "", []string{"--namespace", "infra", "--pod", ""}},
		{"empty-cli-with-config", "namespaces: [infra]\npod: postgres-0\n", []string{"--pod="}},
		{"empty-yaml", "namespaces: [infra]\npod: ''\n", nil},
		{"empty-yaml-with-cli", "namespaces: [infra]\npod: ''\n", []string{"--pod", "postgres-0"}},
		{"null-yaml", "namespaces: [infra]\npod: null\n", nil},
		{"missing-yaml-value", "namespaces: [infra]\npod:\n", nil},
		{"null-yaml-uppercase", "namespaces: [infra]\nPod: null\n", nil},
		{"missing-yaml-value-uppercase", "namespaces: [infra]\nPOD:\n", nil},
		{"invalid-yaml-type", "namespaces: [infra]\npod: [postgres-0]\n", nil},
		{"no-namespace", "", []string{"--pod", "postgres-0"}},
		{"multiple-cli-namespaces", "", []string{"--namespace", "infra,app", "--pod", "postgres-0"}},
		{"multiple-yaml-namespaces", "namespaces: [infra, app]\npod: postgres-0\n", nil},
		{"qualified-name", "", []string{"--namespace", "infra", "--pod", "infra/postgres-0"}},
		{"multiple-pod-names", "", []string{"--namespace", "infra", "--pod", "postgres-0,redis-0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			state := filepath.Join(dir, "private", "state.json")
			args := []string{"pod", "plan", "--target", "new", "--state", state}
			if tc.config != "" {
				path := filepath.Join(dir, "migration.yaml")
				require.NoError(t, os.WriteFile(path, []byte(tc.config), 0o600))
				args = append(args, "--config", path)
			}
			root := testRoot(kubeclient.ConnectMigrationEngine)
			root.SetArgs(append(args, tc.flags...))
			err := root.Execute()
			require.ErrorContains(t, err, "pod")
			_, err = os.Stat(filepath.Dir(state))
			require.True(t, os.IsNotExist(err), "invalid selection must not open the state directory")
		})
	}
}

func TestPodPlanValidatesOptionsBeforeConnectingOrOpeningState(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "missing pod", args: []string{"-n", "app", "--target", "new"}, want: "--pod"},
		{name: "missing target", args: []string{"--pod", "db-0", "-n", "app"}, want: "--target"},
		{name: "missing namespace", args: []string{"--pod", "db-0", "--target", "new"}, want: "--namespace"},
		{name: "multiple namespaces", args: []string{"--pod", "db-0", "-n", "app,other", "--target", "new"}, want: "--namespace"},
		{name: "bad precopy size", args: []string{"--pod", "db-0", "-n", "app", "--target", "new", "--precopy-min-bytes=bad"}, want: "--precopy-min-bytes"},
		{name: "missing config", args: []string{"--target", "new", "--config", "missing-config.yaml"}, want: "missing-config.yaml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := testRoot(func(*nodemigrate.Engine, nodemigrate.Options) error {
				t.Fatal("invalid plan attempted to connect to Kubernetes")
				return nil
			})
			dir := filepath.Join(t.TempDir(), "private")
			args := []string{"pod", "plan", "--state", filepath.Join(dir, "state.json"), "--kubeconfig", "unused"}
			root.SetArgs(append(args, tc.args...))
			require.ErrorContains(t, root.Execute(), tc.want)
			require.NoDirExists(t, dir)
		})
	}
}

func TestSinglePodPlanSourceResolutionAndOutput(t *testing.T) {
	const group = "pod"
	for _, tc := range []struct {
		name, node, source, state, wantError string
		json, config, missing, deleting      bool
		phase                                corev1.PodPhase
	}{
		{name: "default", node: "old"},
		{name: "explicit default", node: "old", state: "./.kube-migrate/state.json"},
		{name: "custom state from config selection", node: "old", state: "task's files/plan.json", config: true},
		{name: "JSON", node: "old", json: true, state: "private/custom.json"},
		{name: "explicit match", node: "old", source: "old"},
		{name: "unscheduled", wantError: "尚未调度"},
		{name: "already on target", node: "new", wantError: "已在目标节点 new"},
		{name: "not found", missing: true, wantError: "app/db-0 不存在"},
		{name: "explicit mismatch", node: "old", source: "other", wantError: "不在源节点 other"},
		{name: "succeeded", node: "old", phase: corev1.PodSucceeded, wantError: "已结束"},
		{name: "failed", node: "old", phase: corev1.PodFailed, wantError: "已结束"},
		{name: "deleting", node: "old", deleting: true, wantError: "正在删除"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			pod, sts := planPodFixture(tc.node)
			if tc.phase != "" {
				pod.Status.Phase = tc.phase
			}
			if tc.deleting {
				now := metav1.Now()
				pod.DeletionTimestamp, pod.Finalizers = &now, []string{"test/keep"}
			}
			objects := []client.Object{sts}
			if !tc.missing {
				objects = append(objects, pod)
			}
			root := testRoot(fakePlanConnection(objects...))
			var out, stderr bytes.Buffer
			root.SetOut(&out)
			root.SetErr(&stderr)
			args := []string{group, "plan", "--target", "new", "--kubeconfig", "unused"}
			if tc.config {
				config := "namespaces: [app]\npod: db-0\n"
				config += "excludeNamespaces: [ignored/invalid, app]\n"
				require.NoError(t, os.WriteFile("config.yaml", []byte(config), 0o600))
				args = append(args, "--config", "config.yaml")
			} else {
				args = append(args, "-n", "app", "--pod", "db-0")
			}
			if tc.source != "" {
				args = append(args, "--source", tc.source)
			}
			path := defaultNodeStatePath
			if tc.state != "" {
				path = tc.state
				args = append(args, "--state", path)
			}
			path, err := filepath.Abs(path)
			require.NoError(t, err)
			if tc.json {
				args = append(args, "--json")
			}
			root.SetArgs(args)
			err = root.Execute()
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.NoFileExists(t, path)
				require.Empty(t, out.String())
				return
			}
			require.NoError(t, err, stderr.String())
			state, err := nodemigrate.LoadState(path)
			require.NoError(t, err)
			require.Equal(t, nodemigrate.StateVersion(), state.Version)
			require.Equal(t, "old-host", state.Source.Hostname)
			require.Equal(t, "new-host", state.Target.Hostname)
			require.True(t, state.Options.Precopy)
			require.Equal(t, 1, state.Options.PrecopyRounds)
			require.Equal(t, int64(262144), state.Options.RsyncBandwidthLimit)
			require.Equal(t, "old", state.Options.Source)
			require.Equal(t, "old", state.Source.Name)
			require.Equal(t, "db-0", state.Options.Pod)
			require.Equal(t, []string{"kube-system"}, state.Options.ExcludeNamespaces)
			require.Len(t, state.Workloads, 1)
			if tc.json {
				want, err := json.Marshal(nodemigrate.Summary(state))
				require.NoError(t, err)
				require.JSONEq(t, string(want), out.String())
				return
			}
			command := cli.ShellArg(os.Args[0]) + " " + group + " apply --allow-downtime"
			if tc.config {
				command += " --state '" + filepath.Dir(filepath.Dir(path)) + "/task'\"'\"'s files/plan.json'"
			}
			require.Contains(t, out.String(), "选定 Pod：app/db-0\n")
			require.Contains(t, out.String(), fmt.Sprintf("检查点已自动生成：%s\n下一步：%s\n", path, command))
		})
	}
}

func TestPodPlanWarnsOnReportFailureWithoutBreakingJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private", "state.json")
	require.NoError(t, os.MkdirAll(path+".report.json", 0o700))
	pod, controller := planPodFixture("old")
	cmd := testRoot(fakePlanConnection(pod, controller))
	var out, stderr bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"pod", "plan", "-n", "app", "--pod", "db-0", "--target", "new",
		"--state", path, "--kubeconfig", "unused", "--progress", "plain", "--json"})
	require.NoError(t, cmd.Execute(), stderr.String())
	require.Contains(t, stderr.String(), "脱敏报告刷新失败，迁移继续，请以检查点为准")
	state, err := nodemigrate.LoadState(path)
	require.NoError(t, err)
	want, err := json.Marshal(nodemigrate.Summary(state))
	require.NoError(t, err)
	require.JSONEq(t, string(want), out.String())
}

func planPodFixture(node string) (*corev1.Pod, *appsv1.StatefulSet) {
	label := map[string]string{"app": "db"}
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "app", UID: "db-uid"},
		Spec: appsv1.StatefulSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: label},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: label}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "db", Image: "db:v1"}}}},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "db-0", Namespace: "app", UID: "db-0-uid", Labels: label,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}},
		Spec:   *sts.Spec.Template.Spec.DeepCopy(),
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	pod.Spec.NodeName = node
	return pod, sts
}

func fakePlanConnection(objects ...client.Object) func(*nodemigrate.Engine, nodemigrate.Options) error {
	objects = append(objects, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system", UID: "cluster"}})
	for i, name := range []string{"old", "new", "other"} {
		objects = append(objects, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid"), Labels: map[string]string{"kubernetes.io/hostname": name + "-host"}},
			Status: corev1.NodeStatus{
				NodeInfo:    corev1.NodeSystemInfo{Architecture: "amd64", OperatingSystem: "linux"},
				Addresses:   []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: fmt.Sprintf("10.0.0.%d", i+1)}},
				Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("8Gi"), corev1.ResourcePods: resource.MustParse("100")},
			},
		})
	}
	c := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(objects...).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			switch review := obj.(type) {
			case *authenticationv1.SelfSubjectReview:
				review.Status.UserInfo.Username = "test-migrator"
			case *authorizationv1.SelfSubjectAccessReview:
				review.Status.Allowed = true
			default:
				if len((&client.CreateOptions{}).ApplyOptions(opts).DryRun) == 0 {
					return fmt.Errorf("unexpected write during plan: %T", obj)
				}
			}
			return nil
		},
	}).Build()
	return func(e *nodemigrate.Engine, _ nodemigrate.Options) error {
		e.Client, e.AdmissionProbe, e.Hosts = c, c, planTestHosts{}
		return nil
	}
}

type planTestHosts struct{}

func (planTestHosts) Filesystem(context.Context, nodemigrate.Host, string, string) (string, error) {
	return "", errors.New("unexpected volume inspection")
}

func TestPrintStateShowsPodOnlyWhenSelected(t *testing.T) {
	s := &nodemigrate.State{Options: nodemigrate.Options{Namespaces: []string{"infra"}, Pod: "postgres-0"}}
	var out bytes.Buffer
	cmd := testRoot(kubeclient.ConnectMigrationEngine)
	cmd.SetOut(&out)
	require.NoError(t, printState(cmd, s, false))
	require.Contains(t, out.String(), "选定 Pod：infra/postgres-0\n")
	out.Reset()
	s.Options.Pod = ""
	require.NoError(t, printState(cmd, s, false))
	require.NotContains(t, out.String(), "选定 Pod：")
}
