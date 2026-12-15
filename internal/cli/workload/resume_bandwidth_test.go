package workload

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func TestResumeBandwidthPersistsBeforeMigration(t *testing.T) {
	for _, tc := range []struct {
		name, flag, wantError string
		allow                 bool
		unlimited             bool
		want                  int64
		changed               bool
	}{
		{name: "omitted keeps checkpoint", allow: true, want: 65536},
		{name: "omitted keeps unlimited checkpoint", allow: true, unlimited: true, want: 0},
		{name: "explicit zero removes cap", flag: "0", allow: true, want: 0, changed: true},
		{name: "positive replaces cap", flag: "102400", allow: true, want: 102400, changed: true},
		{name: "same value skips save", flag: "65536", allow: true, want: 65536},
		{name: "negative rejected", flag: "-1", allow: true, want: 65536, wantError: "1073741824 KiB/s"},
		{name: "overflow rejected", flag: "1073741825", allow: true, want: 65536, wantError: "1073741824 KiB/s"},
		{name: "downtime confirmation required", flag: "102400", want: 65536, wantError: "--allow-downtime"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var path string
			var requests atomic.Int64
			var observedLimit atomic.Int64
			var lockHeld atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				state, err := nodemigrate.LoadState(path)
				if err != nil {
					t.Errorf("read checkpoint when migration reached API: %v", err)
				} else {
					observedLimit.Store(state.Options.RsyncBandwidthLimit)
				}
				lock, err := nodemigrate.OpenState(path)
				if err != nil {
					lockHeld.Store(true)
				} else {
					_ = lock.Close()
				}
				stopResumeAPI(w)
			}))
			defer server.Close()
			path, before := resumeBandwidthFixture(t, server.URL)
			if tc.unlimited {
				before.Options.RsyncBandwidthLimit = 0
				require.NoError(t, nodemigrate.SaveState(path, before))
			}
			original, err := os.ReadFile(path)
			require.NoError(t, err)
			var output bytes.Buffer
			command := testRoot(kubeclient.ConnectMigrationEngine)
			command.SetErr(&output)
			args := []string{"node", "resume", "--state", path}
			if tc.allow {
				args = append(args, "--allow-downtime")
			}
			if tc.flag != "" {
				args = append(args, "--rsync-bandwidth-limit", tc.flag)
			}
			command.SetArgs(args)
			err = command.Execute()
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Zero(t, requests.Load(), "rejected resume must not contact Kubernetes")
			} else {
				require.Error(t, err, "the fake API must stop execution after the checkpoint decision")
				require.Positive(t, requests.Load(), "resume must continue after the checkpoint decision")
				require.Equal(t, tc.want, observedLimit.Load(), "the new value must be durable before migration starts")
				require.True(t, lockHeld.Load(), "the checkpoint lock must cover persistence and migration")
			}
			after, err := nodemigrate.LoadState(path)
			require.NoError(t, err)
			before.Options.RsyncBandwidthLimit = tc.want
			before.UpdatedAt = after.UpdatedAt
			require.Equal(t, before, after, "bandwidth is the only execution field allowed to change")
			if !tc.changed {
				actual, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, original, actual, "unchanged or rejected overrides must not rewrite the checkpoint")
			}
			if tc.flag != "" && tc.wantError == "" {
				require.Contains(t, output.String(), "old=65536 KiB/s new="+tc.flag+" KiB/s")
				require.Contains(t, output.String(), "仅对后续新建的在线预同步轮次生效，运行中的复制沿用原限速")
				if !tc.changed {
					require.Contains(t, output.String(), "值相同，沿用已保存配置")
				}
			}
		})
	}
}

func TestResumeBandwidthCheckpointFailureStopsBeforeMigration(t *testing.T) {
	path, state := resumeBandwidthFixture(t, "http://127.0.0.1:1")
	writeErr := errors.New("checkpoint write failed")
	engine := &nodemigrate.Engine{
		State: state,
		Save:  func(*nodemigrate.State) error { return writeErr },
	}
	limit := int64(102400)
	err := saveResumeCopyOptions(engine, &limit, nil)
	require.ErrorIs(t, err, writeErr)
	require.ErrorContains(t, err, "保存恢复复制限速失败，未继续迁移")
	saved, err := nodemigrate.LoadState(path)
	require.NoError(t, err)
	require.Equal(t, int64(65536), saved.Options.RsyncBandwidthLimit)
}

func TestResumeBandwidthReportFailureWarnsAndContinues(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		stopResumeAPI(w)
	}))
	defer server.Close()
	path, _ := resumeBandwidthFixture(t, server.URL)
	// Make only the report impossible to replace. The private checkpoint remains writable.
	report := path + ".report.json"
	require.NoError(t, os.Remove(report))
	require.NoError(t, os.Mkdir(report, 0o700))
	var output bytes.Buffer
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetErr(&output)
	command.SetArgs([]string{"node", "resume", "--state", path, "--allow-downtime", "--rsync-bandwidth-limit", "102400"})
	err := command.Execute()
	require.Error(t, err, "the fake API should stop execution after resume")
	require.Positive(t, requests.Load())
	require.Contains(t, output.String(), "脱敏报告刷新失败，迁移继续，请以检查点为准")
	require.Contains(t, output.String(), "恢复复制限速 old=")
	state, err := nodemigrate.LoadState(path)
	require.NoError(t, err)
	require.Equal(t, int64(102400), state.Options.RsyncBandwidthLimit)
}

func TestResumeBandwidthRejectsHistoricalExecutionState(t *testing.T) {
	path, state := resumeBandwidthFixture(t, "http://127.0.0.1:1")
	state.Version = 12
	require.NoError(t, nodemigrate.WritePrivateCheckpoint(path, state))
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetArgs([]string{"node", "resume", "--state", path, "--allow-downtime", "--rsync-bandwidth-limit", "102400"})
	require.ErrorContains(t, command.Execute(), "版本 12")
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, after)
}

func TestResumeMemoryAndBandwidthPersistTogether(t *testing.T) {
	for _, tc := range []struct {
		memory, wantError string
	}{{"4Gi", ""}, {"0", "必须为正数"}, {"128Mi", "不能超过 limits"}, {"", "--rsync-memory-limit"}} {
		t.Run(tc.memory+tc.wantError, func(t *testing.T) {
			var path string
			var requests atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				state, err := nodemigrate.LoadState(path)
				if err != nil {
					t.Errorf("inspect saved copy options: %v", err)
				} else if state.Options.TargetResources.Limits.Memory().String() != "4Gi" || state.Options.RsyncBandwidthLimit != 102400 {
					t.Error("both overrides must be durable before contacting Kubernetes")
				}
				stopResumeAPI(w)
			}))
			defer server.Close()
			var before *nodemigrate.State
			path, before = resumeBandwidthFixture(t, server.URL)
			command := testRoot(kubeclient.ConnectMigrationEngine)
			var console bytes.Buffer
			command.SetErr(&console)
			command.SetArgs([]string{"node", "resume", "--state", path, "--allow-downtime", "--rsync-memory-limit", tc.memory, "--rsync-bandwidth-limit", "102400"})
			err := command.Execute()
			if tc.wantError == "" {
				require.Error(t, err, "the fake API stops execution after the checkpoint decision")
				require.Positive(t, requests.Load())
				before.Options.RsyncBandwidthLimit = 102400
				before.Options.TargetResources.Limits[corev1.ResourceMemory] = resource.MustParse(tc.memory)
			} else {
				require.ErrorContains(t, err, tc.wantError)
				require.Zero(t, requests.Load())
			}
			after, err := nodemigrate.LoadState(path)
			require.NoError(t, err)
			before.UpdatedAt = after.UpdatedAt
			require.Equal(t, before, after)
		})
	}
}

func stopResumeAPI(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","message":"test API stop","reason":"Unauthorized","code":401}`))
}

func resumeBandwidthFixture(t *testing.T, server string) (string, *nodemigrate.State) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o700))
	path, kubeconfig := filepath.Join(dir, "state.json"), filepath.Join(dir, "kubeconfig")
	require.NoError(t, os.WriteFile(kubeconfig, []byte("apiVersion: v1\nkind: Config\nclusters:\n- name: test\n  cluster:\n    server: "+server+"\ncontexts:\n- name: test\n  context:\n    cluster: test\n    user: test\ncurrent-context: test\nusers:\n- name: test\n  user: {}\n"), 0o600))
	options := validPlanOptions()
	options.Namespaces = []string{"app"}
	options.StatePath, options.Kubeconfig = path, kubeconfig
	options.RsyncBandwidthLimit = 65536 // Saved custom limit must survive a resume without flags.
	options.VerificationMode = "strict"
	serviceResources := nodemigrate.DefaultServiceResources()
	targetResources := nodemigrate.DefaultTargetResources()
	options.HelperResources = serviceResources.DeepCopy()
	options.SourceResources = serviceResources.DeepCopy()
	options.TargetResources = targetResources.DeepCopy()
	controller := true
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "api-abc-123", Namespace: "app", UID: "pod-uid", OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "api-abc", UID: "rs-uid", Controller: &controller}}}, Spec: corev1.PodSpec{NodeName: "old"}}
	replicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "api-abc", Namespace: "app", UID: "rs-uid", OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "api", UID: "api-uid", Controller: &controller}}}}
	state := &nodemigrate.State{
		Version: nodemigrate.StateVersion(), ID: "0123456789abcdef", ClusterUID: "cluster", CreatedAt: time.Now().UTC(), Phase: "planned", Options: options,
		Source: nodemigrate.NodeIdentity{Name: "old", UID: "old-uid", Hostname: "old-host"}, Target: nodemigrate.NodeIdentity{Name: "new", UID: "new-uid", Hostname: "new-host"},
		SourceConfig: nodemigrate.Host{Name: "old", IP: "10.0.0.1", Architecture: "amd64"}, TargetConfig: nodemigrate.Host{Name: "new", IP: "10.0.0.2", Architecture: "amd64"},
		Workloads: []*nodemigrate.Workload{{Kind: "Deployment", Namespace: "app", Name: "api", UID: "api-uid", Replicas: 1, Phase: "planned", Instance: &nodemigrate.Instance{Pod: pod, ReplicaSet: replicaSet, DeploymentSpec: &appsv1.DeploymentSpec{}}}},
	}
	require.NoError(t, nodemigrate.NewCheckpointWriter(path, nil)(state))
	loaded, err := nodemigrate.LoadState(path)
	require.NoError(t, err)
	require.NoError(t, nodemigrate.CheckExecutionState(loaded))
	return path, loaded
}
