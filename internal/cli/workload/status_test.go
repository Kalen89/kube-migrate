package workload

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func TestHumanStatusGroupsVolumesAndDistinguishesSnapshotFromLiveHealth(t *testing.T) {
	state := statusFixture()
	var out bytes.Buffer
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetOut(&out)
	require.NoError(t, printState(command, state, false))
	text := out.String()
	require.Equal(t, 1, strings.Count(text, "app/StatefulSet/db/db-0"))
	require.Equal(t, 1, strings.Count(text, "PVC data-db-0"))
	require.Equal(t, 1, strings.Count(text, "PVC logs-db-0"))
	require.Contains(t, text, "[目标已就绪] app/StatefulSet/db/db-0  PVC=2")
	require.Contains(t, text, "    PVC data-db-0  [卷迁移完成]")
	require.Contains(t, text, "实例：1/1 已完成；PVC：2/2 已完成（检查点记录）")
	require.Contains(t, text, "整批迁移验证通过")
	require.Contains(t, text, "2026-11-12 08:17:47 UTC")
	require.Contains(t, text, "目标就绪记录：2026-11-12 08:17:39 UTC")
	require.Contains(t, text, "本地检查点快照，不表示进程仍在运行或集群当前健康")
	require.Contains(t, text, "256 MiB/s（262144 KiB/s）")
	require.Contains(t, text, "停写复制不限速")
	require.NotContains(t, text, "并发")
	require.Contains(t, text, "strict（源目标完整内容摘要）")
	require.Contains(t, text, "未配置额外 HTTP 健康检查")
	require.NotContains(t, text, "started")
	require.NotContains(t, text, "PASSWORD")
	require.NotContains(t, text, "private-value")
	require.NotContains(t, text, "\x1b")
}

func TestStatusJSONRemainsExactlyTheExistingSummary(t *testing.T) {
	state := statusFixture()
	var out, stderr bytes.Buffer
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetOut(&out)
	command.SetErr(&stderr)
	require.NoError(t, printState(command, state, true))
	expected, err := json.Marshal(nodemigrate.Summary(state))
	require.NoError(t, err)
	require.Equal(t, string(expected)+"\n", out.String())
	require.Empty(t, stderr.String())
	require.NotContains(t, out.String(), "private-value")
}

func TestLocalStatusDoesNotPromoteNewerReportOrRewriteCheckpoint(t *testing.T) {
	path, state := resumeBandwidthFixture(t, "http://127.0.0.1:1")
	state.ActiveStage = &nodemigrate.StageEvent{Stage: "wait-pod-ready", Status: "running", StartedAt: time.Now().UTC()}
	require.NoError(t, nodemigrate.SaveState(path, state))
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	report := []byte(`{"Phase":"validated","UpdatedAt":"2030-01-01T00:00:00Z","ActiveStage":null}`)
	require.NoError(t, os.WriteFile(path+".report.json", report, 0o600))
	var out, stderr bytes.Buffer
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetOut(&out)
	command.SetErr(&stderr)
	command.SetArgs([]string{"node", "status", "--state", path, "--progress", "plain", "--verbose"})
	require.NoError(t, command.Execute())
	require.Contains(t, out.String(), "计划已保存，整批尚未验证通过")
	require.NotContains(t, out.String(), "状态：整批迁移验证通过")
	require.NotContains(t, out.String(), "2030")
	require.NotContains(t, out.String(), "正在运行")
	require.Empty(t, stderr.String())
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	afterReport, err := os.ReadFile(path + ".report.json")
	require.NoError(t, err)
	require.Equal(t, report, afterReport)
	_, err = os.Stat(path + ".log")
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(path + ".lock")
	require.True(t, os.IsNotExist(err))
}

func TestStatusRejectsInvalidNodeCheckpoints(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*nodemigrate.State)
		want   string
	}{
		{"retired node migration", func(s *nodemigrate.State) { s.Version = 5 }, "版本 5"},
		{"earlier workload migration", func(s *nodemigrate.State) { s.Version = 6 }, "版本 6"},
		{"previous version", func(s *nodemigrate.State) { s.Version = 12 }, "版本 12"},
		{"missing source hostname", func(s *nodemigrate.State) { s.Source.Hostname = "" }, "hostname"},
		{"missing target hostname", func(s *nodemigrate.State) { s.Target.Hostname = "" }, "hostname"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, state := resumeBandwidthFixture(t, "http://127.0.0.1:1")
			tc.change(state)
			require.NoError(t, nodemigrate.WritePrivateCheckpoint(path, state))
			for _, group := range []string{"node", "pod"} {
				t.Run(group, func(t *testing.T) {
					cmd := testRoot(kubeclient.ConnectMigrationEngine)
					var out bytes.Buffer
					cmd.SetOut(&out)
					cmd.SetArgs([]string{group, "status", "--state", path, "--json"})
					require.ErrorContains(t, cmd.Execute(), tc.want)
					require.Empty(t, out.String())
				})
			}
		})
	}
}

func TestHumanStatusDescribesFastVerification(t *testing.T) {
	state := statusFixture()
	state.Options.VerificationMode = "fast"
	var out bytes.Buffer
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetOut(&out)
	require.NoError(t, printState(command, state, false))
	require.Contains(t, out.String(), "校验：fast（快速元数据守卫 + 结构元数据比对，不满足条件回退 checksum）")
}

func TestHumanStatusIncludesHTTPCoverageWithoutPrintingURLs(t *testing.T) {
	state := statusFixture()
	state.Options.HealthChecks = []nodemigrate.HealthCheck{{Name: "login", URL: "https://private.example/health"}}
	var out bytes.Buffer
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetOut(&out)
	require.NoError(t, printState(command, state, false))
	require.Contains(t, out.String(), "已配置 1 项额外 HTTP 健康检查（此摘要不重新探测）")
	require.NotContains(t, out.String(), "private.example")
	command.SetOut(failingConfigWriter{})
	require.ErrorContains(t, printState(command, state, false), "output failed")
	require.ErrorContains(t, printState(command, state, true), "output failed")
}

func statusFixture() *nodemigrate.State {
	return &nodemigrate.State{
		Version: nodemigrate.StateVersion(), ID: "0123456789abcdef", Phase: "validated",
		UpdatedAt: time.Date(2026, time.November, 12, 8, 17, 47, 0, time.UTC),
		Source:    nodemigrate.NodeIdentity{Name: "old", Hostname: "old-host"}, Target: nodemigrate.NodeIdentity{Name: "new", Hostname: "new-host"},
		Options: nodemigrate.Options{StatePath: "/private/state.json", Namespaces: []string{"app"}, RsyncBandwidthLimit: 262144, VerificationMode: "strict", Kubeconfig: "private-value"},
		Workloads: []*nodemigrate.Workload{{
			Kind: "StatefulSet", Namespace: "app", Name: "db", Phase: "started",
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Env: []corev1.EnvVar{{Name: "PASSWORD", Value: "private-value"}}}}}},
			Instance: &nodemigrate.Instance{Pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "db-0"}}, ReadyAt: time.Date(2026, time.November, 12, 8, 17, 39, 0, time.UTC)},
			Volumes: []*nodemigrate.Volume{
				{PVC: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-db-0"}}, Phase: "started"},
				{PVC: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "logs-db-0"}}, Phase: "started"},
			},
		}},
	}
}
