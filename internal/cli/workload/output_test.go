package workload

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

func TestDisplayFlagsRejectInvalidModeBeforeStateOrAPIWork(t *testing.T) {
	for _, action := range []string{"plan", "apply", "resume", "status", "verify"} {
		t.Run(action, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "not-created", "state.json")
			command := testRoot(kubeclient.ConnectMigrationEngine)
			command.SetArgs([]string{"node", action, "--state", path, "--progress", "invalid", "--verbose"})
			err := command.Execute()
			require.ErrorContains(t, err, "--progress")
			require.False(t, ErrorReported(err))
			_, err = os.Stat(filepath.Dir(path))
			require.True(t, os.IsNotExist(err))
		})
	}
}

func TestReportedErrorPreservesCauseAndDoesNotHideOtherFailures(t *testing.T) {
	cause := errors.New("API unavailable")
	reported := &displayedError{cause: cause}
	require.ErrorIs(t, reported, cause)
	require.True(t, ErrorReported(reported))
	require.True(t, ErrorReported(fmt.Errorf("wrapped: %w", reported)))
	require.False(t, ErrorReported(cause))
	require.False(t, ErrorReported(errors.Join(reported, errors.New("unreported log close failure"))))
}

func TestInitialOutputFailureStopsBeforeAPIAndLeavesCheckpointUnchanged(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		stopResumeAPI(w)
	}))
	defer server.Close()
	path, _ := resumeBandwidthFixture(t, server.URL)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	var stdout bytes.Buffer
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetOut(&stdout)
	command.SetErr(failingConfigWriter{})
	command.SetArgs([]string{"node", "resume", "--state", path, "--allow-downtime", "--progress", "plain"})
	err = command.Execute()
	require.ErrorContains(t, err, "output failed")
	require.False(t, ErrorReported(err), "a failed console cannot mark the error as displayed")
	require.Zero(t, requests.Load())
	require.Empty(t, stdout.String())
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestDisplayFlagsDoNotChangeCheckpointOrFailureJSONContract(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(stopResumeAPIRequest))
	defer server.Close()
	path, _ := resumeBandwidthFixture(t, server.URL)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	var stdout, stderr bytes.Buffer
	command := testRoot(kubeclient.ConnectMigrationEngine)
	command.SetOut(&stdout)
	command.SetErr(&stderr)
	command.SetArgs([]string{"node", "resume", "--state", path, "--allow-downtime", "--json", "--progress", "plain", "--verbose"})
	err = command.Execute()
	require.Error(t, err)
	require.True(t, ErrorReported(err))
	require.Empty(t, stdout.String(), "a failed action must not add a new JSON error object or human progress to stdout")
	require.Contains(t, stderr.String(), "ERROR")
	require.NotContains(t, stderr.String(), "操作完成")
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after, "display-only flags must not rewrite execution options")
}

func stopResumeAPIRequest(w http.ResponseWriter, _ *http.Request) {
	stopResumeAPI(w)
}

func TestApplyFailureHintKeepsExecutableAndCommandGroup(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(stopResumeAPIRequest))
	defer server.Close()
	executable, err := os.Executable()
	require.NoError(t, err)
	for _, tc := range []struct {
		name, group string
		args        []string
	}{
		{name: "node resume", group: " node", args: []string{"node", "resume"}},
		{name: "node", group: " node", args: []string{"node", "apply"}},
		{name: "pod apply", group: " pod", args: []string{"pod", "apply"}},
		{name: "pod resume", group: " pod", args: []string{"pod", "resume"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, _ := resumeBandwidthFixture(t, server.URL)
			var console bytes.Buffer
			command := testRoot(kubeclient.ConnectMigrationEngine)
			command.SetErr(&console)
			command.SetArgs(append(tc.args, "--state", path, "--allow-downtime", "--progress", "plain"))
			require.Error(t, command.Execute())
			require.Contains(t, console.String(), fmt.Sprintf("'%s'%s resume --state '%s' --allow-downtime", executable, tc.group, path))
		})
	}
}

func TestOperationFailureUsesPersistedCheckpointAndFlushesBeforeMarkingReported(t *testing.T) {
	path, _ := resumeBandwidthFixture(t, "http://127.0.0.1:1")
	var console, detail bytes.Buffer
	reporter, err := progress.New(progress.Options{Console: &console, Detail: &detail, Mode: "plain"})
	require.NoError(t, err)
	closer := &recordingLogCloser{}
	output := newOperationOutput(reporter, closer, "resume", path)
	cause := errors.New("test API unavailable")
	err = output.finish(cause)
	require.ErrorIs(t, err, cause)
	require.True(t, ErrorReported(err))
	require.Equal(t, 1, closer.calls)
	require.Contains(t, console.String(), "已保存检查点阶段=planned")
	require.Contains(t, console.String(), "test API unavailable")
	require.Contains(t, detail.String(), "operation-failed")
	require.Contains(t, detail.String(), "run=")
	require.NoError(t, output.close())
	require.Equal(t, 1, closer.calls)
}

func TestOperationCloseFailureRemainsUnreportedAndPreservesBothErrors(t *testing.T) {
	var console, detail bytes.Buffer
	reporter, err := progress.New(progress.Options{Console: &console, Detail: &detail, Mode: "plain"})
	require.NoError(t, err)
	closeFailure := errors.New("test close failed")
	output := newOperationOutput(reporter, &recordingLogCloser{err: closeFailure}, "plan", filepath.Join(t.TempDir(), "missing-state.json"))
	cause := errors.New("test plan failed")
	err = output.finish(cause)
	require.ErrorIs(t, err, cause)
	require.ErrorIs(t, err, closeFailure)
	require.False(t, ErrorReported(err))
	require.Contains(t, console.String(), "计划未完成；先核查状态文件，修复后重新执行原 plan 命令")
	require.NotContains(t, console.String(), "resume --state")
}

type recordingLogCloser struct {
	calls int
	err   error
}

func (c *recordingLogCloser) Close() error {
	c.calls++
	return c.err
}

type failingConfigWriter struct{}

func (failingConfigWriter) Write([]byte) (int, error) {
	return 0, errors.New("output failed")
}
