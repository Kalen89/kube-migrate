//go:build e2e

// Package e2e tests the shipped binary in a disposable namespace on a real cluster.
package e2e

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/storagemigrate"
)

var (
	kubeconfig = flag.String("kubeconfig", "", "Explicit test cluster kubeconfig file (required)")
	source     = flag.String("source", "", "Ready source worker name (required, temporarily cordoned)")
	target     = flag.String("target", "", "Ready target worker name (required)")
	hostPath   = flag.String("host-path", "", "Optional local PV parent for read-only node scans")
	to         = flag.String("to", "", "Existing destination StorageClass with Delete reclaim policy (default: create temporary local-path class)")
	binary     = flag.String("binary", "./kube-migrate-linux-"+runtime.GOARCH, "Path to the release binary under test")
)

const localClass = "local-path"

var apps = []string{"single", "batch-a", "batch-b"}

type run struct {
	ctx     context.Context
	client  kubernetes.Interface
	ns      *core.Namespace
	dest    *storage.StorageClass
	dir     string
	volumes map[string]binding
}

func TestMigrations(t *testing.T) {
	require.NotEmpty(t, *kubeconfig, "explicit -kubeconfig required")
	require.NotEmpty(t, *source, "explicit -source required")
	require.NotEmpty(t, *target, "explicit -target required")
	require.NotEqual(t, *source, *target)
	require.NotEqual(t, localClass, *to)
	if *hostPath != "" {
		require.True(t, filepath.IsAbs(*hostPath) && filepath.Clean(*hostPath) == *hostPath && *hostPath != "/", "invalid -host-path")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
	defer cancel()
	version, err := exec.CommandContext(ctx, *binary, "--version").Output()
	require.NoError(t, err)
	require.Contains(t, string(version), "bundled=true", "use a bundled release binary")
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(&clientcmd.ClientConfigLoadingRules{ExplicitPath: *kubeconfig}, &clientcmd.ConfigOverrides{}).ClientConfig()
	require.NoError(t, err)
	config.Timeout = 30 * time.Second
	c, err := kubernetes.NewForConfig(config)
	require.NoError(t, err)
	r := &run{ctx: ctx, client: c, volumes: make(map[string]binding)}
	fmt.Printf("%scluster=%s  %s → %s\n", version, config.Host, *source, *target)
	r.prepare(t)
	created := make(map[string]fixture)
	for _, name := range apps {
		created[name] = r.createApp(t, name)
	}
	before := make(map[string]snapshot)
	for _, name := range apps {
		initial := created[name]
		before[name] = r.inspect(t, name, *source, localClass, &initial)
	}
	nodeConfig, err := json.Marshal(map[string]nodemigrate.Nodes{"nodes": {NodePaths: nodemigrate.NodePaths{HostPath: *hostPath}}})
	require.NoError(t, err)
	configPath := filepath.Join(r.dir, "node-config.json")
	require.NoError(t, os.WriteFile(configPath, nodeConfig, 0600))

	for _, step := range []struct {
		mode     string
		selected []string
		args     []string
	}{
		{"pod", apps[:1], []string{"--pod", "single-0", "--target", *target, "--precopy-min-bytes", "0", "--verification-mode", "strict"}},
		{"node", apps[1:], []string{"--source", *source, "--target", *target, "--precopy-min-bytes", "0", "--verification-mode", "fast", "--config", configPath}},
		{"storage", apps[:1], []string{"--workload", "sts/single", "--to", r.dest.Name}},
	} {
		start := time.Now()
		state := filepath.Join(r.dir, step.mode+".json")
		r.command(t, step.mode, "plan", state, append([]string{"--kubeconfig", *kubeconfig, "-n", r.ns.Name}, step.args...)...)
		r.checkScope(t, state, step.mode, step.selected, before)
		r.command(t, step.mode, "apply", state, "--allow-downtime")
		r.command(t, step.mode, "verify", state)
		r.checkWorkers(t)
		for _, name := range apps {
			old := before[name]
			node, class := old.node, localClass
			moved := slices.Contains(step.selected, name)
			if moved {
				node = *target
				if step.mode == "storage" {
					node, class = "", r.dest.Name
				}
			}
			next := r.inspect(t, name, node, class, nil)
			require.Equal(t, old.sum, next.sum, "%s data changed", name)
			if moved {
				require.NotEqual(t, old.pod, next.pod, name)
				require.NotEqual(t, old.claim, next.claim, name)
				require.NotEqual(t, old.pv, next.pv, name)
			} else {
				require.Equal(t, old, next, "%s changed outside migration scope", name)
			}
			before[name] = next
		}
		fmt.Printf("PASS %s (%s)  %v\n", step.mode, time.Since(start).Round(time.Second), step.selected)
	}
	r.cleanup(t)
	fmt.Printf("PASS cleanup  %s  %d PVs\n", r.ns.Name, len(r.volumes))
}

// Running the release as a child process exercises actual flags, persisted state and exit codes.
func (r *run) command(t *testing.T, mode, action, state string, args ...string) {
	t.Helper()
	logPath := filepath.Join(r.dir, mode+"-"+action+".log")
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	require.NoError(t, err)
	defer f.Close()
	fmt.Printf("%s %s  %s\n", mode, action, logPath)
	cmd := exec.CommandContext(r.ctx, *binary, append([]string{mode, action, "--state", state}, args...)...)
	cmd.Stdout = io.MultiWriter(os.Stdout, f)
	cmd.Stderr = cmd.Stdout
	require.NoError(t, cmd.Run(), "%s %s failed, see %s", mode, action, logPath)
}

// Fail closed before allowing downtime, even if planning selected unexpected workloads.
func (r *run) checkScope(t *testing.T, state, mode string, selected []string, before map[string]snapshot) {
	t.Helper()
	if mode == "storage" {
		p, err := storagemigrate.LoadStorageMigration(state)
		require.NoError(t, err)
		require.Equal(t, r.ns.UID, p.NamespaceUID)
		require.Equal(t, r.dest.UID, p.TargetClassUID)
		require.Equal(t, r.ns.Name, p.Selection.Namespace)
		require.Equal(t, "single", p.Selection.Name)
		require.Equal(t, r.dest.Name, p.Selection.To)
		require.Len(t, p.Volumes, 1)
		require.Equal(t, before["single"].claim, p.Volumes[0].PVC.UID)
		return
	}
	p, err := nodemigrate.LoadState(state)
	require.NoError(t, err)
	require.Equal(t, []string{r.ns.Name}, p.Options.Namespaces)
	require.Equal(t, *source, p.Source.Name)
	require.Equal(t, *target, p.Target.Name)
	var names []string
	for _, w := range p.Workloads {
		require.NotNil(t, w.Instance)
		require.Equal(t, r.ns.Name, w.Namespace)
		require.Equal(t, before[w.Name].pod, w.Instance.Pod.UID)
		require.Len(t, w.Volumes, 1)
		require.Equal(t, before[w.Name].claim, w.Volumes[0].PVC.UID)
		names = append(names, w.Name)
	}
	require.ElementsMatch(t, selected, names)
}

func (r *run) checkWorkers(t *testing.T) {
	t.Helper()
	for _, name := range []string{*source, *target} {
		n, err := r.client.CoreV1().Nodes().Get(r.ctx, name, meta.GetOptions{})
		require.NoError(t, err)
		require.False(t, n.Spec.Unschedulable, "%s cordoned", name)
		require.True(t, slices.ContainsFunc(n.Status.Conditions, func(c core.NodeCondition) bool { return c.Type == core.NodeReady && c.Status == core.ConditionTrue }), "%s not Ready", name)
	}
}

func (r *run) prepare(t *testing.T) {
	r.checkWorkers(t)
	classes := r.client.StorageV1().StorageClasses()
	local, err := classes.Get(r.ctx, localClass, meta.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "rancher.io/local-path", local.Provisioner)
	require.Equal(t, storage.VolumeBindingWaitForFirstConsumer, ptr.Deref(local.VolumeBindingMode, ""))
	require.Equal(t, core.PersistentVolumeReclaimDelete, ptr.Deref(local.ReclaimPolicy, ""))
	if *to != "" {
		r.dest, err = classes.Get(r.ctx, *to, meta.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, core.PersistentVolumeReclaimDelete, ptr.Deref(r.dest.ReclaimPolicy, ""))
	}
	r.dir, err = os.MkdirTemp(".", "km-e2e-")
	require.NoError(t, err)
	name := filepath.Base(r.dir)
	fmt.Printf("namespace=%s  logs=%s\n", name, r.dir)
	r.ns, err = r.client.CoreV1().Namespaces().Create(r.ctx, &core.Namespace{ObjectMeta: meta.ObjectMeta{Name: name}}, meta.CreateOptions{})
	require.NoError(t, err)
	t.Cleanup(func() {
		if t.Failed() {
			fmt.Printf("FAIL  inspect namespace %s, worker scheduling and checkpoints in %s before retrying\n", name, r.dir)
		}
	})
	if r.dest == nil {
		r.dest, err = classes.Create(r.ctx, &storage.StorageClass{
			ObjectMeta: meta.ObjectMeta{Name: name}, Provisioner: local.Provisioner, Parameters: local.Parameters,
			VolumeBindingMode: local.VolumeBindingMode, ReclaimPolicy: local.ReclaimPolicy,
		}, meta.CreateOptions{})
		require.NoError(t, err)
	}
}
