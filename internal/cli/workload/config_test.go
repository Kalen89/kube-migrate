package workload

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/config"
	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

func TestConfigExplicitFlagsWin(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "migration.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`helper: {image: "configured:v1"}
reserve: {memory: 1Gi}
healthChecks:
  - name: login
    url: https://example.com/
`), 0o600))
	root := testRoot(kubeclient.ConnectMigrationEngine)
	plan, _, err := root.Find([]string{"node", "plan"})
	require.NoError(t, err)
	require.NoError(t, plan.Flags().Parse([]string{"--helper-image", "explicit:v2"}))
	opts := nodemigrate.Options{HelperImage: "explicit:v2"}
	require.NoError(t, cli.ApplyPlanConfig(plan, &opts, path))
	require.Equal(t, "explicit:v2", opts.HelperImage)
	require.Equal(t, "1Gi", opts.ReserveMemory)
	require.Len(t, opts.HealthChecks, 1)
}

func TestPlansRejectUnsupportedConfigKeysBeforeOpeningState(t *testing.T) {
	for _, tc := range []struct{ name, config string }{
		{"mode", "mode: agent"},
		{"sourcePolicy", "sourcePolicy: stop-agent"},
		{"targetLabels", "targetLabels: {example.com/role: worker}"},
		{"pvMigrate", "pvMigrate: tool"},
		{"pvMigrateArchive", "pvMigrateArchive: file"},
		{"nodes.user", "nodes: {sshUser: root}"}, {"nodes.key", "nodes: {sshKeyFile: /tmp/key}"}, {"endpoint", "sourceCRIEndpoint: /tmp/sock"},
		{"sshPassword", "sshPassword: unsupported"},
		{"ssh", "ssh: {user: root, port: 22, key: ./id_ed25519}"},
		{"nodes.password", "nodes: {sshPassword: unsupported}"},
		{"overrides.password", "nodes: {overrides: {old: {sshPassword: unsupported}}}"},
		{"overrides.list", "nodes: {overrides: [{name: old, sshPort: 2222}]}"},
		{"overrides.duplicate", "nodes: {overrides: {old: {sshUser: one}, old: {sshUser: two}}}"},
		{"sshUser", "sshUser: ops"},
		{"sshPort", "sshPort: 2222"},
		{"sshKey", "sshKey: ./key"},
		{"sshKnownHosts", "sshKnownHosts: ./known_hosts"},
		{"sshdImage", "sshdImage: old"},
		{"rsyncImage", "rsyncImage: old"},
		{"images", "images: {helper: old}"},
		{"sshd", "sshd: {resources: {}}"},
		{"rsync", "rsync: {resources: {}}"},
		{"helperImage", "helperImage: old\nhelper: {image: current}"},
		{"moverImage", "moverImage: old\nmover: {image: current}"},
		{"mover.resources", "mover: {resources: {}}"},
		{"mover.targetResource", "mover: {targetResource: {}}"},
		{"reserveCPU", "reserveCPU: 300m"},
		{"reserveMemory", "reserveMemory: 1Gi"},
		{"reservePods", "reservePods: 2"},
		{"precopy-bool", "precopy: true"},
		{"precopyRounds", "precopyRounds: 2"},
		{"precopyThreshold", "precopyThreshold: 45s"},
		{"precopyMinBytes", "precopyMinBytes: 1Gi"},
		{"precopyMinFiles", "precopyMinFiles: 500"},
		{"precopy-unknown", "precopy: {round: 2}"},
		{"pvConcurrency", "pvConcurrency: 1"},
		{"parallelDigest", "parallelDigest: false"},
		{"manifestFinalSync", "manifestFinalSync: false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.config), 0o600))
			for _, group := range []string{"node", "pod"} {
				t.Run(group, func(t *testing.T) {
					root := testRoot(func(*nodemigrate.Engine, nodemigrate.Options) error {
						t.Fatal("invalid plan attempted to connect to Kubernetes")
						return nil
					})
					stateDir := filepath.Join(dir, group)
					root.SetArgs([]string{group, "plan", "--config", path, "--state", filepath.Join(stateDir, "state.json"),
						"--kubeconfig", "unused", "-n", "app", "--source", "old", "--target", "new"})
					require.ErrorContains(t, root.Execute(), "配置无效")
					require.NoDirExists(t, stateDir)
				})
			}
		})
	}
}

func TestPodPlanPersistsHelperAndMoverResources(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "services.yaml")
	require.NoError(t, os.WriteFile(config, []byte(`helper:
  image: helper:v1
  resources:
    requests: {cpu: 200m}
mover:
  image: mover:v1
  sourceResources:
    limits: {memory: 1Gi}
  targetResources:
    requests: {memory: 384Mi}
reserve: {cpu: 500m, memory: 1Gi, pods: 3}
precopy:
  rounds: 3
  threshold: 45s
  minBytes: 0
  minFiles: 1200
`), 0o600))
	path := filepath.Join(dir, "private", "state.json")
	pod, controller := planPodFixture("old")
	root := testRoot(fakePlanConnection(pod, controller))
	var out, stderr bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&stderr)
	root.SetArgs([]string{"pod", "plan", "--config", config, "--state", path, "--kubeconfig", "unused",
		"-n", "app", "--pod", "db-0", "--target", "new", "--mover-image", "mover:v2", "--precopy-threshold", "30s"})
	require.NoError(t, root.Execute(), stderr.String())
	state, err := nodemigrate.LoadState(path)
	require.NoError(t, err)
	o := state.Options
	require.Equal(t, "helper:v1", o.HelperImage)
	require.Equal(t, "mover:v2", o.MoverImage)
	require.Equal(t, "200m", o.HelperResources.Requests.Cpu().String())
	require.Equal(t, "1Gi", o.SourceResources.Limits.Memory().String())
	require.Equal(t, "384Mi", o.TargetResources.Requests.Memory().String())
	require.Equal(t, "500m", o.ReserveCPU)
	require.Equal(t, "1Gi", o.ReserveMemory)
	require.Equal(t, int64(3), o.ReservePods)
	require.True(t, o.Precopy)
	require.Equal(t, 3, o.PrecopyRounds)
	require.Equal(t, 30*time.Second, o.PrecopyThreshold)
	require.Zero(t, o.PrecopyMinBytes)
	require.Equal(t, int64(1200), o.PrecopyMinFiles)
}

func TestReserveConfigPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name, config string
		flags        []string
		cpu, memory  string
		pods         int64
	}{
		{"defaults", "{}", nil, "200m", "256Mi", 2},
		{"grouped", "reserve:\n  cpu: 400m\n  memory: 2Gi\n  pods: 4\n", nil, "400m", "2Gi", 4},
		{"partial", "reserve:\n  cpu: 300m\n", nil, "300m", "256Mi", 2},
		{"flags-win", "reserve:\n  cpu: 400m\n  memory: 2Gi\n  pods: 4\n", []string{"--reserve-cpu", "500m", "--reserve-memory", "3Gi", "--reserve-pods", "5"}, "500m", "3Gi", 5},
		{"explicit-zero", "reserve:\n  pods: 0\n", nil, "200m", "256Mi", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "reserve.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.config), 0o600))
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
			require.NoError(t, err)
			require.NoError(t, plan.Flags().Parse(tc.flags))
			var o nodemigrate.Options
			o.ReserveCPU, err = plan.Flags().GetString("reserve-cpu")
			require.NoError(t, err)
			o.ReserveMemory, err = plan.Flags().GetString("reserve-memory")
			require.NoError(t, err)
			o.ReservePods, err = plan.Flags().GetInt64("reserve-pods")
			require.NoError(t, err)
			require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
			require.Equal(t, tc.cpu, o.ReserveCPU)
			require.Equal(t, tc.memory, o.ReserveMemory)
			require.Equal(t, tc.pods, o.ReservePods)
		})
	}
}

func TestInvalidReserveConfigFailsBeforeOpeningState(t *testing.T) {
	for _, tc := range []struct{ name, config, want string }{
		{"unknown-key", "reserve: {memroy: 1Gi}\n", "配置无效"},
		{"invalid-pod-type", "reserve: {pods: many}\n", "配置无效"},
		{"invalid-cpu", "reserve: {cpu: invalid}\n", "reserve-cpu"},
		{"too-few-pod-slots", "reserve: {pods: 1}\n", "reserve-pods"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "reserve.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.config), 0o600))
			root := testRoot(kubeclient.ConnectMigrationEngine)
			stateDir := filepath.Join(dir, "private")
			root.SetArgs([]string{"node", "plan", "--source", "old", "--target", "new", "--config", path, "--state", filepath.Join(stateDir, "state.json")})
			require.ErrorContains(t, root.Execute(), tc.want)
			require.NoDirExists(t, stateDir)
		})
	}
}

func TestExampleConfigsUseSupportedImageSettings(t *testing.T) {
	paths, err := filepath.Glob("../../../examples/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		if filepath.Base(path) == "demo.yaml" {
			continue // This is a Kubernetes manifest, not a migration configuration.
		}
		t.Run(filepath.Base(path), func(t *testing.T) {
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
			require.NoError(t, err)
			o := nodemigrate.Options{MoverImage: toolassets.DefaultMoverImage}
			defaults := config.Defaults()
			o.PrecopyRounds = *defaults.Precopy.Rounds
			o.RsyncBandwidthLimit = *defaults.RsyncBandwidthLimit
			require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
			require.NoError(t, nodemigrate.ValidateMoverImage(o.MoverImage))
			if filepath.Base(path) == "offline.yaml" {
				require.Equal(t, "registry.example.com/migration/kube-migrate-mover:v0.4.0", o.MoverImage)
				require.Equal(t, "registry.example.com/migration/busybox:1.36.1", o.HelperImage)
				require.Empty(t, o.HelperPullSecret)
				require.Empty(t, o.MoverPullSecret)
			} else {
				require.Equal(t, toolassets.DefaultMoverImage, o.MoverImage)
			}
			rounds, bandwidth := 1, int64(262144)
			switch filepath.Base(path) {
			case "threshold.yaml":
				rounds = 2
				require.Equal(t, 45*time.Second, o.PrecopyThreshold)
			case "low-impact.yaml":
				bandwidth = 20480
			}
			require.Equal(t, rounds, o.PrecopyRounds)
			require.Equal(t, bandwidth, o.RsyncBandwidthLimit)
		})
	}
}

func TestMoverImageConfigPrecedence(t *testing.T) {
	const nested = "mover:\n  image: registry.example.com/mover:nested\n"
	for _, tc := range []struct {
		name, config, want, wantError string
		flags                         []string
	}{
		{name: "default", want: toolassets.DefaultMoverImage},
		{name: "nested", config: nested, want: "registry.example.com/mover:nested"},
		{name: "CLI takes precedence", config: nested, flags: []string{"--mover-image=registry.example.com/mover:cli"}, want: "registry.example.com/mover:cli"},
		{name: "explicit empty is invalid", config: nested, flags: []string{"--mover-image="}, wantError: "不能为空"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"pod", "plan"})
			require.NoError(t, err)
			flags := plan.Flags()
			require.NoError(t, flags.Parse(tc.flags))
			var o nodemigrate.Options
			o.MoverImage, err = flags.GetString("mover-image")
			require.NoError(t, err)
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.config), 0o600))
			require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
			err = nodemigrate.ValidateMoverImage(o.MoverImage)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, o.MoverImage)
		})
	}
}

func TestPlanResolvesHostPathByNodeNameOnly(t *testing.T) {
	for _, tc := range []struct {
		name     string
		args     []string
		src, dst string
	}{
		{"node", []string{"node", "plan", "--source", "old"}, "/data", "/mnt/local"},
		{"pod", []string{"pod", "plan", "--pod", "db-0"}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := filepath.Join(dir, "plan.yaml")
			require.NoError(t, os.WriteFile(cfg, []byte("nodes: {hostPath: /data, overrides: {new: {hostPath: /mnt/local}, old-host: {hostPath: /wrong}, 10.0.0.1: {hostPath: /other}}}\n"), 0600))
			path := filepath.Join(dir, "private", "state.json")
			pod, controller := planPodFixture("old")
			cmd := testRoot(fakePlanConnection(pod, controller))
			cmd.SetArgs(append(tc.args, "--target", "new", "-n", "app", "--state", path, "--config", cfg, "--kubeconfig", "unused"))
			require.NoError(t, cmd.Execute())
			state, err := nodemigrate.LoadState(path)
			require.NoError(t, err)
			require.Equal(t, tc.src, state.SourceConfig.HostPath)
			require.Equal(t, tc.dst, state.TargetConfig.HostPath)
		})
	}
}
func TestPlanRejectsInvalidRoots(t *testing.T) {
	for _, nodes := range []string{"hostPath: /", "hostPath: ../volumes", "hostPath: /opt/../sys", "overrides: {bad/name: {hostPath: /data}}", "overrides: {old: {hostPath: ''}}"} {
		dir := t.TempDir()
		path := filepath.Join(dir, "plan.yaml")
		require.NoError(t, os.WriteFile(path, []byte("nodes: {"+nodes+"}\n"), 0600))
		cmd := testRoot(kubeclient.ConnectMigrationEngine)
		cmd.SetArgs([]string{"node", "plan", "--source", "old", "--target", "new", "--config", path, "--state", filepath.Join(dir, "private", "state.json")})
		require.ErrorContains(t, cmd.Execute(), "nodes")
		require.NoDirExists(t, filepath.Join(dir, "private"))
	}
}

func TestPlanRejectsInvalidScopeBeforeOpeningState(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags []string
	}{{"invalid-allowlist", []string{"--namespace", "bad/name"}}, {"invalid-blocklist", []string{"--exclude-namespace", "bad/name"}}} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "private", "state.json")
			cmd := testRoot(kubeclient.ConnectMigrationEngine)
			args := []string{"node", "plan", "--source", "old", "--target", "new", "--state", path}
			cmd.SetArgs(append(args, tc.flags...))
			require.ErrorContains(t, cmd.Execute(), "namespace")
			require.NoDirExists(t, filepath.Dir(path))
		})
	}
}

func TestConfigRejectsUnknownKeysAndUnsafeLabelsBeforeConnecting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.yaml")
	require.NoError(t, os.WriteFile(path, []byte("helprImage: typo:v1\n"), 0o600))
	root := testRoot(kubeclient.ConnectMigrationEngine)
	root.SetArgs([]string{"node", "plan", "--source", "old", "--target", "new", "--namespace", "app", "--state", filepath.Join(t.TempDir(), "state.json"), "--config", path})
	require.ErrorContains(t, root.Execute(), "配置无效")
	root = testRoot(kubeclient.ConnectMigrationEngine)
	root.SetArgs([]string{"node", "plan", "--source", "old", "--target", "new", "--namespace", "app", "--state", filepath.Join(t.TempDir(), "state.json"), "--target-label", "kubernetes.io/hostname=spoofed"})
	require.ErrorContains(t, root.Execute(), "unknown flag")
}

func TestPlanBandwidthDefaultsAndOverrides(t *testing.T) {
	for _, tc := range []struct {
		name, config string
		flags        []string
		want         int64
	}{
		{"no-config", "", nil, 262144},
		{"omitted-in-config", "precopy: {enabled: true}\n", nil, 262144},
		{"config-unlimited", "rsyncBandwidthLimit: 0\n", nil, 0},
		{"config-custom", "rsyncBandwidthLimit: 20480\n", nil, 20480},
		{"flag-unlimited", "rsyncBandwidthLimit: 20480\n", []string{"--rsync-bandwidth-limit", "0"}, 0},
		{"flag-custom", "rsyncBandwidthLimit: 0\n", []string{"--rsync-bandwidth-limit", "102400"}, 102400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
			require.NoError(t, err)
			require.NoError(t, plan.Flags().Parse(tc.flags))
			bandwidth, err := plan.Flags().GetInt64("rsync-bandwidth-limit")
			require.NoError(t, err)
			o := nodemigrate.Options{RsyncBandwidthLimit: bandwidth}
			var path string
			if tc.config != "" {
				path = filepath.Join(t.TempDir(), "migration.yaml")
				require.NoError(t, os.WriteFile(path, []byte(tc.config), 0o600))
			}
			require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
			require.Equal(t, tc.want, o.RsyncBandwidthLimit)
		})
	}
}

func TestRsyncCompressConfigAndExplicitFlags(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration.yaml")
	require.NoError(t, os.WriteFile(path, []byte("rsyncCompress: true\n"), 0o600))
	for _, tc := range []struct {
		name  string
		flags []string
		want  bool
	}{
		{"config", nil, true},
		{"flag", []string{"--rsync-compress=false"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
			require.NoError(t, err)
			require.NoError(t, plan.Flags().Parse(tc.flags))
			compress, err := plan.Flags().GetBool("rsync-compress")
			require.NoError(t, err)
			o := nodemigrate.Options{RsyncCompress: compress}
			require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
			require.Equal(t, tc.want, o.RsyncCompress)
		})
	}
}

func TestInvalidBandwidthFailsBeforeOpeningStateOrConnecting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new-directory", "state.json")
	cmd := testRoot(kubeclient.ConnectMigrationEngine)
	cmd.SetArgs([]string{"node", "plan", "--source", "old", "--target", "new", "--namespace", "app", "--state", path, "--rsync-bandwidth-limit", "-1"})
	require.ErrorContains(t, cmd.Execute(), "--rsync-bandwidth-limit")
	require.NoDirExists(t, filepath.Dir(path))
}

func TestPrecopyDefaultsEnabledAndConfigCanDisableIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration.yaml")
	require.NoError(t, os.WriteFile(path, []byte("precopy: {enabled: false, rounds: 5, threshold: 45s}\n"), 0o600))
	for _, tc := range []struct {
		name            string
		flags           []string
		useConfig, want bool
	}{
		{"default", nil, false, true},
		{"disabled-by-config", nil, true, false},
		{"flag-enables", []string{"--precopy=true"}, true, true},
		{"flag-disables", []string{"--precopy=false"}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
			require.NoError(t, err)
			require.NoError(t, plan.Flags().Parse(tc.flags))
			o := nodemigrate.Options{}
			o.Precopy, err = plan.Flags().GetBool("precopy")
			require.NoError(t, err)
			o.PrecopyRounds, err = plan.Flags().GetInt("precopy-rounds")
			require.NoError(t, err)
			o.PrecopyThreshold, err = plan.Flags().GetDuration("precopy-threshold")
			require.NoError(t, err)
			if tc.useConfig {
				require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
			}
			require.Equal(t, tc.want, o.Precopy)
			if tc.useConfig {
				require.Equal(t, 5, o.PrecopyRounds)
				require.Equal(t, 45*time.Second, o.PrecopyThreshold)
			} else {
				require.Equal(t, 1, o.PrecopyRounds)
				require.Zero(t, o.PrecopyThreshold)
			}
		})
	}
}

func TestConfigExclusionsAndExplicitFlags(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scope.yaml")
	require.NoError(t, os.WriteFile(path, []byte("namespaces: [app, infra]\nexcludeNamespaces: [kube-system, monitoring]\n"), 0o600))
	cmd, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
	require.NoError(t, err)
	var options nodemigrate.Options
	require.NoError(t, cli.ApplyPlanConfig(cmd, &options, path))
	require.Equal(t, []string{"app", "infra"}, options.Namespaces)
	require.Equal(t, []string{"kube-system", "monitoring"}, options.ExcludeNamespaces)
	require.NoError(t, cmd.Flags().Parse([]string{"--exclude-namespace", "logging"}))
	options.ExcludeNamespaces = []string{"logging"}
	require.NoError(t, cli.ApplyPlanConfig(cmd, &options, path))
	require.Equal(t, []string{"logging"}, options.ExcludeNamespaces)
}

func TestRegistryConfigAndPrecedence(t *testing.T) {
	const config = "registry: {repository: registry.test/project}\n"
	for _, mode := range []string{"pod", "node"} {
		for _, tc := range []struct {
			name, body              string
			flags                   []string
			prefix, secret, wantErr string
		}{
			{"config", config, nil, "registry.test/project", "", ""},
			{"flags", config + "helper: {pullSecret: readonly}", []string{"--registry=reg.test:5000/team"}, "reg.test:5000/team", "readonly", ""},
			{"bad helper secret", config + "helper: {pullSecret: ns/secret}", nil, "", "", "helper.pullSecret"},
			{"bad mover secret", config + "mover: {pullSecret: ns/secret}", nil, "", "", "mover.pullSecret"},
			{"removed push block", "registry: {push: {username: test}}", nil, "", "", "push"},
			{"removed pull secret", "registry: {pullSecret: km-pull}", nil, "", "", "pullSecret"},
			{"reject credentials in helper", "helper: {image: 'https://demo:mockpassword@registry.test/helper:1'}", nil, "", "", "helper-image"},
			{"reject credentials in mover", "mover: {image: 'https://demo:mockpassword@registry.test/mover:1'}", nil, "", "", "mover-image"},
			{"reject credentials even with both overrides", config, []string{"--registry=https://example:mockpassword@reg.test/project", "--helper-image=reg.test/project/helper:1", "--mover-image=reg.test/project/mover:1"}, "", "", "registry"},
			{"bad repository", "registry: {repository: team}", nil, "", "", "registry"},
			{"mixed images", config + "helper: {image: test.invalid/team/other:1}", nil, "", "", "冲突"},
			{"old prefix", "registry: {prefix: registry.example.com/team}", nil, "", "", "prefix"},
			{"no password", "registry: {password: not-used}", nil, "", "", "password"},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				p, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{mode, "plan"})
				require.NoError(t, err)
				require.NoError(t, p.Flags().Parse(tc.flags))
				file := filepath.Join(t.TempDir(), "offline.yaml")
				require.NoError(t, os.WriteFile(file, []byte(tc.body), 0600))
				var o nodemigrate.Options
				err = cli.ApplyPlanConfig(p, &o, file)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					require.NotContains(t, err.Error(), "mockpassword")
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.prefix+"/busybox:1.36.1", o.HelperImage)
				require.Equal(t, tc.prefix+"/kube-migrate-mover:v0.4.0", o.MoverImage)
				require.Equal(t, tc.secret, o.HelperPullSecret)
			})
		}
	}
}

func TestPlanDoesNotPersistRegistryCredentials(t *testing.T) {
	file := filepath.Join(t.TempDir(), "offline.yaml")
	body := "registry:\n  repository: registry.test/team\n  auth:\n    username: push-only\n    password: token-only-for-upload\n"
	require.NoError(t, os.WriteFile(file, []byte(body), 0600))
	plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
	require.NoError(t, err)
	var opts nodemigrate.Options
	require.NoError(t, cli.ApplyPlanConfig(plan, &opts, file))
	saved, err := json.Marshal(opts)
	require.NoError(t, err)
	require.NotContains(t, string(saved), "token-only-for-upload")
	require.NotContains(t, string(saved), "push-only")
	require.Equal(t, file, opts.RegistryConfig)
}

func TestPlanRegistryAuthBindingUsesEffectiveRegistry(t *testing.T) {
	const original = "registry.test:5443/original"
	const effective = "registry.test:5443/override"
	const inlineAuth = "{username: pull, password: test-secret}"
	const docker = "{dockerConfig: true}"
	for _, tc := range []struct{ name, auth, yamlRepo, flagRepo, wantErr string }{
		{name: "password project override", auth: inlineAuth, yamlRepo: original, flagRepo: effective},
		{name: "password cross-host", auth: inlineAuth, yamlRepo: original, flagRepo: "other.test:5443/team", wantErr: "主机或端口"},
		{name: "password cross-port", auth: inlineAuth, yamlRepo: original, flagRepo: "registry.test:5000/team", wantErr: "主机或端口"},
		{name: "password missing configured repository", auth: inlineAuth, flagRepo: effective, wantErr: "必须设置 registry.repository"},
		{name: "Docker project override", auth: docker, yamlRepo: original, flagRepo: effective},
		{name: "Docker repository from CLI", auth: docker, flagRepo: effective},
		{name: "Docker cross-host", auth: docker, yamlRepo: original, flagRepo: "other.test:5443/team", wantErr: "主机或端口"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
			require.NoError(t, err)
			require.NoError(t, plan.Flags().Set("registry", tc.flagRepo))
			file := filepath.Join(t.TempDir(), "migration.yaml")
			require.NoError(t, os.WriteFile(file, []byte("registry:\n  repository: "+tc.yamlRepo+"\n  auth: "+tc.auth+"\n"), 0600))
			var o nodemigrate.Options
			err = cli.ApplyPlanConfig(plan, &o, file)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, effective, o.RegistryRepository)
			require.Equal(t, effective+"/busybox:1.36.1", o.HelperImage)
			require.Equal(t, effective+"/kube-migrate-mover:v0.4.0", o.MoverImage)
			require.Equal(t, file, o.RegistryConfig)
		})
	}
}

func TestPlanUsesExplicitPullSecretsWithoutRegistryAuth(t *testing.T) {
	file := filepath.Join(t.TempDir(), "offline.yaml")
	body := "registry:\n  repository: registry.test/team\n  auth: {dockerConfig: true}\nhelper: {pullSecret: existing-a}\nmover: {pullSecret: existing-b}\n"
	require.NoError(t, os.WriteFile(file, []byte(body), 0600))
	plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
	require.NoError(t, err)
	require.NoError(t, plan.Flags().Set("registry", "other.test/team"))
	var o nodemigrate.Options
	require.NoError(t, cli.ApplyPlanConfig(plan, &o, file))
	require.Empty(t, o.RegistryConfig)
	require.Equal(t, "existing-a", o.HelperPullSecret)
	require.Equal(t, "existing-b", o.MoverPullSecret)
}
