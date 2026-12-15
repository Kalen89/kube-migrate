package workload

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/config"
	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

const defaultNodeStatePath = ".kube-migrate/state.json"

type connector func(*nodemigrate.Engine, nodemigrate.Options) error

// AddActions installs the shared workflow. Only pod plan selects one instance.
func AddActions(group *cobra.Command) { addActions(group, kubeclient.ConnectMigrationEngine) }

func addActions(group *cobra.Command, connect connector) {
	for _, action := range []string{"plan", "apply", "resume", "status", "verify"} {
		group.AddCommand(actionCommand(action, group.Name() == "pod", connect))
	}
}

func actionCommand(action string, singlePod bool, connect connector) *cobra.Command {
	var o nodemigrate.Options
	var downtime, jsonOutput, verbose bool
	var resumeBandwidthLimit int64
	var configPath, progressMode, precopyMinBytes, resumeMemoryLimit string
	cmd := &cobra.Command{Use: action, Short: "Workload migration " + action, Args: cobra.NoArgs}
	f := cmd.Flags()
	f.StringVar(&o.StatePath, "state", defaultNodeStatePath, "Private checkpoint file; its directory is created automatically (0700)")
	f.BoolVar(&jsonOutput, "json", false, "Print a redacted JSON summary")
	f.StringVar(&progressMode, "progress", "auto", "Progress display: auto, plain, or tty; never changes the saved migration")
	f.BoolVar(&verbose, "verbose", false, "Include diagnostic detail in terminal progress; the private log always retains details")
	if action == "plan" {
		defaults := config.Defaults()
		f.String("registry", "", "Registry host and optional project for bundled migration images")
		if singlePod {
			f.StringSliceVarP(&o.Namespaces, "namespace", "n", nil, "Namespace of the selected Pod (required)")
			f.StringVar(&o.Pod, "pod", "", "Name of the Pod to migrate with its PVCs (required; may also be set in --config)")
		} else {
			f.StringSliceVarP(&o.Namespaces, "namespace", "n", nil, "Optional namespace allowlist; when set it takes precedence over exclusions")
			f.StringSliceVar(&o.ExcludeNamespaces, "exclude-namespace", nil, "Additional namespaces to exclude when no allowlist is set; kube-system is excluded by default")
		}
		f.StringVar(&configPath, "config", "", "YAML/JSON configuration for node paths, namespace scope, images, capacity reserve and health checks")
		f.StringVar(&o.ReserveCPU, "reserve-cpu", defaults.Reserve.CPU, "CPU request reserve for temporary migration helpers")
		f.StringVar(&o.ReserveMemory, "reserve-memory", defaults.Reserve.Memory, "Memory request reserve for temporary migration helpers")
		f.Int64Var(&o.ReservePods, "reserve-pods", *defaults.Reserve.Pods, "Spare target Pod slots (minimum 2)")
		sourceHelp := "Source Node name"
		if singlePod {
			sourceHelp += " (inferred from the Pod if omitted)"
		}
		f.StringVar(&o.Source, "source", "", sourceHelp)
		f.StringVar(&o.Target, "target", "", "Ready schedulable target Node in the same cluster")
		f.StringVar(&o.Kubeconfig, "kubeconfig", clientcmd.RecommendedHomeFile, "Kubeconfig file; otherwise detect KUBECONFIG, user config, kubeadm admin.conf or K3s config")
		f.StringVar(&o.Context, "context", "", "Kubernetes context (default: current context)")
		f.StringVar(&o.HelperImage, "helper-image", defaults.Helper.Image, "Volume binding helper image")
		f.StringVar(&o.MoverImage, "mover-image", defaults.Mover.Image, "Single mover image containing rsync >= 3.2.0 and kube-migrate-mover (mTLS)")
		f.DurationVar(&o.WaitTimeout, "wait-timeout", 10*time.Minute, "Timeout per Kubernetes transition")
		f.DurationVar(&o.CopyTimeout, "copy-timeout", 12*time.Hour, "Timeout per volume copy/digest")
		f.Int64Var(&o.RsyncBandwidthLimit, "rsync-bandwidth-limit", *defaults.RsyncBandwidthLimit, "Per-rsync limit in KiB/s for online precopy only (0: unlimited). Stopped-source copies are unlimited")
		f.BoolVar(&o.RsyncCompress, "rsync-compress", false, "Enable rsync compression for native copies")
		f.StringVar(&o.VerificationMode, "verification-mode", *defaults.VerificationMode, "Post-stop verification tier: auto (strict when total PVC requests <= 10GiB, fast above), fast (metadata guard and metadata tree compare, falling back to full checksum when prerequisites are unmet), strict (full content digests); resolved at plan time and persisted")
		f.BoolVar(&o.Precopy, "precopy", *defaults.Precopy.Enabled, "Copy while the source runs; final stopped-source sync and post-stop verification remain mandatory")
		f.IntVar(&o.PrecopyRounds, "precopy-rounds", *defaults.Precopy.Rounds, "Maximum online rounds per pending volume per apply/resume attempt (1-20)")
		f.DurationVar(&o.PrecopyThreshold, "precopy-threshold", 0, "0: complete the configured successful rounds; otherwise require a successful rsync container runtime within this threshold (up to 1h); not a downtime guarantee")
		f.StringVar(&precopyMinBytes, "precopy-min-bytes", defaults.Precopy.MinBytes, "Skip online precopy when actual source data is below this size and entry count is below --precopy-min-files (e.g. 2Gi; 0 forces precopy for all volumes)")
		f.Int64Var(&o.PrecopyMinFiles, "precopy-min-files", *defaults.Precopy.MinFiles, "Minimum source entry count required to force online precopy even when data is below --precopy-min-bytes")
	}
	if action == "apply" || action == "resume" {
		f.BoolVar(&downtime, "allow-downtime", false, "Accept temporary downtime of selected workload instances")
	}
	if action == "resume" {
		f.Int64Var(&resumeBandwidthLimit, "rsync-bandwidth-limit", 0, "Persist a per-rsync limit in KiB/s for new online precopy attempts (0: unlimited). Omit to keep the checkpoint value")
		f.StringVar(&resumeMemoryLimit, "rsync-memory-limit", "", "Persist the receiving rsync container's memory limit for new copy attempts (for example 4Gi)")
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) (resultErr error) {
		if err := validateProgressMode(progressMode); err != nil {
			return err
		}
		if o.StatePath == "" {
			return errors.New("必须指定 --state")
		}
		path, err := cli.StatePath(o.StatePath)
		if err != nil {
			return err
		}
		o.StatePath = path
		engine := &nodemigrate.Engine{Output: cmd.ErrOrStderr()}
		if action == "plan" {
			if singlePod && f.Changed("pod") && o.Pod == "" {
				return errors.New("--pod 不能为空")
			}
			if f.Changed("source") && o.Source == "" {
				return errors.New("--source 不能为空")
			}
			q, parseErr := resource.ParseQuantity(precopyMinBytes)
			if parseErr != nil || q.Sign() < 0 {
				return fmt.Errorf("--precopy-min-bytes 无效: %q", precopyMinBytes)
			}
			o.PrecopyMinBytes = q.Value()
			if err := cli.ApplyPlanConfig(cmd, &o, configPath); err != nil {
				return err
			}
			if singlePod && o.Pod == "" {
				return errors.New("pod plan 必须通过 --pod 或 --config 指定 Pod 名称")
			}
			if err := nodemigrate.ValidatePlanOptions(o); err != nil {
				return err
			}
			var explicitKubeconfig string
			if f.Changed("kubeconfig") {
				explicitKubeconfig = o.Kubeconfig
			}
			o.Kubeconfig, err = kubeclient.ResolveKubeconfig(explicitKubeconfig)
			if err != nil {
				return err
			}
		}
		if action == "status" {
			// status remains purely local and does not need Kubernetes credentials.
			state, err := nodemigrate.LoadState(path)
			if err != nil {
				return err
			}
			state.Options.StatePath = path
			return printState(cmd, state, jsonOutput)
		}
		lock, err := nodemigrate.OpenState(path)
		if err != nil {
			return err
		}
		defer func() { _ = lock.Close() }()
		if action == "plan" {
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				return fmt.Errorf("状态文件已存在或无法检查 (%s)：如需继续请执行 resume，如需新建任务请通过 --state 指定新路径", path)
			}
			if o.Pod != "" && o.Source == "" {
				if err := connect(engine, o); err != nil {
					return err
				}
				if err := o.InferPodSource(cmd.Context(), engine.Client); err != nil {
					return err
				}
			}
		} else {
			engine.State, err = nodemigrate.LoadState(path)
			if err != nil {
				return err
			}
			o = engine.State.Options
			o.StatePath = path
			engine.State.Options = o
			if err = nodemigrate.CheckExecutionState(engine.State); err != nil {
				return err
			}
		}
		logFile, err := nodemigrate.OpenLog(path)
		if err != nil {
			return err
		}
		reporter, err := progress.New(progress.Options{Console: cmd.ErrOrStderr(), Detail: logFile, Mode: progressMode, Verbose: verbose})
		if err != nil {
			return errors.Join(err, logFile.Close())
		}
		engine.Output = reporter.DetailWriter("engine")
		engine.Progress = reporter
		engine.Save = nodemigrate.NewCheckpointWriter(path, func(err error) {
			reporter.Emit(progress.Event{Kind: "message", Level: progress.Warn, Message: "脱敏报告刷新失败，迁移继续，请以检查点为准", Err: err})
		})
		output := newOperationOutput(reporter, logFile, action, path)
		executable, exeErr := os.Executable()
		if exeErr != nil {
			executable = os.Args[0]
		}
		output.executable = executable
		output.commandGroup = cli.CommandGroup(cmd)
		defer func() {
			// The checkpoint writer publishes reports after persisting transaction changes.
			// Do not publish newer in-memory state if checkpoint persistence failed.
			resultErr = output.finish(resultErr)
		}()
		if err := output.start(engine.State, o); err != nil {
			return err
		}
		if (action == "apply" || action == "resume") && !downtime {
			return errors.New("请检查迁移计划并指定 --allow-downtime")
		}
		if action == "resume" {
			var bandwidth *int64
			var memory *string
			if f.Changed("rsync-bandwidth-limit") {
				bandwidth = &resumeBandwidthLimit
			}
			if f.Changed("rsync-memory-limit") {
				memory = &resumeMemoryLimit
			}
			if err := saveResumeCopyOptions(engine, bandwidth, memory); err != nil {
				return err
			}
		}
		if engine.Client == nil {
			if err := connect(engine, o); err != nil {
				return err
			}
		}
		switch action {
		case "plan":
			if _, err = engine.Plan(cmd.Context(), o); err == nil {
				err = engine.Preflight(cmd.Context())
			}
			if err == nil {
				err = engine.Save(engine.State)
			}
		case "verify":
			err = engine.Verify(cmd.Context())
		default:
			engine.LoadRegistryAuth = func() ([]byte, error) {
				return config.LoadRegistryAuth(engine.State.Options)
			}
			engine.UseNativeCopier()
			err = engine.Apply(cmd.Context(), true)
		}
		if err != nil {
			if engine.State == nil {
				return err
			}
			if _, statErr := os.Stat(path); os.IsNotExist(statErr) {
				return fmt.Errorf("计划未完成，尚未保存可执行检查点: %w", err)
			}
			return fmt.Errorf("迁移未完成，检查已保存状态 %s: %w", path, err)
		}
		if action == "plan" {
			output.plan(engine.State)
		}
		output.complete(engine.State)
		if err := output.close(); err != nil {
			return err
		}
		if err := printState(cmd, engine.State, jsonOutput); err != nil {
			return err
		}
		if action == "plan" && !jsonOutput {
			return cli.PrintPlanCompletion(cmd, path)
		}
		return nil
	}
	return cmd
}
