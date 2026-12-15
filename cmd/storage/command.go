package storage

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/config"
	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/storagemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

const (
	defaultStorageStatePath = ".kube-migrate/storage.json"
)

type storageClientFactory func(storagemigrate.StorageOptions) (client.WithWatch, *rest.Config, error)

// New builds the StorageClass migration commands.
func New() *cobra.Command { return newStorageCommand(storageClient) }

func newStorageCommand(connect storageClientFactory) *cobra.Command {
	var path string
	root := &cobra.Command{Use: "storage", Short: "Migrate a workload's PVCs to a different StorageClass", Args: cobra.NoArgs, RunE: cli.Help}
	root.PersistentFlags().StringVar(&path, "state", defaultStorageStatePath, "Private StorageClass migration checkpoint")
	var o storagemigrate.StorageOptions
	var ref, targetSize, configPath string
	plan := &cobra.Command{Use: "plan", Short: "Inspect one workload and save a StorageClass migration plan", Args: cobra.NoArgs}
	defaults := config.Defaults()
	flags := plan.Flags()
	flags.String("registry", "", "Registry host and optional project for bundled migration images")
	flags.StringVar(&configPath, "config", "", "Read registry and helper/mover image settings from a migration configuration")
	flags.StringVarP(&o.Namespace, "namespace", "n", "", "Namespace of the workload")
	flags.StringVar(&ref, "workload", "", "Workload as deployment/NAME, daemonset/NAME or statefulset/NAME")
	flags.StringVar(&o.From, "from", "", "Source StorageClass; optional when all non-target workload PVCs share one StorageClass")
	flags.StringVar(&o.To, "to", "", "Destination StorageClass")
	flags.StringVar(&targetSize, "target-size", "", "Capacity for each migrated PVC (for example 50Gi). Omit to keep each source request")
	flags.StringVar(&o.Kubeconfig, "kubeconfig", "", "Kubeconfig file (defaults to the usual kubeconfig or K3s path)")
	flags.StringVar(&o.Context, "context", "", "Kubernetes context")
	flags.StringVar(&o.HelperImage, "helper-image", toolassets.DefaultHelperImage, "Image for the temporary PVC binding Pod")
	flags.StringVar(&o.MoverImage, "mover-image", toolassets.DefaultMoverImage, "Single mover image containing rsync >= 3.2.0 and kube-migrate-mover (mTLS)")
	flags.DurationVar(&o.WaitTimeout, "wait-timeout", 10*time.Minute, "Timeout per Kubernetes transition")
	flags.DurationVar(&o.CopyTimeout, "copy-timeout", 12*time.Hour, "Timeout per volume copy")
	flags.Int64Var(&o.RsyncBandwidthLimit, "rsync-bandwidth-limit", *defaults.RsyncBandwidthLimit, "Per-rsync limit in KiB/s for online precopy only (0: unlimited). Stopped-source copies are unlimited")
	flags.StringVar(&o.VerificationMode, "verification-mode", "auto",
		"Stopped-source verification: auto (strict when total source PVC requests <= 10GiB, fast above), fast (use precopy metadata evidence when available), strict (full-volume checksum)")
	flags.BoolVar(&o.Precopy, "precopy", *defaults.Precopy.Enabled, "Copy while the workload runs; verify after stopping the source")
	flags.IntVar(&o.PrecopyRounds, "precopy-rounds", *defaults.Precopy.Rounds, "Maximum online rounds per volume (1-20)")
	flags.DurationVar(&o.PrecopyThreshold, "precopy-threshold", 0, "0: complete configured successful rounds; otherwise require a successful rsync container runtime within this threshold (up to 1h)")
	flags.BoolVar(&o.RsyncCompress, "rsync-compress", false, "Enable rsync compression for native copies")
	plan.RunE = func(cmd *cobra.Command, _ []string) error {
		var err error
		var cfg config.Plan
		if configPath != "" {
			cfg, err = config.Read(configPath)
			if err != nil {
				return err
			}
		}
		if err := cli.ApplyImageConfig(cmd, &o.Options, cfg, configPath); err != nil {
			return err
		}
		if err := nodemigrate.ValidateMoverImage(o.MoverImage); err != nil {
			return err
		}
		o.Kind, o.Name, err = parseStorageWorkload(ref)
		if err != nil {
			return err
		}
		if len(validation.IsDNS1123Label(o.Namespace)) != 0 {
			return errors.New("必须通过 --namespace 指定有效命名空间")
		}
		if flags.Changed("from") && o.From == "" {
			return errors.New("--from 不能为空")
		}
		if err := o.ValidateStorageClasses(); err != nil {
			return err
		}
		if o.WaitTimeout <= 0 || o.CopyTimeout <= 0 || o.RsyncBandwidthLimit < 0 {
			return errors.New("迁移超时必须为正数，带宽上限不可为负数")
		}
		if err := nodemigrate.ValidatePrecopyOptions(o.Options); err != nil {
			return err
		}
		if err := o.ValidateVerificationMode(); err != nil {
			return err
		}
		if flags.Changed("target-size") {
			size, parseErr := resource.ParseQuantity(targetSize)
			if parseErr != nil || size.Sign() <= 0 {
				return fmt.Errorf("--target-size 必须是正容量，例如 50Gi，收到 %q", targetSize)
			}
			o.TargetSize = &size
		}
		o.StatePath, err = cli.StatePath(path)
		if err != nil {
			return err
		}
		o.Kubeconfig, err = kubeclient.ResolveKubeconfig(o.Kubeconfig)
		if err != nil {
			return err
		}
		lock, err := nodemigrate.OpenState(o.StatePath)
		if err != nil {
			return err
		}
		defer func() { _ = lock.Close() }()
		c, _, err := connect(o)
		if err != nil {
			return err
		}
		state, err := storagemigrate.PlanStorage(cmd.Context(), c, o)
		if err != nil {
			return err
		}
		if err := printStorageState(cmd, state); err != nil {
			return err
		}
		return cli.PrintPlanCompletion(cmd, o.StatePath)
	}
	root.AddCommand(plan, storageExecution("apply", &path, connect), storageExecution("resume", &path, connect), storageExecution("verify", &path, connect), &cobra.Command{
		Use: "status", Short: "Show the saved StorageClass migration checkpoint", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			path, err := cli.StatePath(path)
			if err != nil {
				return err
			}
			state, err := storagemigrate.LoadStorageMigration(path)
			if err != nil {
				return err
			}
			return printStorageState(cmd, state)
		},
	})
	return root
}

func parseStorageWorkload(ref string) (string, string, error) {
	kind, name, ok := strings.Cut(ref, "/")
	if !ok || len(validation.IsDNS1123Subdomain(name)) != 0 {
		return "", "", errors.New("--workload 必须为 deployment/NAME、daemonset/NAME 或 statefulset/NAME")
	}
	switch strings.ToLower(kind) {
	case "deploy", "deployment":
		return "Deployment", name, nil
	case "ds", "daemonset":
		return "DaemonSet", name, nil
	case "sts", "statefulset":
		return "StatefulSet", name, nil
	default:
		return "", "", fmt.Errorf("不支持的工作负载类型 %q", kind)
	}
}

func storageClient(o storagemigrate.StorageOptions) (client.WithWatch, *rest.Config, error) {
	config, err := kubeclient.RESTConfig(o.Options)
	if err != nil {
		return nil, nil, err
	}
	c, err := client.NewWithWatch(config, client.Options{Scheme: scheme.Scheme})
	return c, config, err
}

func storageExecution(action string, statePath *string, connect storageClientFactory) *cobra.Command {
	var downtime bool
	cmd := &cobra.Command{Use: action, Short: "Execute a saved StorageClass migration plan", Args: cobra.NoArgs}
	if action == "verify" {
		cmd.Short = "Verify the workload and PVCs after StorageClass migration"
	} else {
		cmd.Flags().BoolVar(&downtime, "allow-downtime", false, "Accept a pause of the entire selected workload")
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		if action != "verify" && !downtime {
			return errors.New("请检查迁移计划并指定 --allow-downtime")
		}
		path, err := cli.StatePath(*statePath)
		if err != nil {
			return err
		}
		lock, err := nodemigrate.OpenState(path)
		if err != nil {
			return err
		}
		defer func() { _ = lock.Close() }()
		state, err := storagemigrate.LoadStorageMigration(path)
		if err != nil {
			return err
		}
		c, restConfig, err := connect(state.Selection)
		if err != nil {
			return err
		}
		if action == "verify" {
			if err := storagemigrate.VerifyStorage(cmd.Context(), c, state); err != nil {
				return fmt.Errorf("StorageClass 迁移验证失败（状态文件 %q）: %w", path, err)
			}
		} else {
			loadAuth := func() ([]byte, error) { return config.LoadRegistryAuth(state.Selection.Options) }
			err := storagemigrate.ApplyStorage(cmd.Context(), c, state, cmd.ErrOrStderr(), kubeclient.PodLogStream(restConfig), downtime, loadAuth)
			if err != nil {
				return fmt.Errorf("StorageClass 迁移未完成（状态文件 %q）: %w", path, err)
			}
		}
		return printStorageState(cmd, state)
	}
	return cmd
}

func printStorageState(cmd *cobra.Command, state *storagemigrate.StorageMigration) error {
	o := state.Selection
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s %s/%s  %s → %s  %s\n", o.Kind, o.Namespace, o.Name, o.From, o.To, state.Phase); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "状态文件：%s\n", o.StatePath); err != nil {
		return err
	}
	mode := o.VerificationMode
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "  校验模式 %s\n", mode); err != nil {
		return err
	}
	for _, volume := range state.Volumes {
		target := "-"
		if volume.TargetPV != nil {
			target = volume.TargetPV.Name
		}
		sourceSize := volume.PVC.Spec.Resources.Requests.Storage()
		targetSize := o.TargetRequest(volume.PVC.Spec.Resources)
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "  PVC %s  %s → %s  PV %s → %s  %s\n",
			volume.PVC.Name, sourceSize.String(), targetSize.String(), volume.PV.Name, target, volume.Phase); err != nil {
			return err
		}
	}
	if len(state.Templates) != 0 {
		_, err := fmt.Fprintf(cmd.OutOrStdout(), "  StatefulSet 卷模板 %s\n", strings.Join(state.Templates, ", "))
		return err
	}
	return nil
}
