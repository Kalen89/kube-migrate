package cli

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
)

// Help makes a command group runnable so Cobra rejects unknown actions.
func Help(cmd *cobra.Command, _ []string) error { return cmd.Help() }

func StatePath(path string) (string, error) {
	if path == "" {
		return "", errors.New("--state 不能为空")
	}
	return filepath.Abs(path)
}

func CommandGroup(cmd *cobra.Command) string {
	if parent := cmd.Parent(); parent != nil && parent != cmd.Root() {
		return parent.Name()
	}
	return ""
}

func PrintPlanCompletion(cmd *cobra.Command, path string) error {
	executable := "kube-migrate"
	if len(os.Args) != 0 && os.Args[0] != "" {
		executable = os.Args[0]
	}
	command := ShellArg(executable)
	if group := CommandGroup(cmd); group != "" {
		command += " " + group
	}
	command += " apply --allow-downtime"
	if flag := cmd.Flags().Lookup("state"); flag.Changed {
		defaultPath, err := filepath.Abs(flag.DefValue)
		if err != nil {
			return err
		}
		if path != defaultPath {
			command += " --state " + ShellArg(path)
		}
	}
	_, err := fmt.Fprintf(cmd.OutOrStdout(), "检查点已自动生成：%s\n下一步：%s\n", path, command)
	return err
}

func ShellArg(value string) string {
	const safe = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_./-"
	if value != "" && strings.IndexFunc(value, func(r rune) bool { return !strings.ContainsRune(safe, r) }) == -1 {
		return value
	}
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}
