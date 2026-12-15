package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// The volume path must be a single mount tree. A bind mount can have
// the same device number as the volume, so checking st_dev is insufficient.
func checkVolumeMounts(ctx context.Context, root string) error {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || root == "/" {
		return errors.New("expected a normalized absolute non-root volume directory")
	}
	info, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("volume path %q is not a directory", root)
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	table, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return fmt.Errorf("check volume mount boundaries: %w", err)
	}
	defer table.Close()
	return checkMountTable(ctx, resolved, table)
}

func checkMountTable(ctx context.Context, root string, table io.Reader) error {
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	lines := bufio.NewScanner(table)
	for lines.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		fields := strings.SplitN(lines.Text(), " ", 6)
		if len(fields) < 6 {
			return errors.New("invalid mountinfo record")
		}
		mount := unescape.Replace(fields[4])
		if strings.HasPrefix(mount, root+"/") {
			return fmt.Errorf("nested mount %q within volume %q", mount, root)
		}
	}
	return lines.Err()
}
