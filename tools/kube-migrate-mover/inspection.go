package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
)

func runInspection(ctx context.Context, op string, args []string, out io.Writer, result string) error {
	if op == "protocol" && len(args) == 0 {
		return os.WriteFile(result, moverproto.RuntimeInfo(), 0600)
	}
	flags := flag.NewFlagSet(op, flag.ContinueOnError)
	path := flags.String("path", "", "Absolute volume directory")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *path == "" {
		return errors.New("expected --path and no positional arguments")
	}
	if err := checkVolumeMounts(ctx, *path); err != nil {
		return err
	}
	switch op {
	case "check-mounts":
		return os.WriteFile(result, []byte("ok"), 0600)
	case "inventory":
		summary, err := filesystem.Scan(ctx, *path, "inventory")
		if err != nil {
			return err
		}
		if err = moverproto.WriteInventory(out, summary); err != nil {
			return err
		}
		return os.WriteFile(result, moverproto.RuntimeInfo(), 0600)
	default:
		return errors.New("unsupported inspection mode")
	}
}
