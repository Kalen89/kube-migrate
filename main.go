package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/Kalen89/kube-migrate/cmd"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

var version = "0.1.0 (commit=unknown built=unknown)"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	command := cmd.New(fmt.Sprintf("%s state=%d bundled=%t", version, nodemigrate.StateVersion(), toolassets.Available()))
	err := command.ExecuteContext(ctx)
	stop()
	if err != nil {
		if !cmd.ErrorReported(err) {
			fmt.Fprintln(os.Stderr, err)
		}
		os.Exit(1)
	}
}
