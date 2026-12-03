// Command builder is the command-line client of the API, configured by BUILDER_BASE_URL and
// BUILDER_API_KEY or the flags --base-url and --api-key. In M1 it is the generated commands
// (pkg/command), one per declaration; the verbs of the design (run, watch, log) come with W3.
package main

import (
	"context"
	"os"
	"os/signal"

	"github.com/govengers/builder/pkg/command"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := command.Run(ctx, os.Args, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
