package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/govengers/builder/internal/homecopy"
)

// runSeedHome is `builder seed-home <home> <directory>`, the init container of a sandbox's pod
// (design B178): it fills the directory with what the image has in its home. What it says on
// standard error is the reason the agent reports for a sandbox that could not be prepared; what a
// copy that succeeded left out goes to report, the container's termination message, which the
// agent reads.
func runSeedHome(arguments []string, stderr io.Writer, report string) int {
	if len(arguments) != 2 {
		_, _ = fmt.Fprintf(stderr, "builder seed-home: takes the home and the directory to fill, got %q\n", arguments) // nowhere else to report it
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	skipped, err := homecopy.Copy(ctx, arguments[0], arguments[1], homecopy.Bounds{Bytes: homecopy.MaximumBytes, Entries: homecopy.MaximumEntries})
	left := ""
	if len(skipped) > 0 {
		left = fmt.Sprintf("left out %d entries of the home that are no file to read, the first of them %q",
			len(skipped), skipped[:min(len(skipped), skippedSaid)])
		left = strings.ToValidUTF8(left[:min(len(left), reportBytes)], "")
		_, _ = fmt.Fprintf(stderr, "builder seed-home: %s\n", left)
	}
	if err == nil {
		// only after a success: a failed copy's message is its standard error
		if left != "" {
			if err := os.WriteFile(report, []byte(left), 0o600); err != nil { //nolint:gosec // G703: the program's own argument, the termination message's path
				_, _ = fmt.Fprintf(stderr, "builder seed-home: %v\n", err)
			}
		}
		return 0
	}
	_, _ = fmt.Fprintf(stderr, "builder seed-home: %v\n", err)
	if errors.Is(err, homecopy.ErrTooLarge) {
		return homecopy.ExitTooLarge
	}
	return 1
}

// skippedSaid bounds the entries left out that are named, reportBytes the whole message, which
// Kubernetes takes 4096 bytes of.
const (
	skippedSaid = 10
	reportBytes = 2048
)
