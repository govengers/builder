package service_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testprocess"
)

// A git whose receive-pack takes the push and says "unpack ok" of its report, on the side band,
// before it dies: the server answers half a report, which ended in order would leave git push
// waiting for ever.
const halfReport = `#!/bin/sh
for argument in "$@"; do
	case "$argument" in receive-pack) receiving=1 ;; --advertise-refs) advertising=1 ;; esac
done
if [ -z "$receiving" ] || [ -n "$advertising" ]; then
	exec git "$@"
fi
git "$@" >/dev/null
printf '0013\001000eunpack ok\n'
exit 1
`

// An error after the first byte of an answer cuts the connection, with standbys or without, so git
// push ends with an error.
func TestAPushWhoseReportEndsHalfWayFails(t *testing.T) {
	t.Parallel()
	for name, keeps := range map[string]bool{"without standbys": false, "with standbys": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			program := filepath.Join(t.TempDir(), "git")
			testprocess.WriteExecutable(t, program, halfReport)
			options := testapplication.ExecutionOptions{Idle: true, GitProgram: program}
			if keeps {
				options.PushedPacks = func(record *repository.RunRepository) service.PushedPacks { return record }
			}
			application := testapplication.NewWithExecution(t, postgres, options)
			projectID, _ := project(t, application)
			server := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}}
			server.caller.Write("main.go", "package main\n")

			output, err := server.try(t, server.request(t), server.snapshot(t, ""))

			require.Error(t, err, output)
		})
	}
}
