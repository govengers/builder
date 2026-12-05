package process

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"
)

// LimitExecCommand is the server's subcommand that runs a program under resource limits (Go's
// os/exec sets none on a child) and stays its parent, so it can tell which descendant a limit
// ended (B111). limitChildCommand is its child, which sets the limits and becomes the program.
const (
	LimitExecCommand  = "limit-exec"
	limitChildCommand = "limit-exec-child"
)

// The exit statuses of limit-exec when a limit ended one of the program's processes, whichever
// process it was: above every status git exits with (at most 128 plus a signal's number).
const (
	ExitCPULimit  = 200 // a process ended on SIGXCPU, or was killed at the hard CPU limit
	ExitFileLimit = 201 // a process ended on SIGXFSZ
)

// LimitExecMain runs limit-exec or its child when the command line (os.Args) names one, and
// answers the exit status; handled is false for any other command line. The server's main and
// the tests that stand in for the server call it first.
func LimitExecMain(arguments []string, stderr io.Writer) (status int, handled bool) {
	if len(arguments) < 2 || arguments[1] != LimitExecCommand && arguments[1] != limitChildCommand {
		return 0, false
	}
	limits, command, err := ParseLimitExec(arguments[2:])
	if err == nil {
		if arguments[1] == limitChildCommand {
			err = limitChild(limits, command) // returns only on failure
		} else {
			status, err = limitExec(limits, command, stderr)
		}
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2, true
	}
	return status, true
}

// Limits are the resource limits of a program and its children (B111).
type Limits struct {
	FileBytes    int64         // RLIMIT_FSIZE: the largest file it may write
	CPU          time.Duration // RLIMIT_CPU, in whole seconds
	AddressBytes int64         // RLIMIT_AS
	Descriptors  int64         // RLIMIT_NOFILE
}

// Wrap answers an invocation that runs invocation's program through `<executable> limit-exec`
// with the limits. The arguments of limit-exec are positional: file bytes, CPU seconds, address
// bytes, descriptors, then the program and its arguments.
func (l Limits) Wrap(executable string, invocation Invocation) Invocation {
	invocation.Arguments = append([]string{LimitExecCommand}, l.arguments(append([]string{invocation.Program}, invocation.Arguments...))...)
	invocation.Program = executable
	return invocation
}

// arguments are limit-exec's positional arguments for the command.
func (l Limits) arguments(command []string) []string {
	return append([]string{
		strconv.FormatInt(l.FileBytes, 10),
		strconv.FormatInt(int64(l.CPU/time.Second), 10),
		strconv.FormatInt(l.AddressBytes, 10),
		strconv.FormatInt(l.Descriptors, 10),
	}, command...)
}

// ParseLimitExec reads limit-exec's arguments (without the subcommand): the limits, the program
// and its arguments.
func ParseLimitExec(arguments []string) (Limits, []string, error) {
	if len(arguments) < 5 {
		return Limits{}, nil, errors.New("usage: server limit-exec <file bytes> <cpu seconds> <address bytes> <descriptors> <program> [argument...]")
	}
	var values [4]int64
	for index := range values {
		value, err := strconv.ParseInt(arguments[index], 10, 64)
		if err != nil || value <= 0 {
			return Limits{}, nil, fmt.Errorf("limit-exec: limit %d: %q is no positive number", index+1, arguments[index])
		}
		values[index] = value
	}
	return Limits{
		FileBytes: values[0], CPU: time.Duration(values[1]) * time.Second, AddressBytes: values[2], Descriptors: values[3],
	}, arguments[4:], nil
}
