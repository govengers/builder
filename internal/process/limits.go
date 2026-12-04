package process

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

// LimitExecCommand is the server's subcommand that sets resource limits and then becomes the
// program: Go's os/exec sets none on a child (B111).
const LimitExecCommand = "limit-exec"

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
	arguments := []string{
		LimitExecCommand,
		strconv.FormatInt(l.FileBytes, 10),
		strconv.FormatInt(int64(l.CPU/time.Second), 10),
		strconv.FormatInt(l.AddressBytes, 10),
		strconv.FormatInt(l.Descriptors, 10),
		invocation.Program,
	}
	invocation.Arguments = append(arguments, invocation.Arguments...)
	invocation.Program = executable
	return invocation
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
