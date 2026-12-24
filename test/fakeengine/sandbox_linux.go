package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/govengers/builder/internal/runner"
)

// runSandbox is one container's process: the runner loop of production, connected to the socket
// the agent listens on. SIGTERM is the engine's kill: everything below this process gets
// SIGKILL, and it ends.
func runSandbox() error {
	killed := make(chan os.Signal, 1)
	signal.Notify(killed, syscall.SIGTERM)
	go func() {
		<-killed
		_, _ = descendants{}.Kill()
		os.Exit(137)
	}()
	connection, err := (&net.Dialer{}).DialContext(context.Background(), "unix", os.Getenv("FAKESANDBOX_SOCKET"))
	if err != nil {
		return fmt.Errorf("connect to the agent: %w", err)
	}
	sandbox, err := runner.New(&runner.Options{
		Connection: connection, Directory: os.Getenv("FAKESANDBOX_DIRECTORY"), Environment: os.Environ(), Others: descendants{},
	})
	if err != nil {
		return errors.Join(err, connection.Close())
	}
	return sandbox.Run(context.Background())
}

// dieWithEngine ends a sandbox whose engine is gone without stopping it.
func dieWithEngine(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}

// descendants reaches what this process started, and no other process of the machine.
type descendants struct{}

// Kill sends SIGKILL to every live descendant; false when there was none.
func (descendants) Kill() (bool, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false, err
	}
	children := map[int][]int{}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		stat, err := os.ReadFile("/proc/" + entry.Name() + "/stat")
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			continue // ended meanwhile
		}
		if err != nil {
			return false, err
		}
		// "pid (name) state parent ...", and the name may hold spaces and parentheses
		fields := strings.Fields(string(stat[strings.LastIndexByte(string(stat), ')')+1:]))
		if len(fields) < 2 || fields[0] == "Z" {
			continue
		}
		parent, err := strconv.Atoi(fields[1])
		if err != nil {
			return false, err
		}
		children[parent] = append(children[parent], pid)
	}
	found := children[os.Getpid()]
	for index := 0; index < len(found); index++ {
		found = append(found, children[found[index]]...)
	}
	for _, pid := range found {
		_ = syscall.Kill(pid, syscall.SIGKILL) // ESRCH: it ended meanwhile
	}
	return len(found) > 0, nil
}
