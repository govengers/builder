// Package cgroup parses what a cgroup v2 directory says of a sandbox: who is left in it and
// whether memory ran out (design B88), and what it counted (B133). The agent asks it of a
// sandbox's directory on its host, a runner of its own (B148).
package cgroup

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// The files of a cgroup directory that are read.
const (
	ProcessesFile = "cgroup.procs"
	EventsFile    = "memory.events"
)

// Processes counts the entries of a cgroup.procs: its lines, whatever pid each names (a reader
// in another pid namespace reads 0 for a process it cannot see).
func Processes(procs []byte) int {
	count := 0
	for line := range strings.Lines(string(procs)) {
		if strings.TrimSpace(line) != "" {
			count++
		}
	}
	return count
}

// OOMKills reads oom_kill of a memory.events: the kills of the cgroup's whole life.
func OOMKills(events []byte) (int64, error) {
	for line := range strings.Lines(string(events)) {
		name, value, found := strings.Cut(strings.TrimSpace(line), " ")
		if !found || name != "oom_kill" {
			continue
		}
		kills, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("oom_kill %q: %w", value, err)
		}
		if kills < 0 {
			return 0, fmt.Errorf("oom_kill %q is below 0", value)
		}
		return kills, nil
	}
	return 0, errors.New("there is no oom_kill")
}
