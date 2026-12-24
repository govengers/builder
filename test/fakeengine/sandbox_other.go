//go:build !linux

package main

import (
	"errors"
	"os/exec"
)

func runSandbox() error { return errors.New("a sandbox runs on Linux alone, as the runner does") }

func dieWithEngine(*exec.Cmd) {}
