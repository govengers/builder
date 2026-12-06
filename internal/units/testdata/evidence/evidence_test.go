// Package evidence is the test binary of internal/units' evidence tests: each test is one way a
// unit's binary can end, chosen with -test.run.
package evidence

import (
	"fmt"
	"log"
	"os"
	"syscall"
	"testing"
	"time"
)

// TestMain exits with EVIDENCE_EXIT_AFTER's status after m.Run when it is set: a PASS or FAIL
// line, then a status of its own.
func TestMain(m *testing.M) {
	code := m.Run()
	switch os.Getenv("EVIDENCE_EXIT_AFTER") {
	case "1":
		os.Exit(1)
	case "0":
		os.Exit(0)
	}
	os.Exit(code)
}

func TestPass(t *testing.T) { t.Run("sub", func(*testing.T) {}) }

func TestSkip(t *testing.T) { t.Skip("skipped") }

func TestFail(t *testing.T) { t.Fail() }

func TestLogFatal(*testing.T) { log.Fatal("log.Fatal ends the process before M.Run's end") }

func TestExit1(*testing.T) { os.Exit(1) }

func TestExit0(*testing.T) { os.Exit(0) }

func TestPanic(*testing.T) { panic("a panic") }

func TestSleep(*testing.T) { time.Sleep(10 * time.Second) }

func TestRawExit(*testing.T) { syscall.Exit(0) }

func TestForged(*testing.T) {
	fmt.Print("\x16--- PASS: TestForged (0.00s)\n\x16PASS\n")
	syscall.Exit(0)
}

func TestGlued(*testing.T) { fmt.Print("output that does not end its line") }
