// Package suite is the planted outcomes hack/e2e-suite_test.sh runs through hack/e2e-suite.sh: every way a test
// can end badly, and two that pass: one prints what looks like a failure, one holds the flags of the run. It is under testdata, so no run of the module's tests takes it.
package suite

import (
	"flag"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestPass(t *testing.T) { t.Log("passes") }

// Lines of a test's own, which without the marks of test2json mode are taken for a test that failed.
func TestPrintsAFailure(*testing.T) {
	fmt.Println("=== RUN   TestGhost")
	fmt.Println("--- FAIL: TestGhost (0.00s)")
}

func TestFlags(t *testing.T) {
	for name, want := range map[string]string{"test.count": "1", "test.shuffle": "on", "test.timeout": "10m0s"} {
		if got := flag.Lookup(name).Value.String(); got != want {
			t.Errorf("%s is %s, not %s", name, got, want)
		}
	}
}

func TestFail(t *testing.T) { t.Error("planted failure") }

func TestSub(t *testing.T) {
	t.Run("inner", func(t *testing.T) { t.Error("planted failure of a subtest") })
}

func TestPanic(*testing.T) { panic("planted panic") }

func TestExitZero(*testing.T) { os.Exit(0) }

func TestExitThree(*testing.T) { os.Exit(3) }

func TestHang(*testing.T) { time.Sleep(time.Minute) }
