// Package suite is the planted outcomes hack/e2e-suite_test.sh runs through hack/e2e-suite.sh: every way a test
// can end badly. It is under testdata, so no run of the module's tests takes it.
package suite

import (
	"os"
	"testing"
	"time"
)

func TestPass(t *testing.T) { t.Log("passes") }

func TestFail(t *testing.T) { t.Error("planted failure") }

func TestSub(t *testing.T) {
	t.Run("inner", func(t *testing.T) { t.Error("planted failure of a subtest") })
}

func TestPanic(*testing.T) { panic("planted panic") }

func TestExitZero(*testing.T) { os.Exit(0) }

func TestExitThree(*testing.T) { os.Exit(3) }

func TestHang(*testing.T) { time.Sleep(time.Minute) }
