package service_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A short real wait that shows something does not happen passes on a loaded host whatever the code
// does: the forbidden thing comes after the look. So every time.Sleep and time.After of these tests
// says why it is there, and every wait of an agent for a frame (FakeAgent.Next) with a time written
// out, unless it is a bound of at least waitBound or runs in a synctest bubble,
// whose time passes only once every goroutine of the test waits.
//
// A test that needs the server to have reached a state waits for the event that says so, failing when
// it never comes, and not for a fixed time. Where a faulty server could still act late, as where the
// event replaces such a sleep, it waits that time again after the event: a sleep also gives a late
// fault its time to show.
const (
	waitBound  = 10 * time.Second
	waitReason = "//nolint:forbidigo // "
)

func TestEveryShortRealWaitSaysWhy(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("*_test.go")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, name := range files {
		source, err := os.ReadFile(filepath.Clean(name))
		require.NoError(t, err)
		for _, line := range unexplainedWaits(t, name, source) {
			t.Errorf("%s:%d: a short real wait: wait for the event that puts the moment behind the test, "+
				"or run it in a synctest bubble, or say why with %q", name, line, waitReason)
		}
	}
}

func TestAShortRealWaitIsFound(t *testing.T) {
	t.Parallel()
	source := `package x
func f() {
	time.Sleep(time.Second)
	<-time.After(200 * time.Millisecond)
	<-time.After(within)
	<-time.After(10 * time.Second)
	<-time.After(time.Minute)
	time.Sleep(time.Second) ` + waitReason + `the pace of a loop
	synctest.Test(t, func(t *testing.T) { time.Sleep(time.Second) })
	agent.Next(500 * time.Millisecond)
	agent.Next(noEventWait)
}`

	require.Equal(t, []int{3, 4, 5, 10}, unexplainedWaits(t, "x.go", []byte(source)))
}

// unexplainedWaits are the lines of the source's waits that give no reason.
func unexplainedWaits(t *testing.T, name string, source []byte) []int {
	t.Helper()
	files := token.NewFileSet()
	parsed, err := parser.ParseFile(files, name, source, 0)
	require.NoError(t, err)
	lines := strings.Split(string(source), "\n")
	var found []int
	ast.Inspect(parsed, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch called(call) {
		case "synctest.Test":
			return false
		case "time.After":
			if bound, known := constantDuration(call.Args[0]); known && bound >= waitBound {
				return true
			}
		case "time.Sleep":
		default:
			if !shortNext(call) {
				return true
			}
		}
		if line := files.Position(call.Pos()).Line; !strings.Contains(lines[line-1], waitReason) {
			found = append(found, line)
		}
		return true
	})
	return found
}

// shortNext says whether the call is a Next that waits a constant time below waitBound.
func shortNext(call *ast.CallExpr) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Next" || len(call.Args) != 1 {
		return false
	}
	bound, known := constantDuration(call.Args[0])
	return known && bound < waitBound
}

// called is the call's "package.function", empty for another kind of call.
func called(call *ast.CallExpr) string {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	owner, ok := selector.X.(*ast.Ident)
	if !ok {
		return ""
	}
	return owner.Name + "." + selector.Sel.Name
}

// constantDuration reads time.Unit, n * time.Unit and the tests' AwaitDeadline.
func constantDuration(expression ast.Expr) (time.Duration, bool) {
	units := map[string]time.Duration{"Millisecond": time.Millisecond, "Second": time.Second, "Minute": time.Minute}
	switch typed := expression.(type) {
	case *ast.SelectorExpr:
		if typed.Sel.Name == "AwaitDeadline" {
			return waitBound, true
		}
		unit, known := units[typed.Sel.Name]
		return unit, known
	case *ast.BinaryExpr:
		literal, ok := typed.X.(*ast.BasicLit)
		unit, known := constantDuration(typed.Y)
		if !ok || !known || typed.Op != token.MUL {
			return 0, false
		}
		times, err := strconv.Atoi(literal.Value)
		return time.Duration(times) * unit, err == nil
	}
	return 0, false
}
