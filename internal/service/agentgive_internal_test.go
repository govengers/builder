package service

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// givenIn is the one file that writes and registers assignments.
const givenIn = "agentgive.go"

// onlyThere are what only givenIn may call, and what to call elsewhere.
var onlyThere = map[string]string{
	"d.runs.Assign":      "d.writeAssignment",
	"d.moveImage":        "d.writeImageMovedOnce",
	"d.createAssignment": "d.createUnit",
	"d.takeAgain":        "d.createUnit",
	"d.sendAssign":       "d.sendHeld",
	"d.sendUnit":         "d.sendHeld",
	"d.deliverUnit":      "d.sendHeld",
}

// registers are the dispatch's maps of what agents hold, which only givenIn may add to.
var registers = map[string]string{
	"d.running":  "d.registerRun or d.takeUnit",
	"d.units":    "d.takeUnit",
	"d.commands": "d.registerRun",
}

// writesOutside says what node does that only givenIn may, and what to do instead.
func writesOutside(node ast.Node) []string {
	var found []string
	switch node := node.(type) {
	case *ast.CallExpr:
		if instead, forbidden := onlyThere[types.ExprString(node.Fun)]; forbidden {
			found = append(found, "call "+instead+", not "+types.ExprString(node.Fun)+", which only "+givenIn+" calls")
		}
	case *ast.AssignStmt:
		for _, target := range node.Lhs {
			if index, indexed := target.(*ast.IndexExpr); indexed && registers[types.ExprString(index.X)] != "" {
				found = append(found, "register with "+registers[types.ExprString(index.X)]+", not by writing "+types.ExprString(index.X))
			}
		}
	}
	return found
}

// Every write that gives or renews an assignment, and every registration of one, is in one file,
// where the leadership's fence, the fence's and the end's monotony and the delivery are one rule.
func TestAssignmentsAreGivenInOnePlace(t *testing.T) {
	t.Parallel()
	sources, err := filepath.Glob("*.go")
	require.NoError(t, err)
	files := token.NewFileSet()
	for _, name := range sources {
		if name == givenIn || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(files, name, nil, 0)
		require.NoError(t, err)
		ast.Inspect(file, func(node ast.Node) bool {
			for _, outside := range writesOutside(node) {
				t.Errorf("%s: %s", files.Position(node.Pos()), outside)
			}
			return true
		})
	}
}
