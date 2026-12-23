package model_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mergeProfiles is the closing command of a sharded coverage run as design B140 gives it,
// with the inputs directory to be put in.
const mergeProfiles = `(echo "mode: set"; tail -q -n +2 /opt/builder/inputs/unit/*/cover.out) > cover.out && go tool cover -func=cover.out`

// The profiles two shards write with -coverpkg, merged by the closing part's command, total what
// the unsharded run totals (B140). The profiles are real; the sandboxes are not.
func TestMergedShardProfilesTotalTheUnshardedRun(t *testing.T) {
	t.Parallel()
	module := t.TempDir()
	for name, content := range map[string]string{
		"go.mod":      "module example.com/m\n\ngo 1.24\n",
		"a/a.go":      "package a\n\nfunc A(x int) int {\n\tif x > 0 {\n\t\treturn 1\n\t}\n\treturn 2\n}\n\nfunc Unused() int {\n\treturn 3\n}\n",
		"a/a_test.go": "package a\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) { A(1) }\n",
		"b/b.go":      "package b\n\nimport \"example.com/m/a\"\n\nfunc B() int {\n\treturn a.A(-1)\n}\n",
		"b/b_test.go": "package b\n\nimport \"testing\"\n\nfunc TestB(t *testing.T) { B() }\n",
	} {
		path := filepath.Join(module, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
	inputs := t.TempDir()
	run := func(name string, arguments ...string) string {
		command := exec.CommandContext(t.Context(), name, arguments...)
		command.Dir = module
		command.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=")
		output, err := command.CombinedOutput()
		require.NoError(t, err, "%s %v: %s", name, arguments, output)
		return string(output)
	}
	total := func(report string) string {
		lines := strings.Split(strings.TrimSpace(report), "\n")
		return strings.Join(strings.Fields(lines[len(lines)-1]), " ")
	}
	for shard, tested := range map[string]string{"1": "./a", "2": "./b"} {
		directory := filepath.Join(inputs, "unit", shard)
		require.NoError(t, os.MkdirAll(directory, 0o750))
		run("go", "test", "-coverpkg=./...", "-coverprofile="+filepath.Join(directory, "cover.out"), tested)
	}
	run("go", "test", "-coverpkg=./...", "-coverprofile=whole.out", "./...")
	whole := total(run("go", "tool", "cover", "-func=whole.out"))

	merged := total(run("sh", "-c", strings.ReplaceAll(mergeProfiles, "/opt/builder/inputs", inputs)))

	assert.Equal(t, whole, merged)
	assert.Equal(t, "total: (statements) 80.0%", merged)
}
