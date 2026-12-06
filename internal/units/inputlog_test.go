package units_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
)

// inputLog is a log as testing.M.Run writes it: its header, then one line per read.
func inputLog(lines ...string) string {
	return "# test log\n" + strings.Join(lines, "\n") + "\n"
}

// readLog reads log for package a of the module fixture (closure a, b, c), working in a.
func readLog(t *testing.T, layout *units.Layout, log string) (units.InputLog, error) {
	t.Helper()
	closure, err := layout.Closure(t.Context(), "a")
	require.NoError(t, err)
	return layout.ReadInputLog(t.Context(), strings.NewReader(log), closure.Directories, "a")
}

// A log names what the binary read outside its closure (B121): its environment by name, the
// fixtures' coordinates left out; the tree's paths outside the closure, directories and absent
// paths among them, relative ones behind the working directory its chdirs move; not the closure's
// own files, and nothing outside /workspace.
func TestTheInputLogNamesTheReadsOutsideTheClosure(t *testing.T) {
	t.Parallel()
	layout := read(t, module())

	got, err := readLog(t, layout, inputLog(
		"getenv HOME",
		"getenv BUILDER_POSTGRES_URL",
		"getenv HOME",
		"open testdata/golden.txt", // the closure's own: a's testdata
		"open /workspace/b/b.go",   // the closure's own: b imported
		"stat ../docs/readme.md",   // outside: relative to a
		"open /workspace/docs",     // a directory: its listing
		"stat /workspace/missing",  // absent
		"open /etc/hosts",          // outside the tree: the image digest's
		"chdir /workspace/docs",
		"open readme.md",
		"open ../a/a.go",                 // climbs over the working directory Go logged: the closure's own
		"open /workspace/link/../go.mod", // a ".." over a logged component stays for the resolver
		"chdir /tmp",
		"open somewhere", // relative outside the tree
		"stat /workspace/nested/go.mod",
	))

	require.NoError(t, err)
	require.Equal(t, units.InputLog{
		Paths:       []string{units.SkeletonMark, "docs", "docs/readme.md", "link/../go.mod", "missing", "nested/go.mod"},
		Environment: []string{"HOME"},
	}, got)
}

// Go logs the directory a chdir reached, never the way there: any chdir, in or out of the tree,
// marks the set for the tree's skeleton; a log without a chdir does not.
func TestAChdirMarksTheSetForTheSkeleton(t *testing.T) {
	t.Parallel()
	layout := read(t, module())

	got, err := readLog(t, layout, inputLog("chdir /workspace/docs", "open readme.md", "chdir /workspace/b"))
	require.NoError(t, err)
	require.Equal(t, []string{units.SkeletonMark, "b", "docs", "docs/readme.md"}, got.Paths)

	got, err = readLog(t, layout, inputLog("chdir /tmp"))
	require.NoError(t, err)
	require.Equal(t, []string{units.SkeletonMark}, got.Paths, "a chdir out of the tree may have crossed a link too")

	got, err = readLog(t, layout, inputLog("open /workspace/docs/readme.md"))
	require.NoError(t, err)
	require.Equal(t, []string{"docs/readme.md"}, got.Paths)
}

// Go logs a chdir by os.Getwd, which answers $PWD when that names the directory (t.Chdir sets it),
// through a link: the working directory is where the tree resolves it, so a ".." read climbs from
// where the link led, as the kernel climbs.
func TestAChdirLoggedThroughALinkWorksWhereItLeads(t *testing.T) {
	t.Parallel()
	files := module()
	files["deep/x/keep"], files["deep/docs/readme.md"] = "", "deep\n"
	tree := treeOf(files)
	tree.files["link"] = file{content: "deep/x", mode: units.ModeSymlink}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)

	got, err := readLog(t, layout, inputLog("chdir /workspace/link", "open ../docs/readme.md"))

	require.NoError(t, err)
	require.Equal(t, []string{units.SkeletonMark, "deep/docs/readme.md", "link"}, got.Paths)
}

// The skeleton keys every directory by its path and every link by its path and text, never a
// file's content: a directory made a link, removed or added, a link retargeted, each changes the
// key; a file's content does not.
func TestTheSkeletonKeysDirectoriesAndLinksNotContents(t *testing.T) {
	t.Parallel()
	key := func(change func(files map[string]string, links map[string]string)) string {
		files, links := module(), map[string]string{"link": "docs", "deep/er/link": "../../docs"}
		files["x/keep"], files["deep/er/est/keep"] = "", ""
		change(files, links)
		tree := treeOf(files)
		for link, text := range links {
			tree.files[link] = file{content: text, mode: units.ModeSymlink}
		}
		layout, err := units.Read(t.Context(), tree)
		require.NoError(t, err)
		part, err := layout.TreePart(t.Context(), []string{"b"}, units.Inputs{Extra: []string{units.SkeletonMark}})
		require.NoError(t, err)
		return units.FullKey("static", part, nil)
	}
	base := key(func(map[string]string, map[string]string) {})
	for name, change := range map[string]func(map[string]string, map[string]string){
		"a directory made a link":  func(files, links map[string]string) { delete(files, "x/keep"); links["x"] = "docs" },
		"a directory removed":      func(files, _ map[string]string) { delete(files, "x/keep") },
		"a directory added":        func(files, _ map[string]string) { files["y/keep"] = "" },
		"a link retargeted":        func(_, links map[string]string) { links["link"] = "b" },
		"a deep directory removed": func(files, _ map[string]string) { delete(files, "deep/er/est/keep") },
		"a deep link retargeted":   func(_, links map[string]string) { links["deep/er/link"] = "../../b" },
	} {
		require.NotEqual(t, base, key(change), name)
	}
	require.Equal(t, base, key(func(files, _ map[string]string) { files["docs/readme.md"] = "changed\n" }), "a file's content")
}

// The set of a chdir through a link keys the link: a tree whose link leads elsewhere has another
// full key, so it never replays the first tree's result (review of #186: stale greens), also when
// the chdir climbed back out of where the link led ("../link/../docs").
func TestALinkAChdirCrossedChangesTheKey(t *testing.T) {
	t.Parallel()
	files := module()
	files["docs/readme.md"], files["docs2/readme.md"] = "one\n", "two\n"
	files["deep/x/keep"], files["deep/docs/readme.md"], files["other/x/keep"], files["other/docs/readme.md"] = "", "one\n", "", "two\n"
	// key keys the set the first tree's run logged, which the second tree's unit is looked up by
	key := func(target, chdir string) string {
		tree := treeOf(files)
		tree.files["link"] = file{content: target, mode: units.ModeSymlink}
		layout, err := units.Read(t.Context(), tree)
		require.NoError(t, err)
		closure, err := layout.Closure(t.Context(), "a")
		require.NoError(t, err)
		set, err := layout.ReadInputLog(t.Context(), strings.NewReader(inputLog("chdir "+chdir, "open readme.md")), closure.Directories, "a")
		require.NoError(t, err)
		part, err := layout.TreePart(t.Context(), closure.Directories, units.Inputs{Extra: set.Paths})
		require.NoError(t, err)
		return units.FullKey("static", part, nil)
	}
	require.NotEqual(t, key("docs", "/workspace/docs"), key("docs2", "/workspace/docs"), "chdir link")
	require.NotEqual(t, key("deep/x", "/workspace/deep/docs"), key("other/x", "/workspace/deep/docs"), "chdir link/../docs")
}

// The key of a marked set is the same every time and for any order of its paths (B24), though a
// directory is keyed twice there: by its tree id and as a bone of the skeleton (review of #186).
func TestASkeletonsKeyIsDeterministic(t *testing.T) {
	t.Parallel()
	tree := treeOf(module())
	for link, text := range map[string]string{"link": "docs", "b/up": "..", "away": "/etc"} {
		tree.files[link] = file{content: text, mode: units.ModeSymlink}
	}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	extra := []string{units.SkeletonMark, "docs", "b", "link", "docs/readme.md", "missing", "_ignored", "nested"}
	keys := map[string]bool{}
	for round := range 100 {
		shuffled := slices.Clone(extra)
		rand.New(rand.NewPCG(uint64(round), 1)).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] }) //nolint:gosec // G404: a fixed seed per round, so a failure repeats
		part, err := layout.TreePart(t.Context(), []string{"a", "b"}, units.Inputs{Extra: shuffled})
		require.NoError(t, err)
		require.Greater(t, len(part), 12, "past the length below which Go's sort keeps the input's order")
		keys[units.FullKey("static", part, nil)] = true
	}
	require.Len(t, keys, 1)
}

// t.Chdir(t.TempDir()) is logged twice, into the temporary directory and back at the test's
// cleanup: the set is marked, and its key is the same every time.
func TestATestThatWorksInATemporaryDirectoryKeysAlike(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"go.mod": "module example.com/m\n\ngo 1.24\n", "a/a_test.go": temporaryProbe, "docs/readme.md": "readme\n",
		"deep/x/keep": "", "deep/y/keep": "",
	}
	log := runProbe(t, files, map[string]string{"link": "deep/x"})
	tree := treeOf(files)
	tree.files["link"] = file{content: "deep/x", mode: units.ModeSymlink}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	set, err := layout.ReadInputLog(t.Context(), strings.NewReader(log), []string{"a"}, "a")
	require.NoError(t, err, log)
	require.Equal(t, []string{units.SkeletonMark, "a"}, set.Paths, log)
	keys := map[string]bool{}
	for range 100 {
		part, err := layout.TreePart(t.Context(), []string{"a"}, units.Inputs{Extra: set.Paths})
		require.NoError(t, err)
		keys[units.FullKey("static", part, nil)] = true
	}
	require.Len(t, keys, 1)
}

// temporaryProbe works in a temporary directory, as many tests do.
const temporaryProbe = `package a

import (
	"os"
	"testing"
)

func TestTemporary(t *testing.T) {
	t.Chdir(t.TempDir())
	_ = os.WriteFile("scratch.txt", []byte("x"), 0o600)
}
`

// A tree of more links than one key follows leaves a unit that changed directory uncached (B121);
// one of exactly the bound is keyed.
func TestASkeletonOfTooManyLinksLeavesTheUnitUncached(t *testing.T) {
	t.Parallel()
	links := func(count int) error {
		tree := treeOf(module())
		for index := range count {
			tree.files[fmt.Sprintf("docs/link%05d", index)] = file{content: "missing", mode: units.ModeSymlink}
		}
		layout, err := units.Read(t.Context(), tree)
		require.NoError(t, err)
		_, err = layout.TreePart(t.Context(), []string{"b"}, units.Inputs{Extra: []string{units.SkeletonMark}})
		return err
	}
	require.NoError(t, links(10_000))
	require.ErrorIs(t, links(10_001), units.ErrTooManyLinks)
}

// A relative read behind a working directory outside the tree that climbs back into /workspace
// over the directories Go logged is a read of the tree, and so is one after a chdir back into it.
func TestAReadClimbsBackIntoTheTree(t *testing.T) {
	t.Parallel()
	layout := read(t, module())

	got, err := readLog(t, layout, inputLog(
		"chdir /tmp/scratch", "open ../../workspace/docs/readme.md", "open ../elsewhere", "stat /proc/cpuinfo",
		"chdir /workspace/b", "open ../missing",
	))

	require.NoError(t, err)
	require.Equal(t, []string{units.SkeletonMark, "b", "docs/readme.md", "missing"}, got.Paths)
}

// A read the log cannot place leaves its unit uncached: a ".." outside the tree over a directory
// the log did not reach (it may be a link of the image), or a path through a process's links.
func TestAReadTheLogCannotPlaceLeavesTheUnitUncached(t *testing.T) {
	t.Parallel()
	layout := read(t, module())
	for _, log := range []string{
		inputLog("open /tmp/../workspace/docs/readme.md"),
		inputLog("chdir /tmp/scratch", "open sub/../../../workspace/docs/readme.md"),
		inputLog("chdir /tmp/../workspace"),
		inputLog("stat /proc/self/cwd/../docs/readme.md"),
		inputLog("open /proc/thread-self/root/workspace/docs/readme.md"),
		inputLog("open /proc/42/fd/3"),
		inputLog("open /proc/self/root"),
		inputLog("open /workspace/../tmp/../workspace/docs/readme.md"),
		inputLog("open ../../tmp/../workspace/docs/readme.md"),
		inputLog("open /workspace/link/../../tmp"),
		inputLog("stat /proc/self/task/77/cwd/docs/readme.md"),
		inputLog("open /proc/42/task/77/root/workspace/docs/readme.md"),
		inputLog("open /proc/thread-self/task/77/fd/3"),
		inputLog("chdir /tmp", "open ../dev/fd/3"),
	} {
		_, err := readLog(t, layout, log)
		require.ErrorIs(t, err, units.ErrInputUnplaced, log)
	}
	got, err := readLog(t, layout, inputLog(
		"open /proc/self/status", "open /proc/42/cmdline", "open /proc/self/fd", "open /proc/42/fd", "open /dev/fd",
		"open /proc/self/task/77/fd", "open /proc/self/task/77/status", "open /workspace/../workspace/docs",
	))
	require.NoError(t, err, "a process's other files, the fd directories' listings, and a climb at the mount point")
	require.Equal(t, []string{"docs"}, got.Paths, "a climb over the mount point and back")
}

// A log the framework did not write as a whole, or one over the bound, leaves its unit uncached
// (B122, B123); a log of exactly the bound is read.
func TestABrokenOrOverlongInputLogIsRefused(t *testing.T) {
	t.Parallel()
	layout := read(t, module())
	for name, log := range map[string]string{
		"empty":             "",
		"no header":         "open a/a.go\n",
		"unknown operation": inputLog("write a/a.go"),
		"no name":           inputLog("open"),
		"an empty name":     inputLog("open "),
		"a cut line":        "# test log\nopen docs/readme.md",
		"a relative chdir":  inputLog("chdir docs"),
		"an empty line":     inputLog("open docs/readme.md", "", "stat docs"),
	} {
		_, err := readLog(t, layout, log)
		require.ErrorIs(t, err, units.ErrInputLogMalformed, name)
	}

	got, err := readLog(t, layout, inputLog()[:len("# test log\n")])
	require.NoError(t, err, "a binary that read nothing")
	require.Equal(t, units.InputLog{}, got)

	header := len("# test log\n")
	line := "getenv " + strings.Repeat("X", 100) + "\n"
	exact := "# test log\n" + strings.Repeat(line, (units.MaximumInputLogBytes-header)/len(line))
	exact += "getenv " + strings.Repeat("Y", units.MaximumInputLogBytes-len(exact)-len("getenv \n")) + "\n"
	require.Len(t, exact, units.MaximumInputLogBytes)
	got, err = readLog(t, layout, exact)
	require.NoError(t, err)
	require.Len(t, got.Environment, 2)
	_, err = readLog(t, layout, exact+"\n")
	require.ErrorIs(t, err, units.ErrInputsOverBound)
}

// realInputLog runs the probe's real test binary with -test.testlogfile and answers its log with
// the scratch directory standing for /workspace, so the format is Go's own, not this test's idea
// of it, and the directory outside the tree its link out leads to.
func realInputLog(tb testing.TB) (string, string) {
	tb.Helper()
	away := tb.TempDir()
	require.NoError(tb, os.WriteFile(filepath.Join(away, "data.txt"), []byte("data\n"), 0o600))
	return runProbe(tb, probeTree(), map[string]string{"link": "deep/x", "out": away}), away
}

// runProbe writes files and links into a scratch workspace, runs package a's tests as a real test
// binary with -test.testlogfile in a, and answers the log with /workspace for the scratch directory.
func runProbe(tb testing.TB, files, links map[string]string) string {
	tb.Helper()
	workspace := tb.TempDir()
	for name, content := range files {
		require.NoError(tb, os.MkdirAll(filepath.Dir(filepath.Join(workspace, name)), 0o700))
		require.NoError(tb, os.WriteFile(filepath.Join(workspace, name), []byte(content), 0o600))
	}
	for link, text := range links {
		require.NoError(tb, os.Symlink(text, filepath.Join(workspace, link)))
	}
	binary := filepath.Join(tb.TempDir(), "a.test")
	build := exec.CommandContext(tb.Context(), "go", "test", "-c", "-o", binary, "./a")
	build.Dir = workspace
	build.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=", "CGO_ENABLED=0")
	output, err := build.CombinedOutput()
	require.NoError(tb, err, string(output))
	logFile := filepath.Join(tb.TempDir(), "inputs.log")
	run := exec.CommandContext(tb.Context(), binary, "-test.testlogfile="+logFile)
	run.Dir = filepath.Join(workspace, "a")
	output, err = run.CombinedOutput()
	require.NoError(tb, err, string(output))
	log, err := os.ReadFile(logFile) //nolint:gosec // G304: the test's own temporary file
	require.NoError(tb, err)
	// the scratch directory as the kernel names it (macOS's /var is /private/var)
	real, err := filepath.EvalSymlinks(workspace)
	require.NoError(tb, err)
	return strings.ReplaceAll(strings.ReplaceAll(string(log), real, "/workspace"), workspace, "/workspace")
}

// A chdir climbing back from a directory ("../x/../docs") lands elsewhere once x is a link, and
// fails once x is gone, though Go logs the same directory: the skeleton the set is marked for
// keys both changes (review of #186, both forms run with a real binary).
func TestAChdirsWayChangesTheKey(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"go.mod": "module example.com/m\n\ngo 1.24\n", "a/a_test.go": climbingProbe, "x/keep": "", "docs/readme.md": "one\n",
		"deep/x/keep": "", "deep/docs/readme.md": "two\n",
	}
	log := runProbe(t, files, nil)
	require.Contains(t, log, "chdir /workspace/docs\n", "Go logs the directory reached")
	key := func(change func(tree *fakeTree)) string {
		tree := treeOf(files)
		change(tree)
		layout, err := units.Read(t.Context(), tree)
		require.NoError(t, err)
		set, err := layout.ReadInputLog(t.Context(), strings.NewReader(log), []string{"a"}, "a")
		require.NoError(t, err)
		part, err := layout.TreePart(t.Context(), []string{"a"}, units.Inputs{Extra: set.Paths})
		require.NoError(t, err)
		return units.FullKey("static", part, nil)
	}
	ran := key(func(*fakeTree) {})
	linked := key(func(tree *fakeTree) {
		delete(tree.files, "x/keep")
		tree.files["x"] = file{content: "deep/x", mode: units.ModeSymlink}
	})
	removed := key(func(tree *fakeTree) { delete(tree.files, "x/keep") })
	require.NotEqual(t, ran, linked, "x made a link: the chdir lands in deep/docs")
	require.NotEqual(t, ran, removed, "x removed: the chdir fails")
	require.NotEqual(t, linked, removed)
}

// climbingProbe changes directory through x and back, and reads there.
const climbingProbe = `package a

import (
	"os"
	"testing"
)

func TestClimb(t *testing.T) {
	if err := os.Chdir("../x/../docs"); err != nil {
		t.Fatal(err)
	}
	_, _ = os.ReadFile("readme.md")
}
`

// probeTree is the probe's module: its test, files outside its package, a golden file and the
// directories a link crossed and climbed from leads between; the link to deep/x comes beside it.
func probeTree() map[string]string {
	return map[string]string{
		"go.mod": "module example.com/m\n\ngo 1.24\n", "a/a_test.go": probeTest, "docs/readme.md": "readme\n", "a/testdata/g.txt": "g\n",
		"deep/x/keep": "", "deep/docs/readme.md": "deep\n",
	}
}

// probeTest reads as tests do: a variable, a golden file, a file outside its package by a
// relative and an absolute path, a stat of something absent, a chdir through a link and back out
// of where it led, and one through a link out of the tree.
const probeTest = `package a

import (
	"os"
	"path/filepath"
	"testing"
)

func TestProbe(t *testing.T) {
	_ = os.Getenv("PROBE_SETTING")
	_, _ = os.ReadFile("testdata/g.txt")
	_, _ = os.ReadFile("../docs/readme.md")
	_, _ = os.Stat("absent")
	wd, _ := os.Getwd()
	_, _ = os.ReadFile(filepath.Join(filepath.Dir(wd), "go.mod"))
	if err := os.Chdir("../link/../docs"); err != nil { // Go logs where it led: deep/docs
		t.Fatal(err)
	}
	_, _ = os.ReadFile("readme.md")
	if err := os.Chdir("../../out"); err != nil { // a link of the tree out of it: Go logs where it led
		t.Fatal(err)
	}
	_, _ = os.ReadFile("data.txt")
}
`

// A real binary's log is read as the format Go writes it.
func TestARealTestBinarysInputLogIsRead(t *testing.T) {
	t.Parallel()
	log, away := realInputLog(t)
	layout := func(out string) *units.Layout {
		tree := treeOf(probeTree())
		tree.files["link"] = file{content: "deep/x", mode: units.ModeSymlink}
		tree.files["out"] = file{content: out, mode: units.ModeSymlink}
		layout, err := units.Read(t.Context(), tree)
		require.NoError(t, err)
		return layout
	}
	probe := layout(away)

	got, err := probe.ReadInputLog(t.Context(), strings.NewReader(log), []string{"a"}, "a")
	require.NoError(t, err, log)
	require.NotContains(t, log, "link", "Go logs where the chdir led, not the link")
	require.Equal(t, []string{units.SkeletonMark, "a/absent", "deep/docs", "deep/docs/readme.md", "docs/readme.md", "go.mod"}, got.Paths, log)
	require.Contains(t, got.Environment, "PROBE_SETTING", log)

	// the link out retargeted: the stored set keys it, so the unit is looked up under another key
	key := func(layout *units.Layout) string {
		part, err := layout.TreePart(t.Context(), []string{"a"}, units.Inputs{Extra: got.Paths})
		require.NoError(t, err)
		return units.FullKey("static", part, nil)
	}
	require.NotEqual(t, key(probe), key(layout("/elsewhere")))
}

// The reader never panics on any log, and what it answers keeps its promises: sorted, each once,
// tree paths only, none of the closure's own, no fixture coordinate; an error is one of its two (the fixture tree never fails a read).
func FuzzReadInputLog(f *testing.F) {
	for _, seed := range []string{
		inputLog("getenv HOME", "open ../docs/readme.md", "chdir /workspace/docs", "stat x"),
		inputLog("chdir /workspace/link", "open ../../x", "chdir /", "open y"),
		inputLog("open /workspace/../workspace/a/a.go", "stat //workspace//docs/"),
		"# test log\nopen", "", inputLog("getenv BUILDER_REDIS_URL"),
	} {
		f.Add(seed)
	}
	real, _ := realInputLog(f)
	f.Add(real)
	tree := treeOf(module())
	tree.files["link"] = file{content: "docs", mode: units.ModeSymlink}
	tree.files["loop"] = file{content: "loop", mode: units.ModeSymlink}
	layout, err := units.Read(context.Background(), tree)
	require.NoError(f, err)
	closure, err := layout.Closure(context.Background(), "a")
	require.NoError(f, err)

	f.Fuzz(func(t *testing.T, log string) {
		got, err := layout.ReadInputLog(t.Context(), strings.NewReader(log), closure.Directories, "a")
		if err != nil {
			require.True(t, errors.Is(err, units.ErrInputLogMalformed) || errors.Is(err, units.ErrInputsOverBound) ||
				errors.Is(err, units.ErrTooManyLinks) || errors.Is(err, units.ErrInputUnplaced), "%v", err)
			return
		}
		require.True(t, slices.IsSorted(got.Paths) && slices.IsSorted(got.Environment))
		require.Len(t, slices.Compact(slices.Clone(got.Paths)), len(got.Paths))
		require.Len(t, slices.Compact(slices.Clone(got.Environment)), len(got.Environment))
		for _, treePath := range got.Paths {
			require.False(t, strings.HasPrefix(treePath, "/") && treePath != units.SkeletonMark, treePath)
			require.False(t, layout.InClosure(closure.Directories, treePath), treePath)
		}
		require.NotContains(t, got.Environment, "BUILDER_REDIS_URL")
	})
}
