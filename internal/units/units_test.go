package units_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
)

// file is one path of a fixture tree: its content and its mode (a regular file when empty).
type file struct {
	content string
	mode    string
}

// fakeTree is a tree from paths, its object ids the contents' hashes, its directories implied.
type fakeTree struct {
	files        map[string]file
	largestAsked int
}

func treeOf(files map[string]string) *fakeTree {
	tree := &fakeTree{files: map[string]file{}}
	for name, content := range files {
		tree.files[name] = file{content: content}
	}
	return tree
}

func idOf(mode, content string) string {
	sum := sha256.Sum256([]byte(mode + "\x00" + content))
	return hex.EncodeToString(sum[:20])
}

func (t *fakeTree) Root() string { return idOf("tree", "") }

func (t *fakeTree) Entries(_ context.Context, visit func(units.Entry) error) error {
	directories := map[string]bool{}
	for name, found := range t.files {
		mode := found.mode
		if mode == "" {
			mode = units.ModeFile
		}
		if err := visit(units.Entry{Path: name, Mode: mode, ID: idOf(mode, found.content)}); err != nil {
			return err
		}
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			directories[parent] = true
		}
	}
	for directory := range directories {
		// a directory's id changes with anything below it, as git's tree id does
		var below []string
		for name, found := range t.files {
			if strings.HasPrefix(name, directory+"/") {
				below = append(below, name+"\x00"+found.mode+"\x00"+found.content)
			}
		}
		slices.Sort(below)
		if err := visit(units.Entry{Path: directory, Mode: units.ModeDirectory, ID: idOf("tree", strings.Join(below, "\x01"))}); err != nil {
			return err
		}
	}
	return nil
}

func (t *fakeTree) Blobs(_ context.Context, ids []string, maximum int, visit func(string, []byte, bool) error) error {
	t.largestAsked = max(t.largestAsked, maximum)
	for _, id := range ids {
		for _, found := range t.files {
			mode := found.mode
			if mode == "" {
				mode = units.ModeFile
			}
			if idOf(mode, found.content) != id {
				continue
			}
			content := []byte(found.content)
			if err := visit(id, content[:min(len(content), maximum)], len(content) <= maximum); err != nil {
				return err
			}
			break
		}
	}
	return nil
}

// module is a small module: a and b, a importing b, c on its own, with testdata, a tagged-out
// file importing c, a nested module and a package below b that is its own.
func module() map[string]string {
	return map[string]string{
		"go.mod":                "module example.com/m\n\ngo 1.27\n",
		"go.sum":                "",
		"a/a.go":                "package a\n\nimport \"example.com/m/b\"\n\nvar _ = b.B\n",
		"a/a_test.go":           "package a\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) {}\n",
		"a/tagged.go":           "//go:build never\n\npackage a\n\nimport _ \"example.com/m/c\"\n",
		"a/testdata/golden.txt": "golden\n",
		"b/b.go":                "package b\n\nconst B = 1\n",
		"b/sub/sub.go":          "package sub\n",
		"c/c.go":                "package c\n",
		"nested/go.mod":         "module example.com/nested\n",
		"nested/n.go":           "package n\n",
		"nested/inner/inner.go": "package inner\n",
		"_ignored/i.go":         "package i\n",
		"docs/readme.md":        "readme\n",
		"vendor/x/x.go":         "package x\n",
	}
}

func read(t *testing.T, files map[string]string) *units.Layout {
	t.Helper()
	layout, err := units.Read(t.Context(), treeOf(files))
	require.NoError(t, err)
	return layout
}

// The candidates are every directory under the patterns with a .go file, whatever its build
// constraints, testdata, vendor, '.', '_' and other modules excluded with their subtrees (B120).
func TestTheCandidatesAreThePatternsPackageDirectories(t *testing.T) {
	t.Parallel()
	layout := read(t, module())
	require.Equal(t, "example.com/m", layout.ModulePath())
	require.Equal(t, "example.com/m/a", layout.ImportPath("a"))

	all, err := layout.Candidates([]string{"./..."})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "b/sub", "c"}, all, "nested, _ignored and vendor excluded with their subtrees")
	one, err := layout.Candidates([]string{"./b"})
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, one)
	below, err := layout.Candidates([]string{"./b/...", "./a"})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "b/sub"}, below)

	for _, pattern := range []string{"./nested/...", "./nested/inner", "./docs", "./missing/..."} {
		_, err := layout.Candidates([]string{pattern})
		require.ErrorIs(t, err, units.ErrPattern, pattern)
	}
	_, err = units.Read(t.Context(), treeOf(map[string]string{"a/a.go": "package a\n"}))
	require.ErrorIs(t, err, units.ErrPattern, "no go.mod at the root")
}

// A package's closure is its directory and the module's packages it imports, transitively, from
// every .go file whatever its build constraints (B121): a superset of any build's.
func TestTheClosureFollowsEveryImportClause(t *testing.T) {
	t.Parallel()
	layout := read(t, module())
	closure, err := layout.Closure(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"a", "b", "c"}}, closure, "c through the tagged-out file")
	closure, err = layout.Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, closure.Directories)

	broken := module()
	broken["b/broken.go"] = "package b\n\nimport (\n"
	closure, err = read(t, broken).Closure(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"_ignored", "a", "b", "b/sub", "c", "vendor/x"}, Fallback: "b/broken.go"}, closure,
		"an import clause the walk reaches that does not parse makes the closure every directory of the module, and says which file")
	closure, err = read(t, broken).Closure(t.Context(), "c")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"c"}}, closure, "a package that does not reach it keeps its own")

	ignored := module()
	ignored["a/testdata/broken.go"], ignored["_ignored/broken.go"] = "package broken\n\nimport (\n", "package i\n\nimport (\n"
	closure, err = read(t, ignored).Closure(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"a", "b", "c"}}, closure, "a broken file below testdata or _ counts for nothing that does not import it")
}

func keyOf(t *testing.T, files map[string]string, directory string, inputs units.Inputs) string {
	t.Helper()
	layout := read(t, files)
	closure, err := layout.Closure(t.Context(), directory)
	require.NoError(t, err)
	part, err := layout.TreePart(t.Context(), closure.Directories, inputs)
	require.NoError(t, err)
	return units.FullKey("static", part, nil)
}

// The tree part keys every file of the closure, testdata included, go.mod and go.sum, and nothing
// outside: a change inside changes the key, one outside does not (B121).
func TestTheTreePartKeysTheClosureAndNothingElse(t *testing.T) {
	t.Parallel()
	base := keyOf(t, module(), "a", units.Inputs{})
	changed := func(name, content string) string {
		files := module()
		files[name] = content
		return keyOf(t, files, "a", units.Inputs{})
	}
	for name, content := range map[string]string{
		"b/b.go": "package b\n\nconst B = 2\n", "a/testdata/golden.txt": "other\n", "go.sum": "x\n", "c/c.go": "package c // changed\n",
		"a/new.txt": "a file the package's directory gains\n",
	} {
		require.NotEqual(t, base, changed(name, content), "%s is in the key", name)
	}
	for name, content := range map[string]string{
		"b/sub/sub.go": "package sub // its own package, outside the closure\n", "docs/readme.md": "other\n", "nested/n.go": "package n // another module\n",
	} {
		require.Equal(t, base, changed(name, content), "%s is not in the key", name)
	}
	executable := module()
	tree := treeOf(executable)
	tree.files["b/b.go"] = file{content: executable["b/b.go"], mode: units.ModeExecutable}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	part, err := layout.TreePart(t.Context(), []string{"a", "b", "c"}, units.Inputs{})
	require.NoError(t, err)
	require.NotEqual(t, base, units.FullKey("static", part, nil), "the mode is keyed")
}

// Declared inputs follow B119's dialect, a path that is absent is keyed as absent, and the extra
// paths of an input set are keyed whether they exist or not.
func TestInputsAndAbsentPathsAreKeyed(t *testing.T) {
	t.Parallel()
	files := module()
	declared := units.Inputs{Declared: []string{"docs/*.md", "config/..."}}
	base := keyOf(t, files, "b", declared)
	files["docs/readme.md"] = "changed\n"
	require.NotEqual(t, base, keyOf(t, files, "b", declared), "a declared glob's file")
	files["config/x.yaml"] = "appears\n"
	appeared := keyOf(t, files, "b", declared)
	require.NotEqual(t, keyOf(t, module(), "b", declared), appeared, "a subtree that appears is keyed, its absence was")
	files["config/deep/y.yaml"] = "deeper\n"
	require.NotEqual(t, appeared, keyOf(t, files, "b", declared), "the whole subtree")

	extra := units.Inputs{Extra: []string{"docs/readme.md", "config.local.yaml"}}
	without := keyOf(t, module(), "b", extra)
	withLocal := module()
	withLocal["config.local.yaml"] = "local\n"
	require.NotEqual(t, without, keyOf(t, withLocal, "b", extra), "an absent extra path that appears changes the key")
}

// keyOfTree keys package b's closure of a tree with links, and inputs.
func keyOfTree(t *testing.T, files map[string]string, links map[string]string, inputs units.Inputs) string {
	t.Helper()
	tree := treeOf(files)
	for link, text := range links {
		tree.files[link] = file{content: text, mode: units.ModeSymlink}
	}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	part, err := layout.TreePart(t.Context(), []string{"b"}, inputs)
	require.NoError(t, err)
	return units.FullKey("static", part, nil)
}

// Every path is resolved component by component as the file system would (B121): for each case
// the key changes when the file read through the links changes, and not when another file does.
func TestPathsResolveAsTheFileSystemDoes(t *testing.T) {
	t.Parallel()
	withShared := func(change map[string]string) map[string]string {
		files := module()
		for name, content := range map[string]string{"shared/data.txt": "one\n", "shared/other.txt": "other\n", "conf/v2/app.yaml": "v2\n", "conf/v1/app.yaml": "v1\n"} {
			files[name] = content
		}
		for name, content := range change {
			files[name] = content
		}
		return files
	}
	cases := map[string]struct {
		links  map[string]string
		inputs units.Inputs
		read   string // the file the read reaches
	}{
		"an extra path through a linked directory":         {map[string]string{"conf/current": "v2"}, units.Inputs{Extra: []string{"conf/current/app.yaml"}}, "conf/v2/app.yaml"},
		"a declared input through a linked directory":      {map[string]string{"conf/current": "v2"}, units.Inputs{Declared: []string{"conf/current/app.yaml"}}, "conf/v2/app.yaml"},
		"a closure link through a linked directory":        {map[string]string{"conf/current": "v2", "b/config": "../conf/current/app.yaml"}, units.Inputs{}, "conf/v2/app.yaml"},
		"a closure link written absolute below /workspace": {map[string]string{"b/data": "/workspace/shared/data.txt"}, units.Inputs{}, "shared/data.txt"},
		"an extra path through a closure link to the root": {map[string]string{"b/root": ".."}, units.Inputs{Extra: []string{"b/root/shared/data.txt"}}, "shared/data.txt"},
		"a chain of links":                         {map[string]string{"b/first": "../shared/second", "shared/second": "third", "shared/third": "data.txt"}, units.Inputs{}, "shared/data.txt"},
		"a .. after a link":                        {map[string]string{"b/up": "../conf/v2", "b/through": "up/../v1/app.yaml"}, units.Inputs{}, "conf/v1/app.yaml"},
		"a declared glob below a linked directory": {map[string]string{"conf/current": "v2"}, units.Inputs{Declared: []string{"conf/current/*.yaml"}}, "conf/v2/app.yaml"},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			base := keyOfTree(t, withShared(nil), testCase.links, testCase.inputs)
			require.NotEqual(t, base, keyOfTree(t, withShared(map[string]string{testCase.read: "changed\n"}), testCase.links, testCase.inputs), "the file read")
			require.Equal(t, base, keyOfTree(t, withShared(map[string]string{"shared/other.txt": "changed\n"}), testCase.links, testCase.inputs), "another file")
		})
	}

	// a link that leaves the tree is keyed by its text alone, an absolute one outside /workspace too
	for _, text := range []string{"../../etc/passwd", "/etc/passwd"} {
		links := map[string]string{"b/outside": text}
		base := keyOfTree(t, withShared(nil), links, units.Inputs{})
		require.Equal(t, base, keyOfTree(t, withShared(map[string]string{"shared/data.txt": "two\n"}), links, units.Inputs{}), text)
		require.NotEqual(t, base, keyOfTree(t, withShared(nil), map[string]string{"b/outside": text + "x"}, units.Inputs{}), "its text")
	}
	// a cycle ends at the bound of hops, keyed by the links' texts, without an error
	cycle := map[string]string{"b/loop": "../shared/loop", "shared/loop": "../b/loop"}
	require.NotEmpty(t, keyOfTree(t, withShared(nil), cycle, units.Inputs{}))
	// an absent target is keyed, and keyed differently once it appears
	missing := map[string]string{"b/missing": "../shared/missing.txt"}
	require.NotEqual(t, keyOfTree(t, withShared(nil), missing, units.Inputs{}), keyOfTree(t, withShared(map[string]string{"shared/missing.txt": "now\n"}), missing, units.Inputs{}))
}

// A declared input or an extra path that names a directory keys the directory's own entry, whose
// tree id changes with anything below it (B121).
func TestADirectoryNamedWithoutItsSubtreeIsKeyedByItsTreeID(t *testing.T) {
	t.Parallel()
	files := module()
	files["docs/guide/a.md"] = "a\n"
	for _, inputs := range []units.Inputs{{Declared: []string{"docs/guide"}}, {Extra: []string{"docs/guide"}}} {
		base := keyOf(t, files, "b", inputs)
		changed := module()
		changed["docs/guide/a.md"] = "changed\n"
		require.NotEqual(t, base, keyOf(t, changed, "b", inputs), "%+v", inputs)
	}
}

// Extra paths are tree paths: TreePath turns a logged read into one, and TreePart refuses others;
// InClosure is exactly what TreePart keys of the closure.
func TestExtraPathsAreTreePaths(t *testing.T) {
	t.Parallel()
	for logged, expected := range map[string]string{
		"/workspace/shared/data.txt": "shared/data.txt", "testdata/x": "a/testdata/x", "../b/b.go": "b/b.go", "/workspace": "",
	} {
		treePath, inside := units.TreePath(logged, "a")
		require.True(t, inside, logged)
		require.Equal(t, expected, treePath, logged)
	}
	for _, logged := range []string{"/etc/passwd", "../../outside", "/workspacex/y"} {
		_, inside := units.TreePath(logged, "a")
		require.False(t, inside, logged)
	}
	layout := read(t, module())
	for _, extra := range []string{"/workspace/a", "../x", "a/../b", "./a"} {
		_, err := layout.TreePart(t.Context(), []string{"b"}, units.Inputs{Extra: []string{extra}})
		require.Error(t, err, extra)
	}
	closure := []string{"a", "b"}
	require.True(t, layout.InClosure(closure, "a/a.go"))
	require.True(t, layout.InClosure(closure, "a/testdata/golden.txt"))
	require.False(t, layout.InClosure(closure, "b/sub/sub.go"), "a package of its own")
	require.False(t, layout.InClosure(closure, "docs/readme.md"))
	require.False(t, layout.InClosure(closure, "go.mod"), "the root is no closure directory here")
}

// A .go file is read up to the end of its import clauses only: a head cut before a declaration
// follows them falls back, and the plan asks for no more than the head's bound.
func TestAGoFileIsReadToItsImportClausesOnly(t *testing.T) {
	t.Parallel()
	files := module()
	files["b/big.go"] = "package b\n\nimport \"example.com/m/c\"\n\nvar padding = `" + strings.Repeat("x", 200<<10) + "`\n"
	tree := treeOf(files)
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	closure, err := layout.Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"b", "c"}}, closure, "its imports end within the head")
	require.LessOrEqual(t, tree.largestAsked, 1<<20, "never more than a bounded head")

	long := module()
	long["b/long.go"] = "package b\n\n/*" + strings.Repeat("y", 200<<10) + "*/\n\nimport \"example.com/m/c\"\n"
	closure, err = read(t, long).Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, "b/long.go", closure.Fallback, "import clauses that do not end within the head fall back")
}

// The keys: equal parts in any order give equal keys, and every part of the static key counts.
func TestTheKeysAreOrderFree(t *testing.T) {
	t.Parallel()
	static := units.Static{BinarySHA256: "b", Flags: []string{"-race", "-short"}, Timeout: time.Minute, FixtureKey: "", ImageDigest: "d", Policy: "p"}
	reordered := static
	reordered.Flags = []string{"-short", "-race"}
	require.Equal(t, static.Key(), reordered.Key())
	for name, change := range map[string]func(*units.Static){
		"binary": func(s *units.Static) { s.BinarySHA256 = "c" }, "flags": func(s *units.Static) { s.Flags = []string{"-race"} },
		"timeout": func(s *units.Static) { s.Timeout = 2 * time.Minute }, "fixtures": func(s *units.Static) { s.FixtureKey = "k" },
		"image": func(s *units.Static) { s.ImageDigest = "e" }, "policy": func(s *units.Static) { s.Policy = "q" },
	} {
		changed := static
		change(&changed)
		require.NotEqual(t, static.Key(), changed.Key(), name)
	}
	one := []units.KeyEntry{{Path: "a", Mode: units.ModeFile, ID: "1"}, {Path: "b", Mode: units.Absent}}
	two := []units.KeyEntry{one[1], one[0], one[0]}
	require.Equal(t, units.FullKey(static.Key(), one, map[string]string{"X": "1", "Y": "2"}), units.FullKey(static.Key(), two, map[string]string{"Y": "2", "X": "1"}))
	require.NotEqual(t, units.FullKey(static.Key(), one, map[string]string{"X": "1"}), units.FullKey(static.Key(), one, map[string]string{"X": "2"}), "an environment value")
	require.NotEqual(t, units.FullKey("s", []units.KeyEntry{{Path: "a\nb", Mode: units.ModeFile, ID: "1"}}, nil),
		units.FullKey("s", []units.KeyEntry{{Path: "a", Mode: units.ModeFile, ID: "1"}, {Path: "b", Mode: units.ModeFile, ID: "1"}}, nil), "a newline in a path runs into nothing")
}
