package units_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"slices"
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
type fakeTree struct{ files map[string]file }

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

func (t *fakeTree) Entries(context.Context) ([]units.Entry, error) {
	directories := map[string]bool{}
	var entries []units.Entry
	for name, found := range t.files {
		mode := found.mode
		if mode == "" {
			mode = units.ModeFile
		}
		entries = append(entries, units.Entry{Path: name, Mode: mode, ID: idOf(mode, found.content)})
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			directories[parent] = true
		}
	}
	for directory := range directories {
		entries = append(entries, units.Entry{Path: directory, Mode: units.ModeDirectory, ID: idOf("tree", directory)})
	}
	return entries, nil
}

func (t *fakeTree) Blobs(_ context.Context, ids []string) (map[string][]byte, error) {
	blobs := map[string][]byte{}
	for _, found := range t.files {
		mode := found.mode
		if mode == "" {
			mode = units.ModeFile
		}
		if id := idOf(mode, found.content); slices.Contains(ids, id) {
			blobs[id] = []byte(found.content)
		}
	}
	return blobs, nil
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
	require.Equal(t, []string{"a", "b", "c"}, closure, "c through the tagged-out file")
	closure, err = layout.Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, closure)

	broken := module()
	broken["b/broken.go"] = "package b\n\nimport (\n"
	closure, err = read(t, broken).Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, []string{"_ignored", "a", "b", "b/sub", "c", "vendor/x"}, closure, "an import clause that does not parse makes the closure every directory of the module")
}

func keyOf(t *testing.T, files map[string]string, directory string, inputs units.Inputs) string {
	t.Helper()
	layout := read(t, files)
	closure, err := layout.Closure(t.Context(), directory)
	require.NoError(t, err)
	part, err := layout.TreePart(t.Context(), closure, inputs)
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

// A symbolic link is keyed by its text and by its target within the tree; one that leaves the
// tree by its text alone.
func TestALinkIsKeyedByItsTextAndItsTarget(t *testing.T) {
	t.Parallel()
	keyWith := func(link string, extra map[string]string) string {
		files := module()
		for name, content := range map[string]string{"shared/data.txt": "one\n", "shared/other.txt": "other\n"} {
			files[name] = content
		}
		for name, content := range extra {
			files[name] = content
		}
		tree := treeOf(files)
		tree.files["b/link"] = file{content: link, mode: units.ModeSymlink}
		layout, err := units.Read(t.Context(), tree)
		require.NoError(t, err)
		part, err := layout.TreePart(t.Context(), []string{"b"}, units.Inputs{})
		require.NoError(t, err)
		return units.FullKey("static", part, nil)
	}
	base := keyWith("../shared/data.txt", nil)
	require.NotEqual(t, base, keyWith("../shared/data.txt", map[string]string{"shared/data.txt": "two\n"}), "the target's content")
	require.NotEqual(t, base, keyWith("../shared/other.txt", nil), "the link's text")
	require.Equal(t, base, keyWith("../shared/data.txt", map[string]string{"shared/other.txt": "changed\n"}), "not what it does not point at")
	outside := keyWith("../../etc/passwd", nil)
	require.Equal(t, outside, keyWith("../../etc/passwd", map[string]string{"shared/data.txt": "two\n"}), "a link that leaves the tree: its text alone")
	absent := keyWith("../shared/missing.txt", nil)
	require.NotEqual(t, absent, keyWith("../shared/missing.txt", map[string]string{"shared/missing.txt": "now\n"}), "an absent target is keyed")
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
