package glob_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/govengers/builder/internal/glob"
)

// One dialect for unit inputs and part outputs (B119, B140): relative, segment by segment, with a
// trailing "/..." for a subtree.
func TestTheDialectOfPatterns(t *testing.T) {
	t.Parallel()
	for _, pattern := range []string{"a", "a/*.out", "coverage/...", "*/out/...", "[ab]/c?", `a\*`, "a/.../b"} {
		assert.True(t, glob.Valid(pattern), pattern)
	}
	for _, pattern := range []string{"", ".", "..", "/a", "a/", "a//b", "./a", "a/../b", "/...", "./...", "x[/]y", "[", `a\`, "a\x00"} {
		assert.False(t, glob.Valid(pattern), "%q", pattern)
	}
	segments, subtree := glob.Split("a/*/...")
	assert.Equal(t, []string{"a", "*"}, segments)
	assert.True(t, subtree)
	segments, subtree = glob.Split("a")
	assert.Equal(t, []string{"a"}, segments)
	assert.False(t, subtree)
}

// A name matches segment by segment, and below a subtree's match (B119, B140).
func TestAMatchGoesSegmentBySegment(t *testing.T) {
	t.Parallel()
	for pattern, names := range map[string][2][]string{
		"a/*.out":   {{"a/x.out"}, {"a/b/x.out", "a", "x.out"}},
		"a/...":     {{"a", "a/b/c"}, {"ab", "b/a"}},
		"*/out/...": {{"x/out/y"}, {"x/y/out"}},
	} {
		for _, name := range names[0] {
			assert.True(t, glob.Match(pattern, name), "%s %s", pattern, name)
		}
		for _, name := range names[1] {
			assert.False(t, glob.Match(pattern, name), "%s %s", pattern, name)
		}
	}
}

// A class never crosses a slash: the segments are matched one by one.
func TestSegmentsMatchOneByOne(t *testing.T) {
	t.Parallel()
	pattern, _ := glob.Split("ui[^x]app.ts")
	assert.False(t, glob.MatchSegments(pattern, []string{"ui", "app.ts"}))
	assert.False(t, glob.Match("ui[^x]app.ts", "ui/app.ts"))
	assert.True(t, glob.MatchSegments(pattern, []string{"ui-app.ts"}))
	assert.False(t, glob.MatchSegments([]string{"["}, []string{"["}), "a bad segment matches nothing")
}
