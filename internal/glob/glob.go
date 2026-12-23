// Package glob is the dialect of B119's patterns, which a unit's inputs and a part's outputs
// (B140) share: a path.Match pattern relative to /workspace ('*', '?', '[...]' and '\\' escapes
// within one segment), optionally ending in "/..." for the whole subtree below what it matches.
// Each user walks its own tree; what a pattern is, is said here once.
package glob

import (
	"path"
	"slices"
	"strings"
	"unicode/utf8"
)

const subtreeSuffix = "/..."

// Valid says whether pattern is one of the dialect: valid UTF-8 without NUL, without a leading
// '/' and without a segment "..", "." or empty. Every segment is a pattern of its own, since a
// match goes segment by segment: a class with a slash in it is none. The caller bounds its length.
func Valid(pattern string) bool {
	segments, _ := Split(pattern)
	return utf8.ValidString(pattern) && !strings.ContainsRune(pattern, 0) && !slices.ContainsFunc(segments, func(segment string) bool {
		if segment == "" || segment == "." || segment == ".." {
			return true
		}
		_, err := path.Match(segment, "")
		return err != nil // path.ErrBadPattern: an unclosed '[' or a trailing '\\'
	})
}

// Split answers the segments a pattern's matches are walked by, and whether everything below a
// match counts too.
func Split(pattern string) (segments []string, subtree bool) {
	pattern, subtree = strings.CutSuffix(pattern, subtreeSuffix)
	return strings.Split(pattern, "/"), subtree
}

// Match says whether the file at name, a clean relative path, is one of the pattern's matches.
func Match(pattern, name string) bool {
	segments, subtree := Split(pattern)
	names := strings.Split(name, "/")
	if len(names) < len(segments) || !subtree && len(names) != len(segments) {
		return false
	}
	return MatchSegments(segments, names[:len(segments)])
}

// MatchSegments says whether names matches the pattern's segments, one name for each.
func MatchSegments(pattern, names []string) bool {
	return slices.EqualFunc(pattern, names, MatchSegment)
}

// MatchSegment says whether one name matches one segment of a pattern.
func MatchSegment(segment, name string) bool {
	matched, err := path.Match(segment, name)
	return err == nil && matched
}
