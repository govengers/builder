package execute

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"
	"syscall"

	"github.com/govengers/builder/internal/glob"
)

// CopyDeclared copies the files of a sandbox's workspace that a part declares as its outputs
// (B140) into into, after `exited` and before the release, and answers what it copied and the
// patterns that matched no file. Each pattern is one of glob.Valid: `*` stays in its segment,
// and a trailing "/..." takes every regular file below a match. Only the directories a pattern
// leads through are listed: a checkout's other files cost nothing and count against no bound.
//
// The defences are CopyOutputs' own: only regular files are copied, a link is never followed, not
// as a directory on the way either, the bytes are counted as copied and the entries as listed,
// both over all patterns together. The errors are CopyOutputs' too. A file two patterns name is
// copied once.
func CopyDeclared(ctx context.Context, workspace, into string, patterns []string, bounds OutputBounds) ([]Output, []string, error) {
	if bounds.Bytes < 0 || bounds.Entries < 0 {
		return nil, nil, errors.New("copy declared outputs: negative bounds")
	}
	copying, err := newOutputCopy(ctx, workspace, into, bounds, nil)
	if err != nil {
		return nil, nil, err
	}
	defer copying.close()
	declared := declaredCopy{outputCopy: copying, taken: map[string]bool{}}
	var unwritten []string
	for _, pattern := range patterns {
		segments, subtree := glob.Split(pattern)
		matched, err := declared.match(&outputDirectory{}, segments, subtree)
		if err != nil {
			return copying.copied, unwritten, fmt.Errorf("the output %q: %w", pattern, err)
		}
		if !matched {
			unwritten = append(unwritten, pattern)
		}
	}
	return copying.copied, unwritten, nil
}

// declaredCopy is one CopyDeclared: the walk of CopyOutputs, led by patterns.
type declaredCopy struct {
	*outputCopy
	taken map[string]bool // the names copied already
}

// match copies the files below directory that the segments lead to, with subtree every one below a
// matched directory, and says whether any did.
func (c *declaredCopy) match(directory *outputDirectory, segments []string, subtree bool) (bool, error) {
	if err := c.ctx.Err(); err != nil {
		return false, err
	}
	names, err := c.names(directory, segments[0]) //nolint:gosec // G602: a split pattern has a segment, and the walk descends only while one is left
	if err != nil {
		return false, err
	}
	matched := false
	for _, name := range names {
		node := directory.child(name)
		switch {
		case node.depth > outputsDepth:
			return matched, fmt.Errorf("%w: below %s", ErrOutputsTooDeep, directory.self())
		case node.length > outputsPathBytes:
			return matched, fmt.Errorf("%w: below %s", ErrOutputsPathTooLong, directory.self())
		}
		information, err := c.source.Lstat(node.self())
		if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) {
			continue // a literal segment that is not there
		}
		if err != nil {
			return matched, jobFault(err)
		}
		var found bool
		switch {
		case len(segments) > 1 && information.IsDir():
			found, err = c.match(node, segments[1:], subtree)
		case len(segments) == 1 && subtree && information.IsDir():
			found, err = c.match(node, []string{"*"}, true)
		case len(segments) == 1 && information.Mode().IsRegular():
			found, err = c.take(directory, name)
		}
		if err != nil {
			return matched, err
		}
		matched = matched || found
	}
	return matched, nil
}

// take copies one matched file, unless an earlier pattern did. A file swapped for something else
// since it was seen is not copied and matches nothing.
func (c *declaredCopy) take(directory *outputDirectory, base string) (bool, error) {
	name := directory.path(base)
	if c.taken[name] {
		return true, nil
	}
	if err := c.target.MkdirAll(directory.self(), 0o750); err != nil {
		return false, diskFull(err)
	}
	before := len(c.copied)
	if err := c.file(directory, base); err != nil {
		return false, err
	}
	c.taken[name] = len(c.copied) > before
	return c.taken[name], nil
}

// names answers the entries of directory that segment may name, sorted: a literal segment is its
// own name and lists nothing, a pattern's are the listed names it matches. Every listed entry
// counts against the bound.
func (c *declaredCopy) names(directory *outputDirectory, segment string) ([]string, error) {
	if !strings.ContainsAny(segment, `*?[\`) {
		return []string{segment}, nil
	}
	opened, err := c.open(directory.self(), os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK)
	if err != nil {
		return nil, jobFault(err)
	}
	defer func() { _ = opened.Close() }()
	var names []string
	for {
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
		entries, err := opened.ReadDir(outputsBatch)
		for _, entry := range entries {
			if c.entriesLeft == 0 {
				return nil, fmt.Errorf("%w: past %s", ErrOutputsTooMany, directory.self())
			}
			c.entriesLeft--
			matches, err := path.Match(segment, entry.Name())
			if err != nil {
				return nil, err
			}
			if matches {
				names = append(names, entry.Name())
			}
		}
		if errors.Is(err, io.EOF) {
			slices.Sort(names)
			return names, nil
		}
		if err != nil {
			return nil, jobFault(err)
		}
	}
}
