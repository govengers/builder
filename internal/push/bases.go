package push

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/govengers/builder/internal/git"
	"github.com/govengers/builder/internal/snapshot"
)

// baseRefPrefix names the refs the server advertises as bases (B68): refs/bases/<run id>, each
// at P(T), the parentless snapshot commit of an accepted tree T (B67).
const baseRefPrefix = "refs/bases/"

// defaultAdvertisementTimeout bounds one read of the advertisement, the push's pre-flight: the
// answer is small, so a server silent for this long is taken for one that is away.
const defaultAdvertisementTimeout = 10 * time.Second

// errSilent is a read of the advertisement that ran out of its own time, its caller's not over:
// git is killed and has written nothing to tell it by.
var errSilent = errors.New("the server said nothing")

// baseSelectionTimeout bounds the local checks of the named objects. A base only makes the pack
// smaller, so a slow check is skipped.
const baseSelectionTimeout = 10 * time.Second

// maximumSnapshotCommitBytes bounds the commits read to check them as P(T); a P is about 250
// bytes, so anything larger is no snapshot and is never read.
const maximumSnapshotCommitBytes = 1024

// maximumAdvertisementBytes bounds what a server's advertisement may make the CLI read: 50 base
// refs and a few others are a few KiB.
const maximumAdvertisementBytes = 1 << 20

// base is one advertised base ref.
type base struct {
	runID  string
	commit string
}

// newestLocalBase answers the newest of the advertised bases that the caller's repository
// holds as a P(T) of B67, or "" when there is none. git leaves objects out of a pack only along
// the ancestry of commits the server has, so the pushed commit takes this base as its parent
// (B68). Anything else an advertisement names, an ordinary commit of the caller's history
// above all, is ignored: as a parent it would upload that history. Run ids are UUIDv7, so the
// greatest is the newest. A failed check answers "": the push then sends the whole tree.
func newestLocalBase(ctx context.Context, scratch string, bases []base) string {
	if len(bases) == 0 {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, baseSelectionTimeout)
	defer cancel()
	slices.SortFunc(bases, func(left, right base) int { return strings.Compare(right.runID, left.runID) })
	snapshots, err := snapshotCommits(ctx, scratch, bases)
	if err != nil {
		return ""
	}
	for _, candidate := range bases {
		if snapshots[candidate.commit] {
			return candidate.commit
		}
	}
	return ""
}

// advertisedBases reads the refs/bases/* of the server's receive-pack advertisement through
// git's own remote helper (`list for-push` of gitremote-helpers), so it travels exactly as the
// push does: the same configuration, credentials, proxies and certificate authorities.
func advertisedBases(ctx context.Context, remote, scratch string, environment []string, bound time.Duration) (advertisement, error) {
	address, err := url.Parse(remote)
	if err != nil {
		return advertisement{}, err
	}
	bounded, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	output, err := git.Run(bounded, git.Invocation{
		Directory:          scratch,
		Arguments:          []string{"remote-" + address.Scheme, remote, remote},
		Environment:        environment,
		Stdin:              strings.NewReader("option object-format true\nlist for-push\n\n"),
		MaximumOutputBytes: maximumAdvertisementBytes,
	})
	if err != nil {
		if bounded.Err() != nil && ctx.Err() == nil {
			err = fmt.Errorf("%w for %s: %w", errSilent, bound, err)
		}
		return advertisement{}, fmt.Errorf("read the advertisement: %w", err)
	}
	return parseAdvertisement(string(output)), nil
}

// The names a base ref must have: a canonical UUIDv7 run id and a full object id.
var (
	runIDPattern    = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	objectIDPattern = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)
)

// advertisement is what the server offers a push: its object format and its bases.
type advertisement struct {
	// objectFormat is the hash algorithm of the server's repository, sha1 or sha256; empty when
	// the server did not say, which means sha1.
	objectFormat string
	bases        []base
}

// parseAdvertisement reads the remote helper's answer to "option object-format true" ("ok" or
// "unsupported") and "list for-push", whose first line is ":object-format <algorithm>" when the
// option was taken.
func parseAdvertisement(answer string) advertisement {
	var read advertisement
	for line := range strings.SplitSeq(answer, "\n") {
		if format, found := strings.CutPrefix(line, ":object-format "); found {
			read.objectFormat = format
		}
	}
	read.bases = parseRefList(answer)
	return read
}

// parseRefList reads the answer of `list for-push`: "<object id> <ref>" per line, symbolic refs
// as "@<target> <ref>", a blank line at the end. It keeps the base refs with a canonical name
// and a full object id; a run id named twice with different commits is dropped, so the pick
// never depends on the order of the advertisement.
func parseRefList(listing string) []base {
	commits := make(map[string]string)
	conflicting := make(map[string]bool)
	for line := range strings.SplitSeq(listing, "\n") {
		commit, ref, found := strings.Cut(line, " ")
		runID, isBase := strings.CutPrefix(ref, baseRefPrefix)
		if !found || !isBase || !runIDPattern.MatchString(runID) || !objectIDPattern.MatchString(commit) {
			continue
		}
		if earlier, seen := commits[runID]; seen && earlier != commit {
			conflicting[runID] = true
		}
		commits[runID] = commit
	}
	bases := make([]base, 0, len(commits))
	for runID, commit := range commits {
		if !conflicting[runID] {
			bases = append(bases, base{runID: runID, commit: commit})
		}
	}
	return bases
}

// snapshotCommits answers which of the bases' commits the scratch repository, and so the
// caller's object database it borrows, holds as a P(T). It asks for type and size first and
// reads only small commits, so an advertisement that names large objects costs nothing.
func snapshotCommits(ctx context.Context, scratch string, bases []base) (map[string]bool, error) {
	candidates, err := smallCommits(ctx, scratch, bases)
	if err != nil || len(candidates) == 0 {
		return nil, err
	}
	output, err := catFile(ctx, scratch, "--batch", candidates)
	if err != nil {
		return nil, err
	}
	return parseSnapshotObjects(output), nil
}

// smallCommits answers the distinct object ids of bases that are commits of at most
// maximumSnapshotCommitBytes.
func smallCommits(ctx context.Context, scratch string, bases []base) ([]string, error) {
	ids := make([]string, 0, len(bases))
	for _, candidate := range bases {
		ids = append(ids, candidate.commit)
	}
	slices.Sort(ids)
	output, err := catFile(ctx, scratch, "--batch-check=%(objectname) %(objecttype) %(objectsize)", slices.Compact(ids))
	if err != nil {
		return nil, err
	}
	var small []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(output)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[1] != "commit" {
			continue
		}
		if size, err := strconv.Atoi(fields[2]); err == nil && size <= maximumSnapshotCommitBytes {
			small = append(small, fields[0])
		}
	}
	return small, nil
}

func catFile(ctx context.Context, scratch, mode string, ids []string) ([]byte, error) {
	return git.Run(ctx, git.Invocation{
		Directory:          scratch,
		Arguments:          []string{"--git-dir=" + scratch, "cat-file", mode},
		Environment:        isolatedEnvironment(),
		Stdin:              strings.NewReader(strings.Join(ids, "\n") + "\n"),
		MaximumOutputBytes: maximumAdvertisementBytes,
	})
}

// parseSnapshotObjects reads `git cat-file --batch` output ("<id> <type> <size>\n<content>\n"
// per object) and answers the ids of the P(T) commits.
func parseSnapshotObjects(output []byte) map[string]bool {
	snapshots := make(map[string]bool)
	for len(output) > 0 {
		header, rest, found := bytes.Cut(output, []byte("\n"))
		if !found {
			break
		}
		fields := strings.Fields(string(header))
		if len(fields) != 3 {
			output = rest
			continue
		}
		size, err := strconv.Atoi(fields[2])
		if err != nil || size+1 > len(rest) {
			break
		}
		if fields[1] == "commit" && snapshot.IsSnapshotOf(rest[:size]) {
			snapshots[fields[0]] = true
		}
		output = rest[size+1:]
	}
	return snapshots
}
