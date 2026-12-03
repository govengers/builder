package push

import (
	"bytes"
	"context"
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

// advertisementTimeout bounds the read of the server's advertisement; it only makes the pack
// smaller, so a slow one is skipped.
const advertisementTimeout = 10 * time.Second

// maximumAdvertisementBytes bounds what a server's advertisement may make the CLI read: 50 base
// refs and a few others are a few KiB.
const maximumAdvertisementBytes = 1 << 20

// base is one advertised base ref.
type base struct {
	runID  string
	commit string
}

// newestLocalBase answers the newest base the server advertises that the caller's repository
// holds as a P(T) of B67, or "" when there is none. git leaves objects out of a pack only along
// the ancestry of commits the server has, so the pushed commit takes this base as its parent
// (B68). Anything else an advertisement names, an ordinary commit of the caller's history
// above all, is ignored: as a parent it would upload that history. Run ids are UUIDv7, so the
// greatest is the newest. Any failure answers "": the push then sends the whole tree and
// reports a real problem itself.
func newestLocalBase(ctx context.Context, remote, scratch string, target Target) string {
	bases, err := advertisedBases(ctx, remote, scratch, target)
	if err != nil || len(bases) == 0 {
		return ""
	}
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
func advertisedBases(ctx context.Context, remote, scratch string, target Target) ([]base, error) {
	address, err := url.Parse(remote)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, advertisementTimeout)
	defer cancel()
	output, err := git.Run(ctx, git.Invocation{
		Directory:          scratch,
		Arguments:          []string{"remote-" + address.Scheme, remote, remote},
		Environment:        pushEnvironment(scratch, target),
		Stdin:              strings.NewReader("list for-push\n\n"),
		MaximumOutputBytes: maximumAdvertisementBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("read the advertisement: %w", err)
	}
	return parseRefList(string(output)), nil
}

// The names a base ref must have: a canonical UUIDv7 run id and a full object id.
var (
	runIDPattern    = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	objectIDPattern = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)
)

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
// caller's object database it borrows, holds as a P(T).
func snapshotCommits(ctx context.Context, scratch string, bases []base) (map[string]bool, error) {
	var input strings.Builder
	for _, candidate := range bases {
		input.WriteString(candidate.commit + "\n")
	}
	output, err := git.Run(ctx, git.Invocation{
		Directory:          scratch,
		Arguments:          []string{"cat-file", "--batch"},
		Environment:        append(isolatedEnvironment(), "GIT_DIR="+scratch),
		Stdin:              strings.NewReader(input.String()),
		MaximumOutputBytes: maximumAdvertisementBytes,
	})
	if err != nil {
		return nil, err
	}
	return parseSnapshotObjects(output), nil
}

// parseSnapshotObjects reads `git cat-file --batch` output ("<id> <type> <size>\n<content>\n"
// per object, "<id> missing\n" for an absent one) and answers the ids of the P(T) commits.
func parseSnapshotObjects(output []byte) map[string]bool {
	snapshots := make(map[string]bool)
	for len(output) > 0 {
		header, rest, found := bytes.Cut(output, []byte("\n"))
		if !found {
			break
		}
		fields := strings.Fields(string(header))
		if len(fields) != 3 {
			output = rest // "<id> missing"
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
