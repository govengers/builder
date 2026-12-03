package push

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/govengers/builder/internal/git"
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
// holds, or "" when there is none. git leaves objects out of a pack only along the ancestry of
// commits the server has, so the pushed commit takes this base as its parent (B68). Run ids are
// UUIDv7, so the greatest is the newest. Any failure answers "": the push then sends the whole
// tree and reports a real problem itself.
func newestLocalBase(ctx context.Context, remote, scratch string, target Target) string {
	bases, err := advertisedBases(ctx, remote, scratch, target)
	if err != nil || len(bases) == 0 {
		return ""
	}
	slices.SortFunc(bases, func(left, right base) int { return strings.Compare(right.runID, left.runID) })
	present, err := presentCommits(ctx, scratch, bases)
	if err != nil {
		return ""
	}
	for _, candidate := range bases {
		if present[candidate.commit] {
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

// parseRefList reads the answer of `list for-push`: "<object id> <ref>" per line, symbolic refs
// as "@<target> <ref>", a blank line at the end.
func parseRefList(listing string) []base {
	var bases []base
	for line := range strings.SplitSeq(listing, "\n") {
		commit, ref, found := strings.Cut(line, " ")
		if found && strings.HasPrefix(ref, baseRefPrefix) && !strings.HasPrefix(commit, "@") {
			bases = append(bases, base{runID: strings.TrimPrefix(ref, baseRefPrefix), commit: commit})
		}
	}
	return bases
}

// presentCommits answers which of the bases' commits the scratch repository, and so the
// caller's object database it borrows, holds.
func presentCommits(ctx context.Context, scratch string, bases []base) (map[string]bool, error) {
	var input strings.Builder
	for _, candidate := range bases {
		input.WriteString(candidate.commit + "\n")
	}
	output, err := git.Run(ctx, git.Invocation{
		Directory:   scratch,
		Arguments:   []string{"cat-file", "--batch-check=%(objectname) %(objecttype)"},
		Environment: append(isolatedEnvironment(), "GIT_DIR="+scratch),
		Stdin:       strings.NewReader(input.String()),
	})
	if err != nil {
		return nil, err
	}
	present := make(map[string]bool)
	for line := range strings.SplitSeq(strings.TrimSpace(string(output)), "\n") {
		commit, kind, _ := strings.Cut(line, " ")
		if kind == "commit" {
			present[commit] = true
		}
	}
	return present, nil
}
