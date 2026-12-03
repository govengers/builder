package push

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/govengers/builder/internal/git"
)

// baseRefPrefix names the refs the server advertises as bases (B68): refs/bases/<run id>, one
// commit of a recently accepted snapshot each.
const baseRefPrefix = "refs/bases/"

// advertisementTimeout bounds the read of the server's advertisement; it only makes the pack
// smaller, so a slow one is skipped.
const advertisementTimeout = 10 * time.Second

// base is one advertised base ref.
type base struct {
	runID  string
	commit string
}

// newestLocalBase answers the commit of the newest base the server advertises that the
// caller's repository holds, or "" when there is none. git leaves objects out of a pack only
// along the ancestry of the commits the server has, so a snapshot without such a parent sends
// its whole tree (B68). Run ids are UUIDv7, so the greatest one is the newest. Any failure
// answers "": the push then sends the whole tree and reports a real problem itself.
func newestLocalBase(ctx context.Context, remote, scratch string, target Target) string {
	bases, err := advertisedBases(ctx, remote, target)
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

// advertisedBases reads the refs/bases/* of the server's receive-pack advertisement (git's
// smart HTTP protocol: pkt-lines after a "# service" line and a flush).
func advertisedBases(ctx context.Context, remote string, target Target) ([]base, error) {
	ctx, cancel := context.WithTimeout(ctx, advertisementTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, remote+"/info/refs?service=git-receive-pack", nil)
	if err != nil {
		return nil, err
	}
	request.SetBasicAuth(target.RunID, target.PushToken)
	client := &http.Client{
		Timeout:       advertisementTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }() // read-only
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("advertisement: HTTP %d", response.StatusCode)
	}
	return parseAdvertisement(response.Body)
}

// maximumAdvertisementLines bounds what parseAdvertisement reads of a server's answer.
const maximumAdvertisementLines = 10000

func parseAdvertisement(body io.Reader) ([]base, error) {
	reader := bufio.NewReader(body)
	var bases []base
	for range maximumAdvertisementLines {
		line, err := readPacketLine(reader)
		if errors.Is(err, io.EOF) {
			return bases, nil
		}
		if err != nil {
			return nil, err
		}
		line, _, _ = strings.Cut(strings.TrimSuffix(line, "\n"), "\x00") // the first ref carries the capabilities
		commit, ref, found := strings.Cut(line, " ")
		if found && strings.HasPrefix(ref, baseRefPrefix) {
			bases = append(bases, base{runID: strings.TrimPrefix(ref, baseRefPrefix), commit: commit})
		}
	}
	return nil, errors.New("advertisement: too many lines")
}

// readPacketLine reads one pkt-line: four hex digits of length (the digits included), then the
// data; "0000" is a flush and answers "".
func readPacketLine(reader *bufio.Reader) (string, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(reader, header); err != nil {
		return "", err
	}
	length, err := strconv.ParseUint(string(header), 16, 16)
	if err != nil {
		return "", fmt.Errorf("advertisement: pkt-line length %q: %w", header, err)
	}
	if length < 4 {
		return "", nil
	}
	data := make([]byte, length-4)
	if _, err := io.ReadFull(reader, data); err != nil {
		return "", err
	}
	return string(data), nil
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
