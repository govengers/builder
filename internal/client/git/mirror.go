package git

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// The mirror's scratch repositories live under <data>/origin-staging, one per step of a fetch
// (B111). A fetch never runs in the project's repository: it borrows the project's objects only
// to negotiate and validates everything in its scratch repository first.
const (
	stagingDirectory = "origin-staging"
	seedRefs         = "refs/seed/"
	headRefs         = "refs/heads/"
)

// scratchConfiguration is the whole configuration of a scratch repository: the server writes it
// and nothing else (B111). The same values go on the command line again, so neither a
// configuration git might read from elsewhere nor an edit of the file changes them.
var scratchConfiguration = []string{
	"core.repositoryFormatVersion=1",
	"core.bare=true",
	"extensions.refStorage=reftable",
	"protocol.allow=never",
	"protocol.http.allow=always", // the relay's loopback URL is the only one git is given
	"http.followRedirects=false",
	"http.lowSpeedLimit=1", // the relay ends a silent answer; git only after a minute of nothing
	"http.lowSpeedTime=60",
	"transfer.fsckObjects=true",
	"fetch.fsckObjects=true",
	"fetch.unpackLimit=1", // one pack, never loose objects
	"fetch.writeCommitGraph=false",
	"gc.auto=0",
	"maintenance.auto=false",
	"core.alternateRefsPrefixes=" + "refs/origin/heads/", // haves of the borrowed repository: the mirror's heads only
	"pack.threads=1",
	"core.packedGitWindowSize=32m",
	"core.packedGitLimit=256m",
	"core.deltaBaseCacheLimit=96m",
}

// MirrorFetch is one step of an origin fetch (B111).
type MirrorFetch struct {
	Project uuid.UUID
	// Name is the scratch repository's name below origin-staging: the fetch's id and the step.
	Name string
	// URL is the relay session's (internal/client/origin).
	URL string
	// Branches are the names to fetch, without refs/heads/: the step's selection from its
	// listing, each one exact.
	Branches []string
	// Seeds are the mirror's heads, by branch: the negotiation's tips, and what the validation
	// counts as the mirror's own.
	Seeds  map[string]string
	Limits model.FetchLimits
	// Refetch fetches every object as a fresh clone would (git fetch --refetch): the step again
	// after one that received no pack was rejected.
	Refetch bool
}

// MirrorFetched is a validated step: its scratch repository, the pack (empty when the step
// received none) and the fetched heads.
type MirrorFetched struct {
	Directory string
	Pack      string
	PackBytes int64
	Heads     map[string]string // branch -> commit
	// Refetched is a step fetched with --refetch: its pack holds every object of its heads.
	Refetched bool
}

// CheckMirrorPrerequisite answers nil when the server's git can mirror: 2.50 or later, whose
// `git version --build-options` carries the line `SHA-1: SHA1_DC` (B111); model.ErrMirrorUnavailable
// with the reason otherwise.
func (r *Repositories) CheckMirrorPrerequisite(ctx context.Context) error {
	output, err := r.git(ctx, "", gitCall{arguments: []string{"version", "--build-options"}})
	if err != nil {
		return err
	}
	return mirrorPrerequisite(string(output))
}

var versionPattern = regexp.MustCompile(`(?m)^git version (\d+)\.(\d+)`)

// mirrorPrerequisite judges `git version --build-options`.
func mirrorPrerequisite(output string) error {
	match := versionPattern.FindStringSubmatch(output)
	if match == nil {
		return fmt.Errorf("%w: no version in %q", model.ErrMirrorUnavailable, model.OriginExcerpt(output))
	}
	major, _ := strconv.Atoi(match[1])
	minor, _ := strconv.Atoi(match[2])
	if major < 2 || major == 2 && minor < 50 {
		return fmt.Errorf("%w: git %d.%d is older than 2.50", model.ErrMirrorUnavailable, major, minor)
	}
	for line := range strings.Lines(output) {
		if strings.TrimSpace(line) == "SHA-1: SHA1_DC" {
			return nil
		}
	}
	return fmt.Errorf("%w: git's SHA-1 is not the collision-detecting SHA1_DC", model.ErrMirrorUnavailable)
}

// FetchMirror runs one step in a new scratch repository and validates it (B111). On success the
// caller owns the scratch directory and removes it with RemoveScratch; on failure it is removed
// already. A rejection is a *model.FetchRejectedError, a limit a *model.FetchBoundedError, a name
// the origin lost since its listing model.ErrOriginRefGone.
func (r *Repositories) FetchMirror(ctx context.Context, fetch MirrorFetch) (*MirrorFetched, error) {
	directory, err := r.createScratch(ctx, fetch)
	if err != nil {
		return nil, err
	}
	fetched, err := r.fetchIntoScratch(ctx, directory, fetch)
	if err != nil {
		return nil, errors.Join(err, r.RemoveScratch(directory))
	}
	return fetched, nil
}

// RemoveScratch removes a step's scratch repository.
func (r *Repositories) RemoveScratch(directory string) error {
	if filepath.Dir(directory) != r.staging {
		return fmt.Errorf("git: %s is no scratch repository", directory)
	}
	if err := os.RemoveAll(directory); err != nil {
		return fmt.Errorf("git: remove %s: %w", directory, err)
	}
	return nil
}

// CleanStaging removes every scratch repository, the leftovers of a former server (B111).
func (r *Repositories) CleanStaging() error {
	if err := os.RemoveAll(r.staging); err != nil {
		return fmt.Errorf("git: remove %s: %w", r.staging, err)
	}
	return nil
}

// createScratch makes the scratch repository: reftable refs, the server's whole configuration,
// the project's objects borrowed read-only and the seeds.
func (r *Repositories) createScratch(ctx context.Context, fetch MirrorFetch) (string, error) {
	if fetch.Name == "" || strings.ContainsAny(fetch.Name, "/\\") || fetch.Name == "." || fetch.Name == ".." {
		return "", fmt.Errorf("git: scratch name %q", fetch.Name)
	}
	if err := r.Ensure(ctx, fetch.Project); err != nil {
		return "", err
	}
	if err := os.MkdirAll(r.staging, 0o750); err != nil {
		return "", fmt.Errorf("git: create %s: %w", r.staging, err)
	}
	directory := filepath.Join(r.staging, fetch.Name)
	if _, err := os.Lstat(directory); !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("git: the scratch repository %s exists already or cannot be checked: %w", directory, err)
	}
	if _, err := r.git(ctx, "", gitCall{arguments: []string{
		"init", "--quiet", "--bare", "--template=", "--ref-format=reftable", "--object-format=sha1", directory,
	}}); err != nil {
		return "", err
	}
	if err := r.prepareScratch(ctx, directory, fetch); err != nil {
		return "", errors.Join(err, r.RemoveScratch(directory))
	}
	return directory, nil
}

func (r *Repositories) prepareScratch(ctx context.Context, directory string, fetch MirrorFetch) error {
	if err := os.WriteFile(filepath.Join(directory, "config"), []byte(configurationFile(scratchConfiguration)), 0o600); err != nil {
		return fmt.Errorf("git: write the scratch configuration: %w", err)
	}
	alternates := filepath.Join(r.Path(fetch.Project), "objects") + "\n"
	if err := os.WriteFile(filepath.Join(directory, "objects", "info", "alternates"), []byte(alternates), 0o600); err != nil {
		return fmt.Errorf("git: borrow the project's objects: %w", err)
	}
	if len(fetch.Seeds) == 0 {
		return nil
	}
	var seeds strings.Builder
	for _, branch := range slices.Sorted(maps.Keys(fetch.Seeds)) {
		fmt.Fprintf(&seeds, "create %s%s %s\n", seedRefs, branch, fetch.Seeds[branch])
	}
	_, err := r.git(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(seeds.String()),
	})
	return err
}

// configurationFile writes key=value entries (section.name or section.subsection.name) as git's
// configuration file.
func configurationFile(entries []string) string {
	var file strings.Builder
	section := ""
	for _, entry := range entries {
		key, value, _ := strings.Cut(entry, "=")
		dot := strings.LastIndex(key, ".")
		header := "[" + key[:dot] + "]"
		if first, sub, found := strings.Cut(key[:dot], "."); found {
			header = fmt.Sprintf("[%s %q]", first, sub)
		}
		if header != section {
			file.WriteString(header + "\n")
			section = header
		}
		fmt.Fprintf(&file, "\t%s = %s\n", key[dot+1:], value)
	}
	return file.String()
}

// fetchIntoScratch fetches the step's branches and runs the validation.
func (r *Repositories) fetchIntoScratch(ctx context.Context, directory string, fetch MirrorFetch) (*MirrorFetched, error) {
	if len(fetch.Branches) > 0 {
		if err := r.fetchBranches(ctx, directory, fetch); err != nil {
			return nil, err
		}
	}
	return r.validate(ctx, directory, fetch)
}

// fetchBranches runs git fetch with one exact refspec per branch on its standard input.
func (r *Repositories) fetchBranches(ctx context.Context, directory string, fetch MirrorFetch) error {
	arguments := []string{
		"fetch", "--quiet", "--atomic", "--no-tags", "--no-write-fetch-head", "--no-recurse-submodules",
		"--negotiation-tip=" + seedRefs + "*",
	}
	if fetch.Refetch {
		arguments = append(arguments, "--refetch")
	}
	var refspecs strings.Builder
	for _, branch := range fetch.Branches {
		fmt.Fprintf(&refspecs, "+%s%s:%s%s\n", headRefs, branch, headRefs, branch)
	}
	_, err := r.git(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: append(arguments, "--stdin", fetch.URL),
		stdin: strings.NewReader(refspecs.String()), ownGroup: true, limits: &fetch.Limits,
	})
	return fetchFailure(ctx, withoutRelayURL(err, fetch.URL))
}

// relayPlaceholder stands for the relay session's URL in git's text: its token dies with the
// session, but the text reaches originError, summaries and wide events (B111).
const relayPlaceholder = "<origin relay>"

// withoutRelayURL removes the relay's URL, token included, from a git process's error text.
func withoutRelayURL(err error, relayURL string) error {
	var exitError *process.ExitError
	if relayURL == "" || !errors.As(err, &exitError) {
		return err
	}
	stripped := *exitError
	stripped.Stderr = strings.ReplaceAll(exitError.Stderr, strings.TrimSuffix(relayURL, "/"), relayPlaceholder)
	return &stripped
}

// fetchFailure classifies a git process of a step that failed.
func fetchFailure(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return &model.FetchBoundedError{Limit: model.LimitBudget, Detail: ctx.Err().Error()}
	}
	var exitError *process.ExitError
	if !errors.As(err, &exitError) {
		return err
	}
	switch {
	case exitError.Signal == syscall.SIGXCPU:
		return &model.FetchBoundedError{Limit: model.LimitCPU, Detail: "git " + exitError.Argument}
	case exitError.Signal == syscall.SIGXFSZ:
		return &model.FetchBoundedError{Limit: model.LimitFile, Detail: "git " + exitError.Argument}
	// git's own words are the only way to tell these; its messages are stable since 2.0.
	case strings.Contains(exitError.Stderr, "couldn't find remote ref"):
		return fmt.Errorf("%w: %s", model.ErrOriginRefGone, model.OriginExcerpt(exitError.Stderr))
	case strings.Contains(exitError.Stderr, "Out of memory") || strings.Contains(exitError.Stderr, "Cannot allocate memory"):
		return &model.FetchBoundedError{Limit: model.LimitMemory, Detail: model.OriginExcerpt(exitError.Stderr)}
	}
	return fmt.Errorf("git %s: exit status %d: %s", exitError.Argument, exitError.Code, model.OriginExcerpt(exitError.Stderr))
}

// validate runs B111's checks in the scratch repository, all of them before anything is imported.
func (r *Repositories) validate(ctx context.Context, directory string, fetch MirrorFetch) (*MirrorFetched, error) {
	pack, err := soleObjectStore(directory)
	if err != nil {
		return nil, err
	}
	heads, err := r.scratchHeads(ctx, directory, fetch.Branches)
	if err != nil {
		return nil, err
	}
	fetched := &MirrorFetched{Directory: directory, Heads: heads, Refetched: fetch.Refetch}
	if pack != "" {
		if err := r.checkPack(ctx, directory, pack, fetch.Limits); err != nil {
			return nil, err
		}
		information, err := os.Stat(pack)
		if err != nil {
			return nil, fmt.Errorf("git: %w", err)
		}
		fetched.Pack, fetched.PackBytes = pack, information.Size()
	}
	if err := r.checkObjects(ctx, directory, fetched, fetch); err != nil {
		return nil, err
	}
	if err := checkQuota(directory, fetch.Limits.ScratchBytes); err != nil {
		return nil, err
	}
	return fetched, nil
}

// soleObjectStore checks that the scratch repository holds no loose object and at most one pack,
// and answers that pack's path.
func soleObjectStore(directory string) (string, error) {
	objects := filepath.Join(directory, "objects")
	entries, err := os.ReadDir(objects)
	if err != nil {
		return "", fmt.Errorf("git: read %s: %w", objects, err)
	}
	for _, entry := range entries {
		if entry.IsDir() && len(entry.Name()) == 2 {
			if inner, _ := os.ReadDir(filepath.Join(objects, entry.Name())); len(inner) > 0 {
				return "", &model.FetchRejectedError{Check: model.RejectionLooseObjects, Detail: "the scratch repository holds a loose object"}
			}
		}
	}
	packs, err := filepath.Glob(filepath.Join(objects, "pack", "*.pack"))
	if err != nil {
		return "", fmt.Errorf("git: list packs: %w", err)
	}
	switch len(packs) {
	case 0:
		return "", nil
	case 1:
		return packs[0], nil
	}
	return "", &model.FetchRejectedError{Check: model.RejectionPacks, Detail: fmt.Sprintf("%d packs", len(packs))}
}

// scratchHeads reads the fetched branches; they must be exactly the ones the step asked for,
// each a valid branch name.
func (r *Repositories) scratchHeads(ctx context.Context, directory string, branches []string) (map[string]string, error) {
	output, err := r.git(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: []string{"for-each-ref", "--format=%(objectname) %(refname)", headRefs},
	})
	if err != nil {
		return nil, err
	}
	heads := map[string]string{}
	for line := range strings.Lines(string(output)) {
		id, name, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		branch := strings.TrimPrefix(name, headRefs)
		if !model.ValidBranchName(branch) {
			return nil, &model.FetchRejectedError{Check: model.RejectionNames, Detail: fmt.Sprintf("branch %q", model.OriginExcerpt(branch))}
		}
		heads[branch] = id
	}
	asked := slices.Sorted(slices.Values(branches))
	if got := slices.Sorted(maps.Keys(heads)); !slices.Equal(got, asked) {
		return nil, &model.FetchRejectedError{Check: model.RejectionNames, Detail: fmt.Sprintf("fetched %d branches, asked for %d", len(got), len(asked))}
	}
	return heads, nil
}

// checkPack is the server's own index-pack --strict over the pack, whatever git's fetch did.
func (r *Repositories) checkPack(ctx context.Context, directory, pack string, limits model.FetchLimits) error {
	index := filepath.Join(directory, "check.idx")
	defer func() { _ = os.Remove(index) }() // only a check's output
	_, err := r.git(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: []string{"index-pack", "--strict", "--threads=1", "-o", index, pack},
		ownGroup: true, limits: &limits,
	})
	if err := fetchFailure(ctx, err); err != nil {
		var bounded *model.FetchBoundedError
		if errors.As(err, &bounded) {
			return err
		}
		return &model.FetchRejectedError{Check: model.RejectionIndex, Detail: err.Error()}
	}
	return nil
}

// checkObjects: every object the new heads need is in the pack or reachable from the seeds, and
// every object of the pack is needed by a new head or reachable from the seeds (a thin pack's
// base, or what a negotiation that ended early sent again). So no head is accepted on objects only
// the borrowed store holds, and nothing no head needs is imported (B111).
func (r *Repositories) checkObjects(ctx context.Context, directory string, fetched *MirrorFetched, fetch MirrorFetch) error {
	inPack, err := r.packObjects(ctx, directory, fetched.Pack)
	if err != nil {
		return err
	}
	missing := objectSet{}
	walk := revisionsInput(slices.Collect(maps.Values(fetched.Heads)), slices.Collect(maps.Values(fetch.Seeds)))
	if err := r.walkObjects(ctx, directory, walk, fetch.Limits, func(id objectID) {
		if _, found := inPack[id]; found {
			delete(inPack, id) // what is left at the end is in the pack and needed by no head
			return
		}
		missing[id] = struct{}{}
	}); err != nil {
		return err
	}
	if len(missing) == 0 && len(inPack) == 0 {
		return nil
	}
	if len(fetch.Seeds) > 0 {
		seeds := revisionsInput(slices.Collect(maps.Values(fetch.Seeds)), nil)
		if err := r.walkObjects(ctx, directory, seeds, fetch.Limits, func(id objectID) {
			delete(missing, id)
			delete(inPack, id)
		}); err != nil {
			return err
		}
	}
	switch {
	case len(missing) > 0:
		return &model.FetchRejectedError{
			Check: model.RejectionMissing, WithoutPack: fetched.Pack == "",
			Detail: fmt.Sprintf("%d objects the heads need came neither from the origin nor from the mirror", len(missing)),
		}
	case len(inPack) > 0:
		return &model.FetchRejectedError{Check: model.RejectionExtra, Detail: fmt.Sprintf("%d objects of the pack no head needs", len(inPack))}
	}
	return nil
}

type objectSet = map[objectID]struct{}

// firstID parses the object id a line of git's output begins with.
func firstID(line []byte) (objectID, error) {
	field, _, _ := bytes.Cut(line, []byte(" "))
	return parseID(string(field))
}

// revisionsInput is rev-list's standard input: the wanted commits, then the excluded ones.
func revisionsInput(wanted, excluded []string) string {
	var input strings.Builder
	for _, id := range wanted {
		input.WriteString(id + "\n")
	}
	for _, id := range excluded {
		input.WriteString("^" + id + "\n")
	}
	return input.String()
}

// packObjects reads the ids of the pack's index; no pack holds none.
func (r *Repositories) packObjects(ctx context.Context, directory, pack string) (objectSet, error) {
	objects := objectSet{}
	if pack == "" {
		return objects, nil
	}
	index, err := os.Open(strings.TrimSuffix(pack, ".pack") + ".idx")
	if err != nil {
		return nil, fmt.Errorf("git: open the pack's index: %w", err)
	}
	defer func() { _ = index.Close() }() // read only
	lines := &lineWriter{line: func(line []byte) error {
		fields := bytes.Fields(line) // offset, id, crc
		if len(fields) < 2 {
			return fmt.Errorf("git: show-index line %q", line)
		}
		id, err := parseID(string(fields[1]))
		if err != nil {
			return fmt.Errorf("git: show-index: %w", err)
		}
		objects[id] = struct{}{}
		return nil
	}}
	if _, err := r.git(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: []string{"show-index"}, stdin: index, stdout: lines,
	}); err != nil {
		return nil, err
	}
	return objects, lines.close()
}

// walkObjects runs rev-list --objects on input and hands every object's id to visit.
func (r *Repositories) walkObjects(ctx context.Context, directory, input string, limits model.FetchLimits, visit func(objectID)) error {
	if input == "" {
		return nil
	}
	lines := &lineWriter{line: func(line []byte) error {
		id, err := firstID(line)
		if err != nil {
			return fmt.Errorf("git: rev-list: %w", err)
		}
		visit(id)
		return nil
	}}
	_, err := r.git(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: []string{"rev-list", "--objects", "--stdin"},
		stdin: strings.NewReader(input), stdout: lines, ownGroup: true, limits: &limits,
	})
	if err := fetchFailure(ctx, err); err != nil {
		return err
	}
	return lines.close()
}

// lineWriter hands every complete line written to it to line; the first error stops it.
type lineWriter struct {
	line    func([]byte) error
	pending []byte
	err     error
}

func (w *lineWriter) Write(data []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	w.pending = append(w.pending, data...)
	for {
		end := bytes.IndexByte(w.pending, '\n')
		if end < 0 {
			break
		}
		if w.err = w.line(w.pending[:end]); w.err != nil {
			return 0, w.err
		}
		w.pending = w.pending[end+1:]
	}
	if len(w.pending) > 1<<16 {
		w.err = errors.New("git: a line of more than 64 KiB")
		return 0, w.err
	}
	return len(data), nil
}

// close handles a last line without its newline and answers the first error.
func (w *lineWriter) close() error {
	if w.err == nil && len(w.pending) > 0 {
		w.err = w.line(w.pending)
	}
	return w.err
}

// checkQuota sums the scratch directory's size.
func checkQuota(directory string, quota int64) error {
	var total int64
	err := filepath.WalkDir(directory, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		information, err := entry.Info()
		if err != nil {
			return err
		}
		total += information.Size()
		return nil
	})
	if err != nil {
		return fmt.Errorf("git: size of %s: %w", directory, err)
	}
	if total > quota {
		return &model.FetchBoundedError{Limit: model.LimitQuota, Detail: fmt.Sprintf("the scratch repository holds %d bytes, the quota is %d", total, quota)}
	}
	return nil
}
