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
// with the reason otherwise, a failure of the git call or of limit-exec included.
func (r *Repositories) CheckMirrorPrerequisite(ctx context.Context) error {
	// Through limit-exec with the smallest fetch's limits, when the server has it: the start proves
	// the path of every fetch, the subcommand and the image's sh with its `ulimit -v` included.
	limits := model.NewFetchLimits(1)
	output, err := r.git(ctx, "", gitCall{arguments: []string{"version", "--build-options"}, limits: &limits})
	if err != nil {
		return fmt.Errorf("%w: %w", model.ErrMirrorUnavailable, err)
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

// RemoveScratch removes a step's scratch repository the way B75's housekeeping removes: through
// a handle of the data directory (os.Root, which follows no link out of it), first moved into its
// trash under a removable name, then removed there; what a failed removal leaves in the trash,
// housekeeping removes.
func (r *Repositories) RemoveScratch(directory string) error {
	if filepath.Dir(directory) != r.staging {
		return fmt.Errorf("git: %s is no scratch repository", directory)
	}
	return r.trash(filepath.Join(stagingDirectory, filepath.Base(directory)))
}

// CleanStaging removes every scratch repository, the leftovers of a former server (B111).
func (r *Repositories) CleanStaging() error {
	if err := r.RecoverCopies(); err != nil {
		return err
	}
	if _, err := os.Lstat(r.staging); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return r.trash(stagingDirectory)
}

// trashDirectory is B75's trash below the data directory; an entry named by a UUID is removable.
const trashDirectory = "trash"

// trash moves a path of the data directory into the trash and removes it there.
func (r *Repositories) trash(path string) error {
	data, err := os.OpenRoot(r.dataDirectory)
	if err != nil {
		return fmt.Errorf("git: open the data directory: %w", err)
	}
	defer func() { _ = data.Close() }() // a directory handle
	if err := data.MkdirAll(trashDirectory, 0o750); err != nil {
		return fmt.Errorf("git: create the trash: %w", err)
	}
	trashed := filepath.Join(trashDirectory, uuid.NewString())
	if err := data.Rename(path, trashed); err != nil {
		return fmt.Errorf("git: move %s into the trash: %w", path, err)
	}
	if err := data.RemoveAll(trashed); err != nil {
		return fmt.Errorf("git: remove %s: %w", trashed, err)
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
	}, limits: &fetch.Limits}); err != nil {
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
		limits: &fetch.Limits,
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
	arguments := []string{"fetch", "--quiet", "--atomic", "--no-tags", "--no-write-fetch-head", "--no-recurse-submodules"}
	if len(fetch.Seeds) > 0 { // without seeds git would only warn that the tip matches no ref
		arguments = append(arguments, "--negotiation-tip="+seedRefs+"*")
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
	return stepProcess{subcommand: "fetch", directory: directory, limits: fetch.Limits}.failure(ctx, withoutRelayURL(err, fetch.URL))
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

// stepProcess is a git process of a step, for the classification of its failure.
type stepProcess struct {
	subcommand string
	directory  string
	limits     model.FetchLimits
}

// failure classifies a git process of a step that failed: the budget's own deadline and the
// limits as a *model.FetchBoundedError, a cancel (a pause, a shutdown) as itself, a name gone
// since the listing as model.ErrOriginRefGone. The limits are read from limit-exec's report first
// (its exit status names a limit that ended any process of the fetch, B111), then from git's own
// words: a child git reaped itself after a limit ended it is "died of signal N", a file a limit cut
// is left at the limit's size. Only git's own lines count, never the origin's (`remote:`).
func (p stepProcess) failure(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return &model.FetchBoundedError{Limit: model.LimitBudget, Detail: "git " + p.subcommand}
	case ctx.Err() != nil:
		return fmt.Errorf("git %s: %w", p.subcommand, ctx.Err())
	}
	var exitError *process.ExitError
	if !errors.As(err, &exitError) {
		return fmt.Errorf("git %s: %w", p.subcommand, err)
	}
	said := func(phrase string) bool { return gitSays(exitError.Stderr, phrase) }
	switch {
	case exitError.Code == process.ExitCPULimit || said(diedOfSignal(syscall.SIGXCPU)):
		return &model.FetchBoundedError{Limit: model.LimitCPU, Detail: fmt.Sprintf("a process of git %s passed %s of CPU", p.subcommand, p.limits.CPU)}
	case exitError.Code == process.ExitFileLimit || said(diedOfSignal(syscall.SIGXFSZ)) || p.wroteFileAtLimit():
		return &model.FetchBoundedError{Limit: model.LimitFile, Detail: fmt.Sprintf("git %s wrote a file of %d bytes", p.subcommand, p.limits.PackBytes)}
	// git's own words are the only way to tell these; its messages are stable since 2.0.
	case said("couldn't find remote ref"):
		return fmt.Errorf("%w: %s", model.ErrOriginRefGone, model.OriginExcerpt(exitError.Stderr))
	case said("Out of memory") || said("Cannot allocate memory"):
		return &model.FetchBoundedError{Limit: model.LimitMemory, Detail: model.OriginExcerpt(exitError.Stderr)}
	}
	return fmt.Errorf("git %s: exit status %d: %s", p.subcommand, exitError.Code, model.OriginExcerpt(exitError.Stderr))
}

// diedOfSignal is what git's run-command says of a child a signal ended.
func diedOfSignal(signal syscall.Signal) string {
	return fmt.Sprintf("died of signal %d", int(signal))
}

// gitSays answers whether one of git's own lines of text holds the phrase: the lines the origin
// sends through the sideband begin with "remote:", its error packets come out as "fatal: remote
// error: <the origin's text>", and neither says anything of this server's processes.
func gitSays(text, phrase string) bool {
	for line := range strings.Lines(text) {
		trimmed := strings.TrimLeft(line, " \r")
		if !strings.HasPrefix(trimmed, "remote:") && !strings.Contains(line, "remote error:") && strings.Contains(line, phrase) {
			return true
		}
	}
	return false
}

// wroteFileAtLimit says whether a file of the scratch repository reached the file limit: a child
// the limit ended (index-pack's pack under git fetch) leaves that file behind.
func (p stepProcess) wroteFileAtLimit() bool {
	if p.limits.PackBytes <= 0 || p.directory == "" {
		return false
	}
	reached := false
	_ = filepath.WalkDir(p.directory, func(_ string, entry fs.DirEntry, walkErr error) error {
		if walkErr == nil && !reached && !entry.IsDir() {
			if information, err := entry.Info(); err == nil && information.Size() >= p.limits.PackBytes {
				reached = true
			}
		}
		return nil // a part the walk cannot read tells nothing either way
	})
	return reached
}

// validate runs B111's checks in the scratch repository, all of them before anything is imported.
func (r *Repositories) validate(ctx context.Context, directory string, fetch MirrorFetch) (*MirrorFetched, error) {
	pack, err := soleObjectStore(directory)
	if err != nil {
		return nil, err
	}
	heads, err := r.scratchHeads(ctx, directory, fetch)
	if err != nil {
		return nil, err
	}
	fetched := &MirrorFetched{Directory: directory, Heads: heads, Refetched: fetch.Refetch}
	if pack != "" {
		if err := checkObjectCount(pack, fetch.Limits); err != nil {
			return nil, err
		}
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

// checkObjectCount bounds the pack's objects by its index's fan-out before any of them is read:
// the server's own check holds a bit per object, and a pack of many tiny objects must not make the
// leader hold more (B111).
func checkObjectCount(pack string, limits model.FetchLimits) error {
	count, err := indexObjectCount(indexOf(pack))
	if err != nil {
		return &model.FetchRejectedError{Check: model.RejectionIndex, Detail: err.Error()}
	}
	if int64(count) > limits.PackObjects {
		return &model.FetchBoundedError{Limit: model.LimitObjects, Detail: fmt.Sprintf("the pack holds %d objects, the bound is %d", count, limits.PackObjects)}
	}
	return nil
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
func (r *Repositories) scratchHeads(ctx context.Context, directory string, fetch MirrorFetch) (map[string]string, error) {
	branches := fetch.Branches
	heads := map[string]string{}
	err := r.lines(ctx, directory, gitCall{
		configuration: scratchConfiguration, arguments: []string{"for-each-ref", "--format=%(objectname) %(refname)", headRefs},
		limits: &fetch.Limits,
	}, func(line []byte) error {
		id, name, _ := strings.Cut(string(line), " ")
		branch := strings.TrimPrefix(name, headRefs)
		if !model.ValidBranchName(branch) {
			return &model.FetchRejectedError{Check: model.RejectionNames, Detail: fmt.Sprintf("branch %q", model.OriginExcerpt(branch))}
		}
		heads[branch] = id
		return nil
	})
	if err != nil {
		return nil, err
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
		configuration: append(slices.Clone(scratchConfiguration), "pack.writeReverseIndex=false"),
		arguments:     []string{"index-pack", "--strict", "--threads=1", "-o", index, pack},
		ownGroup:      true, limits: &limits,
	})
	if err := (stepProcess{subcommand: "index-pack", directory: directory, limits: limits}).failure(ctx, err); err != nil {
		var bounded *model.FetchBoundedError
		if errors.As(err, &bounded) || ctx.Err() != nil {
			return err
		}
		return &model.FetchRejectedError{Check: model.RejectionIndex, Detail: err.Error()}
	}
	return nil
}

// checkObjects: every object the new heads need is in the pack or reachable from the seeds, and
// every object of the pack is needed by a new head or reachable from the seeds (a thin pack's
// base, or what a negotiation that ended early sent again). So no head is accepted on objects only
// the borrowed store holds, and nothing no head needs is imported (B111). The pack's objects are
// looked up in its mapped index and marked in a bit set; only the needed objects missing from the
// pack are held, at most as many as a pack may carry.
func (r *Repositories) checkObjects(ctx context.Context, directory string, fetched *MirrorFetched, fetch MirrorFetch) error {
	var index *packIndex
	if fetched.Pack != "" {
		opened, err := openPackIndex(indexOf(fetched.Pack))
		if err != nil {
			return err
		}
		defer opened.close()
		index = opened
	}
	missing := &missingObjects{maximum: int(fetch.Limits.PackObjects)}
	walk := revisionsInput(slices.Collect(maps.Values(fetched.Heads)), slices.Collect(maps.Values(fetch.Seeds)))
	if err := r.walkObjects(ctx, directory, walk, fetch.Limits, func(id objectID) {
		if position, found := index.lookup(id); found {
			index.mark(position)
			return
		}
		missing.add(id)
	}); err != nil {
		return err
	}
	if missing.overflowed || missing.count() == 0 && index.unmarked() == 0 {
		return missing.verdict(fetched)
	}
	missing.sort()
	if len(fetch.Seeds) > 0 {
		seeds := revisionsInput(slices.Collect(maps.Values(fetch.Seeds)), nil)
		if err := r.walkObjects(ctx, directory, seeds, fetch.Limits, func(id objectID) {
			missing.found(id)
			if position, found := index.lookup(id); found {
				index.mark(position)
			}
		}); err != nil {
			return err
		}
	}
	if err := missing.verdict(fetched); err != nil {
		return err
	}
	if extra := index.unmarked(); extra > 0 {
		return &model.FetchRejectedError{Check: model.RejectionExtra, Detail: fmt.Sprintf("%d objects of the pack no head needs", extra)}
	}
	return nil
}

// indexOf is a pack's index.
func indexOf(pack string) string {
	return strings.TrimSuffix(pack, ".pack") + ".idx"
}

// missingObjects are the needed objects a pack lacks: sorted ids, and which of them the seeds'
// walk found. More than maximum is a pack the validation rejects without holding them.
type missingObjects struct {
	maximum    int
	ids        [][indexNameLength]byte
	met        []bool
	overflowed bool
}

func (m *missingObjects) add(id objectID) {
	if len(m.ids) >= m.maximum {
		m.overflowed = true
		return
	}
	m.ids = append(m.ids, [indexNameLength]byte(id.bytes[:indexNameLength]))
}

func (m *missingObjects) sort() {
	slices.SortFunc(m.ids, func(left, right [indexNameLength]byte) int { return bytes.Compare(left[:], right[:]) })
	m.ids = slices.Compact(m.ids)
	m.met = make([]bool, len(m.ids))
}

// found marks a missing object the seeds reach.
func (m *missingObjects) found(id objectID) {
	position, found := slices.BinarySearchFunc(m.ids, id.bytes[:indexNameLength], func(entry [indexNameLength]byte, wanted []byte) int {
		return bytes.Compare(entry[:], wanted)
	})
	if found {
		m.met[position] = true
	}
}

func (m *missingObjects) count() int {
	unmet := 0
	for position := range m.ids {
		if m.met == nil || !m.met[position] {
			unmet++
		}
	}
	return unmet
}

// verdict rejects a step with needed objects that came neither from the origin nor from the mirror.
func (m *missingObjects) verdict(fetched *MirrorFetched) error {
	if !m.overflowed && m.count() == 0 {
		return nil
	}
	if m.overflowed && fetched.Pack != "" {
		// A bound passed, not a proof that the objects came from nowhere: the seeds' walk that
		// might find them in the mirror was not run, so the status tells the admin to raise P.
		return &model.FetchBoundedError{Limit: model.LimitObjects, Detail: fmt.Sprintf("more than %d objects the heads need are not in the pack", m.maximum)}
	}
	detail := fmt.Sprintf("%d objects the heads need came neither from the origin nor from the mirror", m.count())
	if m.overflowed {
		detail = fmt.Sprintf("more than %d objects the heads need are not in the scratch repository", m.maximum)
	}
	// Without a pack, git's quick check found every object in the alternates; the step fetches
	// once more with --refetch (B111).
	return &model.FetchRejectedError{Check: model.RejectionMissing, WithoutPack: fetched.Pack == "", Detail: detail}
}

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
	if err := (stepProcess{subcommand: "rev-list", limits: limits}).failure(ctx, err); err != nil { // writes no file
		return err
	}
	return lines.close()
}

// lines runs git and hands every line of its output to visit as git prints it: a listing grows
// with the repository, past what is captured of an output.
func (r *Repositories) lines(ctx context.Context, directory string, call gitCall, visit func(line []byte) error) error {
	writer := &lineWriter{line: visit}
	call.stdout = writer
	if _, err := r.git(ctx, directory, call); err != nil {
		return errors.Join(writer.err, err)
	}
	return writer.close()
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
