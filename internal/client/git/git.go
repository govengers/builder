// Package git is builder's client of git (ARC-005): the bare repository of every project that
// the git remote serves through git's own receive-pack (design B10, B64, B65, B68), and the
// workspace of a run, checked out from it (B69).
//
// Every git process runs with an empty configuration: no system or global file, no variable of
// the server's own environment that git reads. What a process needs is passed with -c on its
// command line, so a repository's own config file is never trusted with a rule.
//
// receive-pack runs as `git receive-pack --stateless-rpc` rather than behind `git http-backend`:
// the server answers exactly the two routes of B64 itself, no CGI environment maps a URL to a
// service, and no configuration reaches upload-pack through them. upload-pack runs for the agents'
// two routes alone (uploadpack.go, B134), listing no ref.
package git

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha1" //nolint:gosec // G505: git's object format, not a protection
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// preReceiveHook is the hook every push passes (B65).
//
//go:embed pre-receive
var preReceiveHook []byte

// The namespaces of a project's refs. A push creates refs/runs/<run id>; once accepted, the
// commit moves to the hidden refs/accepted/<run id> and becomes one of the advertised base refs
// refs/bases/<run id> (B68). receive-pack refuses to update a hidden ref, so refs/runs cannot be
// hidden itself: it only ever holds a push that was not accepted yet. A base that leaves the
// newest moves to the hidden refs/retired/<unix seconds>/<run id> (B68, B75): a push that leans
// on it may still be landing. A run with ref holds its commit with the hidden refs/pins/<run id>
// (B69, B75).
const (
	runRefs      = "refs/runs/"
	acceptedRefs = "refs/accepted/"
	baseRefs     = "refs/bases/"
	retiredRefs  = "refs/retired/"
	pinRefs      = "refs/pins/"
)

// defaultMaximumBaseRefs bounds the advertised base refs (B68).
const defaultMaximumBaseRefs = 50

// Options configures the Repositories. Runner, Program and DataDirectory are required;
// MaximumPackBytes bounds a pushed pack (receive.maxInputSize, B65). The bounds of a tree are the
// run service's (B71, B92): this package counts, it does not judge.
type Options struct {
	Runner           process.Runner
	Program          string
	DataDirectory    string
	MaximumPackBytes int64
	// MaximumBaseRefs bounds the advertised base refs, 50 when zero (B68); a test retires bases
	// sooner with fewer.
	MaximumBaseRefs int
	// LimitExecutable is the server's own binary, whose `limit-exec` sets the limits of a fetch's
	// git processes (B111). Empty runs them without limits: the tests on hosts other than Linux.
	LimitExecutable string
	// HoldMetrics measure the holds of the repositories' objects (B117); nil for none.
	HoldMetrics *HoldMetrics
	// UploadHoldWait bounds UploadPack's wait for its hold, uploadHoldWait when zero; a test waits
	// less.
	UploadHoldWait time.Duration
	// KeepPacks is a server whose pushes standbys replay (B167). Git's writes reach the disk
	// before it answers, refs and loose objects too, which git's default does not: a ref found
	// after a power cut must be a true one.
	KeepPacks bool
}

// Repositories are the projects' bare repositories under <data>/git and the hook directory
// <data>/hooks the server owns.
type Repositories struct {
	runner           process.Runner
	program          string
	repositories     string
	hooks            string
	maximumPackBytes int64
	maximumBases     int
	staging          string
	keepPacks        bool
	limitExecutable  string
	dataDirectory    string
	home             string
	// bases serialises the moves of accepted pushes per project, so two pushes never prune the
	// base refs at once.
	bases sync.Map // uuid.UUID -> chan struct{}, the project's lock
	// cutting is held by the one cut that runs (B141).
	cutting chan struct{}
	// cutWaits counts the cuts that wait for a collection's window, without the place.
	cutWaits atomic.Int32
	// publisher, when set, is told of every change (Publish).
	publisher Publisher
	// stopped is a test's seam: true ends a swap after that step, as a stop of the process would.
	stopped func(step int) bool
	// unsynced is told a directory of a swap that could not be synced (OnSyncFailure).
	unsynced func(path string, err error)
	// sync syncs one path of a copy: syncPath, which a test wraps.
	sync func(path string) error
	// checks are what this process knows of its repositories (check.go).
	checking sync.Mutex
	checks   map[uuid.UUID]check
	// windows are the ends of the collection windows this server runs, by project (B117).
	windows sync.Map // uuid.UUID -> time.Time
	// uploadWait is UploadPack's bound of its hold's wait; checkWait bounds each command of the
	// checks before a collection window, recoveryWait a failed ref write's wait for the refs lock.
	// A test shortens them.
	uploadWait, checkWait, recoveryWait time.Duration
	holdMetrics                         *HoldMetrics
}

// New checks the options; Prepare creates the directories.
func New(options *Options) (*Repositories, error) {
	if options == nil || options.Runner == nil || options.Program == "" || !filepath.IsAbs(options.DataDirectory) || options.MaximumPackBytes < 1 {
		return nil, errors.New("git: Options needs the Runner, the Program, an absolute DataDirectory and a positive MaximumPackBytes")
	}
	return &Repositories{
		runner: options.Runner, program: options.Program, maximumPackBytes: options.MaximumPackBytes,
		maximumBases: cmp.Or(options.MaximumBaseRefs, defaultMaximumBaseRefs), holdMetrics: options.HoldMetrics,
		repositories: filepath.Join(options.DataDirectory, "git"), hooks: filepath.Join(options.DataDirectory, "hooks"),
		staging: filepath.Join(options.DataDirectory, stagingDirectory), limitExecutable: options.LimitExecutable, keepPacks: options.KeepPacks,
		dataDirectory: options.DataDirectory, home: filepath.Join(options.DataDirectory, homeDirectory), uploadWait: cmp.Or(options.UploadHoldWait, uploadHoldWait),
		checkWait: checkTimeout, recoveryWait: recoveryWait, cutting: make(chan struct{}, 1), sync: syncPath, checks: map[uuid.UUID]check{},
	}, nil
}

// Prepare creates the directory of the repositories and writes the hook directory, replacing a
// hook of an older server.
func (r *Repositories) Prepare() error {
	if err := os.MkdirAll(r.repositories, 0o750); err != nil {
		return fmt.Errorf("git: create %s: %w", r.repositories, err)
	}
	if err := os.MkdirAll(r.hooks, 0o750); err != nil {
		return fmt.Errorf("git: create %s: %w", r.hooks, err)
	}
	if err := os.MkdirAll(r.home, 0o750); err != nil {
		return fmt.Errorf("git: create %s: %w", r.home, err)
	}
	hook := filepath.Join(r.hooks, "pre-receive")
	staged := hook + ".new"
	if err := os.WriteFile(staged, preReceiveHook, 0o750); err != nil { //nolint:gosec // G306: git executes the hook
		return fmt.Errorf("git: write the pre-receive hook: %w", err)
	}
	if err := os.Rename(staged, hook); err != nil {
		return fmt.Errorf("git: install the pre-receive hook: %w", err)
	}
	// A copy a stop caught in the middle of its swap, before anything serves (B166).
	return r.RecoverCopies()
}

// Path is the bare repository of a project; paths carry the project's id, never its name (B60).
func (r *Repositories) Path(project uuid.UUID) string {
	return filepath.Join(r.repositories, project.String()+".git")
}

// Ensure creates the project's bare repository unless it exists whole, with the files of its
// object collection (B117), which a reader through a read-only mount cannot create; creating it
// twice is harmless. One process at a time makes a project's repository (makingLock). A new one is
// built beside its path and renamed into it, so none is ever half made there; one that an earlier
// server left half made, by a killed git init, is completed where it is (heal).
//
// Whoever takes more than one of a repository's locks takes them in this order: the collection's
// gate, the collection's lock, makingLock, the refs lock. Ensure takes the last two. Every git
// init inherits the locks it runs under, so one that outlives its server keeps them.
func (r *Repositories) Ensure(ctx context.Context, project uuid.UUID) error {
	return r.ensure(ctx, project, 0)
}

// ensure is Ensure which, with a bound, waits no longer than that for the lock of the making and
// the refs lock together, and answers ErrRefsBusy for a repository still held then; zero waits for
// the first as long as ctx lives and for the second recoveryWait.
func (r *Repositories) ensure(ctx context.Context, project uuid.UUID, bound time.Duration) error {
	path := r.Path(project)
	if whole(path) {
		return nil
	}
	if err := os.MkdirAll(r.repositories, 0o750); err != nil {
		return fmt.Errorf("git: create %s: %w", r.repositories, err)
	}
	making, err := openLockFile(path + makingLock)
	if err != nil {
		return err
	}
	// Closed, never unlocked, as the refs lock of a ref writer (gitSharingRefs).
	defer func() { _ = making.Close() }()
	waiting, refsWait := ctx, func() time.Duration { return r.recoveryWait }
	if bound > 0 {
		deadline := time.Now().Add(bound)
		bounded, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		waiting, refsWait = bounded, func() time.Duration { return max(time.Until(deadline), 0) }
	}
	if err := waitForLock(waiting, making, syscall.LOCK_EX); err != nil {
		if errors.Is(err, errLockHeld) && ctx.Err() == nil {
			err = ErrRefsBusy
		}
		return fmt.Errorf("git: wait to make %s: %w", path, err)
	}
	// A copy's swap that did not finish may have left the place empty (B166): its former
	// repository comes back, never an empty one in its stead.
	if err := r.recoverCopy(project); err != nil {
		return err
	}
	if whole(path) {
		return nil
	}
	defer r.unchecked(project) // healed or made: another repository than any that was checked
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		return r.heal(ctx, path, making, refsWait())
	}
	return r.create(ctx, path, making)
}

// Beside a project's repository <id>.git: the lock of the one process that makes it, and where a
// new one is built. Neither name ends in .git, so Projects takes neither for a repository.
const (
	makingLock       = ".making"
	stagedRepository = ".new"
)

// whole says whether the repository has what is written last: the lock of its collection, and
// objects/pack, which nothing removes and which a killed git init had not made yet when an earlier
// server took its HEAD for a whole repository.
func whole(repository string) bool {
	for _, name := range []string{collectionLock, filepath.Join("objects", "pack")} {
		if _, err := os.Stat(filepath.Join(repository, name)); err != nil { //nolint:gosec // G703: a repository path of builder's own
			return false
		}
	}
	return true
}

// create builds a new repository beside path and renames it there, durably (B86). The removal of
// stale locks (RemoveStaleRefLocks) works on repositories at their paths only, so it meets no
// lock of this init.
func (r *Repositories) create(ctx context.Context, path string, making *os.File) error {
	staged := path + stagedRepository
	if err := os.RemoveAll(staged); err != nil { // what a former attempt left
		return fmt.Errorf("git: remove %s: %w", staged, err)
	}
	if err := r.initialize(ctx, staged, making); err != nil {
		return err
	}
	if err := os.Rename(staged, path); err != nil {
		return fmt.Errorf("git: publish %s: %w", path, err)
	}
	if err := datadir.SyncDirectory(r.repositories); err != nil {
		return fmt.Errorf("git: sync %s: %w", r.repositories, err)
	}
	return nil
}

// heal completes a half-made repository at its path. Its init holds config.lock and HEAD.lock
// there, which the removal of stale locks takes for leftovers, so it runs under what that removal
// respects: the refs lock held exclusive. Under it, a HEAD.lock or config.lock that is there is a
// killed init's, which nothing else would remove.
func (r *Repositories) heal(ctx context.Context, path string, making *os.File, within time.Duration) error {
	exclusive, err := lockRefs(ctx, path, syscall.LOCK_EX, within)
	if err != nil {
		return err
	}
	defer func() { _ = exclusive.Close() }() // never unlocked: an init that outlives the call keeps it
	removed, err := removeInitLocks(path)
	if removed.Files > 0 {
		recordRefLockRecovery(ctx, path, removed, err)
	}
	if err != nil {
		return err
	}
	return r.initialize(ctx, path, making, exclusive)
}

// removeInitLocks removes the locks a killed git init leaves; its caller holds the refs lock
// exclusive.
func removeInitLocks(repository string) (StaleRefLocks, error) {
	var removed StaleRefLocks
	now := time.Now()
	for _, name := range []string{"HEAD.lock", configLock} {
		path := filepath.Join(repository, name)
		information, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err == nil {
			err = os.Remove(path)
		}
		if err != nil {
			return removed, fmt.Errorf("git: remove a killed init's %s: %w", name, err)
		}
		removed.Files++
		removed.Oldest = max(removed.Oldest, now.Sub(information.ModTime()))
	}
	return removed, nil
}

// initialize makes the directory a whole bare repository, durably (B86): git init, under the
// locks it inherits, creates what is missing and keeps the refs, objects and configuration that
// are there; then come the files of the object collection.
func (r *Repositories) initialize(ctx context.Context, directory string, locks ...*os.File) error {
	if _, err := r.git(ctx, "", gitCall{
		arguments: []string{"init", "--quiet", "--bare", "--template=", directory}, extraFiles: locks, interrupt: true,
	}); err != nil {
		return err
	}
	for _, name := range []string{collectionGate, collectionLock} {
		file, err := openLockFile(filepath.Join(directory, name))
		if err != nil {
			return err
		}
		_ = file.Close() // created; nothing written
	}
	// The entries of a new repository; a file is synced the same way a directory is.
	for _, name := range []string{"HEAD", "config", collectionGate, collectionLock, "objects", "refs", "."} {
		if err := datadir.SyncDirectory(filepath.Join(directory, name)); err != nil {
			return fmt.Errorf("git: sync %s of %s: %w", name, directory, err)
		}
	}
	return nil
}

// serviceAdvertisement starts the answer of the discovery request (gitprotocol-http, "Smart
// Clients"): a pkt-line naming the service, then a flush.
const serviceAdvertisement = "001f# service=git-receive-pack\n0000"

// Advertise writes the answer of `GET info/refs?service=git-receive-pack`: the refs a push sees,
// refs/accepted hidden, and receive-pack's capabilities. No run's ref is among them, the pushing
// run's own neither: a client that saw its ref would hear "up to date" and send no push, which
// ends as a success whatever became of the run (B66, B167). receive-pack itself does not hide them.
func (r *Repositories) Advertise(ctx context.Context, project uuid.UUID, output io.Writer) error {
	return r.advertise(ctx, project, append(r.receiveConfiguration(), "receive.hideRefs="+runRefs), output)
}

func (r *Repositories) advertise(ctx context.Context, project uuid.UUID, configuration []string, output io.Writer) error {
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	if _, err := io.WriteString(output, serviceAdvertisement); err != nil {
		return fmt.Errorf("git: write the advertisement: %w", err)
	}
	_, err := r.git(ctx, "", gitCall{
		configuration: configuration, arguments: []string{"receive-pack", "--stateless-rpc", "--advertise-refs", r.Path(project)}, stdout: output,
	})
	return err
}

// Receive runs receive-pack on a push to the run's ref: input is the request body, output gets
// the report. The hook refuses everything but the creation of the run's ref; a refused push
// still ends without an error here, with the refusal in the report.
func (r *Repositories) Receive(ctx context.Context, project, run uuid.UUID, input io.Reader, output io.Writer) error {
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldPush)
	if err != nil {
		return err
	}
	defer release()
	// A server that died while it took this run's push left the ref's lock: it goes before the
	// push, so the client's push to the next server passes at once.
	r.recoverPush(ctx, project, run)
	_, err = r.git(ctx, "", gitCall{
		refs: r.Path(project), configuration: r.receiveConfiguration(), arguments: []string{"receive-pack", "--stateless-rpc", r.Path(project)},
		environment: []string{"BUILDER_PUSH_REF=" + runRefs + run.String()}, stdin: input, stdout: output,
	})
	// The push's answer is written, and the client may have gone with it, ending the request's
	// context: the recovery runs on its own, bounded by recoveryWait. One that fails is on the
	// event only (recoverRefLocks), and the next push or pass tries again.
	r.recoverPush(context.WithoutCancel(ctx), project, run)
	return err
}

// recoverPush heals the repository for a push whose ref a stale lock keeps out (B75). When the
// run's ref is not there and its lock is, the stale ref locks are removed under the refs lock held
// exclusive (recoverRefLocks). Before receive-pack that lets this push pass; after it, for a lock
// left meanwhile, the client's next one: receive-pack reports a locked ref in its answer and exits
// 0, and its input cannot be read again, so the push is not run again.
func (r *Repositories) recoverPush(ctx context.Context, project, run uuid.UUID) {
	path := r.Path(project)
	ref := filepath.Join(path, filepath.FromSlash(runRefs+run.String()))
	if _, err := os.Lstat(ref); err == nil {
		return
	}
	if _, err := os.Lstat(ref + ".lock"); err != nil {
		return
	}
	_ = r.recoverRefLocks(ctx, path) // on the event
}

// receiveConfiguration is what receive-pack runs with (B65, B68).
func (r *Repositories) receiveConfiguration() []string {
	return []string{
		"core.hooksPath=" + r.hooks,
		"receive.hideRefs=" + acceptedRefs,
		"receive.hideRefs=" + retiredRefs,
		"receive.hideRefs=" + pinRefs,
		"receive.maxInputSize=" + strconv.FormatInt(r.maximumPackBytes, 10),
		"receive.denyDeletes=true",
		// Malformed objects are refused before the hook sees them.
		"receive.fsckObjects=true",
		"receive.denyNonFastForwards=true",
		"receive.advertisePushOptions=false",
		// gc --auto would run inside the push and delay its answer.
		"receive.autogc=false",
		// Every push is kept as a pack, never unpacked into loose objects: a collection's prune
		// removes an empty objects/<xx> directory, and a push whose quarantined loose objects
		// move into that directory at that moment fails ("unable to migrate objects to permanent
		// storage"). objects/pack is never removed, so a push and a collection run side by side
		// (B75).
		"receive.unpackLimit=1",
		// A keepalive every second while receive-pack checks the pack and runs the hook (git's
		// default is every 5 s): a client's stall bound counts bytes per second (docs/cli.md).
		"receive.keepAlive=1",
	}
}

// Snapshot reads the commit pushed for the run and its tree, from refs/runs or, once accepted,
// refs/accepted; model.ErrNotFound when the run was never pushed.
func (r *Repositories) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return model.Snapshot{}, err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return model.Snapshot{}, err
	}
	defer release()
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{
		"for-each-ref", "--format=%(objecttype) %(objectname) %(tree)", acceptedRefs + run.String(), runRefs + run.String(),
	}})
	if err != nil {
		return model.Snapshot{}, err
	}
	line, _, _ := strings.Cut(string(output), "\n")
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return model.Snapshot{}, fmt.Errorf("snapshot of run %s: %w", run, model.ErrNotFound)
	}
	if fields[0] != "commit" || len(fields) != 3 {
		return model.Snapshot{}, fmt.Errorf("snapshot of run %s is a %s, not a commit: %w", run, fields[0], model.ErrInvalid)
	}
	return model.Snapshot{Commit: fields[1], Tree: fields[2]}, nil
}

// BaseCommit is P(T), the base of a tree (B67, B68): the parentless commit of the tree with the
// fixed identity, time and message the CLI writes too, byte for byte, so both sides name the
// same commit.
func BaseCommit(tree string) []byte {
	return []byte("tree " + tree + "\nauthor builder <snapshot@builder.invalid> 946684800 +0000\n" +
		"committer builder <snapshot@builder.invalid> 946684800 +0000\n\nbuilder snapshot\n")
}

// SnapshotCommitID is the id of P(T) for tree, the commit BaseCommit is, without writing it or
// starting git: git's object id of its bytes, "commit <size>\x00" and the content, in the object
// format tree's id is in (SHA-1 for 40 hex digits, SHA-256 for 64). It is the id SnapshotCommit
// answers once it wrote the commit (B67).
func (r *Repositories) SnapshotCommitID(tree string) (string, error) { return BaseCommitID(tree) }

// BaseCommitID is the id of P(T) for tree, SnapshotCommitID without a repository.
func BaseCommitID(tree string) (string, error) {
	content := BaseCommit(tree)
	object := append([]byte("commit "+strconv.Itoa(len(content))+"\x00"), content...)
	switch len(tree) {
	case sha1.Size * 2:
		sum := sha1.Sum(object) //nolint:gosec // G401: git's object format, not a protection
		return hex.EncodeToString(sum[:]), nil
	case sha256.Size * 2:
		sum := sha256.Sum256(object)
		return hex.EncodeToString(sum[:]), nil
	default:
		return "", fmt.Errorf("the id of P(T) of %q: no object id of git", tree)
	}
}

// Accept moves an accepted push out of the advertisement into refs/accepted, where receive-pack
// hides it, and, when base is true, writes P(T) of its tree and makes it the run's base ref (B68);
// RetireBases keeps their number bounded. A base is never the pushed commit, so no base chains to
// an older snapshot and every old snapshot can be pruned. Only a tree counted within B71's bounds
// becomes a base (B92), so the caller decides base after the count. The refs move in one
// transaction; accepting twice is harmless: a
// run accepted already without its base (a landed push whose count waits, B92) gets it with a
// second accept that names base. Accepting a run that has neither a pushed nor an accepted ref
// (never pushed, or its refs gone with its retention) changes nothing.
func (r *Repositories) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	unlock, err := r.lockBases(ctx, project)
	if err != nil {
		return fmt.Errorf("accept the push of run %s: %w", run, err)
	}
	defer unlock()
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return err
	}
	defer release()
	path := r.Path(project)
	output, err := r.git(ctx, path, gitCall{arguments: []string{"for-each-ref", "--format=%(refname) %(objectname)", runRefs + run.String(), acceptedRefs + run.String()}})
	if err != nil {
		return err
	}
	if !strings.Contains(string(output), runRefs+run.String()+" ") && !strings.Contains(string(output), acceptedRefs+run.String()+" ") {
		return nil
	}
	// With standbys P(T) is written with every accept, so a commit an assignment names is there
	// before its run is queued, where only the base's ref waits for the queue (B167).
	written := ""
	if base || r.keepPacks {
		if written, err = r.writeBase(ctx, path, snapshot.Tree); err != nil {
			return err
		}
	}
	if base && r.keepPacks {
		// A base that was retired stays so: a second accept must not bring it back (B75).
		retired, err := r.git(ctx, path, gitCall{arguments: []string{"for-each-ref", "--format=%(refname)", retiredRefs + "*/" + run.String()}})
		if err != nil {
			return err
		}
		base = len(retired) == 0
	}
	var commands strings.Builder
	commands.WriteString("start\n")
	fmt.Fprintf(&commands, "update %s%s %s\n", acceptedRefs, run, snapshot.Commit)
	if base {
		fmt.Fprintf(&commands, "update %s%s %s\n", baseRefs, run, written)
	}
	if strings.Contains(string(output), runRefs+run.String()+" ") {
		fmt.Fprintf(&commands, "delete %s%s\n", runRefs, run)
	}
	commands.WriteString("prepare\ncommit\n")
	_, err = r.git(ctx, path, gitCall{refs: path, arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands.String())})
	return err
}

// PublishBase names the run's base ref, the commit P(T) its accept wrote: what a server with
// standbys does once the run is queued (B167), in one git, since the push waits for it.
func (r *Repositories) PublishBase(ctx context.Context, project, run uuid.UUID, tree string) error {
	commit, err := BaseCommitID(tree)
	if err != nil {
		return err
	}
	unlock, err := r.lockBases(ctx, project)
	if err != nil {
		return fmt.Errorf("publish the base of run %s: %w", run, err)
	}
	defer unlock()
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return err
	}
	defer release()
	path := r.Path(project)
	_, err = r.git(ctx, path, gitCall{refs: path, arguments: []string{"update-ref", baseRefs + run.String(), commit}})
	return err
}

// DropPushed drops the refs of a push of the run that is not to be taken (B167), those stray
// names, each only while it names that commit, in one git.
func (r *Repositories) DropPushed(ctx context.Context, project, run uuid.UUID, stray model.PushedRefs) error {
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	path := r.Path(project)
	var commands strings.Builder
	if stray.Pushed != "" {
		fmt.Fprintf(&commands, "delete %s%s %s\n", runRefs, run, stray.Pushed)
	}
	if stray.Accepted != "" {
		fmt.Fprintf(&commands, "delete %s%s %s\n", acceptedRefs, run, stray.Accepted)
	}
	_, err := r.git(ctx, path, gitCall{refs: path, arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands.String())})
	return err
}

// Land writes the run's pushed ref at commit, which the repository has whole: the ref the run's
// own push would have made, where another run's brought the same commit (B67, B167).
func (r *Repositories) Land(ctx context.Context, project, run uuid.UUID, commit string) error {
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return err
	}
	defer release()
	path := r.Path(project)
	_, err = r.git(ctx, path, gitCall{refs: path, arguments: []string{"update-ref", runRefs + run.String(), commit}})
	return err
}

// PushedRefs are the commits the run's pushed and accepted refs name.
func (r *Repositories) PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return model.PushedRefs{}, err
	}
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(refname) %(objectname)", runRefs + run.String(), acceptedRefs + run.String()}})
	if err != nil {
		return model.PushedRefs{}, err
	}
	var refs model.PushedRefs
	for line := range strings.Lines(string(output)) {
		name, commit, _ := strings.Cut(strings.TrimSpace(line), " ")
		if strings.HasPrefix(name, runRefs) {
			refs.Pushed = commit
		} else {
			refs.Accepted = commit
		}
	}
	return refs, nil
}

// Unbased are the runs of the project whose push is here, pushed or accepted, with no base ref
// and none retired, read in one listing (B167).
func (r *Repositories) Unbased(ctx context.Context, project uuid.UUID) (map[uuid.UUID]bool, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return nil, err
	}
	unbased, based := map[uuid.UUID]bool{}, map[uuid.UUID]bool{}
	err := r.lines(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(refname)", runRefs, acceptedRefs, baseRefs, retiredRefs}}, func(line []byte) error {
		ref := string(line)
		run, err := uuid.Parse(ref[strings.LastIndex(ref, "/")+1:])
		switch {
		case err != nil:
		case strings.HasPrefix(ref, runRefs), strings.HasPrefix(ref, acceptedRefs):
			unbased[run] = true
		default:
			based[run] = true
		}
		return nil //nolint:nilerr // a ref that names no run is skipped
	})
	if err != nil {
		return nil, err
	}
	maps.DeleteFunc(unbased, func(run uuid.UUID, _ bool) bool { return based[run] })
	return unbased, nil
}

// lockBases takes the project's lock of its base refs, a channel, so a wait ends with ctx
// (CON-003); the returned function gives it back.
func (r *Repositories) lockBases(ctx context.Context, project uuid.UUID) (func(), error) {
	lock, _ := r.bases.LoadOrStore(project, make(chan struct{}, 1))
	held := lock.(chan struct{}) //nolint:forcetypeassert // the map holds these channels only
	select {
	case held <- struct{}{}:
		return func() { <-held }, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("wait for the project's repository: %w", ctx.Err())
	}
}

// baseRefs answers the base refs of the repository at path with the objects they name.
func (r *Repositories) baseRefs(ctx context.Context, path string) (map[string]string, error) {
	bases := map[string]string{}
	err := r.lines(ctx, path, gitCall{arguments: []string{"for-each-ref", "--format=%(refname) %(objectname)", baseRefs}}, func(line []byte) error {
		if ref, object, found := strings.Cut(string(line), " "); found {
			bases[ref] = object
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return bases, nil
}

// RetireBases keeps the newest MaximumBaseRefs base refs of the project and the base of every run
// open says is still open (B68, B117: a base is its run's workspace commit P(T) while the run is
// `waiting`, `queued` or `running`): run ids are UUIDv7, so their names sort by age. A base that
// leaves the newest is retired, not deleted: a push that passed the hook leaning on it may still
// be moving its objects in, and housekeeping deletes a retired ref only once no push can (B75).
// The refs move in one transaction; open is asked only when there are more bases than kept, and
// only about the runs of the bases beyond the newest.
func (r *Repositories) RetireBases(ctx context.Context, project uuid.UUID, open func(ctx context.Context, runs []uuid.UUID) (map[uuid.UUID]bool, error)) error {
	unlock, err := r.lockBases(ctx, project)
	if err != nil {
		return fmt.Errorf("retire the bases of %s: %w", project, err)
	}
	defer unlock()
	path := r.Path(project)
	bases, err := r.baseRefs(ctx, path)
	if err != nil {
		return err
	}
	if len(bases) <= r.maximumBases {
		return nil
	}
	names := slices.Sorted(maps.Keys(bases))
	candidates := names[:len(names)-r.maximumBases]
	runs := make([]uuid.UUID, 0, len(candidates))
	for _, ref := range candidates {
		if run, err := uuid.Parse(strings.TrimPrefix(ref, baseRefs)); err == nil {
			runs = append(runs, run)
		}
	}
	opened, err := open(ctx, runs)
	if err != nil {
		return err
	}
	var commands strings.Builder
	commands.WriteString("start\n")
	retiredAt := strconv.FormatInt(time.Now().Unix(), 10)
	for _, ref := range candidates {
		run, err := uuid.Parse(strings.TrimPrefix(ref, baseRefs))
		if err == nil && opened[run] {
			continue // its run's P(T) while it is open (B117)
		}
		// The old value checked: a base that moved since it was read fails the transaction.
		fmt.Fprintf(&commands, "update %s%s/%s %s\ndelete %s %s\n", retiredRefs, retiredAt, strings.TrimPrefix(ref, baseRefs), bases[ref], ref, bases[ref])
	}
	commands.WriteString("prepare\ncommit\n")
	// The hold covers the ref transaction alone, never the record's answer (B117: git work only).
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return err
	}
	defer release()
	_, err = r.git(ctx, path, gitCall{refs: path, arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands.String())})
	return err
}

// baseWriteAttempts bounds the writes of P(T): a collection's prune may remove the empty
// objects/<xx> directory between git's creation of it and its write into it, which fails the write
// once; the next attempt creates the directory anew (B75).
const baseWriteAttempts = 3

// writeBase writes P(T) of the tree as a loose object and answers its id.
func (r *Repositories) writeBase(ctx context.Context, path, tree string) (string, error) {
	var failures []error
	for range baseWriteAttempts {
		base, err := r.git(ctx, path, gitCall{arguments: []string{"hash-object", "-w", "-t", "commit", "--stdin"}, stdin: bytes.NewReader(BaseCommit(tree))})
		if err == nil {
			return string(bytes.TrimSpace(base)), nil
		}
		failures = append(failures, err)
		if ctx.Err() != nil {
			break
		}
	}
	return "", errors.Join(failures...)
}

// EnsureBaseCommits writes P(T) of each tree the repository lacks it of (B167): the commit a push
// on that tree's base stands on. One git reads which are there; only the missing are written.
func (r *Repositories) EnsureBaseCommits(ctx context.Context, project uuid.UUID, trees []string) error {
	if len(trees) == 0 {
		return nil
	}
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return err
	}
	defer release()
	path := r.Path(project)
	var commits strings.Builder
	for _, tree := range trees {
		commit, err := BaseCommitID(tree)
		if err != nil {
			return err
		}
		commits.WriteString(commit + "\n")
	}
	var missing []string
	index := 0
	// Streamed, as every listing that grows with what is asked: a cut answer would skip trees.
	err = r.lines(ctx, path, gitCall{arguments: []string{"cat-file", "--batch-check=%(objectname)"}, stdin: strings.NewReader(commits.String())}, func(answer []byte) error {
		if bytes.HasSuffix(answer, []byte(" missing")) {
			missing = append(missing, trees[index])
		}
		index++
		return nil
	})
	if err != nil {
		return err
	}
	if index != len(trees) {
		return fmt.Errorf("git: cat-file answered %d of %d objects", index, len(trees))
	}
	for _, tree := range missing {
		if _, err := r.writeBase(ctx, path, tree); err != nil {
			return err
		}
	}
	return nil
}

// TreeOf answers the tree of a commit the project's repository holds; model.ErrCommitNotFound
// when it does not hold it, or when commit names another object, a tree or a tag (B69): a run
// with ref names a commit, nothing that peels to one. One `cat-file --batch-check` reads the
// object's type and its tree.
func (r *Repositories) TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return "", err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldIntake)
	if err != nil {
		return "", err
	}
	defer release()
	output, err := r.git(ctx, r.Path(project), gitCall{
		arguments: []string{"cat-file", "--batch-check=%(objectname) %(objecttype)"}, stdin: strings.NewReader(commit + "\n" + commit + "^{tree}\n"),
	})
	if err != nil {
		return "", fmt.Errorf("tree of %s: %w", commit, err)
	}
	object, tree, _ := strings.Cut(strings.TrimSpace(string(output)), "\n")
	if object != commit+" commit" || !strings.HasSuffix(tree, " tree") {
		return "", fmt.Errorf("tree of %s: %w", commit, model.ErrCommitNotFound)
	}
	return strings.TrimSuffix(tree, " tree"), nil
}

// SnapshotCommit writes P(T) of tree into the project's repository and answers its id: the
// commit a pushed snapshot's workspace is checked out at, whatever parent was pushed, so equal
// trees give an equal workspace (B67, B74). Writing it again is harmless.
func (r *Repositories) SnapshotCommit(ctx context.Context, project uuid.UUID, tree string) (string, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return "", err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldCheckout)
	if err != nil {
		return "", err
	}
	defer release()
	written, err := r.writeBase(ctx, r.Path(project), tree)
	if err != nil {
		return "", fmt.Errorf("write the snapshot of tree %s: %w", tree, err)
	}
	return written, nil
}

// Discard drops a push that is not taken (its run no longer waits): the run's pushed ref, its
// accepted ref and its base, whichever exist, each on its own, so one that cannot go keeps none of
// the others. A run that was never queued gets no base (B65, B68); a base the accept retired
// stays retired.
func (r *Repositories) Discard(ctx context.Context, project, run uuid.UUID) error {
	var failures []error
	for _, ref := range []string{runRefs, acceptedRefs, baseRefs} {
		_, err := r.git(ctx, r.Path(project), gitCall{refs: r.Path(project), arguments: []string{"update-ref", "-d", ref + run.String()}})
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

// Checkout makes workspace a repository of its own holding commit, fetched shallow from the
// project's repository, checked out without submodules and with no link back to it (B69). It
// answers the commit's tree; model.ErrCommitNotFound when the repository lacks the commit.
func (r *Repositories) Checkout(ctx context.Context, project uuid.UUID, commit, workspace string) (string, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return "", err
	}
	ctx, release, err := r.Hold(ctx, project, model.HoldCheckout)
	if err != nil {
		return "", err
	}
	defer release()
	if _, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"cat-file", "-e", commit + "^{commit}"}}); err != nil {
		if process.ExitCode(err) > 0 {
			return "", fmt.Errorf("check out %s: %w", commit, model.ErrCommitNotFound)
		}
		return "", err
	}
	steps := []gitCall{
		{arguments: []string{"init", "--quiet", "--template=", workspace}},
		// The one call that fetches from a path: no other git process of the server may use the file
		// protocol (B111).
		{directory: workspace, configuration: []string{"protocol.file.allow=always", "uploadpack.allowAnySHA1InWant=true"}, arguments: []string{
			"fetch", "--quiet", "--depth=1", "--no-tags", "--no-write-fetch-head", "--recurse-submodules=no", r.Path(project), commit,
		}},
		// No attribute-driven transformation (B69): attributes come from the empty tree, neither
		// from the checkout's .gitattributes nor from any configuration, and no end-of-line
		// conversion, so the workspace holds exactly the blobs the bound counted.
		{
			directory: workspace, configuration: []string{"core.autocrlf=false", "core.attributesFile=" + os.DevNull},
			environment: []string{"GIT_ATTR_SOURCE=" + emptyTree}, arguments: []string{"checkout", "--quiet", "--detach", commit},
		},
	}
	for _, step := range steps {
		if _, err := r.git(ctx, step.directory, step); err != nil {
			return "", fmt.Errorf("check out %s: %w", commit, err)
		}
	}
	tree, err := r.git(ctx, workspace, gitCall{arguments: []string{"rev-parse", "--verify", commit + "^{tree}"}})
	if err != nil {
		return "", fmt.Errorf("check out %s: %w", commit, err)
	}
	return string(bytes.TrimSpace(tree)), nil
}

// gitCall is one git process.
type gitCall struct {
	directory     string
	configuration []string
	arguments     []string
	environment   []string
	stdin         io.Reader
	stdout        io.Writer
	// ownGroup runs git in a process group of its own, killed whole when ctx ends.
	ownGroup bool
	// extraFiles are handed to git and the processes it starts (process.Invocation).
	extraFiles []*os.File
	// limits run git through limit-exec (B111), when the Repositories have its executable.
	limits *model.FetchLimits
	// refs is the repository whose refs git writes: it runs under that repository's refs lock,
	// shared and inherited (refs.go, B75). Empty for a git that writes no project's refs.
	refs string
	// interrupt ends git with SIGTERM when ctx ends, so a ref transaction removes its lock files;
	// gitSharingRefs sets it for every ref writer.
	interrupt bool
}

// mirrorStderrBytes is the bound of a mirror's git process's standard error (B111).
const mirrorStderrBytes = 64 << 10

// git runs one git process in directory with an empty configuration (package comment), no
// hooks unless the configuration names them, no submodules and no prompts.
func (r *Repositories) git(ctx context.Context, directory string, call gitCall) ([]byte, error) {
	if call.refs != "" {
		defer r.refsWritten(call.refs)
		return r.gitWritingRefs(ctx, directory, call)
	}
	return r.run(ctx, directory, call)
}

// errUnfencedRefWriter is a git that would write a project repository's refs without its refs
// lock, or with limits that would drop the lock's descriptor: refused, never run (B75).
var errUnfencedRefWriter = errors.New("git: a ref writer of a project repository runs under its refs lock, without limits or a process group of its own")

// run runs one git process as git says. It refuses a git that writes a project repository's refs
// (writesProjectRefs) without call.refs, and call.refs together with limits: limit-exec hands its
// child descriptors 0 to 2 only, so the refs lock would be lost.
func (r *Repositories) run(ctx context.Context, directory string, call gitCall) ([]byte, error) {
	if err := hiddenTarget(call); err != nil {
		return nil, err
	}
	if repository, writes := r.writesProjectRefs(directory, call.arguments); writes && call.refs == "" {
		return nil, fmt.Errorf("%w: %s in %s without its refs lock", errUnfencedRefWriter, call.arguments[0], repository)
	}
	if call.refs != "" && call.limits != nil {
		return nil, fmt.Errorf("%w: %s with limits", errUnfencedRefWriter, call.arguments[0])
	}
	if call.refs != "" && call.ownGroup {
		// The group's kill would replace the interrupt (process.Exec), and a killed transaction
		// leaves its locks.
		return nil, fmt.Errorf("%w: %s in a process group of its own", errUnfencedRefWriter, call.arguments[0])
	}
	arguments := []string{"-c", "core.hooksPath=" + os.DevNull, "-c", "submodule.recurse=false"}
	if r.keepPacks {
		arguments = append(arguments, "-c", "core.fsync=committed,loose-object,reference")
	}
	for _, entry := range call.configuration {
		arguments = append(arguments, "-c", entry)
	}
	if directory != "" {
		arguments = append(arguments, "-C", directory)
	}
	invocation := process.Invocation{
		Program: r.program, Arguments: append(arguments, call.arguments...), Environment: append(isolatedEnvironment(r.home), call.environment...),
		Stdin: call.stdin, Stdout: call.stdout, OwnGroup: call.ownGroup, Interrupt: call.interrupt, ExtraFiles: append(heldFiles(ctx), call.extraFiles...),
	}
	if call.limits != nil {
		invocation.StderrBound = mirrorStderrBytes // a step's git: its text carries the origin's (B111)
	}
	if call.limits != nil && r.limitExecutable != "" {
		// A group of its own, killed whole when ctx ends: killing limit-exec alone would leave git,
		// its child, running (B111: a pause kills the fetch's process groups).
		invocation.OwnGroup = true
		invocation = process.Limits{
			FileBytes: call.limits.PackBytes, CPU: call.limits.CPU, AddressBytes: call.limits.AddressBytes, Descriptors: call.limits.Descriptors,
		}.Wrap(r.limitExecutable, invocation)
	}
	result, err := r.runner.Run(ctx, invocation)
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", call.arguments[0], err)
	}
	return result.Stdout, nil
}

// errHiddenTarget is a git whose subcommand or repository the package could not tell from its
// call: refused, never run (B75).
var errHiddenTarget = errors.New("git: a call names its subcommand first, its repository by its directory, and no alias")

// hiddenTarget refuses a call that could hide what it writes from writesProjectRefs: a global
// option in its arguments (the package passes them only as the directory and the configuration;
// an option that takes a separate value would hide the subcommand), an alias in its
// configuration, or a repository named by the environment (GIT_DIR, GIT_COMMON_DIR).
func hiddenTarget(call gitCall) error {
	switch {
	case len(call.arguments) == 0:
		return fmt.Errorf("%w: no subcommand", errHiddenTarget)
	case strings.HasPrefix(call.arguments[0], "-"):
		return fmt.Errorf("%w: the global option %s", errHiddenTarget, call.arguments[0])
	}
	for _, entry := range call.configuration {
		if strings.HasPrefix(strings.ToLower(entry), "alias.") {
			return fmt.Errorf("%w: the alias %s", errHiddenTarget, entry)
		}
	}
	for _, variable := range call.environment {
		if strings.HasPrefix(variable, "GIT_DIR=") || strings.HasPrefix(variable, "GIT_COMMON_DIR=") {
			return fmt.Errorf("%w: %s", errHiddenTarget, variable)
		}
	}
	return nil
}

// refWriters are the git subcommands known to write a repository's refs (B75): run on a project
// repository, each needs its refs lock. receive-pack's advertisement writes none; push writes the
// repository it names.
var refWriters = []string{
	"update-ref", "receive-pack", "fetch", "branch", "tag", "symbolic-ref", "pack-refs", "gc", "reflog", "maintenance", "push", "notes", "replace",
}

// writesProjectRefs answers the project repository whose refs the git writes, if it writes any: a
// subcommand of refWriters (its first argument, hiddenTarget), in its directory (receive-pack and
// push in the repository they name), compared with <data>/git after both are resolved through
// their links. A git in a repository outside <data>/git (a fetch's scratch repository, a
// workspace) is none.
func (r *Repositories) writesProjectRefs(directory string, arguments []string) (string, bool) {
	if len(arguments) == 0 || !slices.Contains(refWriters, arguments[0]) {
		return "", false
	}
	repository := directory
	switch {
	case arguments[0] == "receive-pack" && slices.Contains(arguments, "--advertise-refs"):
		return "", false
	case arguments[0] == "receive-pack":
		repository = joinPath(directory, arguments[len(arguments)-1])
	case arguments[0] == "push":
		remote := slices.IndexFunc(arguments[1:], func(argument string) bool { return !strings.HasPrefix(argument, "-") })
		if remote < 0 {
			return "", false
		}
		repository = joinPath(directory, arguments[1+remote])
	}
	resolved, base := resolvedPath(repository), resolvedPath(r.repositories)
	inside, err := filepath.Rel(base, resolved)
	return repository, err == nil && inside != ".." && !strings.HasPrefix(inside, ".."+string(filepath.Separator))
}

// joinPath is path taken from directory, as git takes -C: an absolute path stands alone.
func joinPath(directory, path string) string {
	if filepath.IsAbs(path) || directory == "" {
		return path
	}
	return filepath.Join(directory, path)
}

// resolvedPath is path absolute and through its links, as far as it exists (a repository not
// created yet is compared by its parent).
func resolvedPath(path string) string {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return filepath.Clean(path)
	}
	if resolved, err := filepath.EvalSymlinks(absolute); err == nil {
		return resolved
	}
	if filepath.Dir(absolute) == absolute {
		return absolute
	}
	return filepath.Join(resolvedPath(filepath.Dir(absolute)), filepath.Base(absolute))
}

// isolatedEnvironment is built from nothing (B111): the path, an empty home of the server's own,
// so that nothing in a user's home (~/.config/git/attributes, ignore) reaches git, the C locale and
// UTC, neither system nor global configuration and no prompts. No setting of the server
// (SEAL_KEYS, DATABASE_URL, ...) reaches a git process.
func isolatedEnvironment(home string) []string {
	return []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + home, "XDG_CONFIG_HOME=" + filepath.Join(home, ".config"), "LANG=C", "TZ=UTC",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_ATTR_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0",
	}
}

// homeDirectory is the empty home of every git process, below the data directory.
const homeDirectory = "home"
