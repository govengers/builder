package model

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ErrCommitNotFound is a commit a run names that the project's repository does not have (B69);
// the run is errored.
var ErrCommitNotFound = errors.New("the commit is not in the project's repository")

// CommitWait is why the commit a waiting run waits for is not there yet (B113).
type CommitWait struct {
	// Failure is why the last fetch of the origin failed, a short class without the origin's own
	// text; "" when none failed.
	Failure string
	// Fetching says that a fetch of the project runs.
	Fetching bool
}

// CommitAwaitedError is a run with ref whose commit did not come by its waiting deadline: it is
// not known to be absent, since no fetch begun after the request succeeded. It is an
// ErrCommitNotFound.
type CommitAwaitedError struct{ Wait CommitWait }

func (e *CommitAwaitedError) Error() string {
	reason := "the fetch of the origin has not started"
	switch {
	case e.Wait.Failure != "": // wins over a fetch under way
		reason = "the origin could not be fetched: " + e.Wait.Failure
	case e.Wait.Fetching:
		reason = "the fetch of the origin is still running"
	}
	return ErrCommitNotFound.Error() + ": " + reason
}

// Is makes errors.Is(err, ErrCommitNotFound) true.
func (e *CommitAwaitedError) Is(target error) bool { return target == ErrCommitNotFound }

// LacksCommit says whether a run's summary ends it for a commit the repository lacks, waited for
// or not: the CLI then pushes the commit of --ref itself (B69).
func LacksCommit(summary string) bool {
	return summary == ErrCommitNotFound.Error() || strings.HasPrefix(summary, ErrCommitNotFound.Error()+": ")
}

// HoldKind is the git work a hold of a repository's objects covers (B117), a closed set for its
// metrics: a count is an intake's (B92), a mirror's publication a fetch's (B117's hold 3). The
// index's and the agent's kinds come with their holds (W16, B114).
type HoldKind string

const (
	HoldPush     HoldKind = "push"
	HoldIntake   HoldKind = "intake"
	HoldCheckout HoldKind = "checkout"
	HoldFetch    HoldKind = "fetch"
)

// HoldKinds are every kind, in the order the metrics list them.
func HoldKinds() []HoldKind { return []HoldKind{HoldPush, HoldIntake, HoldCheckout, HoldFetch} }

// ErrObjectsCollected is a hold of a repository's objects that would wait: a collection's window
// holds them (B117).
var ErrObjectsCollected = errors.New("the project's repository is being collected")

// MaintenanceError is a push refused because a collection's window holds the project's
// repository (B117): Until is that window's end at the latest, when a push may land again.
type MaintenanceError struct{ Until time.Time }

func (e *MaintenanceError) Error() string {
	return "the project's repository is under maintenance until " + e.Until.UTC().Format(time.RFC3339) + " at the latest"
}

// Unwrap makes the refusal an ErrObjectsCollected.
func (e *MaintenanceError) Unwrap() error { return ErrObjectsCollected }

// ErrWorkspaceTooLarge is a commit whose files exceed the server's bound for a workspace; the
// run is errored.
var ErrWorkspaceTooLarge = errors.New("the tree is larger than a workspace may be")

// ErrSubmodules is a commit whose tree holds a submodule (B67, B69); the run is errored.
var ErrSubmodules = errors.New("the tree holds a submodule, which a workspace does not take")

// ErrNotCounted is a tree whose count at intake ran into its deadline (B92); the run is errored.
var ErrNotCounted = errors.New("the tree could not be counted in time")

// The failures of a sandbox before its command ran; both make a run `errored` (B63).
var (
	ErrImageMissing      = errors.New("the image is missing")
	ErrSandboxNotStarted = errors.New("the sandbox did not start")
)

// Job is what a sandbox runs (B70): the run's command from its execution, in the image, with
// the workspace and the caches mounted.
type Job struct {
	Run   uuid.UUID
	Image string
	// ImageDigest is the image's id when the caller resolved it already (Sandboxes.Image); empty,
	// Create resolves it.
	ImageDigest string
	Command     []string
	Timeout     time.Duration
	Workspace   string  // the directory mounted at /workspace
	Caches      []Cache // each mounted at /cache/<name>
	Shard       Shard   // adds its variables to the command's environment (B135)
}

// Cache is one cache directory of a project, mounted at /cache/<Name> (B21) and named to the
// tool that fills it by the environment variable Variable (B70).
type Cache struct {
	Name     string
	Variable string
	Path     string // the directory on the host; empty in SandboxCaches
	// PerImage is a cache of what the image's tools made (Go's build and test results, the
	// linter's analyses): one per image digest, since Go keys a test's result on its sources, not
	// on the tools it runs (B70). Downloads (modules, packages) are content-addressed and shared.
	PerImage bool
}

// SandboxCaches are the caches every sandbox mounts (B70), the one list of them: a later package
// makes it a setting of the project.
var SandboxCaches = []Cache{
	{Name: "go-build", Variable: "GOCACHE", PerImage: true},
	{Name: "go-mod", Variable: "GOMODCACHE"},
	{Name: "bun", Variable: "BUN_INSTALL_CACHE_DIR"},
	{Name: "golangci-lint", Variable: "GOLANGCI_LINT_CACHE", PerImage: true},
}

// ImageCachesDirName is the name of the directory that holds a project's caches per image, below its caches (B70).
const ImageCachesDirName = "images"

// ImageCacheName is the directory of an image's caches: the sha256 of its digest, a name written
// for any runtime's form of the digest (B70).
func ImageCacheName(digest string) string {
	sum := sha256.Sum256([]byte(digest))
	return hex.EncodeToString(sum[:])
}

// ImageCaches is the directory of a project's caches of one image below caches:
// <caches>/<project>/images/<ImageCacheName(digest)> (B70). Its modification time is the caches'
// last use.
func ImageCaches(caches string, project uuid.UUID, digest string) string {
	return filepath.Join(caches, project.String(), ImageCachesDirName, ImageCacheName(digest))
}

// CacheDirectory is where one of a project's caches lives below caches, for a sandbox of the image
// digest (B70): a cache of what the image's tools made in the image's caches, so another image
// starts with a fresh one and the same image keeps its own; a download cache, content-addressed,
// at <caches>/<project>/<name> for every image. The server's executor and the agent's lay them out
// alike.
func CacheDirectory(caches string, project uuid.UUID, digest string, cache Cache) string {
	if cache.PerImage {
		return filepath.Join(ImageCaches(caches, project, digest), cache.Name)
	}
	return filepath.Join(caches, project.String(), cache.Name)
}

// SandboxTmpfsPath is where every sandbox mounts its tmpfs (B70, B90): the temporary files of a
// job (TMPDIR's default, go build's work directories, t.TempDir) stay in memory, off the host's
// disk.
const SandboxTmpfsPath = "/tmp"

// SandboxTmpfsOptions are the mount options of a sandbox's tmpfs of size bytes: writable by the
// sandbox's user and every other (mode 1777, as /tmp is), executable (go test runs the binaries it
// builds there), without device files or set-uid.
func SandboxTmpfsOptions(size int64) string {
	return fmt.Sprintf("rw,exec,nosuid,nodev,size=%d,mode=1777", size)
}

// DefaultSandboxTmpfsMebibytes is SANDBOX_TMPFS_MEBIBYTES' default, the server's and the agent's
// (B70, B90): half of SANDBOX_MEMORY_MEBIBYTES' default.
const DefaultSandboxTmpfsMebibytes = 4096

// errSandboxTmpfs is a tmpfs that does not leave the sandbox's processes half of its memory.
var errSandboxTmpfs = errors.New("a sandbox's tmpfs must be 0 or more and at most half of its memory: its pages count against the memory")

// CheckSandboxTmpfs refuses a tmpfs larger than half of the sandbox's memory, in any one unit: its
// pages count against the container's memory limit, and a job that keeps the tmpfs full has only the
// rest for its processes (B70, B90). A size of 0 is no tmpfs.
func CheckSandboxTmpfs(tmpfs, memory int64) error {
	if tmpfs < 0 || tmpfs > memory/2 {
		return errSandboxTmpfs
	}
	return nil
}

// Sandbox is a created sandbox of a job, ready to start.
type Sandbox struct {
	Job         Job
	Container   string
	ImageDigest string
	// The times of the steps of its creation (B8), zero for a step a runtime does not report.
	ImageReady       time.Time
	NetworkCreated   time.Time
	ContainerCreated time.Time
}

// Leftover is what an earlier server left of a run's sandbox: the containers and networks by
// their immutable ids, so its removal touches exactly them, never a sandbox made since (B66).
type Leftover struct {
	Run        uuid.UUID
	Containers []string
	Networks   []string
}

// TerminationKind is how a sandbox's command ended, as the runtime reports it (B63).
type TerminationKind string

// The ways a sandbox's command ends.
const (
	TerminationExited      TerminationKind = "exited"
	TerminationTimedOut    TerminationKind = "timed_out"
	TerminationOutOfMemory TerminationKind = "out_of_memory"
	TerminationNotStarted  TerminationKind = "not_started"
	TerminationLost        TerminationKind = "lost"
	TerminationCancelled   TerminationKind = "cancelled"
)

// Termination is how a sandbox's command ended: the kind, the exit status where the command
// exited, and what the runtime said.
type Termination struct {
	Kind     TerminationKind
	ExitCode int
	Detail   string
}

// Outcome is the verdict of the termination (B63): exit status 0 is green, any other and a
// timeout are red (a timeout without exit code: the server stopped the command), a kill for memory, a command that never started and a lost container are
// errored. A cancelled command has no outcome: its run is cancelled.
func (t Termination) Outcome(timeout time.Duration) (Outcome, bool) {
	switch t.Kind {
	case TerminationExited:
		if t.ExitCode == 0 {
			return Outcome{Verdict: VerdictGreen, ExitCode: new(0)}, true
		}
		return Outcome{Verdict: VerdictRed, ExitCode: new(t.ExitCode), Summary: fmt.Sprintf("exit status %d", t.ExitCode)}, true
	case TerminationTimedOut:
		return TimedOut(timeout), true
	case TerminationOutOfMemory:
		return Errored(SummaryKilledForMemory), true
	case TerminationNotStarted:
		return Errored("the sandbox did not start: " + t.Detail), true
	case TerminationLost:
		return Errored("the sandbox was lost: " + t.Detail), true
	default:
		return Outcome{}, false
	}
}

// Errored is the outcome of a run the infrastructure failed (B14), with its one-line summary.
func Errored(summary string) Outcome {
	return Outcome{Verdict: VerdictErrored, Summary: SummaryLine(summary)}
}
