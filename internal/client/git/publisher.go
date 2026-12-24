package git

import (
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

// Publisher is told of what changed in a project's repository, after it changed, from where the
// work was done: what a standby copies (design B166). *replica.Feed satisfies it.
type Publisher interface {
	ProjectChanged(project uuid.UUID)
	ProjectCollected(project uuid.UUID)
}

// Publish tells publisher from now on. It is set before anything serves.
func (r *Repositories) Publish(publisher Publisher) {
	r.publisher = publisher
}

// refsWritten tells of a git that wrote, or may have written, the refs of the repository at path:
// every ref writer runs under its repository's refs lock (run), so none is missed. One that failed
// is told too: it may have moved some.
func (r *Repositories) refsWritten(path string) {
	name, repository := strings.CutSuffix(filepath.Base(path), ".git")
	if r.publisher == nil || !repository || filepath.Dir(path) != r.repositories {
		return // a scratch or staged repository is nobody's project
	}
	if project, err := uuid.Parse(name); err == nil {
		r.publisher.ProjectChanged(project)
	}
}
