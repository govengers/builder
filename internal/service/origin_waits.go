package service

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
)

// The runs that wait for a commit the repository lacks (B113): one wait per run, in memory, which
// outlives a leading period. An intake registers the run's wait, then looks into the repository,
// then asks Await what the miss means: every fetch that ends after the registration shows there,
// and only here, under one lock, is a wait held to be answered. Fetches carry a number of one
// counter that only grows, so "a fetch begun after the registration" compares two numbers, never
// two clocks. A server started anew has no waits: the reconciliation takes every waiting run's
// intake again.

// originWait is one run's wait.
type originWait struct {
	project uuid.UUID
	after   uint64 // the newest fetch at its registration
	asked   bool   // a look missed the commit and a fetch was requested: the run waits
	// satisfied: a fetch begun after it succeeded, so what the repository lacks now is not on the
	// origin's branches, as they were at generation, the origin generation that fetch read.
	satisfied  bool
	generation int64
	// changes counts what may have brought the commit since: every publication of a fetch of the
	// project, counted before the fetch reports its end, and every end.
	changes  int
	failure  string // the last failed one, classified; "" when none failed
	told     string // the failure News answered last
	deferred bool   // an absence waits for a publication under way
}

// OriginTicket is what a run's wait held when its intake registered it, before the look into the
// repository.
type OriginTicket struct {
	waited  bool // the run waited for a fetch already
	changes int  // the wait's, at the registration
}

// Waited says whether the run waited for a fetch before this intake.
func (t OriginTicket) Waited() bool { return t.waited }

// OriginAnswer is what an intake that found the commit absent does next.
type OriginAnswer int

// The answers of Await.
const (
	// OriginWaits: a fetch is due; its end takes the intake again.
	OriginWaits OriginAnswer = iota
	// OriginLookAgain: a fetch ended since the registration, which may have brought the commit, or
	// the wait is gone.
	OriginLookAgain
	// OriginAbsent: a fetch of the project's present origin, begun after the registration,
	// succeeded and the look after it did not find the commit.
	OriginAbsent
)

// Register gives the run a wait if it has none, before its intake looks for the commit. It asks
// for no fetch.
func (s *OriginService) Register(project, run uuid.UUID) OriginTicket {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	wait, found := s.waits[run]
	if !found {
		wait = &originWait{project: project, after: s.fetches}
		s.waits[run] = wait
	}
	return OriginTicket{waited: wait.asked, changes: wait.changes}
}

// Await is what the intake of a run does whose commit the look after ticket did not find;
// generation is the project's origin generation as the intake read it after the look. A run not waiting for a fetch yet, or whose
// fetch was of a former origin, requests one (B112 (2)).
func (s *OriginService) Await(run uuid.UUID, generation int64, ticket OriginTicket) OriginAnswer {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	wait, found := s.waits[run]
	if found { // the change feed may have brought a later generation than the intake read
		if state, known := s.states[wait.project]; known {
			generation = max(generation, state.generation)
		}
	}
	switch {
	case !found || wait.changes != ticket.changes:
		return OriginLookAgain
	case wait.satisfied && wait.generation == generation:
		if s.imports[wait.project] > 0 {
			wait.deferred = true // the publication under way may bring it: its end wakes the intake
			return OriginWaits
		}
		return OriginAbsent // the wait stays until the run has left waiting (Forget)
	case wait.satisfied:
		wait.satisfied, wait.asked, wait.after = false, false, s.fetches
	}
	if !wait.asked {
		wait.asked = true
		s.request(wait.project)
	}
	return OriginWaits
}

// News answers why the run's commit is not there when that changed since its followers were told
// last (B113).
func (s *OriginService) News(run uuid.UUID) (failure string, news bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	wait, found := s.waits[run]
	if !found || wait.failure == wait.told {
		return "", false
	}
	return wait.failure, true
}

// Told records that the run's followers were told failure.
func (s *OriginService) Told(run uuid.UUID, failure string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if wait, found := s.waits[run]; found {
		wait.told = failure
	}
}

// Waiting are the runs that have a wait, which a resynchronisation reads: one that ended unseen
// drops it.
func (s *OriginService) Waiting() []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Collect(maps.Keys(s.waits))
}

// importing marks a publication of a fetch of the project as under way: from here on its objects
// may be readable before it returns, so no commit of the project is called absent until done,
// which the caller defers. done counts the publication, which a look made before it did not see,
// and wakes the runs whose absence it deferred, also those of an ended leading period.
func (s *OriginService) importing(project uuid.UUID) (done func()) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.imports[project]++
	return func() {
		s.wake(s.imported(project))
	}
}

func (s *OriginService) imported(project uuid.UUID) []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.imports[project]--
	if s.imports[project] == 0 {
		delete(s.imports, project)
	}
	var deferred []uuid.UUID
	for run, wait := range s.waits {
		if wait.project != project {
			continue
		}
		wait.changes++
		if wait.deferred {
			wait.deferred = false
			deferred = append(deferred, run)
		}
	}
	return deferred
}

// Forget drops a run's wait: it was decided, or it waits no more.
func (s *OriginService) Forget(run uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.waits, run)
}

// Waits says why a waiting run's commit is not there yet: the last fetch failed, or none has
// ended. Waiting is false for a run without a wait.
func (s *OriginService) Waits(run uuid.UUID) (wait model.CommitWait, waiting bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	found, waiting := s.waits[run]
	if !waiting {
		return model.CommitWait{}, false
	}
	state := s.states[found.project]
	return model.CommitWait{Failure: found.failure, Fetching: state != nil && state.running}, true
}

// awaited says whether a run waits for a fetch of the project; the caller holds the mutex.
func (s *OriginService) awaited(project uuid.UUID) bool {
	for _, wait := range s.waits {
		if wait.project == project && wait.asked {
			return true
		}
	}
	return false
}

// fetchEnded takes a fetch's end into the waits of its project and answers their runs; the caller holds
// the mutex. number is the fetch's.
func (s *OriginService) fetchEnded(project uuid.UUID, number uint64, fetch OriginFetch) []uuid.UUID {
	failure := classifyFetch(fetch)
	var runs []uuid.UUID
	for run, wait := range s.waits {
		if wait.project != project {
			continue
		}
		wait.changes++
		if fetch.Succeeded() && number > wait.after {
			wait.satisfied, wait.generation = true, fetch.Generation
		}
		if failure != "" {
			wait.failure = failure
		}
		runs = append(runs, run)
	}
	return runs
}

// noteFailure records a fetch that failed without having run and wakes the runs that had not
// failed so before, whose intakes pass the reason on. The caller holds the mutex.
func (s *OriginService) noteFailure(project uuid.UUID, failure string) {
	var news []uuid.UUID
	for run, wait := range s.waits {
		if wait.project == project && wait.failure != failure {
			wait.failure = failure
			news = append(news, run)
		}
	}
	if len(news) > 0 {
		s.fetching.Add(1) // as a fetch: nothing of it runs after Run returned
		go func() {
			defer s.fetching.Done()
			s.wake(news)
		}()
	}
}

// waitedProjects are the projects a run waits for.
func (s *OriginService) waitedProjects() []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var projects []uuid.UUID
	for _, wait := range s.waits {
		projects = append(projects, wait.project)
	}
	return projects
}

// waitingRuns answers the runs that wait for the project; the caller holds the mutex.
func (s *OriginService) waitingRuns(project uuid.UUID) []uuid.UUID {
	var runs []uuid.UUID
	for run, wait := range s.waits {
		if wait.project == project {
			runs = append(runs, run)
		}
	}
	return runs
}

// wake takes the runs' intakes again; the caller holds no mutex.
func (s *OriginService) wake(runs []uuid.UUID) {
	if s.woken != nil && len(runs) > 0 {
		s.woken(runs)
	}
}

// classifyFetch names why a fetch failed, from a closed set without the origin's own text, URL or
// address; "" for one that did not fail or was discarded.
func classifyFetch(fetch OriginFetch) string {
	if !fetch.Failed() || fetch.Discarded() {
		return ""
	}
	err := fetch.Before
	for _, step := range mirrorSteps {
		if outcome, found := fetch.Steps[step]; err == nil && found && outcome.Failed() {
			err = outcome.Err
		}
	}
	return classifyFailure(err)
}

func classifyFailure(err error) string {
	var (
		status   *origin.StatusError
		refusal  *origin.RefusalError
		upstream *origin.UpstreamError
		bounded  *model.FetchBoundedError
		rejected *model.FetchRejectedError
	)
	switch {
	case errors.As(err, &status):
		return fmt.Sprintf("HTTP %d", status.Status)
	case errors.As(err, &refusal):
		return fmt.Sprintf("refused by the relay (%s)", refusal.Reason)
	case errors.As(err, &upstream):
		return "no connection to the origin"
	case errors.As(err, &bounded):
		return fmt.Sprintf("over a limit (%s)", bounded.Limit)
	case errors.As(err, &rejected):
		return fmt.Sprintf("rejected (%s)", rejected.Check)
	case errors.Is(err, model.ErrNoRoom):
		return "the data volume lacks room for a fetch"
	}
	return "failed"
}
