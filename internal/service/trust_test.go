package service_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
)

// mirrorGraph is a mirror's protected heads and the first-parent chains of its commits, as the
// trust index's walker reads them. A commit's tree is "t" plus its id.
type mirrorGraph struct {
	mutex   sync.Mutex
	heads   map[string]string
	parents map[string]string // commit -> first parent, "" for a root
	walks   int
	walked  []string      // the heads walked, in order
	gate    chan struct{} // when set, every walk waits for it once started
	started chan struct{}
}

func newMirrorGraph() *mirrorGraph {
	return &mirrorGraph{heads: map[string]string{}, parents: map[string]string{}, started: make(chan struct{}, 64)}
}

// commit adds commits on a first-parent chain after parent, oldest first, and answers the last.
func (g *mirrorGraph) commit(parent string, commits ...string) string {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	for _, commit := range commits {
		g.parents[commit] = parent
		parent = commit
	}
	return parent
}

func (g *mirrorGraph) move(branch, head string) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	if head == "" {
		delete(g.heads, branch)
		return
	}
	g.heads[branch] = head
}

func (g *mirrorGraph) MirrorHeads(context.Context, uuid.UUID) (map[string]string, error) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	heads := map[string]string{}
	for branch, head := range g.heads {
		heads[branch] = head
	}
	return heads, nil
}

func (g *mirrorGraph) FirstParentMarks(ctx context.Context, _ uuid.UUID, walk git.FirstParentWalk, each func(git.TrustMark) error) (bool, error) {
	head, stop, limit := walk.Head, walk.Stop, walk.Limit
	g.mutex.Lock()
	g.walks++
	g.walked = append(g.walked, walk.Head)
	gate := g.gate
	g.mutex.Unlock()
	g.started <- struct{}{}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	g.mutex.Lock()
	defer g.mutex.Unlock()
	reached := map[string]bool{} // what the stop reaches is left out, as `head ^stop` does
	for commit := stop; commit != ""; commit = g.parents[commit] {
		reached[commit] = true
	}
	walked := 0
	for commit := head; commit != "" && !reached[commit]; commit = g.parents[commit] {
		if walked == limit {
			return true, nil
		}
		if err := each(git.TrustMark{Commit: commit, Tree: "t" + commit, Committed: int64(len(g.parents) - walked), Parent: g.parents[commit]}); err != nil {
			return false, err
		}
		walked++
	}
	return false, nil
}

// trustProjects answer one mirrored project with the generation and default branch the test sets.
type trustProjects struct {
	mutex      sync.Mutex
	project    model.Project
	unmirrored bool
	failures   int // reads that fail before one succeeds
}

func (p *trustProjects) ByID(context.Context, uuid.UUID) (*model.Project, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.failures > 0 {
		p.failures--
		return nil, errors.New("the record is down")
	}
	project := p.project
	if p.unmirrored {
		project.OriginURL = nil
	}
	return &project, nil
}

func (p *trustProjects) MirroredIDsEachPageWithin(context.Context, repository.PageBound) ([]uuid.UUID, error) {
	return []uuid.UUID{p.project.ID}, nil
}

func (p *trustProjects) change(change func(project *model.Project)) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	change(&p.project)
}

type trustFixture struct {
	trust    *service.TrustService
	locks    *service.ProjectLocks
	graph    *mirrorGraph
	projects *trustProjects
	project  uuid.UUID
}

func newTrustFixture(t *testing.T, perBranch, perProject int, protected ...string) *trustFixture {
	t.Helper()
	return newTrustFixtureLeading(t, &leadingOnce{}, perBranch, perProject, protected...)
}

func newTrustFixtureLeading(t *testing.T, leadership interface {
	WhileLeading(ctx context.Context, work func(ctx context.Context) error) error
}, perBranch, perProject int, protected ...string,
) *trustFixture {
	t.Helper()
	return newTrustFixtureWith(t, leadership, false, [2]int{perBranch, perProject}, protected...)
}

func newTrustFixtureWith(t *testing.T, leadership interface {
	WhileLeading(ctx context.Context, work func(ctx context.Context) error) error
}, awaitFetch bool, maximum [2]int, protected ...string, // per branch, per project
) *trustFixture {
	t.Helper()
	fixture := &trustFixture{locks: service.NewProjectLocks(), graph: newMirrorGraph(), project: uuid.New()}
	fixture.projects = &trustProjects{project: model.Project{
		ID: fixture.project, Name: "mirrored", OriginURL: new("https://example.com/a.git"), OriginGeneration: 1,
		OriginSettings: model.OriginSettings{DefaultBranch: new("main"), ProtectedBranches: protected},
	}}
	trust, err := service.NewTrustService(&service.TrustServiceOptions{
		AwaitFetch: awaitFetch, Locks: fixture.locks, Walker: fixture.graph, Projects: fixture.projects, Leadership: leadership, Emitter: &testapplication.Events{},
		MaximumPerBranch: maximum[0], MaximumPerProject: maximum[1], RetryLadder: []time.Duration{20 * time.Millisecond},
	})
	require.NoError(t, err)
	fixture.trust = trust
	return fixture
}

func (f *trustFixture) run(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = f.trust.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		testapplication.Receive(t, done, testapplication.AwaitDeadline, "the trust service's end")
	})
}

func (f *trustFixture) lookup(t *testing.T, commit string) model.Trust {
	t.Helper()
	f.projects.mutex.Lock()
	generation := f.projects.project.OriginGeneration
	f.projects.mutex.Unlock()
	answer, err := f.trust.Lookup(t.Context(), f.project, generation, "t"+commit)
	require.NoError(t, err)
	return answer.Trust
}

// trustOf is a lookup for a condition that Eventually or Never polls on a goroutine of its own,
// which may outlive the test: it fails nothing and answers snapshot for a lookup that failed.
func (f *trustFixture) trustOf(commit string) model.Trust {
	f.projects.mutex.Lock()
	generation := f.projects.project.OriginGeneration
	f.projects.mutex.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	answer, err := f.trust.Lookup(ctx, f.project, generation, "t"+commit)
	if err != nil {
		return model.TrustSnapshot
	}
	return answer.Trust
}

func (f *trustFixture) awaitTrust(t *testing.T, commit string, want model.Trust) {
	t.Helper()
	require.Eventually(t, func() bool { return f.trustOf(commit) == want }, 10*time.Second, 2*time.Millisecond, "%s %s", commit, want)
}

// withdraw is what the publication does under the project's lock before a move that is not forward.
func (f *trustFixture) withdraw(t *testing.T, branches ...string) {
	t.Helper()
	unlock, err := f.locks.Lock(t.Context(), f.project)
	require.NoError(t, err)
	heads := map[string]string{}
	for _, branch := range branches {
		heads[branch] = "" // the installed head
	}
	f.trust.Withdraw(f.project, heads)
	unlock()
}

func TestTheLeadingPeriodBuildsTheIndexOfEveryProtectedFirstParentChain(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000, "main", "release/*")
	graph := fixture.graph
	root := graph.commit("", "m1", "m2")
	graph.commit(root, "side1")
	graph.move("main", graph.commit(root, "m3"))
	graph.move("release/1", graph.commit("m1", "r1"))
	graph.move("feature", graph.commit("m3", "f1"))

	fixture.run(t)

	fixture.awaitTrust(t, "m3", model.TrustClean)
	require.Equal(t, model.TrustClean, fixture.lookup(t, "m1"), "an older commit of the chain")
	require.Equal(t, model.TrustClean, fixture.lookup(t, "r1"), "a branch a pattern protects")
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "side1"), "not on a protected chain")
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "f1"), "an unprotected branch")
	answer, err := fixture.trust.Lookup(t.Context(), fixture.project, 1, "tm1")
	require.NoError(t, err)
	require.Equal(t, service.TrustAnswer{Trust: model.TrustClean, Commit: "m1", Branch: "main"}, answer, "the default branch justifies a tree it marks")
}

func TestAFetchsEndAddsAFastForwardAndRebuildsAWithdrawnBranch(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000)
	graph := fixture.graph
	graph.move("main", graph.commit("", "a1", "a2"))
	fixture.run(t)
	fixture.awaitTrust(t, "a2", model.TrustClean)

	graph.move("main", graph.commit("a2", "a3", "a4"))
	fixture.trust.Ended(fixture.project, service.OriginFetch{})
	fixture.awaitTrust(t, "a4", model.TrustClean)
	require.Equal(t, model.TrustClean, fixture.lookup(t, "a1"))

	fixture.withdraw(t, "main") // a force push: the publication withdraws before its first transaction
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "a1"), "withdrawn before the refs move")
	graph.move("main", graph.commit("a1", "b2"))
	fixture.trust.Ended(fixture.project, service.OriginFetch{})

	fixture.awaitTrust(t, "b2", model.TrustClean)
	require.Equal(t, model.TrustClean, fixture.lookup(t, "a1"))
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "a4"), "the rewritten commits lose their trust")
}

func TestALookupNeverWaitsForAWalkAndAWalkBegunBeforeAWithdrawalIsDone(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000)
	graph := fixture.graph
	graph.move("main", graph.commit("", "c1", "c2"))
	graph.gate = make(chan struct{})
	fixture.run(t)
	testapplication.Receive(t, graph.started, testapplication.AwaitDeadline, "the first walk")

	began := time.Now()
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "c2"), "incomplete while the walk runs")
	require.Less(t, time.Since(began), time.Second, "never waiting for the walk")

	fixture.withdraw(t, "main") // the branch moves otherwise than forward while it is walked
	graph.move("main", graph.commit("c1", "d2"))
	close(graph.gate)

	fixture.awaitTrust(t, "d2", model.TrustClean)
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "c2"), "the walk from the former head was discarded, never installed")
}

func TestAChangeOfTheOriginGenerationDropsTheIndexUntilItIsRebuilt(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000, "main", "release")
	graph := fixture.graph
	graph.move("main", graph.commit("", "g1"))
	graph.move("release", graph.commit("", "h1"))
	fixture.run(t)
	fixture.awaitTrust(t, "h1", model.TrustClean)

	unlock, err := fixture.locks.Lock(t.Context(), fixture.project) // updateOrigin's locked step
	require.NoError(t, err)
	fixture.trust.Drop(fixture.project)
	unlock()
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "g1"), "dropped before the change takes effect")
	fixture.projects.change(func(project *model.Project) { // the pattern removed
		project.OriginGeneration, project.ProtectedBranches = 2, []string{"main"}
	})
	fixture.trust.Ended(fixture.project, service.OriginFetch{})

	fixture.awaitTrust(t, "g1", model.TrustClean)
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "h1"), "no longer protected")
}

func TestABranchOverItsCapIsCoveredForItsNewestCommitsOnly(t *testing.T) {
	fixture := newTrustFixture(t, 3, 10)
	graph := fixture.graph
	commits := make([]string, 6)
	for n := range commits {
		commits[n] = fmt.Sprintf("n%d", n+1)
	}
	graph.move("main", graph.commit("", commits...))
	fixture.run(t)

	fixture.awaitTrust(t, "n6", model.TrustClean)
	require.Equal(t, model.TrustClean, fixture.lookup(t, "n4"))
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "n3"), "beyond the walk's cap: not covered, never clean")

	graph.move("main", graph.commit("n6", "n7", "n8", "n9", "n10")) // more than the cap at once: a rebuild
	fixture.trust.Ended(fixture.project, service.OriginFetch{})
	fixture.awaitTrust(t, "n10", model.TrustClean)
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "n7"))
}

func TestADeletedOrUnmirroredBranchLeavesTheIndex(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000, "main", "release")
	graph := fixture.graph
	graph.move("main", graph.commit("", "k1"))
	graph.move("release", graph.commit("", "l1"))
	fixture.run(t)
	fixture.awaitTrust(t, "l1", model.TrustClean)

	fixture.withdraw(t, "release")
	graph.move("release", "")
	fixture.trust.Ended(fixture.project, service.OriginFetch{})
	fixture.awaitTrust(t, "k1", model.TrustClean) // complete again without the deleted branch
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "l1"))

	fixture.trust.Ended(fixture.project, service.OriginFetch{NotMirrored: true})
	fixture.awaitTrust(t, "k1", model.TrustSnapshot)
}

func TestTheTrustIndexWalksTheMirrorOfARealRepository(t *testing.T) {
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	fixture := newTrustFixture(t, 100, 1000)
	require.NoError(t, repositories.Ensure(t.Context(), fixture.project))
	directory := repositories.Path(fixture.project)
	inRepository := func(arguments ...string) string {
		command := exec.CommandContext(t.Context(), "git", append([]string{"-C", directory, "-c", "user.name=a", "-c", "user.email=a@example.com"}, arguments...)...)
		command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
		output, err := command.CombinedOutput()
		require.NoError(t, err, string(output))
		return strings.TrimSpace(string(output))
	}
	empty := inRepository("mktree")
	first := inRepository("commit-tree", empty, "-m", "first")
	second := inRepository("commit-tree", inRepository("write-tree"), "-p", first, "-m", "second")
	inRepository("update-ref", "refs/origin/heads/main", second)
	trust, err := service.NewTrustService(&service.TrustServiceOptions{
		Locks: fixture.locks, Walker: repositories, Projects: fixture.projects, Leadership: &leadingOnce{}, Emitter: &testapplication.Events{},
		MaximumPerBranch: 100, MaximumPerProject: 1000,
	})
	require.NoError(t, err)
	fixture.trust = trust
	fixture.run(t)

	require.Eventually(t, func() bool {
		answer, err := trust.Lookup(t.Context(), fixture.project, 1, empty)
		return err == nil && answer == service.TrustAnswer{Trust: model.TrustClean, Commit: second, Branch: "main"}
	}, 10*time.Second, 5*time.Millisecond, "the newest commit of the tree on the default branch")
}

func TestAMoveThatBypassedTheWithdrawalIsRebuiltNotAddedBesideTheOldMarks(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000)
	graph := fixture.graph
	graph.move("main", graph.commit("", "p1", "p2", "p3"))
	fixture.run(t)
	fixture.awaitTrust(t, "p3", model.TrustClean)

	graph.move("main", graph.commit("p1", "q2", "q3")) // rewritten with no withdrawal: a writer past the publisher
	fixture.trust.Ended(fixture.project, service.OriginFetch{})

	fixture.awaitTrust(t, "q3", model.TrustClean)
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "p3"), "the old head's commits are no longer on the chain")
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "p2"))
	require.Equal(t, model.TrustClean, fixture.lookup(t, "p1"))
}

func TestAPushPastTheCapLeavesTheNewHeadsNewestCommitsOnly(t *testing.T) {
	fixture := newTrustFixture(t, 3, 10)
	graph := fixture.graph
	graph.move("main", graph.commit("", "s1", "s2"))
	fixture.run(t)
	fixture.awaitTrust(t, "s2", model.TrustClean)

	graph.move("main", graph.commit("s2", "s3", "s4", "s5", "s6", "s7"))
	fixture.trust.Ended(fixture.project, service.OriginFetch{})

	fixture.awaitTrust(t, "s7", model.TrustClean)
	for _, commit := range []string{"s7", "s6", "s5"} {
		require.Equal(t, model.TrustClean, fixture.lookup(t, commit), commit)
	}
	for _, commit := range []string{"s4", "s3", "s2", "s1"} {
		require.Equal(t, model.TrustSnapshot, fixture.lookup(t, commit), "%s: past the cap, nothing of the old head survives", commit)
	}
}

func TestTheIndexsGaugeCountsItsMarksWhileWalksInstall(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000)
	registry := prometheus.NewRegistry()
	trust, err := service.NewTrustService(&service.TrustServiceOptions{
		Locks: fixture.locks, Walker: fixture.graph, Projects: fixture.projects, Leadership: &leadingOnce{}, Emitter: &testapplication.Events{},
		MaximumPerBranch: 100, MaximumPerProject: 1000, Registerer: registry, Namespace: "builder",
	})
	require.NoError(t, err)
	fixture.trust = trust
	graph := fixture.graph
	graph.move("main", graph.commit("", "u1", "u2", "u3"))
	scraping, stop := context.WithCancel(t.Context())
	scraped := make(chan struct{})
	go func() { // scrapes while the walks install: the race detector watches the total
		defer close(scraped)
		for scraping.Err() == nil {
			_, _ = registry.Gather()
		}
	}()
	fixture.run(t)
	fixture.awaitTrust(t, "u3", model.TrustClean)
	graph.move("main", graph.commit("u3", "u4"))
	fixture.trust.Ended(fixture.project, service.OriginFetch{})
	fixture.awaitTrust(t, "u4", model.TrustClean)
	stop()
	testapplication.Receive(t, scraped, testapplication.AwaitDeadline, "the scrapes' end")

	families, err := registry.Gather()
	require.NoError(t, err)
	values := map[string]float64{}
	for _, family := range families {
		metric := family.GetMetric()[0]
		values[family.GetName()] = metric.GetGauge().GetValue() + metric.GetCounter().GetValue()
	}
	require.InDelta(t, 4, values["builder_trust_index_commits"], 0)
	require.InDelta(t, 0, values["builder_trust_withdrawals_total"], 0, "a fast-forward withdraws nothing")
}

func TestAPublicationThatFailedAfterItsWithdrawalKeepsTheBranchWithoutMarks(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000, "main", "release")
	graph := fixture.graph
	graph.move("main", graph.commit("", "v1", "v2"))
	graph.move("release", graph.commit("", "w1"))
	fixture.run(t)
	fixture.awaitTrust(t, "v2", model.TrustClean)
	fixture.awaitTrust(t, "w1", model.TrustClean)

	fixture.withdraw(t, "main") // a force push's publication withdraws main, then fails: the mirror keeps v2
	fixture.trust.Ended(fixture.project, service.OriginFetch{})

	fixture.awaitTrust(t, "w1", model.TrustClean) // the index answers again, without main
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "v2"), "never built again from the head it was withdrawn from")
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "v1"))

	graph.move("main", graph.commit("v1", "x2")) // a later publication succeeds
	fixture.trust.Ended(fixture.project, service.OriginFetch{})
	fixture.awaitTrust(t, "x2", model.TrustClean)
	require.Equal(t, model.TrustClean, fixture.lookup(t, "v1"))
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "v2"))
}

func TestAWalkDiscardedByAWithdrawalIsNotRedoneFromTheHeadItWasWithdrawnFrom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newTrustFixture(t, 100, 1000, "main", "release")
		graph := fixture.graph
		graph.move("main", graph.commit("", "y1", "y2"))
		graph.move("release", graph.commit("", "z1"))
		fixture.run(t)
		fixture.awaitTrust(t, "y2", model.TrustClean)

		graph.mutex.Lock()
		graph.gate = make(chan struct{})
		graph.mutex.Unlock()
		graph.drainStarts()
		graph.move("main", graph.commit("y2", "y3")) // a fast-forward whose walk is in flight
		fixture.trust.Ended(fixture.project, service.OriginFetch{})
		testapplication.Receive(t, graph.started, testapplication.AwaitDeadline, "the fast-forward's walk")
		// The next publication withdraws main from y3, the mirror's head, while the index still holds y2,
		// and fails: the mirror stays at y3.
		unlock, err := fixture.locks.Lock(t.Context(), fixture.project)
		require.NoError(t, err)
		fixture.trust.Withdraw(fixture.project, map[string]string{"main": "y3"})
		unlock()
		close(graph.gate) // the walk ends, is discarded by the withdrawal and queued again

		fixture.trust.Ended(fixture.project, service.OriginFetch{}) // the failed fetch's end
		fixture.awaitTrust(t, "z1", model.TrustClean)
		fixture.never(t, "y3", "neither the requeued walk nor the fetch's end builds main from the head the publisher named")
		fixture.never(t, "y2", "though the index held another")
	})
}

func TestASecondLeadingPeriodBuildsAfreshAndAnswersNothingMeanwhile(t *testing.T) {
	periods := &leadingPeriods{}
	fixture := newTrustFixtureLeading(t, periods, 100, 1000)
	graph := fixture.graph
	graph.move("main", graph.commit("", "o1", "o2", "o3"))
	fixture.run(t)
	fixture.awaitTrust(t, "o3", model.TrustClean)

	graph.mutex.Lock()
	graph.gate = make(chan struct{})
	graph.mutex.Unlock()
	graph.drainStarts()
	graph.move("main", graph.commit("o1", "o4")) // rewritten by another leader meanwhile: no withdrawal here
	periods.pauseOnce()
	testapplication.Receive(t, graph.started, testapplication.AwaitDeadline, "the second period's walk")

	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "o3"), "the former period's index is gone")
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "o1"), "incomplete until the walk installs")
	close(graph.gate)
	fixture.awaitTrust(t, "o4", model.TrustClean)
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "o3"))
}

func TestAGenerationThatMovesWithoutADropBeginsTheIndexAfresh(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000, "main", "release")
	graph := fixture.graph
	graph.move("main", graph.commit("", "j1"))
	graph.move("release", graph.commit("", "i1"))
	fixture.run(t)
	fixture.awaitTrust(t, "i1", model.TrustClean)

	fixture.projects.change(func(project *model.Project) { // committed by another process: no Drop here
		project.OriginGeneration, project.ProtectedBranches = 2, []string{"main"}
	})
	fixture.trust.Ended(fixture.project, service.OriginFetch{})

	fixture.awaitTrust(t, "j1", model.TrustClean) // at generation 2
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "i1"), "no longer protected at the new generation")
}

func TestAProjectNoLongerMirroredLeavesTheIndex(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000)
	graph := fixture.graph
	graph.move("main", graph.commit("", "e1"))
	fixture.run(t)
	fixture.awaitTrust(t, "e1", model.TrustClean)

	fixture.projects.mutex.Lock()
	fixture.projects.unmirrored = true
	fixture.projects.mutex.Unlock()
	fixture.trust.Ended(fixture.project, service.OriginFetch{}) // a fetch's end reads the project without its origin

	fixture.awaitTrust(t, "e1", model.TrustSnapshot)
}

func TestAFailedReconcileIsTriedAgainOnTheLadder(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000)
	fixture.projects.failures = 2
	graph := fixture.graph
	graph.move("main", graph.commit("", "k9"))

	fixture.run(t)

	fixture.awaitTrust(t, "k9", model.TrustClean)
}

// twoProjects answer two mirrored projects with the same settings.
type twoProjects struct{ ids []uuid.UUID }

func (p twoProjects) ByID(_ context.Context, id uuid.UUID) (*model.Project, error) {
	return &model.Project{
		ID: id, OriginURL: new("https://example.com/a.git"), OriginGeneration: 1,
		OriginSettings: model.OriginSettings{DefaultBranch: new("main"), ProtectedBranches: []string{"main", "release"}},
	}, nil
}

func (p twoProjects) MirroredIDsEachPageWithin(context.Context, repository.PageBound) ([]uuid.UUID, error) {
	return p.ids, nil
}

func TestTheDefaultBranchesAreWalkedFirstOverAllProjects(t *testing.T) {
	graph := newMirrorGraph()
	graph.move("main", graph.commit("", "dm"))
	graph.move("release", graph.commit("", "dr"))
	graph.gate = make(chan struct{})
	trust, err := service.NewTrustService(&service.TrustServiceOptions{
		Locks: service.NewProjectLocks(), Walker: graph, Projects: twoProjects{ids: []uuid.UUID{uuid.New(), uuid.New()}},
		Leadership: &leadingOnce{}, Emitter: &testapplication.Events{}, MaximumPerBranch: 100, MaximumPerProject: 1000,
	})
	require.NoError(t, err)
	fixture := &trustFixture{trust: trust}
	fixture.run(t)
	testapplication.Receive(t, graph.started, testapplication.AwaitDeadline, "the first walk")
	// The reconciles go on beside the walks: the other three queue behind the first.
	require.Eventually(t, func() bool { return trust.QueuedWalks() == 3 }, testapplication.AwaitDeadline, time.Millisecond, "every branch is queued")
	time.Sleep(50 * time.Millisecond) //nolint:forbidigo // a walk beside the held one would start now, which nothing else says
	graph.mutex.Lock()
	beside := len(graph.walked)
	graph.mutex.Unlock()
	require.Equal(t, 1, beside, "no walk runs beside the held one")
	close(graph.gate)

	require.Eventually(t, func() bool {
		graph.mutex.Lock()
		defer graph.mutex.Unlock()
		return len(graph.walked) == 4
	}, 10*time.Second, 2*time.Millisecond)
	graph.mutex.Lock()
	defer graph.mutex.Unlock()
	require.Equal(t, []string{"dm", "dm", "dr", "dr"}, graph.walked, "both projects' default branches before any other branch")
}

// drainStarts forgets the walks that started so far.
func (g *mirrorGraph) drainStarts() {
	for {
		select {
		case <-g.started:
		default:
			return
		}
	}
}

// withdrawFrom is a publication's withdrawal of one branch from the head it names.
func (f *trustFixture) withdrawFrom(t *testing.T, branch, head string) {
	t.Helper()
	unlock, err := f.locks.Lock(t.Context(), f.project)
	require.NoError(t, err)
	f.trust.Withdraw(f.project, map[string]string{branch: head})
	unlock()
}

// heldFor is how long a tree is looked at for a mark it must not get, in a synctest bubble: its
// time passes only once every goroutine of the test waits, so a loaded host delays nothing past it.
const heldFor = time.Minute

// never requires the commit's tree never to read clean for a moment.
func (f *trustFixture) never(t *testing.T, commit, why string) {
	t.Helper()
	testwait.Never(t, func() bool { return f.trustOf(commit) == model.TrustClean }, heldFor, 100*time.Millisecond, "%s: %s", commit, why)
}

func TestASecondWithdrawalFromAnotherHeadReplacesTheFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newTrustFixture(t, 100, 1000, "main", "release")
		graph := fixture.graph
		graph.move("main", graph.commit("", "a1", "a2", "a3"))
		graph.move("release", graph.commit("", "r1"))
		fixture.run(t)
		fixture.awaitTrust(t, "a3", model.TrustClean)
		fixture.withdrawFrom(t, "main", "a3") // a force push's publication fails: the mirror stays at a3
		fixture.trust.Ended(fixture.project, service.OriginFetch{})
		fixture.awaitTrust(t, "r1", model.TrustClean)

		graph.mutex.Lock()
		graph.gate = make(chan struct{})
		graph.mutex.Unlock()
		graph.drainStarts()
		graph.move("main", graph.commit("a1", "b2")) // published at b2, its build held
		fixture.trust.Ended(fixture.project, service.OriginFetch{})
		testapplication.Receive(t, graph.started, testapplication.AwaitDeadline, "b2's build")
		fixture.withdrawFrom(t, "main", "b2") // the next force push's publication fails too: the mirror stays at b2
		close(graph.gate)
		fixture.trust.Ended(fixture.project, service.OriginFetch{})

		fixture.awaitTrust(t, "r1", model.TrustClean)
		fixture.never(t, "b2", "never built from the newer head it was withdrawn from")
	})
}

func TestABranchBuiltAtAnotherHeadIsWithdrawnNoMore(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000)
	graph := fixture.graph
	graph.move("main", graph.commit("", "a1", "a2", "a3"))
	fixture.run(t)
	fixture.awaitTrust(t, "a3", model.TrustClean)

	fixture.withdrawFrom(t, "main", "a3") // reset back to a1, published
	graph.move("main", "a1")
	fixture.trust.Ended(fixture.project, service.OriginFetch{})
	fixture.awaitTrust(t, "a1", model.TrustClean)
	graph.move("main", "a3") // the same commits pushed forward again
	fixture.trust.Ended(fixture.project, service.OriginFetch{})

	fixture.awaitTrust(t, "a3", model.TrustClean)
}

func TestAWithdrawalWithoutAnIndexOfTheProjectStillHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newTrustFixture(t, 100, 1000, "main", "release")
		fixture.projects.failures = 1 // the period's first reconcile fails and waits on the ladder
		graph := fixture.graph
		graph.move("main", graph.commit("", "a1", "a2", "a3"))
		graph.move("release", graph.commit("", "r1"))
		fixture.withdrawFrom(t, "main", "a3") // before the run: no index of the project yet
		fixture.run(t)

		fixture.awaitTrust(t, "r1", model.TrustClean)
		fixture.never(t, "a3", "withdrawn while the index did not hold the project")
	})
}

func TestAWithdrawalOutlivesTheLeadingPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		periods := &leadingPeriods{}
		fixture := newTrustFixtureLeading(t, periods, 100, 1000, "main", "release")
		graph := fixture.graph
		graph.move("main", graph.commit("", "a1", "a2", "a3"))
		graph.move("release", graph.commit("", "r1"))
		fixture.run(t)
		fixture.awaitTrust(t, "a3", model.TrustClean)
		fixture.withdrawFrom(t, "main", "a3") // the publication fails: the mirror stays at a3

		periods.pauseOnce()

		fixture.awaitTrust(t, "r1", model.TrustClean) // the next period built afresh
		fixture.never(t, "a3", "the next period keeps the withdrawal")
		fixture.never(t, "a1", "the next period keeps the withdrawal")
	})
}

func TestASuccessfulProtectedStepLiftsAWithdrawalWhoseHeadTheOriginShowsAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newTrustFixture(t, 100, 1000)
		graph := fixture.graph
		graph.move("main", graph.commit("", "a1", "a2", "a3"))
		fixture.run(t)
		fixture.awaitTrust(t, "a3", model.TrustClean)
		fixture.withdrawFrom(t, "main", "a3") // a force push's publication fails
		fixture.trust.Ended(fixture.project, service.OriginFetch{Steps: map[service.MirrorStep]service.StepOutcome{
			service.MirrorStepProtected: {Outcome: service.OutcomeFailed},
		}})
		fixture.never(t, "a3", "a failed step lifts nothing")

		// The force push is undone on the origin: the next fetch finds main at a3, unchanged.
		fixture.trust.Ended(fixture.project, service.OriginFetch{Steps: map[service.MirrorStep]service.StepOutcome{
			service.MirrorStepProtected: {Outcome: service.OutcomeUnchanged},
		}})

		fixture.awaitTrust(t, "a3", model.TrustClean)
	})
}

func TestAMoveBackThatBypassedTheWithdrawalIsRebuilt(t *testing.T) {
	fixture := newTrustFixture(t, 100, 1000)
	graph := fixture.graph
	graph.move("main", graph.commit("", "m1", "m2", "m3"))
	fixture.run(t)
	fixture.awaitTrust(t, "m3", model.TrustClean)

	graph.move("main", "m1") // moved back to an ancestor with no withdrawal: `m1 ^m3` walks nothing
	fixture.trust.Ended(fixture.project, service.OriginFetch{})

	fixture.awaitTrust(t, "m3", model.TrustSnapshot)
	require.Equal(t, model.TrustSnapshot, fixture.lookup(t, "m2"))
	require.Equal(t, model.TrustClean, fixture.lookup(t, "m1"))
}

// With standbys a new period's index waits for the first fetch of the origin (B166): the mirror a
// new leader finds may be seconds old.
func TestAnIndexWaitsForTheFirstFetchWithStandbys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newTrustFixtureWith(t, &leadingOnce{}, true, [2]int{100, 1000})
		fixture.graph.move("main", fixture.graph.commit("", "a1", "a2"))
		fixture.run(t)
		testwait.Never(t, func() bool { return fixture.trustOf("a2") != model.TrustSnapshot }, heldFor, 100*time.Millisecond)

		fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 1})

		fixture.awaitTrust(t, "a2", model.TrustClean)
	})
}

// The end of a fetch of an earlier leading period, cancelled at its loss, says nothing about this
// one: the mirror may be older than a push the former leader took.
func TestAFetchOfAFormerPeriodMarksNothingAsFetched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newTrustFixtureWith(t, &leadingOnce{}, true, [2]int{100, 1000})
		fixture.graph.move("main", fixture.graph.commit("", "a1", "a2"))
		fixture.run(t)

		fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 1, PeriodEnded: func() bool { return true }})

		testwait.Never(t, func() bool { return fixture.trustOf("a2") != model.TrustSnapshot }, heldFor, 100*time.Millisecond)
		fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 1, PeriodEnded: func() bool { return false }})
		fixture.awaitTrust(t, "a2", model.TrustClean)
	})
}

// With standbys every rebuild waits for the project's first fetch of the leading period, and the
// one after a change of the origin for a fetch of the new origin.
func TestNoRebuildRunsBeforeTheFirstFetchWithStandbys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newTrustFixtureWith(t, &leadingOnce{}, true, [2]int{100, 1000})
		fixture.graph.move("main", fixture.graph.commit("", "a1", "a2"))
		fixture.run(t)
		never := func() {
			testwait.Never(t, func() bool { return fixture.trustOf("a2") != model.TrustSnapshot }, heldFor, 100*time.Millisecond)
		}

		fixture.trust.Rebuild(fixture.project)
		never()
		fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 1})
		fixture.awaitTrust(t, "a2", model.TrustClean)

		fixture.trust.Drop(fixture.project)
		fixture.trust.Rebuild(fixture.project)
		never()
		fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 1})
		fixture.awaitTrust(t, "a2", model.TrustClean)
	})
}

// The end of an older origin's fetch says nothing about the newer origin, and neither does a
// reconcile retried since before the change: nothing is installed before a fetch of the new one.
func TestNothingOfAnOlderOriginsFetchIsInstalledForTheNewOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newTrustFixtureWith(t, &leadingOnce{}, true, [2]int{100, 1000})
		fixture.graph.move("main", fixture.graph.commit("", "a1", "a2"))
		fixture.run(t)
		never := func() {
			testwait.Never(t, func() bool { return fixture.trustOf("a2") != model.TrustSnapshot }, heldFor, 100*time.Millisecond)
		}
		fixture.projects.mutex.Lock()
		fixture.projects.failures = 3 // the reconcile of the fetch's end fails, its retries wait
		fixture.projects.mutex.Unlock()
		fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 1})

		fixture.trust.Drop(fixture.project)
		fixture.projects.change(func(project *model.Project) { project.OriginGeneration = 2 })
		never()

		fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 1})
		never()

		fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 2})
		fixture.awaitTrust(t, "a2", model.TrustClean)
	})
}

// Without standbys a fetch's end is taken as ever, whatever it says of its period.
func TestWithoutStandbysTheEndOfAFetchIsTakenAsEver(t *testing.T) {
	fixture := newTrustFixtureWith(t, &leadingOnce{}, false, [2]int{100, 1000})
	fixture.graph.move("main", fixture.graph.commit("", "a1"))
	fixture.run(t)
	fixture.trust.Rebuild(fixture.project)
	fixture.awaitTrust(t, "a1", model.TrustClean)
	fixture.graph.move("main", fixture.graph.commit("a1", "a2"))

	fixture.trust.Ended(fixture.project, service.OriginFetch{Generation: 1, PeriodEnded: func() bool { return true }})

	fixture.awaitTrust(t, "a2", model.TrustClean)
}
