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
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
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
	walked := 0
	for commit := head; commit != "" && commit != stop; commit = g.parents[commit] {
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

func (p *trustProjects) MirroredIDs(context.Context) ([]uuid.UUID, error) {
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
	fixture := &trustFixture{locks: service.NewProjectLocks(), graph: newMirrorGraph(), project: uuid.New()}
	fixture.projects = &trustProjects{project: model.Project{
		ID: fixture.project, Name: "mirrored", OriginURL: new("https://example.com/a.git"), OriginGeneration: 1,
		OriginSettings: model.OriginSettings{DefaultBranch: new("main"), ProtectedBranches: protected},
	}}
	trust, err := service.NewTrustService(&service.TrustServiceOptions{
		Locks: fixture.locks, Walker: fixture.graph, Projects: fixture.projects, Leadership: leadership, Emitter: &testapplication.Events{},
		MaximumPerBranch: perBranch, MaximumPerProject: perProject, RetryLadder: []time.Duration{20 * time.Millisecond},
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
	graph.move("main", "y2") // a rewrite back: the publication withdraws main from y3, then fails
	unlock, err := fixture.locks.Lock(t.Context(), fixture.project)
	require.NoError(t, err)
	fixture.trust.Withdraw(fixture.project, map[string]string{"main": "y2"})
	unlock()
	close(graph.gate) // the walk ends, is discarded by the withdrawal and queued again

	fixture.trust.Ended(fixture.project, service.OriginFetch{}) // the failed fetch's end
	fixture.awaitTrust(t, "z1", model.TrustClean)
	require.Never(t, func() bool { return fixture.trustOf("y2") == model.TrustClean }, 200*time.Millisecond, 10*time.Millisecond,
		"neither the requeued walk nor the fetch's end builds main from the head it was withdrawn from")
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

func (p twoProjects) MirroredIDs(context.Context) ([]uuid.UUID, error) { return p.ids, nil }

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
	testapplication.Receive(t, graph.started, testapplication.AwaitDeadline, "the first walk") // the others queue behind it
	time.Sleep(50 * time.Millisecond)                                                          // both projects reconciled meanwhile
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
