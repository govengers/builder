package service_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// leadingPeriods leads again at once after each pause the test makes, until Run's context ends.
type leadingPeriods struct {
	mutex sync.Mutex
	pause context.CancelFunc
}

func (l *leadingPeriods) WhileLeading(ctx context.Context, work func(ctx context.Context) error) error {
	for ctx.Err() == nil {
		leading, cancel := context.WithCancel(ctx)
		l.mutex.Lock()
		l.pause = cancel
		l.mutex.Unlock()
		_ = work(leading)
		cancel()
	}
	return nil
}

func (l *leadingPeriods) pauseOnce() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.pause()
}

// lingeringProjects are heldProjects whose fetch, once its leading period ended, ends only when
// the test closes former.
type lingeringProjects struct {
	*heldProjects
	former chan struct{}
}

func (p *lingeringProjects) ByID(ctx context.Context, id uuid.UUID) (*model.Project, error) {
	p.started <- id
	select {
	case <-p.release(id):
		return &model.Project{ID: id}, nil
	case <-ctx.Done():
		<-p.former
		return nil, ctx.Err()
	}
}

func TestAFetchOfAFormerLeadingPeriodChangesNothingOfTheCurrentOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		periods := &leadingPeriods{}
		var projects *lingeringProjects
		harness := newOriginHarnessWith(t, time.Millisecond, 1, func(options *service.OriginServiceOptions) {
			projects = &lingeringProjects{heldProjects: options.Projects.(*heldProjects), former: make(chan struct{})} //nolint:forcetypeassert // the harness's
			options.Projects, options.Leadership = projects, periods
		})
		project := uuid.New()
		waitForLeading(t, harness)
		harness.service.Request(project)
		harness.awaitStart(t) // the first period's fetch

		periods.pauseOnce()
		require.Eventually(t, func() bool { return harness.repositories.cleaned.Load() == 2 }, 10*time.Second, time.Millisecond, "the second period began")
		harness.service.Request(project)
		harness.awaitStart(t) // the second period's fetch
		close(projects.former)
		harness.events.Await(t, "project.id", project.String()) // the first period's fetch ended

		harness.service.Request(project)
		harness.requireNoStart(t) // the second period's fetch still runs: one at a time
		harness.service.Request(uuid.New())
		harness.requireNoStart(t) // and holds the global bound's one slot
		harness.projects.release(project) <- struct{}{}
		require.Equal(t, project, harness.awaitStart(t), "the pending flag starts at the fetch's end")
		harness.projects.release(project) <- struct{}{}
	})
}

func TestTheGlobalBoundRunsAtMostItsFetchesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		harness := newOriginHarness(t, time.Millisecond, 2)
		waitForLeading(t, harness)
		projects := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
		for _, project := range projects {
			harness.service.Request(project)
			time.Sleep(5 * time.Millisecond) //nolint:forbidigo // distinct times of asking
		}

		first, second := harness.awaitStart(t), harness.awaitStart(t)
		harness.requireNoStart(t)
		harness.projects.release(first) <- struct{}{}
		third := harness.awaitStart(t)

		require.ElementsMatch(t, projects, []uuid.UUID{first, second, third})
		require.Equal(t, projects[2], third, "the last to ask starts last")
		harness.projects.release(second) <- struct{}{}
		harness.projects.release(third) <- struct{}{}
	})
}

func TestAFetchEndsAtItsBudget(t *testing.T) {
	harness := newOriginHarnessWith(t, time.Millisecond, 4, func(options *service.OriginServiceOptions) {
		options.Limits.Budget = 200 * time.Millisecond
	})
	waitForLeading(t, harness)
	project := uuid.New()
	began := time.Now()
	harness.service.Request(project)
	harness.awaitStart(t) // never released

	ended := harness.events.Await(t, "project.id", project.String())

	require.GreaterOrEqual(t, time.Since(began), 200*time.Millisecond)
	require.Equal(t, "context deadline exceeded", ended["fetch"].(map[string]any)["error"]) //nolint:forcetypeassert // the event's shape
	harness.service.Request(project)
	require.Equal(t, project, harness.awaitStart(t), "the ended fetch left the admission")
	harness.projects.release(project) <- struct{}{}
}

func TestAFetchHoldsItsScratchQuotaInTheVolumesLedger(t *testing.T) {
	harness := newOriginHarness(t, time.Millisecond, 4)
	waitForLeading(t, harness)
	quota := model.NewFetchLimits(1).ScratchBytes
	harness.free.Store(2*quota + 1)
	project := uuid.New()
	harness.service.Request(project)
	harness.awaitStart(t)

	_, err := harness.room.Reserve(quota + 1) // a collection window, say
	require.ErrorIs(t, err, model.ErrNoRoom, "the running fetch holds its quota")
	harness.projects.release(project) <- struct{}{}
	require.Eventually(t, func() bool {
		release, err := harness.room.Reserve(quota + 1)
		if err != nil {
			return false
		}
		release()
		return true
	}, 10*time.Second, time.Millisecond, "its end gave the quota back")

	window, err := harness.room.Reserve(quota + 1)
	require.NoError(t, err)
	defer window()
	other := uuid.New()
	harness.service.Request(other)
	harness.events.Await(t, "fetch.outcome", "no_room") // the window holds what the fetch needs, none runs
}

func TestAFetchRefusedForRoomGoesStaleAfterTheLadder(t *testing.T) {
	harness := newOriginHarness(t, time.Millisecond, 4)
	waitForLeading(t, harness)
	harness.free.Store(0)
	project := uuid.New()

	harness.service.Request(project)

	harness.events.AwaitCount(t, "fetch.outcome", "no_room", 2) // the first and the ladder's one rung
	require.Eventually(t, func() bool {
		return !harness.service.StaleSince(project, service.MirrorStepProtected).IsZero() &&
			!harness.service.StaleSince(project, service.MirrorStepOther).IsZero()
	}, 10*time.Second, time.Millisecond, "both steps, as a refused fetch counts as failed in both")
}

func TestAFailureBeforeTheStepsGoesStaleAndAnOriginNoLongerMirroredIsNot(t *testing.T) {
	harness := newOriginHarness(t, time.Millisecond, 4)
	waitForLeading(t, harness)
	harness.projects.failing.Store(true)
	project := uuid.New()

	harness.service.Request(project)

	require.Eventually(t, func() bool {
		return !harness.service.StaleSince(project, service.MirrorStepProtected).IsZero()
	}, 10*time.Second, time.Millisecond)
	stale, found := staleSeconds(t, harness.registry, project, service.MirrorStepProtected)
	require.True(t, found)
	require.Eventually(t, func() bool {
		grown, _ := staleSeconds(t, harness.registry, project, service.MirrorStepProtected)
		return grown > stale
	}, 10*time.Second, 10*time.Millisecond, "the series grows while no fetch ends")

	harness.projects.failing.Store(false)
	harness.service.Request(project)
	harness.awaitStart(t)
	harness.projects.release(project) <- struct{}{} // the project has no mirrored origin (anymore)
	require.Eventually(t, func() bool {
		_, found := staleSeconds(t, harness.registry, project, service.MirrorStepProtected)
		return !found && harness.service.StaleSince(project, service.MirrorStepProtected).IsZero()
	}, 10*time.Second, time.Millisecond, "its stale series is deleted")
}

func TestAFailedReadOfTheMirroredProjectsIsTriedAgainWhileLeading(t *testing.T) {
	project := uuid.New()
	harness := newOriginHarnessWith(t, time.Millisecond, 4, func(options *service.OriginServiceOptions) {
		options.Projects.(*heldProjects).mirroredFailures.Store(2) //nolint:forcetypeassert // the harness's
	}, project)

	require.Equal(t, project, harness.awaitStart(t), "the third read succeeded")
	require.Len(t, harness.events.Matching("error", "the record is down"), 2)
	harness.projects.release(project) <- struct{}{}
}

// staleSeconds answers the value of builder_origin_stale_seconds{project,step} and whether the
// series exists.
func staleSeconds(t *testing.T, registry *prometheus.Registry, project uuid.UUID, step service.MirrorStep) (float64, bool) {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "builder_origin_stale_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["project"] == project.String() && labels["step"] == string(step) {
				return metric.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}
