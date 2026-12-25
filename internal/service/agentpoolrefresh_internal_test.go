package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// readOnSecondTry is a pool whose first read of the projects fails.
type readOnSecondTry struct{ reads int }

func (r *readOnSecondTry) ImagesEachPageWithin(context.Context, repository.PageBound) ([]model.ProjectImage, error) {
	if r.reads++; r.reads == 1 {
		return nil, errors.New("the database does not answer")
	}
	return []model.ProjectImage{{Name: "shop", Image: "example.com/sandbox:1"}}, nil
}

// A refresh of the pool's targets that failed is tried again by itself: no change of a project
// need come first.
func TestAFailedReadOfThePoolsTargetsIsTriedAgain(t *testing.T) {
	t.Parallel()
	hub := &AgentHub{pool: &agentPool{projects: &readOnSecondTry{}}, emitter: wideevent.EmitterFunc(func(*wideevent.Event) {})}
	ctx, cancel := context.WithCancel(t.Context())
	var refreshing sync.WaitGroup
	defer refreshing.Wait()
	defer cancel()
	wake := make(chan struct{}, 1)
	refreshing.Go(func() { hub.refreshPoolUntil(ctx, wake) })

	signal(wake)

	require.Eventually(t, func() bool {
		targets, _ := hub.pool.Targets()
		return len(targets) == 1
	}, 30*time.Second, 50*time.Millisecond)
}
