package agent

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

func TestTheReportSaysWhereEachPullStands(t *testing.T) {
	t.Parallel()
	const other = "registry.example.com/other:1"
	driven := newPuller(t)
	var during []protocol.PoolPull
	driven.changed = func() {
		if during == nil {
			during = driven.states(lacking(sandbox, other, "sandbox:local"))
		}
	}
	driven.host.failing = errors.New("denied:\n" + strings.Repeat("é", 200))

	driven.look([]targetImage{{reference: sandbox, lacking: true}, {reference: other, lacking: true}})
	driven.pass(context.Background())
	after := driven.states(lacking(sandbox))

	require.Equal(t, []string{protocol.PullPulling, protocol.PullQueued, protocol.PullRetrying},
		[]string{during[0].State, during[1].State, during[2].State})
	require.Nil(t, during[2].RetryAt, "a name without a registry is never tried")
	require.Equal(t, protocol.PullRetrying, after[0].State)
	require.Equal(t, 1, after[0].Failures)
	require.Equal(t, driven.clock.Add(time.Minute), *after[0].RetryAt)
	require.LessOrEqual(t, len(after[0].Reason), protocol.MaximumPullReason)
	require.NotContains(t, after[0].Reason, "\n")
	require.Contains(t, after[0].Reason, "denied")
}

func lacking(images ...string) []targetImage {
	looked := make([]targetImage, 0, len(images))
	for _, image := range images {
		looked = append(looked, targetImage{reference: image, lacking: true})
	}
	return looked
}

func TestTheImageBeingPulledIsSaidThoughItsLookupFailed(t *testing.T) {
	t.Parallel()
	const other = "registry.example.com/other:1"
	driven := newPuller(t)
	var during []protocol.PoolPull
	driven.changed = func() {
		if during == nil { // neither lacking nor present: the lookups failed
			during = driven.states([]targetImage{{reference: sandbox}, {reference: other}})
		}
	}

	driven.look(lacking(sandbox))
	driven.pass(context.Background())

	require.Len(t, during, 1)
	require.Equal(t, sandbox, during[0].Image)
	require.Equal(t, protocol.PullPulling, during[0].State)
}

func TestAPullsReasonSaysTheCauseAndNoSecretOfAURL(t *testing.T) {
	t.Parallel()
	image := "registry.example.com/team/sandbox@sha256:" + strings.Repeat("a", 64)
	failure := errors.New("pull image " + image + `: Error response from daemon: failed to resolve reference "` + image +
		`": Head "https://user:token@blobs.example.com/a/b?X-Amz-Signature=secret#part": denied`)

	require.Equal(t, `Head "https://blobs.example.com/a/b": denied`, pullReason(failure, image))
	require.LessOrEqual(t, len(pullReason(errors.New(strings.Repeat("é", 200)), image)), protocol.MaximumPullReason)
}

// The last word of a pull stays in the report while its lookup fails.
func TestAFailedLookupDoesNotHideAKnownPull(t *testing.T) {
	t.Parallel()
	const queued = "registry.example.com/other:1"
	driven := newPuller(t)
	driven.host.failing = errors.New("denied")
	driven.look(lacking(sandbox, queued))
	driven.pass(context.Background())
	require.Len(t, driven.states(lacking(sandbox, queued)), 2)

	for range 2 {
		unanswered := driven.states([]targetImage{{reference: sandbox}, {reference: queued}})
		require.Len(t, unanswered, 2)
		require.Equal(t, queued, unanswered[0].Image, "never tried, so due first")
		require.Equal(t, protocol.PullRetrying, unanswered[1].State)
	}
	require.Empty(t, driven.states([]targetImage{{reference: sandbox, present: true}}))
	require.Empty(t, driven.states([]targetImage{{reference: sandbox}}), "what was seen present is not lacking")
}

func TestThePullUnderWayIsSaidThoughNoTargetNamesItAnyMore(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	var during []protocol.PoolPull
	driven.changed = func() {
		if during == nil {
			during = driven.states(lacking("registry.example.com/new:1"))
		}
	}

	driven.look(lacking(sandbox))
	driven.pass(context.Background())

	require.Len(t, during, 2)
	require.Equal(t, sandbox, during[0].Image)
	require.Equal(t, protocol.PullPulling, during[0].State)
	require.Empty(t, driven.states(nil), "until it ends")
}

func TestTheNextAttemptKeepsTheLastReason(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	driven.host.failing = errors.New("denied")
	driven.look(lacking(sandbox))
	driven.pass(context.Background())
	var during []protocol.PoolPull
	driven.changed = func() {
		if during == nil {
			during = driven.states(lacking(sandbox))
		}
	}
	driven.clock = driven.clock.Add(time.Hour)
	driven.pass(context.Background())

	require.Equal(t, protocol.PullPulling, during[0].State)
	require.Equal(t, "denied", during[0].Reason)
}

func TestAReportNamesABoundedNumberOfPulls(t *testing.T) {
	t.Parallel()
	driven := newPuller(t)
	images := []string{}
	for index := range protocol.MaximumPulls + 10 {
		images = append(images, "registry.example.com/a:"+strconv.Itoa(index))
	}
	var during []protocol.PoolPull
	driven.changed = func() {
		if during == nil {
			during = driven.states(lacking(images...))
		}
	}
	last := images[len(images)-1]
	driven.look(lacking(last))
	driven.pass(context.Background())

	require.Len(t, during, protocol.MaximumPulls)
	require.Equal(t, last, during[0].Image, "the active one first")
	require.Equal(t, images[0], during[1].Image)
}

func TestAnApostropheDoesNotEndAURL(t *testing.T) {
	t.Parallel()
	reason := pullReason(errors.New("Get https://blobs.example.com/team's/blob?signature=hidden denied"), sandbox)

	require.NotContains(t, reason, "hidden")
	require.Contains(t, reason, "denied")
}
