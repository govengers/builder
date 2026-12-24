package replica_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/replica"
)

// handOver is the leader's question, with a bound.
func handOver(t *testing.T, leader *leading, within time.Duration) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), within)
	defer cancel()
	return leader.feed.HandOver(ctx)
}

// A standby acknowledges a leader's last mark once everything before it is on its disk, and only
// then (B166).
func TestAStandbyAcknowledgesOnlyWithEverythingBeforeTheMark(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	require.False(t, handOver(t, leader, 10*time.Second), "no follower: nothing to wait for")
	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)
	require.True(t, handOver(t, leader, 10*time.Second), "an idle standby has everything")

	// The last file is still on its way.
	content := "the last file"
	name := blobName(leader.project(t), content)
	released := make(chan struct{})
	meddle := func(_ http.ResponseWriter, request *http.Request) bool {
		if strings.HasSuffix(request.URL.Path, name) {
			<-released
		}
		return false
	}
	leader.meddle.Store(&meddle)
	leader.write(t, name, content)
	leader.feed.FilePut(name, int64(len(content)))
	require.False(t, handOver(t, leader, 500*time.Millisecond))

	close(released)
	require.True(t, handOver(t, leader, 10*time.Second))
	require.Contains(t, standby.contents(t), name)
}

// Only the value asked for now ends the wait, once: an old answer replayed ends nothing.
func TestAFormerValueEndsNothing(t *testing.T) {
	t.Parallel()
	leader := newLeading(t)
	lines := make(chan replica.Line, 100)
	ctx, cancel := context.WithCancel(context.Background())
	streamed := make(chan struct{})
	go func() {
		defer close(streamed)
		_ = leader.feed.Stream(ctx, func(line replica.Line) error { lines <- line; return nil })
	}()
	t.Cleanup(func() { cancel(); <-streamed })
	for (<-lines).Kind != replica.KindListed {
	}
	asked := func() (string, chan bool) {
		answered := make(chan bool, 1)
		go func() { answered <- handOver(t, leader, 2*time.Second) }()
		for {
			if line := <-lines; line.Mark != "" {
				return line.Mark, answered
			}
		}
	}

	former, answered := asked()
	require.True(t, leader.feed.Acknowledge(former))
	require.True(t, <-answered)
	require.False(t, leader.feed.Acknowledge(former), "once")

	current, answered := asked()
	require.NotEqual(t, former, current)
	require.False(t, leader.feed.Acknowledge(former))
	require.False(t, leader.feed.Acknowledge(""))
	require.False(t, <-answered)
}
