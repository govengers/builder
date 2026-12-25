package service_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// takenRemote says when receive-pack ended.
type takenRemote struct {
	*git.Repositories
	ended chan struct{}
}

func (r takenRemote) Receive(ctx context.Context, project, run uuid.UUID, input io.Reader, output io.Writer) error {
	err := r.Repositories.Receive(ctx, project, run, input, output)
	select {
	case r.ended <- struct{}{}:
	default: // one is told already
	}
	return err
}

// heldBack is the body of a push sent in chunks, between git and the server: everything git sent goes
// through, and then atEnd decides what becomes of the closing chunk and when.
type heldBack struct {
	io.ReadCloser
	start func()
	once  sync.Once
	atEnd func() error
}

func (h *heldBack) Read(data []byte) (int, error) {
	h.once.Do(h.start)
	read, err := h.ReadCloser.Read(data)
	switch {
	case !errors.Is(err, io.EOF):
		return read, err
	case read > 0:
		return read, nil // the end is told by the next read
	}
	return 0, h.atEnd()
}

// slowLink is a keeping server behind a link that treats the closing chunk of a push as atEnd
// says; ended is told when receive-pack ended.
func slowLink(t *testing.T, atEnd func(ended, answered <-chan struct{}) error) (kept *keeping, remote string, answered chan struct{}) {
	t.Helper()
	ended := make(chan struct{}, 1)
	answered = make(chan struct{})
	kept = newKeeping(t, testapplication.ExecutionOptions{IntakeRemote: func(remote *git.Repositories) service.Remote {
		return takenRemote{Repositories: remote, ended: ended}
	}}, 0)
	server, err := url.Parse(kept.application.Server.URL)
	require.NoError(t, err)
	link := httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(request *httputil.ProxyRequest) {
		request.SetURL(server)
		if request.In.ContentLength >= 0 {
			return // only a push past git's post buffer is sent in chunks
		}
		request.Out.Body = &heldBack{
			ReadCloser: request.In.Body,
			start: func() {
				select {
				case <-ended: // of the probe before it
				default:
				}
			},
			atEnd: func() error { return atEnd(ended, answered) },
		}
	}})
	t.Cleanup(link.Close)
	return kept, link.URL + "/git/builder.git", answered
}

// pushLarge requests a run and pushes a commit of more than git's post buffer to it through
// remote.
func (k *keeping) pushLarge(t *testing.T, remote string) (run uuid.UUID, output string, err error) {
	t.Helper()
	k.caller.Write("large", randomContent(t, 3<<20))
	requested, commit := k.request(t), k.snapshot(t, "")
	output, err = k.caller.Push(remote, requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	return requested.ID, output, err
}

// received is what the event of the request that brought the run's push says of git: not the
// event of the probe git sends before a large push.
func (k *keeping) received(t *testing.T, run uuid.UUID) (said map[string]any) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, event := range k.application.Events.Matching("name", "http.request") {
			git, _ := event["git"].(map[string]any)
			if body, _ := git["request_bytes"].(int64); body > 1<<20 && fmt.Sprint(event["run"].(map[string]any)["id"]) == run.String() {
				said = git
				return true
			}
		}
		return false
	}, longPastTheEnd, 20*time.Millisecond, "the event of the push")
	return said
}

// longPastTheEnd is far more than the server waits for the end of a body.
const longPastTheEnd = 30 * time.Second

// receive-pack ends with the pack's last byte, maybe before the server read the body's end. The
// server waits for it: the push is taken and kept, and its connection is not cut.
func TestAKeptPushWhoseBodyEndsLateIsTaken(t *testing.T) {
	t.Parallel()
	kept, remote, _ := slowLink(t, func(ended, _ <-chan struct{}) error {
		<-ended
		time.Sleep(500 * time.Millisecond) //nolint:forbidigo // the lateness is what is tested
		return io.EOF
	})

	run, output, err := kept.pushLarge(t, remote)

	require.NoError(t, err, output)
	require.Equal(t, model.RunStateQueued, kept.run(t, run).State)
	require.NotContains(t, kept.received(t, run), "input_interrupted", "the body was read to its end")
	kept.replay(t, standbyRepositories(t), kept.run(t, run))
}

// A body that does not end within the server's wait is cut off by the server, which ends the
// request's context. That is no sign that the client left: the push is kept all the same.
func TestAKeptPushWhoseBodyNeverEndsIsTaken(t *testing.T) {
	t.Parallel()
	kept, remote, answered := slowLink(t, func(_, answered <-chan struct{}) error {
		select {
		case <-answered:
		case <-time.After(longPastTheEnd): //nolint:forbidigo // the lateness is what is tested
		}
		return io.EOF
	})

	run, output, err := kept.pushLarge(t, remote)
	close(answered)

	require.NoError(t, err, output)
	require.Equal(t, model.RunStateQueued, kept.run(t, run).State)
	require.Equal(t, true, kept.received(t, run)["input_interrupted"])
	kept.replay(t, standbyRepositories(t), kept.run(t, run))
}

// A client that leaves before the body's end, also once receive-pack has all it needs, gets no
// run: nothing is stored and nothing queued. The same push again, over a link that holds, is
// stored and queued once.
func TestAClientThatLeavesBeforeItsBodyEndsGetsNoRunUntilItPushesAgain(t *testing.T) {
	t.Parallel()
	kept, remote, _ := slowLink(t, func(ended, _ <-chan struct{}) error {
		<-ended
		return errors.New("the client is gone") // the link drops the connection
	})
	kept.caller.Write("large", randomContent(t, 3<<20))
	requested, commit := kept.request(t), kept.snapshot(t, "")

	output, err := kept.caller.Push(remote, requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)

	require.Error(t, err, output)
	kept.received(t, requested.ID)
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
	kept.requireNoPack(t, requested.ID)

	output, err = kept.try(t, requested, commit)

	require.NoError(t, err, output)
	require.NotContains(t, output, "Everything up-to-date", "the push is sent again, not taken for done")
	require.Equal(t, model.RunStateQueued, kept.run(t, requested.ID).State)
	var headers, receives int
	require.NoError(t, kept.application.Pool.QueryRow(t.Context(),
		`SELECT (SELECT count(*) FROM pushed_packs WHERE run_id = $1), (SELECT count(DISTINCT receive_id) FROM pushed_pack_chunks)`,
		requested.ID).Scan(&headers, &receives))
	require.Equal(t, []int{1, 1}, []int{headers, receives}, "stored once, nothing left of the push that was cut")
	kept.replay(t, standbyRepositories(t), kept.run(t, requested.ID))
}
