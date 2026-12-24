package origin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// A request's failure that followed from git hanging up is not the session's; one the origin's
// side brought is, and so is one after the session itself ended.
func TestWhatFollowsFromGitHangingUp(t *testing.T) {
	t.Parallel()
	ended, stop := context.WithCancel(t.Context())
	stop()
	failed := errors.New("the origin's answer stopped")
	for name, test := range map[string]struct {
		requestGone, sessionEnded bool
		err                       error
		recorded                  bool
	}{
		"git took no more of the answer": {err: fmt.Errorf("%w: broken pipe", errWriteToGit)},
		"git's request is gone":          {requestGone: true, err: failed},
		"the origin failed":              {err: failed, recorded: true},
		"the session ended first":        {requestGone: true, sessionEnded: true, err: failed, recorded: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			state := func(over bool) context.Context {
				if over {
					return ended
				}
				return t.Context()
			}
			session := &Session{ended: state(test.sessionEnded).Err}
			request, err := http.NewRequestWithContext(state(test.requestGone), http.MethodPost, "http://example.com/git-upload-pack", nil)
			require.NoError(t, err)

			session.failUnlessHungUp(request, test.err)

			require.Equal(t, test.recorded, session.Failure() != nil, "%v", session.Failure())
		})
	}
}
