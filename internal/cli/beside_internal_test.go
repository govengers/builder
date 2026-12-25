package cli

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sending is what one of the two requests does: it answers after its wait, never for a zero one.
type sending struct {
	after time.Duration
	err   error
}

func TestARequestBesideAnother(t *testing.T) {
	away := errors.New("away")
	refusal := func(status int) error { return &client.Error{Status: status} }
	refused, limited, broken := refusal(http.StatusConflict), refusal(http.StatusTooManyRequests), refusal(http.StatusInternalServerError)
	testCases := []struct {
		name          string
		first, second sending
		unsent, spent bool
		took          time.Duration
		requests      int32
		answered      string
		failure       error
	}{
		{name: "none for an answer in time", first: sending{after: 4 * time.Second}, took: 4 * time.Second, requests: 1, answered: "first"},
		{name: "one for a late answer, and the slow first one wins", first: sending{after: 8 * time.Second}, second: sending{after: 8 * time.Second}, took: 8 * time.Second, requests: 2, answered: "first"},
		{name: "answers for a first one that hangs", second: sending{after: time.Second}, took: 6 * time.Second, requests: 2, answered: "second"},
		{name: "one only, however long the answer takes", first: sending{after: 29 * time.Second}, took: 29 * time.Second, requests: 2, answered: "first"},
		{name: "none once the row sent its one", spent: true, first: sending{after: 12 * time.Second}, took: 12 * time.Second, requests: 1, answered: "first"},
		{name: "none before the request was written", unsent: true, first: sending{after: 12 * time.Second}, took: 12 * time.Second, requests: 1, answered: "first"},
		{name: "none after a failure in time", first: sending{after: time.Second, err: away}, took: time.Second, requests: 1, failure: away},
		{name: "outlasts the first one's failure", first: sending{after: 6 * time.Second, err: away}, second: sending{after: 2 * time.Second}, took: 7 * time.Second, requests: 2, answered: "second"},
		{name: "outlasts the second one's failure", first: sending{after: 9 * time.Second}, second: sending{after: time.Second, err: limited}, took: 9 * time.Second, requests: 2, answered: "first"},
		{name: "ends with the first one's final refusal", first: sending{after: 7 * time.Second, err: refused}, took: 7 * time.Second, requests: 2, failure: refused},
		{name: "keeps the first one's failure", first: sending{after: 9 * time.Second, err: away}, second: sending{after: time.Second, err: away}, took: 9 * time.Second, requests: 2, failure: away},
		{name: "keeps the first one's failure over a refusal only the second one heard", first: sending{after: 9 * time.Second, err: away}, second: sending{after: time.Second, err: refused}, took: 9 * time.Second, requests: 2, failure: away},
		{name: "keeps the first one's failure that the second one outlasts", first: sending{after: 6 * time.Second, err: away}, second: sending{after: 3 * time.Second, err: broken}, took: 8 * time.Second, requests: 2, failure: away},
		{name: "waits after the first one's rate limit", first: sending{after: 6 * time.Second, err: limited}, second: sending{after: 2 * time.Second}, took: 7 * time.Second, requests: 2, answered: "second"},
		{name: "waits after the first one's server failure", first: sending{after: 6 * time.Second, err: broken}, second: sending{after: 2 * time.Second}, took: 7 * time.Second, requests: 2, answered: "second"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				one := &second{ended: t.Context().Err}
				one.spent.Store(testCase.spent)
				current := &exchange{second: one}
				current.sent.Store(!testCase.unsent)
				ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), exchangeKey{}, current), 30*time.Second)
				defer cancel()
				var requests atomic.Int32
				began := time.Now()

				answered, err := beside(ctx, func(ctx context.Context) (string, error) {
					name, does := "first", testCase.first
					if requests.Add(1) > 1 {
						name, does = "second", testCase.second
					}
					var answers <-chan time.Time
					if does.after > 0 {
						answers = time.After(does.after)
					}
					select {
					case <-answers:
						return name, does.err
					case <-ctx.Done():
						return "", ctx.Err()
					}
				})

				assert.Equal(t, testCase.took, time.Since(began))
				assert.Equal(t, testCase.requests, requests.Load())
				require.ErrorIs(t, err, testCase.failure)
				if testCase.failure == nil {
					assert.Equal(t, testCase.answered, answered)
				}
			})
		})
	}
}

func TestNoRequestBesideAnotherOnceTheCallerGaveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		caller, giveUp := context.WithCancel(t.Context())
		giveUp()
		current := &exchange{second: &second{ended: caller.Err}}
		current.sent.Store(true)
		var requests atomic.Int32

		_, err := beside(context.WithValue(t.Context(), exchangeKey{}, current), func(context.Context) (string, error) {
			requests.Add(1)
			time.Sleep(12 * time.Second)
			return "", nil
		})

		require.NoError(t, err)
		assert.Equal(t, int32(1), requests.Load())
	})
}
