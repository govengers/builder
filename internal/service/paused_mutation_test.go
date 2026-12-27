package service_test

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/testapplication"
)

// A mutation that waits for a database that swallows everything is ended by neither its caller nor
// the pause's fence, since livewire runs it apart from its request: the close of the pause's
// sessions ends it, and it answers the pause's 503.
func TestAMutationThatWaitsForASilentDatabaseAnswers503(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	proxy := testapplication.NewSwallowingProxy(t)
	resumes := make(gate)
	var armed atomic.Bool // read by every session's goroutine
	armed.Store(true)
	writing := make(chan string, 1)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, WrapDial: proxy.Redirect,
		Execution: testapplication.ExecutionOptions{Idle: true},
		BeforeStatement: func(connection *pgx.Conn, statement string) {
			// only the test's one request inserts a project
			if strings.Contains(statement, "INSERT INTO projects") && armed.CompareAndSwap(true, false) {
				proxy.Swallow()
				writing <- connection.PgConn().Conn().LocalAddr().String()
			}
		},
	})
	t.Cleanup(proxy.Close) // first: the application's end waits for every session
	ctx, cancel := context.WithTimeout(t.Context(), database.CommitTimeout+30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, application.Server.URL+"/api/v1/projects", bytes.NewReader([]byte(
		`{"name":"builder","image":"example.com/sandbox:1","recipes":[{"name":"check","command":["true"],"timeoutSeconds":60,"kind":"check"}]}`)))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+testapplication.AdminKey)
	request.Header.Set("Content-Type", "application/json")
	type answer struct {
		status     int
		retryAfter string
		err        error
	}
	answered := make(chan answer, 1)
	go func() {
		response, err := application.Server.Client().Do(request)
		if err != nil {
			answered <- answer{err: err}
			return
		}
		answered <- answer{response.StatusCode, response.Header.Get("Retry-After"), response.Body.Close()}
	}()

	session := testapplication.Receive(t, writing, 30*time.Second, "the mutation's write")
	for testapplication.Receive(t, proxy.Sent(), 30*time.Second, "the write's sending") != session {
		continue
	}
	terminateLockSession(t, observer, application.Leader)

	got := testapplication.Receive(t, answered, database.CommitTimeout+20*time.Second, "the mutation's answer")
	require.NoError(t, got.err)
	require.Equal(t, http.StatusServiceUnavailable, got.status)
	require.Equal(t, "1", got.retryAfter)
	application.Events.AwaitFields(t, map[string]string{"name": "leadership.sessions_cut"})
	close(resumes)
}
