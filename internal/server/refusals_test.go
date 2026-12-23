package server_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/prometheusadapter"
	"github.com/govengers/telemetry"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/testapplication"
)

// line is what a test reads of an event's JSON line.
type line struct {
	Level   string `json:"level"`
	Outcome string `json:"outcome"`
	Error   string `json:"error"`
	Request struct {
		Path string `json:"path"`
	} `json:"request"`
}

// lines hands every event's JSON line, as the server writes it, to the channel it answers.
func lines(t *testing.T) (wideevent.Emitter, <-chan line) {
	t.Helper()
	written := make(chan line, 16)
	return wideevent.EmitterFunc(func(we *wideevent.Event) {
		var buffer bytes.Buffer
		wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: server.NewRefusalLevels(&buffer)}).Emit(we)
		var decoded line
		if err := json.Unmarshal(buffer.Bytes(), &decoded); err != nil {
			t.Error(err)
		}
		written <- decoded
	}), written
}

// levels are the level and outcome of a failure by the status it was answered with.
var levels = []struct {
	status         int
	level, outcome string
}{
	{http.StatusUnauthorized, "warn", "failure"},
	{http.StatusForbidden, "warn", "failure"},
	{http.StatusNotFound, "warn", "failure"},
	{http.StatusConflict, "warn", "failure"},
	{http.StatusUnprocessableEntity, "warn", "failure"},
	{http.StatusTooManyRequests, "warn", "failure"},
	{http.StatusInternalServerError, "error", "failure"},
	{http.StatusServiceUnavailable, "error", "failure"},
}

func TestARequestsLevelSaysWhoCausedItsFailure(t *testing.T) {
	t.Parallel()
	emitter, written := lines(t)
	application := testapplication.New(t, postgres, func(options *server.Options) {
		options.Emitter = emitter
		options.Public = func(router gin.IRouter) {
			router.GET("/fails/:status", func(ginContext *gin.Context) {
				status, _ := strconv.Atoi(ginContext.Param("status"))
				wideevent.FromContext(ginContext.Request.Context()).Failure(errors.New("failed"))
				ginContext.Status(status)
			})
			router.GET("/panics", func(ginContext *gin.Context) {
				ginContext.String(http.StatusNotFound, "answered")
				panic("after the answer")
			})
		}
	})
	await := func(path string) line {
		get(t, application, path, "")
		for event := range written {
			if event.Request.Path == path {
				return event
			}
		}
		return line{}
	}
	for _, testCase := range levels {
		path := "/fails/" + strconv.Itoa(testCase.status)
		event := await(path)
		require.Equal(t, testCase.level, event.Level, path)
		require.Equal(t, testCase.outcome, event.Outcome, path)
		require.Equal(t, "failed", event.Error, "the event keeps its error: "+path)
	}
	unauthenticated := await("/api/v1/runs")
	require.Equal(t, "warn", unauthenticated.Level)
	require.Equal(t, "failure", unauthenticated.Outcome)
	require.NotEmpty(t, unauthenticated.Error)
	require.Equal(t, "error", await("/panics").Level, "a panic is the server's, whatever was answered before")
}

func TestASocketUnitsLevelSaysWhoCausedItsFailure(t *testing.T) {
	t.Parallel()
	emitter, written := lines(t)
	metrics, err := prometheusadapter.New(&prometheusadapter.Options{Registerer: telemetry.NewRegistry(), Namespace: server.Namespace})
	require.NoError(t, err)
	observe, start := server.NewObserver(metrics, nil), server.NewUnitStarter(emitter, nil)
	unit := func(status int) line {
		ctx, finish := start(t.Context(), livewire.Unit{})
		observe(ctx, livewire.Outcome{Status: status, Err: errors.New("failed")})
		finish()
		return <-written
	}
	for _, testCase := range levels {
		event := unit(testCase.status)
		require.Equal(t, testCase.level, event.Level, testCase.status)
		require.Equal(t, testCase.outcome, event.Outcome, testCase.status)
	}
}
