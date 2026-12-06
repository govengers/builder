package controller

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"
)

// An armed interrupter ends a silent full-duplex read of the body at once, the answer is still
// written, and the interrupt is on the request's event (B66).
func TestAnInterrupterEndsASilentBodysRead(t *testing.T) {
	t.Parallel()
	events := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		we := wideevent.Begin(wideevent.EmitterFunc(func(event *wideevent.Event) { events <- event.FieldsMap() }), "test.request")
		defer we.Emit()
		controller := http.NewResponseController(writer)
		require.NoError(t, controller.EnableFullDuplex())
		interrupter := newBodyInterrupter(controller, we)
		defer interrupter.disarm()
		read := make(chan error, 1)
		go func() {
			_, err := io.ReadAll(request.Body)
			read <- err
		}()
		time.AfterFunc(200*time.Millisecond, interrupter.interrupt)
		select {
		case err := <-read:
			require.Error(t, err, "the read's deadline passed")
		case <-time.After(10 * time.Second):
			t.Error("the silent body's read never ended")
		}
		_, _ = io.WriteString(writer, "answer")
	}))
	t.Cleanup(server.Close)
	body, client := io.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	go func() { _, _ = io.WriteString(client, "the start of a pack") }() // then silent
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, body)
	require.NoError(t, err)
	response, err := server.Client().Do(request)
	require.NoError(t, err)
	answer, err := io.ReadAll(response.Body)
	require.NoError(t, errors.Join(err, response.Body.Close()))
	require.Equal(t, "answer", string(answer), "the write deadline is untouched")
	event := <-events
	require.Equal(t, true, event["git"].(map[string]any)["input_interrupted"])
}

// An interrupt after the handler disarmed does nothing: the next request on the kept-alive
// connection is read whole.
func TestAnInterruptAfterTheHandlerTouchesNoLaterRequest(t *testing.T) {
	t.Parallel()
	interrupters := make(chan *bodyInterrupter, 2)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		interrupter := newBodyInterrupter(http.NewResponseController(writer), wideevent.Begin(wideevent.EmitterFunc(func(*wideevent.Event) {}), "test.request"))
		defer interrupter.disarm()
		read, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(writer, err.Error(), http.StatusBadRequest)
			return
		}
		interrupters <- interrupter
		_, _ = writer.Write(read)
	}))
	t.Cleanup(server.Close)
	reused := false
	post := func(body string) string {
		trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused }}
		request, err := http.NewRequestWithContext(httptrace.WithClientTrace(context.WithoutCancel(t.Context()), trace), http.MethodPost, server.URL, strings.NewReader(body))
		require.NoError(t, err)
		response, err := server.Client().Do(request)
		require.NoError(t, err)
		answer, err := io.ReadAll(response.Body)
		require.NoError(t, errors.Join(err, response.Body.Close()))
		return string(answer)
	}
	require.Equal(t, "first", post("first"))
	(<-interrupters).interrupt() // late: the handler returned and disarmed
	require.Equal(t, "second", post("second"), "the next request is read whole")
	require.True(t, reused, "on the same connection")
}
