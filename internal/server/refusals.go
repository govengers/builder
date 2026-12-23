package server

import (
	"encoding/json"
	"io"
	"net/http"
)

// NewRefusalLevels writes the JSON lines of the wide events to writer and gives the level "warn"
// to a failure the server did not cause: one answered with a 4xx status, over HTTP or to a
// socket's frame, and a standby's unreadiness (health.standby). The logger gives every outcome
// "failure" the level "error" and has no option for it, while LOG-002 records every error
// response as a failure: only the level changes here, the event keeps its outcome and error.
func NewRefusalLevels(writer io.Writer) io.Writer {
	return &refusalLevels{writer: writer}
}

type refusalLevels struct{ writer io.Writer }

// Write takes one event's line, as the JSON emitter writes each in a single call.
func (l *refusalLevels) Write(line []byte) (int, error) {
	restated, ok := asWarning(line)
	if !ok {
		return l.writer.Write(line)
	}
	if _, err := l.writer.Write(restated); err != nil {
		return 0, err
	}
	return len(line), nil
}

// asWarning is the line at level "warn", when it is a refusal at level "error". A panic stays an
// error, whatever was answered before it.
func asWarning(line []byte) ([]byte, bool) {
	var event struct {
		Level    string
		Panic    json.RawMessage
		Response struct{ Status int }
		Livewire struct{ Status int }
		Health   struct{ Standby bool }
	}
	if json.Unmarshal(line, &event) != nil || event.Level != "error" || event.Panic != nil {
		return nil, false
	}
	status := event.Response.Status
	if status == 0 {
		status = event.Livewire.Status // a socket's unit of work has no response of its own
	}
	refused := status >= http.StatusBadRequest && status < http.StatusInternalServerError
	if !refused && !event.Health.Standby {
		return nil, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(line, &fields) != nil {
		return nil, false
	}
	fields["level"] = json.RawMessage(`"warn"`)
	restated, err := json.Marshal(fields)
	if err != nil {
		return nil, false
	}
	return append(restated, '\n'), true
}
