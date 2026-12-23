package cli

import (
	"encoding/json"
	"errors"
	"io"

	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"

	"github.com/govengers/builder/internal/netfail"
)

// fate is what became of a failed attempt of a request that changes something.
type fate int

const (
	// neverSent: no server of this API took it, so it changed nothing: nothing was written to
	// it, or what came back proves the URL wrong.
	neverSent fate = iota
	// unknownFate: it went out and nothing says what became of it.
	unknownFate
	// answered: something answered, and that is the last word on this attempt.
	answered
)

// fateOf decides it, for an attempt that failed with err and was, or was not, sent: written whole
// to a connection.
func fateOf(err error, sent bool) fate {
	var (
		refusal     *client.Error
		interrupted *netfail.InterruptedError
		syntax      *json.SyntaxError
	)
	switch {
	case client.IsNotReplayable(err):
		return unknownFate // the transport's own resend met the attempt it repeats; a refusal by its type, so asked first
	case errors.As(err, &refusal):
		if refusal.Code == livewire.CodeInProgress || noServer(refusal) {
			return unknownFate // a paused server's commit, a proxy that lost its server
		}
		return answered
	case netfail.Unhealable(err):
		return neverSent
	case errors.As(err, &interrupted), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, errNoRun):
		return unknownFate // a success that did not arrive whole, or named no run
	case errors.As(err, &syntax):
		return answered
	case sent:
		return unknownFate
	}
	return neverSent
}
