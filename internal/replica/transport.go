package replica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// signing signs every request on its way to one leader, and ends one whose answer makes no
// progress.
type signing struct {
	signer *Signer
	to     Audience
	stall  time.Duration
	next   http.RoundTripper
}

var errStalled = errors.New("replica: the transfer made no progress")

// RoundTrip reads the request's body, signs and sends.
func (s signing) RoundTrip(request *http.Request) (*http.Response, error) {
	var body []byte
	if request.Body != nil {
		var err error
		body, err = io.ReadAll(io.LimitReader(request.Body, MaximumRequestBytes+1))
		if closeError := request.Body.Close(); err == nil {
			err = closeError
		}
		if err != nil {
			return nil, fmt.Errorf("replica: read the request to sign: %w", err)
		}
		if len(body) > MaximumRequestBytes {
			return nil, fmt.Errorf("replica: a request over %d bytes", MaximumRequestBytes)
		}
	}
	ctx, cancel := context.WithCancelCause(request.Context())
	watch := time.AfterFunc(s.stall, func() { cancel(errStalled) })
	signed := request.Clone(ctx)
	if request.Body != nil {
		signed.Body, signed.ContentLength, signed.TransferEncoding = io.NopCloser(bytes.NewReader(body)), int64(len(body)), nil
	}
	s.signer.Sign(signed, body, s.to)
	response, err := s.next.RoundTrip(signed)
	if err != nil {
		watch.Stop()
		cancel(nil)
		return nil, err
	}
	response.Body = &progressing{body: response.Body, watch: watch, stall: s.stall, cancel: cancel}
	return response, nil
}

// CloseIdleConnections closes what the transport keeps open: http.Client asks its transport for it.
func (s signing) CloseIdleConnections() {
	if next, ok := s.next.(interface{ CloseIdleConnections() }); ok {
		next.CloseIdleConnections()
	}
}

// progressing is an answer's body: every byte of it puts the end off.
type progressing struct {
	body   io.ReadCloser
	watch  *time.Timer
	stall  time.Duration
	cancel context.CancelCauseFunc
}

func (p *progressing) Read(data []byte) (int, error) {
	read, err := p.body.Read(data)
	if read > 0 {
		p.watch.Reset(p.stall)
	}
	return read, err //nolint:wrapcheck // io.EOF is the reader's to see
}

func (p *progressing) Close() error {
	p.watch.Stop()
	defer p.cancel(nil)
	return p.body.Close() //nolint:wrapcheck // the body's own
}

// transport reaches the leader asked directly, never through a proxy of the environment.
func (s *Signer) transport(asked Audience, stall time.Duration) http.RoundTripper {
	transport := http.DefaultTransport.(*http.Transport).Clone() //nolint:forcetypeassert // the default transport is one
	transport.Proxy = nil
	return signing{signer: s, to: asked, stall: stall, next: transport}
}
