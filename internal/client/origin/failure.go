package origin

import (
	"errors"
	"fmt"
	"time"
)

// Reason is why the relay refused a request or ended an answer (B116's
// builder_origin_relay_refused_total{reason}).
type Reason string

// The reasons, a closed set (MET-004).
const (
	// ReasonDumb: a request of the dumb protocol, or an info/refs answer that is not the smart
	// advertisement, on which git would fall back to the dumb walker.
	ReasonDumb Reason = "dumb"
	// ReasonPath: any other path or method.
	ReasonPath Reason = "path"
	// ReasonContentType: an upload-pack answer of another content type.
	ReasonContentType Reason = "content_type"
	// ReasonEncoding: an answer with a content encoding; the relay asks for identity, so its
	// counts are of the bytes git receives.
	ReasonEncoding Reason = "encoding"
	// ReasonBytes: a request of git over its bound, or the session's answers over theirs.
	ReasonBytes Reason = "bytes"
	// ReasonStall: no byte of an answer for the stall window, its head included.
	ReasonStall Reason = "stall"
	// ReasonRedirect: an answer that came from another URL than the relay sent to; the relay
	// follows no redirect, whatever its client does.
	ReasonRedirect Reason = "redirect"
)

// Reasons lists every Reason, for the metric's labels.
var Reasons = []Reason{ReasonDumb, ReasonPath, ReasonContentType, ReasonEncoding, ReasonBytes, ReasonStall, ReasonRedirect}

// ErrRefused matches every RefusalError.
var ErrRefused = errors.New("origin: refused by the relay")

// RefusalError is a request the relay refused or an answer it ended.
type RefusalError struct {
	Reason Reason
	Detail string
}

func (r *RefusalError) Error() string {
	return fmt.Sprintf("origin: refused by the relay (%s): %s", r.Reason, r.Detail)
}

func (r *RefusalError) Unwrap() error { return ErrRefused }

// StatusError is an answer of the origin with another status than 200: 401 and 403 for a
// missing or refused credential, 404 for an unknown repository.
type StatusError struct {
	Status int
	// RetryAfter is the wait the answer's Retry-After header named, 0 where it named none.
	RetryAfter time.Duration
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("origin: the origin answered HTTP %d", e.Status)
}

// UpstreamError is a request to the origin that failed before or during its answer: an address
// the client's policy refused, a redirect, a certificate, the network, the budget's deadline.
type UpstreamError struct {
	Err error
}

func (e *UpstreamError) Error() string {
	return fmt.Sprintf("origin: request to the origin: %v", e.Err)
}

func (e *UpstreamError) Unwrap() error { return e.Err }

// TooManyRefsError is a listing that selected more refs than the caller's bound: the step's
// count of branches (B111), not a refusal of the relay.
type TooManyRefsError struct {
	Maximum int
}

func (e *TooManyRefsError) Error() string {
	return fmt.Sprintf("origin: the listing selects more than %d refs", e.Maximum)
}
