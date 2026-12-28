// Package model holds builder's domain types, their rules and the domain errors, imported by
// every layer (ARC-001).
package model

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"
)

// The conditions callers branch on (ERR-005); the repository maps the driver's errors to them
// (DAT-004) and the controller maps them to responses (API-002).
var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
	// ErrBlocked refuses to give out work that goes last while other work is on its way (B174).
	ErrBlocked          = errors.New("other work is on its way: work that goes last waits")
	ErrInvalid          = errors.New("invalid")
	ErrPermissionDenied = errors.New("permission denied")
	// ErrTooLarge is more bytes than a bound admits.
	ErrTooLarge = errors.New("too large")
	// ErrMixedBatch is a revocation and another write in one transaction (one batch): a revocation
	// locks every active admin key, which another write's hold on its acting key would block.
	ErrMixedBatch = errors.New("a batch that revokes a key may contain only revokeKey calls")
	// ErrKeyRevoked is a write whose acting key was revoked before the write committed.
	ErrKeyRevoked = errors.New("the acting key is revoked")
	// ErrFilesPruned is a read of a run's log after housekeeping took it (B75).
	ErrFilesPruned = errors.New("the run's files were pruned")
	// ErrFilesPruning is a read of a run's log while housekeeping's mark of it commits (B75):
	// whether the log stays is not established yet.
	ErrFilesPruning = errors.New("the run's files are being pruned")
)

// DecisionError is the error of a decision taken in a write's own transaction (an assignment's
// end and its run's planning, W11), for which the write rolled back. Whatever its cause, it
// matches none of the conditions above: the cause is kept, never unwrapped, so a caller never reads
// the decision's conflict or absence as its own write's (a guard that lost, a row that went).
type DecisionError struct {
	Cause error
}

func (e *DecisionError) Error() string { return "the decision failed: " + e.Cause.Error() }

// ValidationError names every field of an input that breaks a rule, with what the rule asks;
// it matches ErrInvalid.
type ValidationError struct {
	Fields map[string]string
}

func (e *ValidationError) Error() string {
	names := slices.Sorted(maps.Keys(e.Fields))
	return "invalid " + strings.Join(names, ", ")
}

// Is makes errors.Is(err, ErrInvalid) true.
func (e *ValidationError) Is(target error) bool { return target == ErrInvalid }

// storableText says whether PostgreSQL can store text as text: valid UTF-8 without U+0000
// (SQLSTATE 22021 otherwise).
func storableText(text string) bool {
	return utf8.ValidString(text) && !strings.ContainsRune(text, 0)
}

// violations collects the broken rules of one input, by field.
type violations map[string]string

func (v violations) add(field, rule string) {
	if _, found := v[field]; !found {
		v[field] = rule
	}
}

// err is nil without a violation, a *ValidationError otherwise.
func (v violations) err() error {
	if len(v) == 0 {
		return nil
	}
	return &ValidationError{Fields: maps.Clone(v)}
}

// ErrCatchingUp is a request about a project a new leader has not caught up with yet (B166): it is
// tried again shortly, as one a collection keeps out is.
var ErrCatchingUp = fmt.Errorf("the server is catching up after a takeover: %w", ErrObjectsCollected)

// ErrKeyExcludes is what an agent's frame would write of a run its key does not allow, its
// projects or its revocation (B82, B175): nothing is written. It is no final answer: the key's
// projects may change back.
var ErrKeyExcludes = errors.New("the agent's key does not allow the run's project")

// ErrKeyUnread is an agent's request whose key's projects could not be checked (B175): it is
// refused and tried again, never let through and never answered as not found.
var ErrKeyUnread = errors.New("the key's projects could not be checked")
