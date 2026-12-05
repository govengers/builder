package model

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// The mirror's errors (B111).
var (
	// ErrMirrorUnavailable is a server whose git cannot mirror: older than 2.50 or without
	// collision detection. It mirrors nothing and gives no trust.
	ErrMirrorUnavailable = errors.New("the server's git cannot mirror an origin")
	// ErrFetchRejected is a fetch step that a check of the validation refused.
	ErrFetchRejected = errors.New("the fetch was rejected")
	// ErrFetchBounded is a fetch step over one of its limits.
	ErrFetchBounded = errors.New("the fetch passed a limit")
	// ErrOriginRefGone is a name the listing had and the origin lost before the fetch.
	ErrOriginRefGone = errors.New("a listed branch is gone from the origin")
	// ErrMirrorGenerationMoved is a publication of a fetch whose origin changed since it began:
	// it publishes nothing (B110, B111).
	ErrMirrorGenerationMoved = errors.New("the project's origin changed since the fetch began")
)

// FetchRejection names the check that refused a fetch step.
type FetchRejection string

// The checks of B111's validation.
const (
	RejectionLooseObjects FetchRejection = "loose_objects" // the dumb protocol's trace
	RejectionPacks        FetchRejection = "packs"         // more than one pack
	RejectionIndex        FetchRejection = "index"         // the server's own index-pack --strict
	RejectionNames        FetchRejection = "names"         // a ref the step did not ask for, or a bad name
	RejectionMissing      FetchRejection = "missing"       // an object the heads need, neither in the pack nor in the mirror
	RejectionExtra        FetchRejection = "extra"         // an object of the pack that no head needs
)

// FetchRejectedError is a step a check refused.
type FetchRejectedError struct {
	Check  FetchRejection
	Detail string
	// WithoutPack is a step that received no pack: git's quick check sent no request since the
	// heads exist in the borrowed store. Done once more with --refetch (B111).
	WithoutPack bool
}

func (e *FetchRejectedError) Error() string {
	return fmt.Sprintf("the fetch was rejected (%s): %s", e.Check, e.Detail)
}

// Is makes errors.Is(err, ErrFetchRejected) true.
func (e *FetchRejectedError) Is(target error) bool { return target == ErrFetchRejected }

// FetchLimit names the limit a step passed.
type FetchLimit string

// The limits of B111.
const (
	LimitBudget FetchLimit = "budget"
	LimitQuota  FetchLimit = "quota"
	LimitFile   FetchLimit = "file"
	LimitCPU    FetchLimit = "cpu"
	LimitMemory FetchLimit = "address_space"
	LimitCount  FetchLimit = "branches"
	// LimitRepository: the project's repository would pass ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES.
	LimitRepository FetchLimit = "repository"
	// LimitObjects: a pack with more objects than PackObjects, or more objects the heads need
	// missing from the pack than that.
	LimitObjects FetchLimit = "objects"
)

// FetchBoundedError is a step over a limit.
type FetchBoundedError struct {
	Limit  FetchLimit
	Detail string
}

func (e *FetchBoundedError) Error() string {
	return fmt.Sprintf("the fetch passed its %s limit: %s", e.Limit, e.Detail)
}

// Is makes errors.Is(err, ErrFetchBounded) true.
func (e *FetchBoundedError) Is(target error) bool { return target == ErrFetchBounded }

// mebibyte is 2^20 bytes.
const mebibyte = 1 << 20

// MaximumOriginBranches bounds one step's names (ORIGIN_MAXIMUM_BRANCHES' default, B111).
const MaximumOriginBranches = 10000

// FetchLimits are B111's limits of one fetch, all derived from the pack limit P.
type FetchLimits struct {
	// PackBytes is P: RLIMIT_FSIZE of every git process.
	PackBytes int64
	// CPU is RLIMIT_CPU of every git process: 60 s plus 0.75 s per MiB of P.
	CPU time.Duration
	// AddressBytes is RLIMIT_AS of every git process: 1 GiB plus 4 MiB per MiB of P.
	AddressBytes int64
	// Budget is the wall clock of the whole fetch, both steps, every attempt and the validation:
	// 240 s plus 2 s per MiB of P.
	Budget time.Duration
	// ScratchBytes is a step's quota: twice P.
	ScratchBytes int64
	// AnswerBytes bounds the relay's answers of one fetch: P plus 64 MiB of advertisement.
	AnswerBytes int64
	// Descriptors is RLIMIT_NOFILE.
	Descriptors int64
	// PackObjects bounds a pack's objects: 4096 per MiB of P, above the densest legitimate history
	// measured (about 2600 per MiB) and within what the server's own check may hold.
	PackObjects int64
}

// NewFetchLimits derives every limit of a fetch from the pack limit in mebibytes. The
// coefficients are B111's: measured index-pack and walk costs, doubled.
func NewFetchLimits(packMebibytes int64) FetchLimits {
	return FetchLimits{
		PackBytes:    packMebibytes * mebibyte,
		CPU:          60*time.Second + time.Duration(packMebibytes)*750*time.Millisecond,
		AddressBytes: 1024*mebibyte + 4*packMebibytes*mebibyte,
		Budget:       240*time.Second + time.Duration(packMebibytes)*2*time.Second,
		ScratchBytes: 2 * packMebibytes * mebibyte,
		AnswerBytes:  packMebibytes*mebibyte + 64*mebibyte,
		Descriptors:  1024,
		PackObjects:  4096 * packMebibytes,
	}
}

// BranchPattern is one entry of protectedBranches (B110): a branch name with at most one `*`,
// which matches within one path component, as GitHub's branch protection does.
type BranchPattern string

// ValidateBranchPattern checks a pattern: a branch name git accepts once its `*` is replaced,
// with at most one `*`, named without refs/heads/ (a pattern `refs/heads/main` would protect a
// branch of that literal name, an admin's likely slip). `*` alone protects every branch of one
// path component.
func ValidateBranchPattern(pattern string) error {
	switch {
	case strings.HasPrefix(pattern, "refs/"):
		return fmt.Errorf("%w: a branch pattern names the branch without refs/heads/", ErrInvalid)
	case strings.Count(pattern, "*") > 1:
		return fmt.Errorf("%w: a branch pattern has at most one *", ErrInvalid)
	case !ValidBranchName(strings.Replace(pattern, "*", "x", 1)):
		return fmt.Errorf("%w: %q is no branch name", ErrInvalid, pattern)
	}
	return nil
}

// Matches says whether branch (without refs/heads/) matches the pattern.
func (p BranchPattern) Matches(branch string) bool {
	prefix, suffix, wildcard := strings.Cut(string(p), "*")
	if !wildcard {
		return branch == string(p)
	}
	if len(branch) < len(prefix)+len(suffix) || !strings.HasPrefix(branch, prefix) || !strings.HasSuffix(branch, suffix) {
		return false
	}
	return !strings.Contains(branch[len(prefix):len(branch)-len(suffix)], "/")
}

// ListingPrefix is the literal part of the pattern before its `*`, as a ref prefix for ls-refs.
func (p BranchPattern) ListingPrefix() string {
	prefix, _, _ := strings.Cut(string(p), "*")
	return "refs/heads/" + prefix
}

// A branch name's bounds: a component is a loose ref's file name, which git's lock file extends by
// `.lock` within the file systems' 255 bytes; the whole name bounds the ref's path below the
// repository and git's text about it.
const (
	maximumComponentLength = 255 - len(".lock")
	maximumBranchLength    = 1024
)

// ValidBranchName approximates `git check-ref-format --branch` for a name without refs/heads/:
// components that do not begin with a dot or end with .lock, no `..`, no control character,
// space, `~ ^ : ? * [ \`, no `@{`, not `@`, no empty component, no trailing dot or slash.
func ValidBranchName(name string) bool {
	if name == "" || len(name) > maximumBranchLength || name == "@" || strings.HasSuffix(name, ".") || strings.Contains(name, "..") ||
		strings.Contains(name, "@{") || strings.ContainsAny(name, " ~^:?*[\\") {
		return false
	}
	for _, character := range name {
		if character < 0x20 || character == 0x7f {
			return false
		}
	}
	for component := range strings.SplitSeq(name, "/") {
		// A longer component would pass the scratch repository's reftable and fail the publication
		// as a loose ref of the project's repository: its lock file's name passes 255 bytes.
		if component == "" || len(component) > maximumComponentLength || strings.HasPrefix(component, ".") || strings.HasSuffix(component, ".lock") {
			return false
		}
	}
	return true
}

// OriginExcerpt keeps at most 512 bytes of text an origin may have chosen (git's standard
// error carries its sideband and HTTP bodies), without control characters (B111).
func OriginExcerpt(text string) string {
	var kept strings.Builder
	for _, character := range text {
		if kept.Len() >= 512 {
			break
		}
		switch {
		case character == '\n' || character == '\t':
			kept.WriteByte(' ')
		case character >= ' ' && character != 0x7f && (character < 0x80 || character >= 0xa0):
			kept.WriteRune(character)
		}
	}
	return strings.TrimSpace(kept.String())
}
