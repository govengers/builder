package model_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestFetchLimitsDeriveFromThePackLimit(t *testing.T) {
	limits := model.NewFetchLimits(1024)

	require.Equal(t, int64(1<<30), limits.PackBytes)
	require.Equal(t, 828*time.Second, limits.CPU)
	require.Equal(t, int64(5<<30), limits.AddressBytes)
	require.Equal(t, 2288*time.Second, limits.Budget)
	require.Equal(t, int64(2<<30), limits.ScratchBytes)
	require.Equal(t, int64(1088<<20), limits.AnswerBytes)
	require.Equal(t, int64(1024), limits.Descriptors)
	require.Equal(t, int64(4096*1024), limits.PackObjects)
}

func TestBranchPatternsMatchWithinOnePathComponent(t *testing.T) {
	cases := []struct {
		pattern model.BranchPattern
		branch  string
		matches bool
	}{
		{pattern: "main", branch: "main", matches: true},
		{pattern: "main", branch: "main-2", matches: false},
		{pattern: "release/*", branch: "release/1.0", matches: true},
		{pattern: "release/*", branch: "release/x/y", matches: false},
		{pattern: "release/*", branch: "release/", matches: true},
		{pattern: "release/*", branch: "releases/1", matches: false},
		{pattern: "*-stable", branch: "v2-stable", matches: true},
		{pattern: "*-stable", branch: "a/v2-stable", matches: false},
		{pattern: "v*.x", branch: "v1.x", matches: true},
		{pattern: "v*.x", branch: "v.x", matches: true},
		{pattern: "v*.x", branch: "v1.y", matches: false},
		{pattern: "*", branch: "anything", matches: true},
		{pattern: "*", branch: "a/b", matches: false},
	}
	for _, test := range cases {
		t.Run(string(test.pattern)+" "+test.branch, func(t *testing.T) {
			require.Equal(t, test.matches, test.pattern.Matches(test.branch))
		})
	}
}

func TestBranchPatternsHaveAtMostOneStar(t *testing.T) {
	require.NoError(t, model.ValidateBranchPattern("release/*"))
	require.NoError(t, model.ValidateBranchPattern("main"))
	require.ErrorIs(t, model.ValidateBranchPattern("release/*/*"), model.ErrInvalid)
	require.ErrorIs(t, model.ValidateBranchPattern("a b"), model.ErrInvalid)
	require.ErrorIs(t, model.ValidateBranchPattern("x..y"), model.ErrInvalid)
	require.ErrorIs(t, model.ValidateBranchPattern("x.lock"), model.ErrInvalid)
	require.ErrorIs(t, model.ValidateBranchPattern("/x"), model.ErrInvalid)
	require.ErrorIs(t, model.ValidateBranchPattern("x/"), model.ErrInvalid)
	require.ErrorIs(t, model.ValidateBranchPattern(".x"), model.ErrInvalid)
	require.ErrorIs(t, model.ValidateBranchPattern("x@{y"), model.ErrInvalid)
	require.ErrorIs(t, model.ValidateBranchPattern("x\x01"), model.ErrInvalid)
	require.True(t, model.ValidBranchName("release/"+strings.Repeat("x", 250)))
	require.False(t, model.ValidBranchName("release/"+strings.Repeat("x", 251)), "a component whose lock file the file system cannot hold")
	require.True(t, model.ValidBranchName(strings.Repeat("x/", 511)+"x"))
	require.False(t, model.ValidBranchName(strings.Repeat("x/", 512)+"x"), "a name of more than 1024 bytes")
}

func TestListingPrefixIsThePatternsLiteralPart(t *testing.T) {
	require.Equal(t, "refs/heads/release/", model.BranchPattern("release/*").ListingPrefix())
	require.Equal(t, "refs/heads/main", model.BranchPattern("main").ListingPrefix())
	require.Equal(t, "refs/heads/", model.BranchPattern("*-stable").ListingPrefix())
}

func TestFetchErrorsMatchTheirSentinels(t *testing.T) {
	require.ErrorIs(t, &model.FetchRejectedError{Check: model.RejectionExtra}, model.ErrFetchRejected)
	require.ErrorIs(t, &model.FetchBoundedError{Limit: model.LimitQuota}, model.ErrFetchBounded)
	require.False(t, errors.Is(&model.FetchBoundedError{}, model.ErrFetchRejected))
	require.Contains(t, (&model.FetchRejectedError{Check: model.RejectionNames, Detail: "x"}).Error(), "names")
	require.Contains(t, (&model.FetchBoundedError{Limit: model.LimitBudget, Detail: "y"}).Error(), "budget")
}

func TestOriginExcerptKeepsShortPrintableText(t *testing.T) {
	require.Equal(t, "remote: hello[31m world", model.OriginExcerpt("remote: hello\x1b[31m\nworld\x00\r"))
	require.Len(t, model.OriginExcerpt(strings.Repeat("x", 4096)), 512)
}
