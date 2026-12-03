package push

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseRefListKeepsCanonicalUnambiguousBases(t *testing.T) {
	const (
		first  = "0195f2a4-0000-7000-8000-000000000001"
		second = "0195f2a4-0000-7000-8000-000000000002"
		twice  = "0195f2a4-0000-7000-8000-000000000003"
		torn   = "0195f2a4-0000-7000-8000-000000000004"
	)
	commitA := strings.Repeat("a", 40)
	commitB := strings.Repeat("b", 40)
	sha256Commit := strings.Repeat("c", 64)
	listing := strings.Join([]string{
		commitA + " refs/bases/" + first,
		sha256Commit + " refs/bases/" + second,
		commitA + " refs/bases/" + twice,
		commitA + " refs/bases/" + twice, // the same twice is one base
		commitA + " refs/bases/" + torn,
		commitB + " refs/bases/" + torn,                                    // two commits for one run: neither is trusted
		commitA + " refs/bases/0195F2A4-0000-7000-8000-000000000005",       // not canonical
		commitA + " refs/bases/0195f2a4-0000-4000-8000-000000000006",       // UUIDv4
		commitA + " refs/bases/../" + first,                                // not a run id
		"abc refs/bases/0195f2a4-0000-7000-8000-000000000007",              // not a full object id
		"@refs/heads/main refs/bases/0195f2a4-0000-7000-8000-000000000008", // a symbolic ref
		commitA + " refs/heads/main",
		"",
	}, "\n")

	bases := parseRefList(listing)

	require.ElementsMatch(t, []base{
		{runID: first, commit: commitA},
		{runID: second, commit: sha256Commit},
		{runID: twice, commit: commitA},
	}, bases)
}
