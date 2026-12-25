package replica_test

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/replica"
)

// holders are replicas that each have the content given of one generation of one log, none for an
// empty one, and the source that asks them.
func holders(t *testing.T, generation int64, contents ...string) (sides []*leading, log uuid.UUID, source *replica.LogSources) {
	t.Helper()
	log = uuid.Must(uuid.NewV7())
	name := "runs/" + log.String() + "/log"
	if generation > 1 {
		name += "." + strconv.FormatInt(generation, 10)
	}
	for _, content := range contents {
		side := newLeading(t)
		if content != "" {
			side.write(t, name, content)
		}
		sides = append(sides, side)
	}
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	return sides, log, &replica.LogSources{Signer: signer, Peers: func(context.Context) ([]replica.Leader, error) {
		peers := make([]replica.Leader, len(sides))
		for index, side := range sides {
			peers[index] = side.address()
		}
		return peers, nil
	}}
}

// The longest copy wins, from the offset on and at most as much as asked for (B163).
func TestTheLongestCopyOfALogWins(t *testing.T) {
	t.Parallel()
	for name, contents := range map[string][]string{
		"two":                    {"one line\n", "one line\nand another\n"},
		"three, one has none":    {"one line\nand another\n", "", "one line\n"},
		"the longest comes last": {"one", "one line\n", "one line\nand another\n"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, log, source := holders(t, 1, contents...)

			rest, err := source.LogBytes(t.Context(), log, 1, 4, 1<<20)
			require.NoError(t, err)
			require.Equal(t, "line\nand another\n", string(rest))

			bounded, err := source.LogBytes(t.Context(), log, 1, 4, 5)
			require.NoError(t, err)
			require.Equal(t, "line\n", string(bounded))

			beyond, err := source.LogBytes(t.Context(), log, 1, 100, 5)
			require.NoError(t, err)
			require.Empty(t, beyond)
		})
	}
}

// A later generation's log is another file.
func TestALogsGenerationIsAskedByItsName(t *testing.T) {
	t.Parallel()
	_, log, source := holders(t, 3, "the third\n")

	third, err := source.LogBytes(t.Context(), log, 3, 0, 100)
	require.NoError(t, err)
	require.Equal(t, "the third\n", string(third))
	first, err := source.LogBytes(t.Context(), log, 1, 0, 100)
	require.NoError(t, err)
	require.Empty(t, first)
}

// A replica that hangs costs what the context gives all of them together, and the others' answer
// counts.
func TestAReplicaThatHangsCostsItsWaitAlone(t *testing.T) {
	t.Parallel()
	sides, log, source := holders(t, 1, "one line\n", "one line\nand another\n")
	hanging := func(_ http.ResponseWriter, request *http.Request) bool {
		<-request.Context().Done()
		return true
	}
	sides[1].meddle.Store(&hanging)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	began := time.Now()

	got, err := source.LogBytes(ctx, log, 1, 0, 100)

	require.NoError(t, err)
	require.Equal(t, "one line\n", string(got))
	require.Less(t, time.Since(began), 8*time.Second)
}

// An answer that brings the whole length asked for ends the asking: no other can have more.
func TestAWholeAnswerWaitsForNobody(t *testing.T) {
	t.Parallel()
	sides, log, source := holders(t, 1, "one line\n", "one line\n")
	hanging := func(_ http.ResponseWriter, request *http.Request) bool {
		<-request.Context().Done()
		return true
	}
	sides[1].meddle.Store(&hanging)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	began := time.Now()

	got, err := source.LogBytes(ctx, log, 1, 0, 9)

	require.NoError(t, err)
	require.Equal(t, "one line\n", string(got))
	// Well under the ten seconds after which the hanging one's silence would end it anyway.
	require.Less(t, time.Since(began), 8*time.Second)
}

// An answer whose length does not fit what it says is thrown away, however long it is.
func TestAnAnswerThatLiesAboutItsLengthIsThrownAway(t *testing.T) {
	t.Parallel()
	for name, lie := range map[string]struct{ size, body string }{
		"more than it names":  {"5", strings.Repeat("x", 50)},
		"less than it names":  {"50", "xxxxxxxxxxxxxxxxxxxx"},
		"no size at all":      {"", strings.Repeat("x", 50)},
		"cut under its frame": {"50", ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sides, log, source := holders(t, 1, "one line\n", "one line\n")
			lying := func(writer http.ResponseWriter, _ *http.Request) bool {
				writer.Header().Set(replica.SizeHeader, lie.size)
				_, _ = writer.Write([]byte(lie.body))
				return true
			}
			sides[1].meddle.Store(&lying)

			got, err := source.LogBytes(t.Context(), log, 1, 0, 100)
			require.NoError(t, err)
			require.Equal(t, "one line\n", string(got))

			sides[0].meddle.Store(&lying)
			got, err = source.LogBytes(t.Context(), log, 1, 0, 100)
			require.Error(t, err)
			require.Empty(t, got)
		})
	}
}

// A request without a signature reads nothing, and a range that is none is no file.
func TestARangeOfALogNeedsASignatureAndSense(t *testing.T) {
	t.Parallel()
	sides, log, _ := holders(t, 1, "one line\n")
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	for query, signed := range map[string]bool{"from=0&length=5": false, "from=-1&length=5": true, "from=0": true, "from=0&length=x": true} {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, sides[0].server.URL+replica.FilesPath+"runs/"+log.String()+"/log?"+query, nil)
		require.NoError(t, err)
		if signed {
			signer.Sign(request, nil, sides[0].self())
		}
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusNotFound, response.StatusCode, query)
	}
}
