package protocol_test

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// An accepted or started frame without its time is malformed (1007): it would record its
// delivery at the zero time and a launch of 0 s.
func TestAnAssignmentEventWithoutItsTimeIsMalformed(t *testing.T) {
	t.Parallel()
	for _, frameType := range []string{protocol.TypeAccepted, protocol.TypeStarted} {
		event := protocol.AssignmentEvent{Type: frameType, Assignment: uuid.New(), Fence: 1, At: time.Now()}
		data, err := json.Marshal(event)
		require.NoError(t, err)
		require.NoError(t, protocol.Decode(data, &protocol.AssignmentEvent{}), frameType)

		event.At = time.Time{}
		data, err = json.Marshal(event)
		require.NoError(t, err)
		require.ErrorIs(t, protocol.Decode(data, &protocol.AssignmentEvent{}), protocol.ErrMalformed, frameType)

		without := []byte(`{"type":"` + frameType + `","assignment":"` + uuid.NewString() + `","fence":1}`)
		require.ErrorIs(t, protocol.Decode(without, &protocol.AssignmentEvent{}), protocol.ErrMalformed, frameType)
	}
}

// A hello names the agent's architecture, amd64 with its GOAMD64 or arm64 with its GOARM64; any
// other, or a level Go does not accept, is malformed (B130).
func TestAHelloNamesAnArchitectureGoAccepts(t *testing.T) {
	t.Parallel()
	for architecture, valid := range map[protocol.Architecture]bool{
		{GoArch: "amd64", GoAMD64: "v1"}:                  true,
		{GoArch: "amd64", GoAMD64: "v4"}:                  true,
		{GoArch: "arm64", GoARM64: "v8.0"}:                true,
		{GoArch: "arm64", GoARM64: "v9.5,lse,crypto"}:     true,
		{GoArch: "amd64"}:                                 false,
		{GoArch: "amd64", GoAMD64: "v5"}:                  false,
		{GoArch: "amd64", GoAMD64: "v1", GoARM64: "v8.0"}: false,
		{GoArch: "arm64", GoARM64: "v9.6"}:                false,
		{GoArch: "arm64", GoARM64: "v8.0,sve"}:            false,
		{GoArch: "arm64", GoAMD64: "v1"}:                  false,
		{GoArch: "arm64", GoARM64: "v8.0", GoAMD64: "v1"}: false,
		{GoArch: "riscv64"}:                               false,
		{}:                                                false,
	} {
		hello := protocol.Hello{
			Type: protocol.TypeHello, Session: uuid.New(), Version: "1", Architecture: architecture,
			Limits: protocol.Limits{CPUs: 1, Memory: 1, Processes: 1},
		}
		data, err := json.Marshal(hello)
		require.NoError(t, err)
		if valid {
			require.NoError(t, protocol.Decode(data, &protocol.Hello{}), "%+v", architecture)
		} else {
			require.ErrorIs(t, protocol.Decode(data, &protocol.Hello{}), protocol.ErrMalformed, "%+v", architecture)
		}
	}
}

// A welcome names the workspace bounds (B82); one of an older leader names none and is taken, its
// runs refused at their checkout. Bounds that are not positive are malformed.
func TestAWelcomesWorkspaceBoundsArePositiveOrMissing(t *testing.T) {
	t.Parallel()
	welcome := protocol.Welcome{
		Type: protocol.TypeWelcome, Generation: 1, Assignments: []protocol.Assign{}, PoolTargets: []protocol.PoolTarget{},
		WorkspaceBounds: &protocol.WorkspaceBounds{MaximumFiles: 2, MaximumBytes: 3},
	}
	data, err := json.Marshal(welcome)
	require.NoError(t, err)
	var decoded protocol.Welcome
	require.NoError(t, protocol.Decode(data, &decoded))
	require.Equal(t, welcome.WorkspaceBounds, decoded.WorkspaceBounds)

	older := []byte(`{"type":"welcome","epoch":1,"generation":1,"graceSeconds":75,"assignments":[],"poolTargets":[]}`)
	decoded = protocol.Welcome{}
	require.NoError(t, protocol.Decode(older, &decoded), "an older leader's welcome")
	require.Nil(t, decoded.WorkspaceBounds)

	for _, bounds := range []protocol.WorkspaceBounds{{MaximumBytes: 3}, {MaximumFiles: 2}, {}, {MaximumFiles: -1, MaximumBytes: 3}} {
		welcome.WorkspaceBounds = &bounds
		data, err := json.Marshal(welcome)
		require.NoError(t, err)
		require.ErrorIs(t, protocol.Decode(data, &protocol.Welcome{}), protocol.ErrMalformed, bounds)
	}
}

// An assignment's results reach the leader as the bytes their reference names: the frame writes
// them compact and escaped, and the reference is taken of exactly that (B123).
func TestUnitResultsArriveAsTheirReferenceNames(t *testing.T) {
	t.Parallel()
	frame, reference, err := protocol.NewUnitResults(uuid.New(), 2, json.RawMessage("{ \"units\": [ \"a<b\" ] }"))
	require.NoError(t, err)
	data, err := json.Marshal(frame)
	require.NoError(t, err)
	var decoded protocol.UnitResults
	require.NoError(t, protocol.Decode(data, &decoded))
	require.Equal(t, reference, protocol.ReferenceOf(decoded.Results))
	require.Equal(t, "{\"units\":[\"a\\u003cb\"]}", string(decoded.Results), "compact, with HTML characters escaped")
	require.Equal(t, int64(len(decoded.Results)), reference.Length)

	finished := protocol.Finished{Type: protocol.TypeFinished, Assignment: uuid.New(), Fence: 1, UnitResults: &reference}
	data, err = json.Marshal(finished)
	require.NoError(t, err)
	require.NoError(t, protocol.Decode(data, &protocol.Finished{}))
	finished.UnitResults = &protocol.ResultsReference{Length: 3, SHA256: "ABC"}
	data, err = json.Marshal(finished)
	require.NoError(t, err)
	require.ErrorIs(t, protocol.Decode(data, &protocol.Finished{}), protocol.ErrMalformed, "a reference no results can have")

	_, _, err = protocol.NewUnitResults(uuid.New(), 1, json.RawMessage(`"`+strings.Repeat("x", protocol.MaximumUnitResultsBytes)+`"`))
	require.Error(t, err, "results past the bound")
	_, _, err = protocol.NewUnitResults(uuid.New(), 1, json.RawMessage("{\"a\":\"\xff\xfe\"}"))
	require.ErrorContains(t, err, "not UTF-8", "the leader's Decode would refuse them at every resend")
	require.ErrorIs(t, protocol.Decode([]byte(`{"type":"unitResults","assignment":"`+uuid.NewString()+`","fence":1}`), &protocol.UnitResults{}),
		protocol.ErrMalformed, "no results")
}

// A reference names results a frame can carry: a length of 1 to the bound and a SHA-256 in
// lowercase hex; a finished or a hello's held entry with another is malformed (B123).
func TestAResultsReferenceNamesResultsAFrameCanCarry(t *testing.T) {
	t.Parallel()
	digest := strings.Repeat("ab", 32)
	for reference, valid := range map[protocol.ResultsReference]bool{
		{Length: 1, SHA256: digest}:                                    true,
		{Length: protocol.MaximumUnitResultsBytes, SHA256: digest}:     true,
		{Length: 0, SHA256: digest}:                                    false,
		{Length: protocol.MaximumUnitResultsBytes + 1, SHA256: digest}: false,
		{Length: 1, SHA256: strings.ToUpper(digest)}:                   false,
		{Length: 1, SHA256: digest[:62]}:                               false,
	} {
		finished, err := json.Marshal(protocol.Finished{Type: protocol.TypeFinished, Assignment: uuid.New(), Fence: 1, UnitResults: &reference})
		require.NoError(t, err)
		held, err := json.Marshal(protocol.Held{Assignment: uuid.New(), Fence: 1, UnitResults: &reference})
		require.NoError(t, err)
		hello, err := json.Marshal(protocol.Hello{
			Type: protocol.TypeHello, Session: uuid.New(), Version: "1", Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
			Limits: protocol.Limits{CPUs: 1, Memory: 1, Processes: 1}, Holding: []json.RawMessage{held},
		})
		require.NoError(t, err)
		if valid {
			require.NoError(t, protocol.Decode(finished, &protocol.Finished{}), "%+v", reference)
			require.NoError(t, protocol.Decode(hello, &protocol.Hello{}), "%+v", reference)
		} else {
			require.ErrorIs(t, protocol.Decode(finished, &protocol.Finished{}), protocol.ErrMalformed, "%+v", reference)
			require.ErrorIs(t, protocol.Decode(hello, &protocol.Hello{}), protocol.ErrMalformed, "the hello's held entry: %+v", reference)
		}
	}
}

// The pool's frames (B83, B91): targets name their project and image under a generation, a report
// and a stale answer name image ids, and a stale answer names what it read.
func TestThePoolsFramesCarryWhatTheyNeed(t *testing.T) {
	t.Parallel()
	project, digest := uuid.New(), "sha256:"+strings.Repeat("ab", 32)
	encode := func(frame any) []byte {
		data, err := json.Marshal(frame)
		require.NoError(t, err)
		return data
	}
	target := protocol.PoolTarget{Project: project, Image: "example.com/sandbox:1", Fixtures: []json.RawMessage{}}
	require.NoError(t, protocol.Decode(encode(protocol.PoolTargets{Type: protocol.TypePoolTargets, Generation: 1, Targets: []protocol.PoolTarget{target}}), &protocol.PoolTargets{}))
	require.ErrorIs(t, protocol.Decode(encode(protocol.PoolTargets{Type: protocol.TypePoolTargets, Targets: []protocol.PoolTarget{target}}), &protocol.PoolTargets{}),
		protocol.ErrMalformed, "no generation")
	require.ErrorIs(t, protocol.Decode(encode(protocol.PoolTargets{Type: protocol.TypePoolTargets, Generation: 1, Targets: []protocol.PoolTarget{{Project: project}}}), &protocol.PoolTargets{}),
		protocol.ErrMalformed, "a target without its image")
	require.ErrorIs(t, protocol.Decode(encode(protocol.Welcome{Type: protocol.TypeWelcome, Generation: 1, PoolTargets: []protocol.PoolTarget{{Image: "x"}}}), &protocol.Welcome{}),
		protocol.ErrMalformed, "the welcome's targets are checked too")

	report := protocol.Pool{Type: protocol.TypePool, Generation: 1, Projects: []protocol.PoolProject{{Project: project, Digests: map[string]string{target.Image: digest}}}}
	require.NoError(t, protocol.Decode(encode(report), &protocol.Pool{}))
	report.Projects[0].Digests[target.Image] = "latest"
	require.ErrorIs(t, protocol.Decode(encode(report), &protocol.Pool{}), protocol.ErrMalformed, "a digest that is no image id")

	stale := protocol.Stale{Type: protocol.TypeStale, Assignment: uuid.New(), Fence: 1, Digests: map[string]string{target.Image: digest}}
	require.NoError(t, protocol.Decode(encode(stale), &protocol.Stale{}))
	stale.Digests = nil
	require.ErrorIs(t, protocol.Decode(encode(stale), &protocol.Stale{}), protocol.ErrMalformed, "a stale answer names the digests it read")
}

// A hello's tmpfs is not negative; 0 is none (B90).
func TestAHellosTmpfsIsNotNegative(t *testing.T) {
	t.Parallel()
	for tmpfs, valid := range map[int64]bool{0: true, 256 << 20: true, -1: false} {
		hello := protocol.Hello{
			Type: protocol.TypeHello, Session: uuid.New(), Version: "1", Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
			Limits: protocol.Limits{CPUs: 1, Memory: 1, Processes: 1, Tmpfs: tmpfs},
		}
		data, err := json.Marshal(hello)
		require.NoError(t, err)
		var decoded protocol.Hello
		err = protocol.Decode(data, &decoded)
		if valid {
			require.NoError(t, err, tmpfs)
			require.Equal(t, tmpfs, decoded.Limits.Tmpfs)
		} else {
			require.Error(t, err, tmpfs)
		}
	}
}

// A settled carries promote both ways, false when absent (B94, B95).
func TestASettledCarriesPromote(t *testing.T) {
	t.Parallel()
	for _, promote := range []bool{true, false} {
		data, err := json.Marshal(protocol.Settled{Type: protocol.TypeSettled, Assignment: uuid.New(), Fence: 1, State: "finished", Promote: promote})
		require.NoError(t, err)
		var settled protocol.Settled
		require.NoError(t, protocol.Decode(data, &settled))
		require.Equal(t, promote, settled.Promote)
	}
	var settled protocol.Settled
	require.NoError(t, protocol.Decode([]byte(`{"type":"settled","assignment":"`+uuid.NewString()+`","fence":1,"state":"finished"}`), &settled))
	require.False(t, settled.Promote, "a leader before W9c promotes nothing")
	require.Error(t, protocol.Decode([]byte(`{"type":"settled","assignment":"`+uuid.NewString()+`","fence":1,"state":"cancelled","promote":true}`), &protocol.Settled{}),
		"promote only with finished")
	require.NoError(t, protocol.Decode([]byte(`{"type":"settled","assignment":"`+uuid.NewString()+`","fence":1,"promote":true}`), &protocol.Settled{}),
		"a settled without its state is not judged")
}

// A hello names its sandboxes' runtime or none (Docker); another value is malformed, never read
// as one of the known ones (B150).
func TestAHellosRuntimeIsAKnownOneOrAbsent(t *testing.T) {
	t.Parallel()
	for runtime, valid := range map[string]bool{"": true, "docker": true, "kubernetes": true, "podman": false, "Docker": false} {
		hello := protocol.Hello{
			Type: protocol.TypeHello, Session: uuid.New(), Version: "1", Runtime: protocol.RuntimeName(runtime),
			Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
			Limits:       protocol.Limits{CPUs: 1, Memory: 1, Processes: 1},
		}
		data, err := json.Marshal(hello)
		require.NoError(t, err)
		require.Equal(t, runtime != "", strings.Contains(string(data), `"runtime"`), "absent when none is named")
		var decoded protocol.Hello
		err = protocol.Decode(data, &decoded)
		if valid {
			require.NoError(t, err, runtime)
			require.Equal(t, protocol.RuntimeName(runtime), decoded.Runtime)
		} else {
			require.ErrorIs(t, err, protocol.ErrMalformed, runtime)
		}
	}
}

// A hello that names no runtime leaves the field out (B150): null, "" and another type are
// malformed.
func TestAHellosEmptyRuntimeIsMalformed(t *testing.T) {
	t.Parallel()
	hello, err := json.Marshal(protocol.Hello{
		Type: protocol.TypeHello, Session: uuid.New(), Version: "1", Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
		Limits: protocol.Limits{CPUs: 1, Memory: 1, Processes: 1},
	})
	require.NoError(t, err)
	require.NoError(t, protocol.Decode(hello, &protocol.Hello{}))
	for _, value := range []string{`null`, `""`, `1`} {
		named := append([]byte(`{"runtime":`+value+`,`), hello[1:]...)
		require.ErrorIs(t, protocol.Decode(named, &protocol.Hello{}), protocol.ErrMalformed, value)
	}
}

// An outcome's frame form keeps a timeout, and a frame without the field reads false (B132).
func TestAnOutcomeKeepsATimeout(t *testing.T) {
	t.Parallel()
	encoded, err := json.Marshal(protocol.OutcomeOf(model.TimedOut(time.Second)))
	require.NoError(t, err)
	var decoded protocol.Outcome
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Equal(t, model.TimedOut(time.Second), decoded.Model())

	var older protocol.Outcome
	require.NoError(t, json.Unmarshal([]byte(`{"verdict":"red","exitCode":1,"summary":""}`), &older))
	require.False(t, older.Model().TimedOut)
}

// A timeout with another verdict than red is refused at the frame (B132), in a finished and in a
// hello's holding.
func TestATimeoutThatIsNotRedIsMalformed(t *testing.T) {
	t.Parallel()
	for verdict, valid := range map[string]bool{"red": true, "green": false, "errored": false} {
		outcome := protocol.Outcome{Verdict: verdict, TimedOut: true}
		finished, err := json.Marshal(protocol.Finished{Type: protocol.TypeFinished, Assignment: uuid.New(), Fence: 1, Outcome: outcome})
		require.NoError(t, err)
		held, err := json.Marshal(protocol.Held{Assignment: uuid.New(), Fence: 1, Outcome: &outcome})
		require.NoError(t, err)
		hello := protocol.Hello{
			Type: protocol.TypeHello, Session: uuid.New(), Version: "1", Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
			Limits: protocol.Limits{CPUs: 1, Memory: 1, Processes: 1}, Holding: []json.RawMessage{held},
		}
		encoded, err := json.Marshal(hello)
		require.NoError(t, err)

		finishedError := protocol.Decode(finished, &protocol.Finished{})
		helloError := protocol.Decode(encoded, &protocol.Hello{})

		if valid {
			require.NoError(t, finishedError, verdict)
			require.NoError(t, helloError, verdict)
			continue
		}
		require.ErrorIs(t, finishedError, protocol.ErrMalformed, verdict)
		require.ErrorIs(t, helloError, protocol.ErrMalformed, verdict)
	}
}

// fenceSeconds is left out without standbys, so an older agent's welcome is unchanged and a newer
// agent keeps its own fence; an older agent ignores it, as any field it does not know (B85).
func TestAWelcomesFenceIsLeftOutWithoutStandbys(t *testing.T) {
	t.Parallel()
	welcome := protocol.Welcome{Type: protocol.TypeWelcome, Generation: 1, Assignments: []protocol.Assign{}, PoolTargets: []protocol.PoolTarget{}}
	data, err := json.Marshal(welcome)
	require.NoError(t, err)
	require.NotContains(t, string(data), "fenceSeconds")

	older := []byte(`{"type":"welcome","epoch":1,"generation":1,"graceSeconds":150,"aFieldToCome":120,"assignments":[],"poolTargets":[]}`)
	var decoded protocol.Welcome
	require.NoError(t, protocol.Decode(older, &decoded), "an unknown field is ignored")
	require.Zero(t, decoded.FenceSeconds, "a welcome without the field")

	welcome.GraceSeconds, welcome.FenceSeconds = 150, 120
	data, err = json.Marshal(welcome)
	require.NoError(t, err)
	decoded = protocol.Welcome{}
	require.NoError(t, protocol.Decode(data, &decoded))
	require.EqualValues(t, 120, decoded.FenceSeconds)
	for _, explicit := range []string{`0`, `null`} {
		frame := []byte(`{"type":"welcome","epoch":1,"generation":1,"graceSeconds":150,"fenceSeconds":` + explicit + `,"assignments":[],"poolTargets":[]}`)
		require.ErrorIs(t, protocol.Decode(frame, &protocol.Welcome{}), protocol.ErrMalformed, "fenceSeconds %s", explicit)
	}

	for name, bounds := range map[string]struct {
		grace int
		fence protocol.FenceBound
	}{
		"a fence below 0":                {150, -1},
		"a fence past the grace less 30": {150, 121},
		"a fence past the grace":         {150, 3600},
		"a grace past the longest":       {601, 571},
		"an hour's grace":                {3600, 3570},
		"a grace that would overflow":    {math.MinInt, 100000},
		"a grace of the margin alone":    {30, 1},
		"a fence without a grace":        {0, 120},
	} {
		welcome.GraceSeconds, welcome.FenceSeconds = bounds.grace, bounds.fence
		data, err = json.Marshal(welcome)
		require.NoError(t, err)
		require.ErrorIs(t, protocol.Decode(data, &protocol.Welcome{}), protocol.ErrMalformed, name)
	}
}
