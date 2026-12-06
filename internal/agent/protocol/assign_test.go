package protocol_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

func buildPayload() *protocol.BuildAssignment {
	return &protocol.BuildAssignment{
		Plan:        units.Plan{Patterns: []string{"./..."}, Tags: []string{"integration"}, Race: true, Candidates: []string{".", "internal/x"}},
		Environment: model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"},
	}
}

func unitPayload() *protocol.UnitAssignment {
	return &protocol.UnitAssignment{
		Build: uuid.New(), Binary: protocol.UnitBinary{Index: 1, SHA256: strings.Repeat("a", 64)}, Directory: "internal/x",
		Flags: []string{"-shuffle=on", "-short"}, TimeoutSeconds: 600, Environment: model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"},
	}
}

func assignOf(shape func(*protocol.Assign)) protocol.Assign {
	assign := protocol.Assign{Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindCommand, Command: []string{"just", "check"}}
	shape(&assign)
	return assign
}

// An assign names its kind, and carries exactly that kind's payload (B123, B130): a command its
// command, a build its plan and frozen environment, a unit its build, binary, directory, run flags,
// timeout and environment. Version 2 has no default kind.
func TestAnAssignCarriesItsKindsPayload(t *testing.T) {
	t.Parallel()
	asBuild := func(assign *protocol.Assign) {
		assign.Kind, assign.Run, assign.Command, assign.Build = protocol.KindBuild, uuid.New(), nil, buildPayload()
	}
	asUnit := func(assign *protocol.Assign) {
		assign.Kind, assign.Run, assign.Command, assign.Unit = protocol.KindUnit, uuid.New(), nil, unitPayload()
	}
	for name, test := range map[string]struct {
		shape func(*protocol.Assign)
		valid bool
	}{
		"command":                 {func(*protocol.Assign) {}, true},
		"command naming its run":  {func(assign *protocol.Assign) { assign.Run = assign.Assignment }, true},
		"command of another run":  {func(assign *protocol.Assign) { assign.Run = uuid.New() }, false},
		"build without its run":   {func(assign *protocol.Assign) { asBuild(assign); assign.Run = uuid.Nil }, false},
		"unit without its run":    {func(assign *protocol.Assign) { asUnit(assign); assign.Run = uuid.Nil }, false},
		"build":                   {asBuild, true},
		"unit":                    {asUnit, true},
		"no kind":                 {func(assign *protocol.Assign) { assign.Kind, assign.Run = "", uuid.New() }, false}, // a run, so only the kind is missing
		"another kind":            {func(assign *protocol.Assign) { assign.Kind, assign.Run = "shell", uuid.New() }, false},
		"command with a build":    {func(assign *protocol.Assign) { assign.Build = buildPayload() }, false},
		"command with a unit":     {func(assign *protocol.Assign) { assign.Unit = unitPayload() }, false},
		"build without its build": {func(assign *protocol.Assign) { asBuild(assign); assign.Build = nil }, false},
		"build with a command":    {func(assign *protocol.Assign) { asBuild(assign); assign.Command = []string{"true"} }, false},
		"build with a unit":       {func(assign *protocol.Assign) { asBuild(assign); assign.Unit = unitPayload() }, false},
		"build without candidates": {func(assign *protocol.Assign) {
			asBuild(assign)
			assign.Build.Plan.Candidates = nil
		}, false},
		"build with an unclean candidate": {func(assign *protocol.Assign) {
			asBuild(assign)
			assign.Build.Plan.Candidates = []string{"../x"}
		}, false},
		"build without its GOARCH": {func(assign *protocol.Assign) {
			asBuild(assign)
			assign.Build.Environment = model.GoEnvironment{}
		}, false},
		"unit without its unit":   {func(assign *protocol.Assign) { asUnit(assign); assign.Unit = nil }, false},
		"unit with a command":     {func(assign *protocol.Assign) { asUnit(assign); assign.Command = []string{"true"} }, false},
		"unit without its build":  {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.Build = uuid.Nil }, false},
		"unit with a bad sha256":  {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.Binary.SHA256 = strings.Repeat("A", 64) }, false},
		"unit with an index <0":   {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.Binary.Index = -1 }, false},
		"unit outside /workspace": {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.Directory = "/etc" }, false},
		"unit at the root":        {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.Directory = "." }, true},
		"unit with -race":         {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.Flags = []string{"-race"} }, false},
		"unit with -count":        {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.Flags = []string{"-count=1"} }, false},
		"unit without a timeout":  {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.TimeoutSeconds = 0 }, false},
		"unit without its GOARCH": {func(assign *protocol.Assign) { asUnit(assign); assign.Unit.Environment = model.GoEnvironment{} }, false},
	} {
		data, err := json.Marshal(assignOf(test.shape))
		require.NoError(t, err)
		if test.valid {
			var decoded protocol.Assign
			require.NoError(t, protocol.Decode(data, &decoded), name)
			require.Equal(t, assignOf(test.shape).Kind, decoded.Kind, name)
		} else {
			require.ErrorIs(t, protocol.Decode(data, &protocol.Assign{}), protocol.ErrMalformed, name)
		}
	}
}

// A unit's payload travels whole: the decoded assign is the one sent.
func TestAUnitsPayloadTravelsWhole(t *testing.T) {
	t.Parallel()
	sent := assignOf(func(assign *protocol.Assign) {
		assign.Kind, assign.Run, assign.Command, assign.Unit = protocol.KindUnit, uuid.New(), nil, unitPayload()
	})
	data, err := json.Marshal(sent)
	require.NoError(t, err)
	var decoded protocol.Assign
	require.NoError(t, protocol.Decode(data, &decoded))
	require.Equal(t, sent, decoded)
}

// A payload's environment travels as its variables and is refused on decode when it is not exactly
// what the leader keys (model.GoEnvironment's JSON).
func TestAPayloadsEnvironmentIsTheKeyedOne(t *testing.T) {
	t.Parallel()
	sent := assignOf(func(assign *protocol.Assign) {
		assign.Kind, assign.Run, assign.Command, assign.Build = protocol.KindBuild, uuid.New(), nil, buildPayload()
	})
	data, err := json.Marshal(sent)
	require.NoError(t, err)
	require.Contains(t, string(data), `"environment":["GOENV=off","GOTOOLCHAIN=local","GOFLAGS=","GOWORK=off","GOEXPERIMENT=","GOARCH=amd64","GOAMD64=v1"]`)
	tampered := strings.Replace(string(data), `"GOARCH=amd64","GOAMD64=v1"`, `"GOAMD64=v1","GOARCH=amd64"`, 1)
	require.ErrorIs(t, protocol.Decode([]byte(tampered), &protocol.Assign{}), protocol.ErrMalformed)
}

// A welcome's assignments are held to every rule of a live assign: a redelivery after a reconnect
// or a leader's restart carries the kind and the payload as an assign does (B83, B130).
func TestAWelcomesAssignmentsAreHeldToTheAssignsRules(t *testing.T) {
	t.Parallel()
	welcome := func(assign protocol.Assign) []byte {
		data, err := json.Marshal(protocol.Welcome{Type: protocol.TypeWelcome, Generation: 1, Assignments: []protocol.Assign{assign}, PoolTargets: []protocol.PoolTarget{}})
		require.NoError(t, err)
		return data
	}
	require.NoError(t, protocol.Decode(welcome(assignOf(func(*protocol.Assign) {})), &protocol.Welcome{}), "a command")
	asUnit := func(shape func(*protocol.UnitAssignment)) func(*protocol.Assign) {
		return func(assign *protocol.Assign) {
			assign.Kind, assign.Run, assign.Command, assign.Unit = protocol.KindUnit, uuid.New(), nil, unitPayload()
			shape(assign.Unit)
		}
	}
	require.NoError(t, protocol.Decode(welcome(assignOf(asUnit(func(*protocol.UnitAssignment) {}))), &protocol.Welcome{}), "a unit")
	for name, shape := range map[string]func(*protocol.Assign){
		"no kind":            func(assign *protocol.Assign) { assign.Kind, assign.Run = "", uuid.New() },
		"kind shell":         func(assign *protocol.Assign) { assign.Kind, assign.Run = "shell", uuid.New() },
		"a unit's ../../etc": asUnit(func(unit *protocol.UnitAssignment) { unit.Directory = "../../etc" }),
		"a unit's -exec":     asUnit(func(unit *protocol.UnitAssignment) { unit.Flags = []string{"-exec=/bin/sh"} }),
		"a build without its plan's candidates": func(assign *protocol.Assign) {
			assign.Kind, assign.Run, assign.Command, assign.Build = protocol.KindBuild, uuid.New(), nil, buildPayload()
			assign.Build.Plan.Candidates = nil
		},
	} {
		require.ErrorIs(t, protocol.Decode(welcome(assignOf(shape)), &protocol.Welcome{}), protocol.ErrMalformed, name)
	}
}
