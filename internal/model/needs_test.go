package model_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// preparedRecipe is a part that builds a file, two shards that need it, a part that needs none
// and the closing part.
func preparedRecipe() model.Recipe {
	build := part("build", 1)
	build.Outputs = []string{"sandbox/test"}
	service := part("service", 2)
	service.Needs, service.Outputs = []string{"build"}, []string{"cover.out"}
	lint := part("lint", 1)
	lint.Outputs = []string{"lint.txt"}
	closing := part(model.ClosingPartName, 1)
	closing.Closing = true
	return splitRecipe(build, service, lint, closing)
}

func preparedRun() model.Run {
	return model.Run{ID: uuid.Must(uuid.NewV7()), Recipe: preparedRecipe(), Commit: "c0", Tree: "t0"}
}

// begun are the runs the split run begins with, each inserted under it.
func begun(split model.Run) []model.Run {
	return inserted(split.PartRuns(split.Commit))
}

func inserted(runs []model.Run) []model.Run {
	for index := range runs {
		runs[index].ID = uuid.Must(uuid.NewV7())
	}
	return runs
}

// ended is the part ended with that verdict and merged; no verdict is a cancelled part.
func ended(part model.Run, verdict model.Verdict) model.Run {
	part.State, part.Verdict, part.PartMergedAt = model.RunStateFinished, verdict, new(time.Now())
	if verdict == "" {
		part.State = model.RunStateCancelled
	}
	return part
}

func names(parts []model.Part) []string {
	var named []string
	for _, part := range parts {
		named = append(named, part.Name)
	}
	return named
}

func TestAFollowerNeedsAPartWithAFileDeclaredBeforeIt(t *testing.T) {
	t.Parallel()
	validate := func(change func(parts []model.Part)) error {
		recipe := preparedRecipe()
		change(recipe.Parts)
		return model.NewProject{Name: "builder", Image: "example.com/sandbox:1", Recipes: []model.Recipe{recipe}}.WithDefaults().Validate()
	}
	require.NoError(t, validate(func([]model.Part) {}))
	for name, change := range map[string]func(parts []model.Part){
		"an empty list":            func(parts []model.Part) { parts[1].Needs = []string{} },
		"an unknown part":          func(parts []model.Part) { parts[1].Needs = []string{"assets"} },
		"a later part":             func(parts []model.Part) { parts[1].Needs = []string{"lint"} },
		"itself":                   func(parts []model.Part) { parts[1].Needs = []string{"service"} },
		"a name twice":             func(parts []model.Part) { parts[1].Needs = []string{"build", "build"} },
		"a part without outputs":   func(parts []model.Part) { parts[0].Outputs = nil },
		"a sharded part":           func(parts []model.Part) { parts[0].Shards = 2 },
		"a chain":                  func(parts []model.Part) { parts[2].Needs = []string{"service"} },
		"the closing part needing": func(parts []model.Part) { parts[3].Needs = []string{"build"} },
	} {
		require.ErrorIs(t, validate(change), model.ErrInvalid, name)
	}
}

func TestAStoredDeclarationWithoutNeedsKeepsItsBytes(t *testing.T) {
	t.Parallel()
	stored := `[{"name":"lint","command":["just","lint"],"shards":1,"timeoutSeconds":60}]`
	parts, err := model.ParseParts([]byte(stored))
	require.NoError(t, err)
	require.Equal(t, stored, model.CanonicalParts(parts))
	recipe := preparedRecipe()
	read, err := model.ParseParts([]byte(model.CanonicalParts(recipe.Parts)))
	require.NoError(t, err)
	require.Equal(t, []string{"build"}, read[1].Needs)
}

func TestASplitRunBeginsWithoutItsFollowers(t *testing.T) {
	t.Parallel()
	runs := preparedRun().PartRuns("c0")
	require.Len(t, runs, 2)
	require.Equal(t, "build", runs[0].Part)
	require.True(t, runs[0].Files.Prepares)
	require.Equal(t, "lint", runs[1].Part)
	require.False(t, runs[1].Files.Prepares)
}

// Whatever the preparing part and the others end with: a follower is due only behind a green one,
// and no split run is green while a follower has no run.
func TestNoEndingIsGreenWithoutItsFollowers(t *testing.T) {
	t.Parallel()
	endings := []model.Verdict{model.VerdictGreen, model.VerdictRed, model.VerdictErrored, ""}
	for _, build := range endings {
		for _, lint := range endings {
			split := preparedRun()
			parts := begun(split)
			parts[0], parts[1] = ended(parts[0], build), ended(parts[1], lint)
			followers := split.Followers(parts)
			require.Equal(t, 1, followers.Unrun(), "%s, %s", build, lint)
			if build == model.VerdictGreen {
				require.Equal(t, []string{"service"}, names(followers.Due))
				require.Empty(t, followers.Lines())
			} else {
				require.Len(t, followers.Never, 1, "%s, %s", build, lint)
				require.Contains(t, followers.Lines(), "[builder] service not run: build is ")
			}
			outcome := model.MergeParts(len(parts), parts, followers)
			require.NotEqual(t, model.VerdictGreen, outcome.Verdict, "%s, %s", build, lint)
			if build == model.VerdictRed || lint == model.VerdictRed {
				require.Equal(t, model.VerdictRed, outcome.Verdict)
			}
		}
	}
}

func TestAFollowerWaitsForItsPreparingPartToBeMerged(t *testing.T) {
	t.Parallel()
	split := preparedRun()
	parts := begun(split)
	require.Equal(t, []string{"service"}, names(split.Followers(parts).Held))
	parts[0] = ended(parts[0], model.VerdictRed)
	parts[0].TimedOut = true
	require.Equal(t, "[builder] service not run: build is red (timed out)\n", split.Followers(parts).Lines())
	parts[0].PartMergedAt = nil
	require.Equal(t, []string{"service"}, names(split.Followers(parts).Held))
	parts[0] = ended(parts[0], model.VerdictGreen)
	parts[0].PartMergedAt = nil
	require.Equal(t, []string{"service"}, names(split.Followers(parts).Held))
}

func TestASplitRunHoldsFollowersOnlyBehindTheirGreenPart(t *testing.T) {
	t.Parallel()
	split := preparedRun()
	first := begun(split)
	require.True(t, split.Holds(first))

	green := []model.Run{ended(first[0], model.VerdictGreen), first[1]}
	followers := inserted(split.FollowerRuns(split.Recipe.Parts[1], "c0"))
	closing, _ := split.ClosingRun("c0")
	whole := append(append([]model.Run{}, green...), followers...)
	require.True(t, split.Holds(green))
	require.True(t, split.Holds(whole))
	require.True(t, split.Holds(append(whole, closing)))
	require.Zero(t, split.Followers(whole).Unrun())

	require.False(t, split.Holds(append(append([]model.Run{}, first...), followers...)), "the needed part has not ended")
	red := []model.Run{ended(first[0], model.VerdictRed), first[1]}
	require.False(t, split.Holds(append(red, followers...)), "the needed part is red")
	require.False(t, split.Holds(append(append([]model.Run{}, green[1]), followers...)), "no needed part")
	require.False(t, split.Holds(append(append([]model.Run{}, green...), followers[0])), "a shard is missing")
	require.False(t, split.Holds(append(append([]model.Run{}, green...), closing)), "closing without the followers")
	require.False(t, split.Holds(append(append([]model.Run{}, whole...), followers...)), "followers twice")
}

// readySplit is a split run whose preparing part ended green with its file.
type readySplit struct {
	split         model.Run
	wanted, parts []model.Run
	files         map[uuid.UUID][]model.RunBlob
}

func prepared() readySplit {
	split := preparedRun()
	wanted := split.PartRuns("c0")[:1]
	wanted[0].ParentRun = new(split.ID)
	parts := inserted(split.PartRuns("c0"))
	parts[0] = ended(parts[0], model.VerdictGreen)
	files := map[uuid.UUID][]model.RunBlob{parts[0].ID: {{Run: parts[0].ID, Name: "sandbox/test", SHA256: "aa", Bytes: 3, Executable: true}}}
	return readySplit{split: split, wanted: wanted, parts: parts, files: files}
}

func TestAFollowerIsGivenOnlyTheFilesOfItsOwnSplitRunsGreenPart(t *testing.T) {
	t.Parallel()
	ready := prepared()
	inputs, rows, err := model.FollowerInputs("service", ready.wanted, ready.parts, ready.files)
	require.NoError(t, err)
	require.Equal(t, []model.PartInput{{Name: "build/sandbox/test", SHA256: "aa", Executable: true}}, inputs)
	require.Equal(t, "inputs/build/sandbox/test", rows[0].Name)

	for name, change := range map[string]func(part *model.Run){
		"another command":   func(part *model.Run) { part.Recipe.Command = []string{"just", "other"} },
		"another timeout":   func(part *model.Run) { part.Recipe.Timeout = time.Hour },
		"another image":     func(part *model.Run) { part.Image = "example.com/other:1" },
		"another tree":      func(part *model.Run) { part.Tree = "t1" },
		"another commit":    func(part *model.Run) { part.Commit = "c1" },
		"another split run": func(part *model.Run) { part.ParentRun = new(uuid.Must(uuid.NewV7())) },
		"red":               func(part *model.Run) { part.Verdict = model.VerdictRed },
		"not ended":         func(part *model.Run) { part.State = model.RunStateRunning },
	} {
		ready := prepared()
		change(&ready.parts[0])
		inputs, _, err := model.FollowerInputs("service", ready.wanted, ready.parts, ready.files)
		require.ErrorIs(t, err, model.PartInputsError("service not run: the files of build are not this run's"), name)
		require.Empty(t, inputs, name)
	}
}

func TestAFollowerIsNotGivenAPartWhoseFilesTheRecordLost(t *testing.T) {
	t.Parallel()
	ready := prepared()
	_, _, err := model.FollowerInputs("service", ready.wanted, ready.parts, nil)
	require.ErrorIs(t, err, model.PartInputsError("service not run: the record holds no file of the output sandbox/test of build"))
}

func TestTheClosingPartIsNotGivenAPreparingPartsFiles(t *testing.T) {
	t.Parallel()
	ready := prepared()
	split, parts, files := ready.split, ready.parts, ready.files
	followers := inserted(split.FollowerRuns(split.Recipe.Parts[1], "c0"))
	all := append(append([]model.Run{}, parts...), followers...)
	files[parts[1].ID] = []model.RunBlob{{Name: "lint.txt", SHA256: "bb"}}
	for _, follower := range followers {
		files[follower.ID] = []model.RunBlob{{Name: "cover.out", SHA256: "cc"}}
	}
	inputs, _, err := model.ClosingInputs(all, files)
	require.NoError(t, err)
	var given []string
	for _, input := range inputs {
		given = append(given, input.Name)
	}
	require.Equal(t, []string{"lint/lint.txt", "service/1/cover.out", "service/2/cover.out"}, given)
}
