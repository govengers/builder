package model_test

import (
	"fmt"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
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

// fed are a follower's runs as they are inserted, given files of those names.
func fed(runs []model.Run, names ...string) []model.Run {
	var inputs []model.PartInput
	for _, name := range names {
		inputs = append(inputs, model.PartInput{Name: name, SHA256: "aa"})
	}
	for index := range runs {
		runs[index].Files.Inputs = inputs
	}
	return inserted(runs)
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
			outcome := model.MergeParts(split, len(parts), parts)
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
	followers := fed(split.FollowerRuns(split.Recipe.Parts[1], "c0"), "build/sandbox/test")
	closing, _ := split.ClosingRun("c0")
	whole := append(append([]model.Run{}, green...), followers...)
	require.True(t, split.Holds(green))
	require.True(t, split.Holds(whole))
	behind := slices.Clone(whole)
	slices.Reverse(behind) // followers a later leader inserted, its clock behind, come first
	require.True(t, split.Holds(behind))
	done := []model.Run{ended(whole[0], model.VerdictGreen), ended(whole[1], model.VerdictGreen), ended(whole[2], model.VerdictGreen), ended(whole[3], model.VerdictGreen)}
	require.True(t, split.Holds(append(done, closing)))
	for index := range done {
		for name, change := range map[string]func(run *model.Run){
			"queued":     func(run *model.Run) { run.State, run.Verdict, run.PartMergedAt = model.RunStateQueued, "", nil },
			"not merged": func(run *model.Run) { run.PartMergedAt = nil },
			"red":        func(run *model.Run) { run.Verdict = model.VerdictRed },
		} {
			changed := slices.Clone(done)
			change(&changed[index])
			require.False(t, split.Holds(append(changed, closing)), "closing behind %d %s", index, name)
		}
	}
	require.Zero(t, split.Followers(whole).Unrun())

	require.False(t, split.Holds(append(append([]model.Run{}, first...), followers...)), "the needed part has not ended")
	red := []model.Run{ended(first[0], model.VerdictRed), first[1]}
	require.False(t, split.Holds(append(red, followers...)), "the needed part is red")
	require.False(t, split.Holds(append(append([]model.Run{}, green[1]), followers...)), "no needed part")
	require.False(t, split.Holds(append(append([]model.Run{}, green...), followers[0])), "a shard is missing")
	require.False(t, split.Holds(append(append([]model.Run{}, green...), closing)), "closing without the followers")
	require.False(t, split.Holds(append(append([]model.Run{}, whole...), followers...)), "followers twice")
	unmerged := []model.Run{ended(first[0], model.VerdictGreen), first[1]}
	unmerged[0].PartMergedAt = nil
	require.False(t, split.Holds(append(unmerged, followers...)), "the needed part is not merged")
	for name, inputs := range map[string][]string{"no files": nil, "another part's files": {"lint/lint.txt"}} {
		starved := fed(split.FollowerRuns(split.Recipe.Parts[1], "c0"), inputs...)
		require.False(t, split.Holds(append(slices.Clone(green), starved...)), name)
	}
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
	parts[0].FilesManifest = model.FilesManifest(files[parts[0].ID])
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
	for index := range all {
		all[index].FilesManifest = model.FilesManifest(files[all[index].ID])
	}
	inputs, _, err := model.ClosingInputs(all, files)
	require.NoError(t, err)
	var given []string
	for _, input := range inputs {
		given = append(given, input.Name)
	}
	require.Equal(t, []string{"lint/lint.txt", "service/1/cover.out", "service/2/cover.out"}, given)
}

// Four preparing parts are the most one part needs; a single shard of its own, the follower
// needed here is refused only for its needs.
func TestAPartNeedsAtMostFourAndNoPartThatNeeds(t *testing.T) {
	t.Parallel()
	validate := func(preparing int, chained bool) error {
		var parts []model.Part
		var needs []string
		for index := range preparing {
			one := part(fmt.Sprintf("build%d", index), 1)
			one.Outputs = []string{"out"}
			parts, needs = append(parts, one), append(needs, one.Name)
		}
		follower := part("service", 1)
		follower.Needs, follower.Outputs = needs, []string{"out"}
		parts = append(parts, follower)
		if chained {
			last := part("last", 1)
			last.Needs = []string{"service"}
			parts = append(parts, last)
		}
		return model.NewProject{Name: "builder", Image: "example.com/sandbox:1", Recipes: []model.Recipe{splitRecipe(parts...)}}.WithDefaults().Validate()
	}
	require.NoError(t, validate(4, false))
	require.ErrorIs(t, validate(5, false), model.ErrInvalid)
	require.ErrorIs(t, validate(1, true), model.ErrInvalid)
}

func TestAFollowerIsNotGivenFilesShortOfWhatItsPartEndedWith(t *testing.T) {
	t.Parallel()
	ready := prepared()
	build := ready.parts[0].ID
	whole := append(slices.Clone(ready.files[build]), model.RunBlob{Name: "sandbox/more", SHA256: "bb"})
	ready.wanted[0].Files.Outputs = []string{"sandbox/*"}
	ready.parts[0].FilesManifest = model.FilesManifest(whole)
	ready.files[build] = whole
	_, _, err := model.FollowerInputs("service", ready.wanted, ready.parts, ready.files)
	require.NoError(t, err)

	for name, held := range map[string][]model.RunBlob{
		"a row lost":  whole[:1],
		"a row added": append(slices.Clone(whole), model.RunBlob{Name: "sandbox/new", SHA256: "cc"}),
		"other bytes": {whole[0], {Name: "sandbox/more", SHA256: "dd"}},
	} {
		ready.files[build] = held
		inputs, _, err := model.FollowerInputs("service", ready.wanted, ready.parts, ready.files)
		require.ErrorIs(t, err, model.PartInputsError("service not run: the record holds other files of build than it ended with"), name)
		require.Empty(t, inputs, name)
	}
}

func TestAPreparingPartsFilesDoNotCountForTheClosingPart(t *testing.T) {
	t.Parallel()
	ready := prepared()
	ready.files[ready.parts[0].ID] = make([]model.RunBlob, model.MaximumClosingInputs)
	ready.files[ready.parts[1].ID] = []model.RunBlob{{Name: "lint.txt", SHA256: "bb"}}
	ready.parts[1].FilesManifest = model.FilesManifest(ready.files[ready.parts[1].ID])
	inputs, _, err := model.ClosingInputs(ready.parts, ready.files)
	require.NoError(t, err)
	require.Len(t, inputs, 1)
}

func TestAFollowersRunIsKeyedByWhatItNeedsAndIsGiven(t *testing.T) {
	t.Parallel()
	split := preparedRun()
	starved := split.FollowerRuns(split.Recipe.Parts[1], "c0")[0]
	plain := starved
	plain.Files.Needs = nil
	require.NotEqual(t, plain.Policy("p"), starved.Policy("p"), "a follower is never answered as its command alone")
	need, unfed := starved.Files.Unfed()
	require.True(t, unfed)
	require.Equal(t, "build", need)
	given := fed([]model.Run{starved}, "build/sandbox/test")[0]
	_, unfed = given.Files.Unfed()
	require.False(t, unfed)
	require.NotEqual(t, starved.Policy("p"), given.Policy("p"))
}

func TestARedSplitRunAlsoNamesTheErroredPartThatKeptAFollower(t *testing.T) {
	t.Parallel()
	split := preparedRun()
	parts := begun(split)
	parts[0], parts[1] = ended(parts[0], model.VerdictErrored), ended(parts[1], model.VerdictRed)
	outcome := model.MergeParts(split, len(parts), parts)
	require.Equal(t, model.VerdictRed, outcome.Verdict)
	require.Equal(t, "service not run: build is errored; closing not run: build is errored; 1 of 2 parts red: lint", outcome.Summary)
}

// Each needed part that kept a follower from running is named once, in declared order (B168).
func TestTheSummaryNamesEveryNeededPartThatFailed(t *testing.T) {
	t.Parallel()
	split := preparedRun()
	split.Recipe.Parts = []model.Part{
		{Name: "build", Shards: 1, Outputs: []string{"a"}},
		{Name: "generate", Shards: 1, Outputs: []string{"b"}},
		{Name: "service", Shards: 1, Needs: []string{"generate", "build"}},
		{Name: "report", Shards: 1, Needs: []string{"build"}},
	}
	parts := begun(split)
	require.Len(t, parts, 2)
	parts[0], parts[1] = ended(parts[0], model.VerdictRed), ended(parts[1], model.VerdictErrored)

	summary := model.MergeParts(split, len(parts), parts).Summary

	require.True(t, strings.HasPrefix(summary, "service not run: build is red; service not run: generate is errored; "), summary)
}

// declaredRuns are the runs a split run of parts has once every part has run.
func declaredRuns(parts []model.Part) []model.Run {
	var declared []model.Run
	for _, one := range parts {
		for index := 1; index <= one.Shards; index++ {
			run := model.Run{ID: uuid.Must(uuid.NewV7()), Part: one.Name}
			if one.Shards > 1 {
				run.Shard = model.Shard{Index: index, Total: one.Shards}
			}
			declared = append(declared, run)
		}
	}
	return declared
}

// gone is the combination-th way the declared runs can have gone, each missing, green, red or
// errored: those there, and whether every one is there and green.
func gone(declared []model.Run, combination int) (present []model.Run, every bool) {
	endings := []model.Verdict{"", model.VerdictGreen, model.VerdictRed, model.VerdictErrored}
	every = true
	for _, run := range declared {
		verdict := endings[combination%len(endings)]
		combination /= len(endings)
		every = every && verdict == model.VerdictGreen
		if verdict != "" {
			present = append(present, ended(run, verdict))
		}
	}
	return present, every
}

// shapes are the declarations of up to four parts beginning with parts.
func shapes(parts []model.Part, preparing []string) [][]model.Part {
	var all [][]model.Part
	if len(parts) > 0 {
		all = append(all, parts)
	}
	if len(parts) == 4 || len(parts) > 0 && parts[len(parts)-1].Closing {
		return all
	}
	for _, kind := range []string{"plain", "sharded", "preparing", "follower", "closing"} {
		next := part(fmt.Sprintf("part%d", len(parts)), 1)
		named := preparing
		switch kind {
		case "sharded":
			next.Shards = 2
		case "preparing":
			next.Outputs = []string{"out"}
			named = append(slices.Clone(preparing), next.Name)
		case "follower":
			if len(preparing) == 0 {
				continue
			}
			next.Needs = preparing
		case "closing":
			next.Name, next.Closing = model.ClosingPartName, true
		}
		all = append(all, shapes(append(slices.Clone(parts), next), named)...)
	}
	return all
}

// Every recipe of up to four parts and every way its runs can have gone: green only when every
// declared run is there and green. The ways are dealt out to tests that run at once.
func TestASplitRunIsGreenOnlyWhenEveryDeclaredRunIs(t *testing.T) {
	t.Parallel()
	const hands = 16
	all := shapes(nil, nil)
	combinations := 0
	for _, parts := range all {
		combinations += waysToGo(declaredRuns(parts))
	}
	require.Greater(t, combinations, 10_000)
	var judged atomic.Int64
	t.Cleanup(func() { require.EqualValues(t, combinations, judged.Load(), "every way is judged") })
	// Every way is garbage at once: at the default the collector takes as long as the ways.
	percent := debug.SetGCPercent(1600)
	t.Cleanup(func() { debug.SetGCPercent(percent) })
	for hand := range hands {
		t.Run(strconv.Itoa(hand), func(t *testing.T) {
			t.Parallel()
			for _, parts := range all {
				judged.Add(requireGreenOnlyWhenEveryRunIs(t, parts, hand, hands))
			}
		})
	}
}

// requireGreenOnlyWhenEveryRunIs judges every step-th way the runs of parts can have gone, from the first on,
// and says how many it judged.
func requireGreenOnlyWhenEveryRunIs(t *testing.T, parts []model.Part, first, step int) (judged int64) {
	t.Helper()
	split := model.Run{ID: uuid.Must(uuid.NewV7()), Recipe: splitRecipe(parts...)}
	declared := declaredRuns(parts)
	for combination := first; combination < waysToGo(declared); combination += step {
		present, every := gone(declared, combination)
		outcome := model.MergeParts(split, len(present), present)
		if (outcome.Verdict == model.VerdictGreen) != every {
			require.Failf(t, "wrong verdict", "%+v, combination %d: %s %s", parts, combination, outcome.Verdict, outcome.Summary)
		}
		judged++
	}
	return judged
}

// waysToGo is how many ways the declared runs can have gone (gone).
func waysToGo(declared []model.Run) int { return 1 << (2 * len(declared)) }

// The merge itself counts each shard once, all of one total: the same shard twice is no whole.
func TestASplitRunWithAShardTwiceIsNotGreen(t *testing.T) {
	t.Parallel()
	split := model.Run{ID: uuid.Must(uuid.NewV7()), Recipe: splitRecipe(part("unit", 2))}
	runs := declaredRuns(split.Recipe.Parts)
	for index := range runs {
		runs[index] = ended(runs[index], model.VerdictGreen)
	}
	require.Equal(t, model.VerdictGreen, model.MergeParts(split, 2, runs).Verdict)
	for name, shard := range map[string]model.Shard{"the first twice": {Index: 1, Total: 2}, "another total": {Index: 2, Total: 3}} {
		changed := slices.Clone(runs)
		changed[1].Shard = shard
		require.Equal(t, "1 declared parts did not run", model.MergeParts(split, 2, changed).Summary, name)
	}
}

// Followers kept by more parts than the summary holds are counted, never the closing part's reason
// lost (B140, B168).
func TestAFullSummaryCountsWhatKeptFollowersAndStillSaysClosing(t *testing.T) {
	t.Parallel()
	var declared []model.Part
	for _, letter := range []string{"a", "b", "c", "d"} {
		build := part(strings.Repeat(letter, 63), 1)
		build.Outputs = []string{"out"}
		service := part(strings.Repeat(letter, 62)+"z", 1)
		service.Needs = []string{build.Name}
		declared = append(declared, build, service)
	}
	split := model.Run{ID: uuid.Must(uuid.NewV7()), Recipe: splitRecipe(append(declared, closing())...)}
	runs := inserted(split.PartRuns("c0"))
	for index := range runs {
		runs[index] = ended(runs[index], model.VerdictRed)
	}

	summary := model.MergeParts(split, len(runs), runs).Summary

	require.LessOrEqual(t, len(summary), 500)
	require.Contains(t, summary, "; and 2 more; closing not run: "+strings.Repeat("a", 63)+" is red; ")
}

// Red parts that fill the summary leave room for the errored part that kept a follower.
func TestALongRedSummaryStillNamesWhatKeptAFollower(t *testing.T) {
	t.Parallel()
	long := part(strings.Repeat("l", 60), 16)
	build := part("build", 1)
	build.Outputs = []string{"out"}
	service := part("service", 1)
	service.Needs = []string{"build"}
	split := model.Run{ID: uuid.Must(uuid.NewV7()), Recipe: splitRecipe(build, service, long)}
	runs := inserted(split.PartRuns("c0"))
	runs[0] = ended(runs[0], model.VerdictErrored)
	for index := 1; index < len(runs); index++ {
		runs[index] = ended(runs[index], model.VerdictRed)
	}
	summary := model.MergeParts(split, len(runs), runs).Summary
	require.True(t, strings.HasPrefix(summary, "service not run: build is errored; 16 of 17 parts red: "), summary)
	require.LessOrEqual(t, len(summary), 500)
}
