package model_test

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A run's files are part of the policy it is recorded under: other outputs and other inputs are
// other policies, their order is not, and a run without files keeps the executor's (B140).
func TestAPartsFilesMarkItsPolicy(t *testing.T) {
	t.Parallel()
	first := model.PartInput{Name: "unit/1/cover.out", SHA256: "aa"}
	second := model.PartInput{Name: "unit/2/cover.out", SHA256: "bb"}
	given := model.Run{Files: model.PartFiles{Inputs: []model.PartInput{first, second}}}

	assert.Equal(t, "policy", model.Run{}.Policy("policy"))
	assert.Empty(t, given.Policy(""))
	assert.NotEqual(t, "policy", given.Policy("policy"))
	assert.Equal(t, given.Policy("policy"), model.Run{Files: model.PartFiles{Inputs: []model.PartInput{second, first}}}.Policy("policy"))
	changed := second
	changed.SHA256 = "cc"
	assert.NotEqual(t, given.Policy("policy"), model.Run{Files: model.PartFiles{Inputs: []model.PartInput{first, changed}}}.Policy("policy"))
	assert.NotEqual(t,
		model.Run{Files: model.PartFiles{Outputs: []string{"a"}}}.Policy("policy"),
		model.Run{Files: model.PartFiles{Outputs: []string{"b"}}}.Policy("policy"))
	assert.Equal(t, "unit/2/a/b", model.ClosingInputName(model.Run{Part: "unit", Shard: model.Shard{Index: 2, Total: 8}}, "a/b"))
	assert.Equal(t, "lint/a", model.ClosingInputName(model.Run{Part: "lint"}, "a"))
}

// The closing part is given every part's files under the part's name and shard, and a set over a
// bound is refused whole (B140).
func TestTheClosingPartsInputsAreThePartsFiles(t *testing.T) {
	t.Parallel()
	one := model.Run{ID: uuid.New(), Part: "unit", Shard: model.Shard{Index: 1, Total: 2}}
	lint := model.Run{ID: uuid.New(), Part: "lint"}
	files := map[uuid.UUID][]model.RunBlob{
		one.ID:  {{Name: "z", SHA256: "1", Bytes: 1}, {Name: "a", SHA256: "2", Bytes: 1, Executable: true}},
		lint.ID: {{Name: "a", SHA256: "3", Bytes: 1}},
	}

	inputs, rows, err := model.ClosingInputs([]model.Run{one, lint}, files)
	require.NoError(t, err)
	assert.Equal(t, []model.PartInput{{Name: "unit/1/a", SHA256: "2", Executable: true}, {Name: "unit/1/z", SHA256: "1"}, {Name: "lint/a", SHA256: "3"}}, inputs)
	assert.Equal(t, "inputs/unit/1/a", rows[0].Name)

	for name, over := range map[string][]model.RunBlob{
		"bytes": {{Name: "a", Bytes: model.MaximumRunBlobBytes + 1}},
		"name":  {{Name: strings.Repeat("n", 1020)}},
		"files": make([]model.RunBlob, model.MaximumClosingInputs+1),
	} {
		_, _, err := model.ClosingInputs([]model.Run{lint}, map[uuid.UUID][]model.RunBlob{lint.ID: over})
		_, refused := errors.AsType[model.PartInputsError](err)
		assert.True(t, refused, name)
	}
}

// A green part has a file for every output it declared: a record that holds none of one gives the
// closing part no inputs to be green over (B140).
func TestAClosingPartIsNotGivenFilesShortOfADeclaredOutput(t *testing.T) {
	t.Parallel()
	part := model.Run{ID: uuid.New(), Part: "unit", Files: model.PartFiles{Outputs: []string{"cover.out", "report/..."}}}
	files := map[uuid.UUID][]model.RunBlob{part.ID: {{Run: part.ID, Name: "cover.out", SHA256: strings.Repeat("a", 64), Bytes: 1}}}

	_, _, err := model.ClosingInputs([]model.Run{part}, files)

	require.Equal(t, model.PartInputsError("closing not run: the record holds no file of the output report/... of unit"), err)

	files[part.ID] = append(files[part.ID], model.RunBlob{Run: part.ID, Name: "report/a.xml", SHA256: strings.Repeat("b", 64), Bytes: 1})
	part.FilesManifest = model.FilesManifest(files[part.ID])
	inputs, _, err := model.ClosingInputs([]model.Run{part}, files)

	require.NoError(t, err)
	require.Len(t, inputs, 2)
}

// Files over the bound are read cut off, so the bound is named, not an output whose files the cut
// left out (B140).
func TestOutputsOverTheFileBoundAreRefusedByTheBound(t *testing.T) {
	t.Parallel()
	part := model.Run{ID: uuid.New(), Part: "unit", Files: model.PartFiles{Outputs: []string{"profiles/...", "zzz.out"}}}
	files := map[uuid.UUID][]model.RunBlob{}
	for index := range model.MaximumClosingInputs + 1 {
		files[part.ID] = append(files[part.ID], model.RunBlob{Run: part.ID, Name: "profiles/" + strconv.Itoa(index), SHA256: strings.Repeat("a", 64)})
	}

	_, _, err := model.ClosingInputs([]model.Run{part}, files)

	require.Equal(t, model.PartInputsError("closing not run: the parts' outputs are over "+strconv.Itoa(model.MaximumClosingInputs)+" files"), err)
}

// The closing part judges by all a part ended with or not at all (B140): one of two files of a
// declared output lost is no smaller set to judge by.
func TestAClosingPartIsNotGivenOtherFilesThanAPartEndedWith(t *testing.T) {
	t.Parallel()
	part := model.Run{ID: uuid.New(), Part: "unit", Files: model.PartFiles{Outputs: []string{"report/..."}}}
	whole := []model.RunBlob{{Name: "report/a", SHA256: "1", Bytes: 1}, {Name: "report/b", SHA256: "2", Bytes: 1}}
	part.FilesManifest = model.FilesManifest(whole)

	for name, held := range map[string][]model.RunBlob{
		"a row lost":  whole[:1],
		"a row added": append(slices.Clone(whole), model.RunBlob{Name: "report/c", SHA256: "3"}),
		"other bytes": {whole[0], {Name: "report/b", SHA256: "3", Bytes: 1}},
	} {
		inputs, _, err := model.ClosingInputs([]model.Run{part}, map[uuid.UUID][]model.RunBlob{part.ID: held})
		require.ErrorIs(t, err, model.PartInputsError("closing not run: the record holds other files of unit than it ended with"), name)
		require.Empty(t, inputs, name)
	}
}
