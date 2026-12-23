package model_test

import (
	"errors"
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
		_, refused := errors.AsType[model.ClosingInputsError](err)
		assert.True(t, refused, name)
	}
}
