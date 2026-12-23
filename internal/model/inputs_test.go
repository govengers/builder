package model_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// An input is a path.Match pattern of a whole file name, or of a directory above it with "/...".
func TestWhichFilesInputsName(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		input string
		reads []string
		not   []string
	}{
		"a file":           {"go.mod", []string{"go.mod"}, []string{"ui/go.mod", "go.sum"}},
		"a star":           {"*.go", []string{"main.go"}, []string{"cmd/main.go"}},
		"a subtree":        {"ui/...", []string{"ui", "ui/a", "ui/src/b"}, []string{"uix/a", "a/ui/b"}},
		"a class":          {"ui[^x]app.ts", []string{"ui-app.ts"}, []string{"ui/app.ts", "uixapp.ts"}},
		"a starred prefix": {"packages/*/src/...", []string{"packages/a/src/x", "packages/b/src/y/z"}, []string{"packages/a/x", "packages/src/x"}},
	} {
		for _, file := range test.reads {
			require.True(t, model.ReadsInput([]string{test.input}, file), "%s: %s", name, file)
		}
		for _, file := range test.not {
			require.False(t, model.ReadsInput([]string{test.input}, file), "%s: %s", name, file)
		}
	}
}

// A part's inputs are part of its declaration's canonical form, only when declared, and refused
// when they are no patterns.
func TestAPartsInputsAreDeclared(t *testing.T) {
	t.Parallel()
	part := model.Part{Name: "ui", Command: []string{"just"}, Shards: 1, Timeout: 1e9}
	require.NotContains(t, model.CanonicalParts([]model.Part{part}), "inputs")
	part.Inputs = []string{"ui/..."}
	parsed, err := model.ParseParts([]byte(model.CanonicalParts([]model.Part{part})))
	require.NoError(t, err)
	require.Equal(t, part.Inputs, parsed[0].Inputs)

	for name, inputs := range map[string][]string{"none": {}, "above the tree": {"../a"}, "twice": {"a", "a"}} {
		part.Inputs = inputs
		recipe := model.Recipe{Name: "check", Parts: []model.Part{part}, Timeout: 1e9, Kind: model.RecipeKindCheck}
		err := model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{recipe}}.Validate()
		require.ErrorContains(t, err, "inputs", name)
	}
}

// Every segment of an input is a pattern of its own, and the refusal names the one that is not.
func TestAnInputWhoseSegmentIsNoPatternIsRefusedWithTheSegment(t *testing.T) {
	t.Parallel()
	for input, segment := range map[string]string{"ui[a/b]test": `"ui[a"`, `ui\/app.ts`: `"ui\\"`} {
		recipe := model.Recipe{Name: "check", Kind: model.RecipeKindCheck, Timeout: 1e9, Parts: []model.Part{
			{Name: "ui", Command: []string{"just"}, Shards: 1, Timeout: 1e9, Inputs: []string{input}},
		}}
		err := model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{recipe}}.Validate()
		var refused *model.ValidationError
		require.ErrorAs(t, err, &refused, input)
		require.Contains(t, refused.Fields["recipes[0].parts[0].inputs"], "the segment "+segment, input)
	}
}

// The closing part (B140) reads its parts' outputs on the whole tree: it declares no inputs.
func TestAClosingPartDeclaresNoInputs(t *testing.T) {
	t.Parallel()
	recipe := model.Recipe{Name: "check", Kind: model.RecipeKindCheck, Timeout: 1e9, Parts: []model.Part{
		{Name: "ui", Command: []string{"just"}, Shards: 1, Timeout: 1e9, Inputs: []string{"ui/..."}, Outputs: []string{"coverage/..."}},
		{Name: model.ClosingPartName, Command: []string{"just"}, Shards: 1, Timeout: 1e9, Closing: true},
	}}
	project := model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{recipe}}
	require.NoError(t, project.Validate())
	recipe.Parts[1].Inputs = []string{"ui/..."}
	require.ErrorContains(t, project.Validate(), "closing")
}
