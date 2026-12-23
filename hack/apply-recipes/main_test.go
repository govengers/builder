package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	declared = `{"recipes":[{"name":"check","parts":[{"name":"unit"},{"name":"ui","image":"browser:1"}]}]}`
	byName   = `{"image":"registry.example.com/team/sandbox:1","recipes":[
		{"name":"check","parts":[{"name":"ui","image":"registry.example.com/team/browser:1"}]},{"name":"probe","command":["true"]}]}`
)

// applied runs apply against a project that reads as live and answers what was written, nil for
// nothing.
func applied(t *testing.T, live string, chosen options) (written map[string]any, said string, err error) {
	t.Helper()
	chosen.project, chosen.file = "builder", filepath.Join(t.TempDir(), "recipes.json")
	require.NoError(t, os.WriteFile(chosen.file, []byte(declared), 0o600))
	var out strings.Builder
	err = apply(chosen, func(input []byte, arguments ...string) ([]byte, error) {
		if input == nil {
			return []byte(live), nil
		}
		assert.Contains(t, arguments, "update-project")
		return nil, json.Unmarshal(input, &written)
	}, io.Writer(&out))
	return written, out.String(), err
}

func asJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	return string(encoded)
}

func TestShortNamesNeverReplaceNamesOfARegistry(t *testing.T) {
	t.Parallel()
	for name, live := range map[string]string{
		"a part names one":       byName,
		"the project's image":    `{"image":"registry.example.com/team/sandbox:1","recipes":[]}`,
		"a registry with a port": `{"image":"localhost:5000/sandbox:1","recipes":[]}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			written, _, err := applied(t, live, options{})
			require.ErrorContains(t, err, "nothing written")
			require.ErrorContains(t, err, "--registry")
			require.ErrorContains(t, err, "browser:1")
			require.Nil(t, written)
		})
	}
}

func TestTheRegistryIsPutBeforeTheNamesAndOtherRecipesStay(t *testing.T) {
	t.Parallel()
	written, said, err := applied(t, byName, options{registry: "registry.example.com/team/"})
	require.NoError(t, err)
	require.JSONEq(t, `{"recipes":[{"name":"check","parts":[{"name":"unit"},{"name":"ui","image":"registry.example.com/team/browser:1"}]},
		{"name":"probe","command":["true"]}]}`, asJSON(t, written))
	require.Contains(t, said, "kept recipe probe")
}

func TestAProjectWithoutRegistryTakesTheShortNames(t *testing.T) {
	t.Parallel()
	written, _, err := applied(t, `{"image":"sandbox:1","recipes":[]}`, options{})
	require.NoError(t, err)
	require.JSONEq(t, declared, asJSON(t, written))
}

func TestAnotherImageOfARegistryNeedsTheWord(t *testing.T) {
	t.Parallel()
	chosen := options{registry: "registry.example.com/other"}
	written, _, err := applied(t, byName, chosen)
	require.ErrorContains(t, err, "recipe check part ui: registry.example.com/team/browser:1 -> registry.example.com/other/browser:1")
	require.Nil(t, written)

	chosen.changeImages = true
	written, said, err := applied(t, byName, chosen)
	require.NoError(t, err)
	require.NotNil(t, written)
	require.Contains(t, said, "-> registry.example.com/other/browser:1")
}

func TestAnImageNamedWholeWinsOverTheRegistry(t *testing.T) {
	t.Parallel()
	chosen := options{
		registry: "registry.example.com/other",
		images:   map[string]string{"browser:1": "registry.example.com/team/browser:1"},
	}
	written, said, err := applied(t, byName, chosen)
	require.NoError(t, err)
	require.Contains(t, asJSON(t, written), `"registry.example.com/team/browser:1"`)
	require.NotContains(t, said, "->")

	chosen.registry = ""
	written, _, err = applied(t, byName, chosen)
	require.NoError(t, err)
	require.NotNil(t, written)

	chosen.images = map[string]string{"browser:2": "registry.example.com/team/browser:2"}
	written, _, err = applied(t, byName, chosen)
	require.ErrorContains(t, err, "--image names browser:2, which the file does not")
	require.Nil(t, written)
}

func TestAnImageWhoseHolderNamesNoneIsNotDroppedSilently(t *testing.T) {
	t.Parallel()
	const image = "registry.example.com/team/browser:1"
	for name, test := range map[string]struct{ live, gone string }{
		"the file's part names no image": {
			`{"recipes":[{"name":"check","parts":[{"name":"unit","image":"` + image + `"}]}]}`, "recipe check part unit",
		},
		"the file has the part no more": {
			`{"recipes":[{"name":"check","parts":[{"name":"journeys","image":"` + image + `"}]}]}`, "recipe check part journeys",
		},
		"the file's recipe names no image": {
			`{"recipes":[{"name":"check","image":"` + image + `"}]}`, "recipe check",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			chosen := options{registry: "registry.example.com/team"}
			written, _, err := applied(t, test.live, chosen)
			require.ErrorContains(t, err, test.gone+": "+image+" -> (none)")
			require.Nil(t, written)

			chosen.changeImages = true
			written, said, err := applied(t, test.live, chosen)
			require.NoError(t, err)
			require.NotNil(t, written)
			require.Contains(t, said, "-> (none)")
		})
	}
}

func TestWhatNamesNoRegistryIsRefused(t *testing.T) {
	t.Parallel()
	for name, chosen := range map[string]options{
		"a bare host":         {registry: "builder-host"},
		"a URL":               {registry: "https://registry.example.com/team"},
		"a whole short name":  {images: map[string]string{"browser:1": "browser:2"}},
		"a whole name as URL": {images: map[string]string{"browser:1": "https://registry.example.com/browser:1"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			written, _, err := applied(t, `{"recipes":[]}`, chosen)
			require.ErrorContains(t, err, "names no registry")
			require.Nil(t, written)
		})
	}
	written, _, err := applied(t, `{"recipes":[]}`, options{registry: "localhost:5000"})
	require.NoError(t, err)
	require.NotNil(t, written)
}
