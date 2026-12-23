package model_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/govengers/builder/internal/model"
)

// One rule names a run's file, wherever it is collected, taken or placed (B144).
func TestAFilesName(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"a", "reports/inner/a b.out", "ü"} {
		assert.True(t, model.IsBlobName(name), "%q", name)
	}
	for _, name := range []string{"", ".", "/a", "a/", "a//b", "../a", "a/../b", "a\x00", "a\tb", "a\nb", "a\x7f", "\xff"} {
		assert.False(t, model.IsBlobName(name), "%q", name)
	}
}

// A run's files are named by their number and names, sizes and digests, in the names' order
// (B140).
func TestAManifestOfFiles(t *testing.T) {
	t.Parallel()
	first, second := model.RunBlob{Name: "a", SHA256: "1", Bytes: 1}, model.RunBlob{Name: "b", SHA256: "2", Bytes: 2}
	whole := model.FilesManifest([]model.RunBlob{first, second})
	assert.Equal(t, whole, model.FilesManifest([]model.RunBlob{second, first}))
	renamed, grown, changed, executable := second, second, second, second
	renamed.Name, grown.Bytes, changed.SHA256, executable.Executable = "c", 3, "3", true
	for _, other := range [][]model.RunBlob{nil, {first}, {first, renamed}, {first, grown}, {first, changed}, {first, executable}} {
		assert.NotEqual(t, whole, model.FilesManifest(other), "%v", other)
	}
}
