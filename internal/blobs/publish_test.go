package blobs_test

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// told records what a publisher was told.
type told []string

func (t *told) FilePut(name string, size int64) {
	*t = append(*t, "put "+name+" of "+strconv.FormatInt(size, 10))
}

func (t *told) FileRemoved(name string) { *t = append(*t, "removed "+name) }

// A blob put in place and one removed are told to the publisher by their path below the data
// directory; an upload that fails, a removal that keeps and an unfinished upload's removal are not
// (B166). Each is told when the file came or went, not after what follows it: a failed sync or a
// failed removal of what left would be all a standby ever heard.
func TestWhatAStorePutsAndRemovesIsPublished(t *testing.T) {
	t.Parallel()
	store, directory := newStore(t)
	published := &told{}
	store.Publish(published)
	project := uuid.Must(uuid.NewV7())

	_, err := store.Stage(project, hashOf("other"), strings.NewReader("content"))
	require.Error(t, err)
	hash := written(t, store, project, "content")
	name := "blobs/" + project.String() + "/" + hash
	require.Equal(t, told{"put " + name + " of 7"}, *published)

	*published = nil
	store.Removing(project, hash, func(func()) {})
	store.Removing(project, ".upload-1", func(gone func()) { gone() })
	require.Empty(t, *published)

	store.Removing(project, hash, func(gone func()) {
		require.NoError(t, os.Remove(filepath.Join(directory, project.String(), hash)))
		gone()
		require.Equal(t, told{"removed " + name}, *published, "told when it went, not after what follows")
	})
	require.Equal(t, told{"removed " + name}, *published)
}

// A blob whose sync fails after it is in place is told: the retry keeps the file there is and
// tells nobody.
func TestABlobInPlaceIsToldThoughItsSyncFails(t *testing.T) {
	t.Parallel()
	store, _ := newStore(t)
	published := &told{}
	store.Publish(published)
	project := uuid.Must(uuid.NewV7())
	refused := errors.New("no sync")
	staged, err := store.Stage(project, hashOf("content"), strings.NewReader("content"))
	require.NoError(t, err)
	store.FailSync(refused)

	require.ErrorIs(t, staged.Publish(), refused)

	require.Equal(t, told{"put blobs/" + project.String() + "/" + hashOf("content") + " of 7"}, *published)
}
