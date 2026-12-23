package git_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// UploadPack over HTTP serves a commit by id, in protocol version 2, and lists no ref (B134).
func TestUploadPackServesACommitByIDAndListsNoRef(t *testing.T) {
	t.Parallel()
	collected := newCollection(t) // its commit is under refs/bases
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var err error
		if request.Method == http.MethodGet {
			writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
			err = collected.repositories.AdvertiseUpload(request.Context(), collected.project, writer)
		} else {
			writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
			var body []byte
			if body, err = io.ReadAll(request.Body); err == nil {
				err = collected.repositories.UploadPack(request.Context(), collected.project, bytes.NewReader(body), writer)
			}
		}
		if err != nil {
			writer.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(server.Close)
	agent := newCheckout(t)

	require.Empty(t, strings.TrimSpace(agent.git("-c", "protocol.version=2", "ls-remote", server.URL)), "no ref is listed")
	agent.git("-c", "protocol.version=2", "fetch", "--quiet", "--depth=1", server.URL, "+"+collected.commit+":refs/pins/run")

	require.Equal(t, collected.commit, strings.TrimSpace(agent.git("rev-parse", "refs/pins/run")))
}

// An upload-pack waits for a collection, then says so; a project without a repository is not
// found and gets none.
func TestUploadPackWaitsForACollectionAndMakesNoRepository(t *testing.T) {
	t.Parallel()
	collected := newCollection(t)
	_, lock := collected.repositories.CollectionFiles(collected.project)
	file, err := os.OpenFile(lock, os.O_RDWR, 0) //nolint:gosec // G304: the test's repository
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	require.NoError(t, syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))
	collected.repositories.ShortenUploadWait(200 * time.Millisecond)
	output := &bytes.Buffer{}

	err = collected.repositories.UploadPack(t.Context(), collected.project, strings.NewReader("0000"), output)

	require.ErrorIs(t, err, model.ErrObjectsCollected)
	require.Zero(t, output.Len(), "nothing written")

	unknown := uuid.Must(uuid.NewV7())
	require.ErrorIs(t, collected.repositories.UploadPack(t.Context(), unknown, strings.NewReader("0000"), output), model.ErrNotFound)
	require.ErrorIs(t, collected.repositories.AdvertiseUpload(t.Context(), unknown, output), model.ErrNotFound)
	require.NoDirExists(t, collected.repositories.Path(unknown))
}
