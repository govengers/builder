package git

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// uploadHoldWait bounds an upload-pack's wait for the project's hold: within the stall window of
// the agent's relay, so a collection's window is answered, not cut.
const uploadHoldWait = 20 * time.Second

// AdvertiseUpload writes the capability advertisement of upload-pack, protocol version 2, which
// lists no ref (design B134); model.ErrNotFound for a project without a repository.
func (r *Repositories) AdvertiseUpload(ctx context.Context, project uuid.UUID, output io.Writer) error {
	if err := r.requireRepository(project); err != nil {
		return err
	}
	return r.uploadPack(ctx, project, gitCall{stdout: output}, "--advertise-refs")
}

// UploadPack answers one request of an agent's fetch (B134): protocol version 2, any commit served
// by id and no ref listed, under the hold of a fetch (B117 (6)), waited for at most
// uploadHoldWait: model.ErrObjectsCollected then, nothing written. model.ErrNotFound for a project
// without a repository, which is never created here.
func (r *Repositories) UploadPack(ctx context.Context, project uuid.UUID, input io.Reader, output io.Writer) error {
	if err := r.requireRepository(project); err != nil {
		return err
	}
	ctx, release, err := r.HoldUpload(ctx, project)
	if err != nil {
		return err
	}
	defer release()
	return r.uploadPack(ctx, project, gitCall{stdin: input, stdout: output})
}

// HoldUpload takes UploadPack's hold ahead of it, for a caller that measures the wait: the
// UploadPack on the answered context takes none of its own.
func (r *Repositories) HoldUpload(ctx context.Context, project uuid.UUID) (context.Context, func(), error) {
	if err := r.requireRepository(project); err != nil {
		return nil, nil, err
	}
	return r.HoldWithin(ctx, project, model.HoldFetch, r.uploadWait)
}

// requireRepository answers model.ErrNotFound for a project whose repository was never made.
func (r *Repositories) requireRepository(project uuid.UUID) error {
	_, err := os.Stat(filepath.Join(r.Path(project), "HEAD"))
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("git: the repository of %s: %w", project, model.ErrNotFound)
	}
	if err != nil {
		return fmt.Errorf("git: the repository of %s: %w", project, err)
	}
	return nil
}

func (r *Repositories) uploadPack(ctx context.Context, project uuid.UUID, call gitCall, options ...string) error {
	call.arguments = append(append([]string{"upload-pack", "--stateless-rpc"}, options...), r.Path(project))
	call.configuration = []string{
		// No ref is listed, HEAD included: an agent fetches commits it was told of by id.
		"uploadpack.hideRefs=refs/", "uploadpack.hideRefs=HEAD",
		"uploadpack.allowAnySHA1InWant=true",
		"uploadpack.keepAlive=5",
	}
	call.environment = []string{"GIT_PROTOCOL=version=2"}
	call.ownGroup = true // pack-objects ends with it
	_, err := r.git(ctx, "", call)
	return err
}
