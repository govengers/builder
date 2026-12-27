package hostshare

import (
	"context"
	"os"

	"github.com/google/uuid"
)

// Source is where a store's fetches read a project's objects (B80 (1)).
type Source interface {
	// Format says how the project's repository names its objects, `sha1` or `sha256`, given one of
	// its commit ids; ErrNoRepository.
	Format(ctx context.Context, project uuid.UUID, commit string) (string, error)
	// Open prepares one fetch; the caller calls Remote.Close once its git process ended.
	Open(ctx context.Context, project uuid.UUID) (Remote, error)
}

// Remote is one opened fetch of a Source.
type Remote struct {
	// URL is what git fetches from, Configuration git's `-c` entries for it.
	URL           string
	Configuration []string
	// Secret is what of URL no log may say, taken out of git's failure; "" when there is none.
	Secret string
	// Held are files handed to the fetch's process group and closed by the store.
	Held []*os.File
	// MissingIsFinal says a commit this source lacks will not come: the server answered for a
	// run whose objects it had published. By path the commit may not be there yet (B117).
	MissingIsFinal bool
	// Close ends what Open prepared and answers the source's own failure of the fetch, nil when
	// it names none.
	Close func() error
}
