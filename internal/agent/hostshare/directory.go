package hostshare

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

// directorySource is the Source of an agent on the server's host: the server's bare repositories
// by path, through the read-only mount of the data directory.
type directorySource struct{ store *Store }

// repository is the server's bare repository of the project.
func (d *directorySource) repository(project uuid.UUID) string {
	return filepath.Join(d.store.options.DataDirectory, "git", project.String()+".git")
}

// require answers ErrNoRepository for a project whose server repository is not there (never made,
// or gone since the store was), at every fetch.
func (d *directorySource) require(project uuid.UUID) error {
	if _, err := os.Stat(filepath.Join(d.repository(project), "HEAD")); errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: %s", ErrNoRepository, project)
	} else if err != nil {
		return fmt.Errorf("hostshare: read the server's repository of %s: %w", project, err)
	}
	return nil
}

// Format implements Source: the repository says it.
func (d *directorySource) Format(ctx context.Context, project uuid.UUID, _ string) (string, error) {
	if err := d.require(project); err != nil {
		return "", err
	}
	output, err := d.store.git(ctx, d.repository(project), "rev-parse", "--show-object-format")
	if err != nil {
		return "", fmt.Errorf("hostshare: read the object format of %s: %w", project, err)
	}
	return strings.TrimSpace(string(output)), nil
}

// Open implements Source: the server's hold, which lives as long as the fetch's processes.
func (d *directorySource) Open(ctx context.Context, project uuid.UUID) (Remote, error) {
	if err := d.require(project); err != nil {
		return Remote{}, err
	}
	repository := d.repository(project)
	lock, err := takeHold(ctx, repository)
	if err != nil {
		return Remote{}, err
	}
	return Remote{
		URL:           repository,
		Configuration: []string{"protocol.file.allow=always", "uploadpack.allowAnySHA1InWant=true"},
		Held:          []*os.File{lock},
		Close:         func() error { return nil },
	}, nil
}
