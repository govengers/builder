package imagecache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"time"
)

// Life is how long the caches of an image a project left stay after their last use (B70): the
// start of the newest sandbox that mounted them, which sets their directory's modification time
// (Go's own entries refresh theirs only hourly, so no entry's time says the image was used). A
// cache in use is never removed whatever its time (Uses); the life keeps a cache for a project that
// switches back. The image used last, the project's newest, always stays.
const Life = 2 * 24 * time.Hour

// Expired are the image caches of one project's images directory that the rule lets go at now: by
// name, as inspected, every one last used more than Life before now, but the newest.
func Expired(ctx context.Context, images *os.Root, now time.Time) (map[string]fs.FileInfo, error) {
	listing, err := images.Open(".")
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", images.Name(), err)
	}
	names, err := listing.Readdirnames(-1)
	_ = listing.Close() // a directory handle
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", images.Name(), err)
	}
	inspected := map[string]fs.FileInfo{}
	newest := ""
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !IsName(name) {
			continue
		}
		information, err := images.Lstat(name)
		if err != nil || !information.IsDir() {
			continue
		}
		inspected[name] = information
		if newest == "" || information.ModTime().After(inspected[newest].ModTime()) {
			newest = name
		}
	}
	delete(inspected, newest)
	for name, information := range inspected {
		if !information.ModTime().Before(now.Add(-Life)) {
			delete(inspected, name)
		}
	}
	return inspected, nil
}

// StillUnused says whether the image's caches name of images are still the directory inspected and
// still last used before now less Life: the second look a removal takes under its claim.
func StillUnused(images *os.Root, name string, inspected fs.FileInfo, now time.Time) bool {
	again, err := images.Lstat(name)
	return err == nil && os.SameFile(inspected, again) && again.ModTime().Before(now.Add(-Life))
}

// IsName says whether name is an image caches' directory name (model.ImageCacheName): 64 lower
// hex digits.
func IsName(name string) bool {
	decoded, err := hex.DecodeString(name)
	return err == nil && len(decoded) == sha256.Size && hex.EncodeToString(decoded) == name
}
