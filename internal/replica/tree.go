package replica

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"
)

// The files of a data directory that replicas copy, and no other: the logs, under the same path on
// every replica, and the files between agents. Nothing else matches,
// so no path leads outside them: no `..`, no workspace beside a log, no repository.
var copied = func() *regexp.Regexp {
	const id = `[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`
	return regexp.MustCompile(`^(runs/` + id + `/log(\.[0-9]+)?|blobs/` + id + `/[0-9a-f]{64})$`)
}()

// isLog says whether a copied file is a log, the one kind that grows.
func isLog(name string) bool { return strings.HasPrefix(name, "runs/") }

// Size answers a copied file's size, false when it is not here.
func (t *Tree) Size(name string) (int64, bool, error) {
	file, size, err := t.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return size, true, file.Close()
}

// copiedRoots are the directories below the data directory that hold copied files.
var copiedRoots = []string{"runs", "blobs"}

// File is one copied file: its path below the data directory, slash-separated, its size and when
// it was last written here.
type File struct {
	Path     string
	Size     int64
	Modified time.Time
}

// Tree is the copied files of one data directory. It never goes through a link.
type Tree struct {
	directory string

	mutex sync.Mutex
	// hashes are the sha256 of the files asked for, each as long as the file stays the same one
	// (identity).
	hashes map[string]hashed
}

type hashed struct {
	file identity
	sum  string
}

// identity tells a file and its content apart from what else had its name: a file put in place is
// another inode, one written to has another time of change, which no caller can set back.
type identity struct {
	inode, size    int64
	changed, nanos int64
}

func identityOf(file *os.File) (identity, error) {
	var status unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &status); err != nil {
		return identity{}, err
	}
	seconds, nanos := status.Ctim.Unix()
	return identity{inode: int64(status.Ino), size: status.Size, changed: seconds, nanos: nanos}, nil //nolint:gosec // G115: a name for the file, compared only
}

// NewTree is the copied files of the data directory, which exists.
func NewTree(directory string) (*Tree, error) {
	if !filepath.IsAbs(directory) {
		return nil, errors.New("replica: an absolute data directory is required")
	}
	return &Tree{directory: directory, hashes: map[string]hashed{}}, nil
}

// List answers every copied file.
func (t *Tree) List() ([]File, error) {
	root, err := os.OpenRoot(t.directory)
	if err != nil {
		return nil, fmt.Errorf("replica: open the data directory: %w", err)
	}
	defer func() { _ = root.Close() }() // a directory handle
	var files []File
	for _, top := range copiedRoots {
		if information, err := root.Lstat(top); err != nil || !information.IsDir() {
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return nil, fmt.Errorf("replica: inspect %s: %w", top, err)
			}
			continue
		}
		listed, err := listBelow(root, top)
		if err != nil {
			return nil, fmt.Errorf("replica: list %s: %w", top, err)
		}
		files = append(files, listed...)
	}
	return files, nil
}

// listBelow answers the copied files below one directory of the data directory.
func listBelow(root *os.Root, top string) ([]File, error) {
	var files []File
	err := fs.WalkDir(root.FS(), top, func(name string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil // removed during the walk
		}
		if err != nil || !entry.Type().IsRegular() || !copied.MatchString(name) {
			return err
		}
		information, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		files = append(files, File{Path: name, Size: information.Size(), Modified: information.ModTime()})
		return nil
	})
	return files, err
}

// Open opens a copied file and answers its size; fs.ErrNotExist for a path that is none, one that
// leads through a link included.
func (t *Tree) Open(name string) (*os.File, int64, error) {
	root, err := t.root(name)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = root.Close() }() // the opened file lives on its own
	if _, err := plain(root, name); err != nil {
		return nil, 0, err
	}
	file, err := root.Open(filepath.FromSlash(name))
	if err != nil {
		return nil, 0, fmt.Errorf("replica: open %s: %w", name, err)
	}
	// The size of the file opened: another may have been renamed over the name meanwhile.
	information, err := file.Stat()
	if err != nil {
		return nil, 0, errors.Join(fmt.Errorf("replica: inspect %s: %w", name, err), file.Close())
	}
	return file, information.Size(), nil
}

// Hash answers a copied file's sha256, read once for as long as the file stays the same.
func (t *Tree) Hash(name string) (string, error) {
	file, size, err := t.Open(name)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }() // read only
	now, err := identityOf(file)
	if err != nil {
		return "", fmt.Errorf("replica: inspect %s: %w", name, err)
	}
	t.mutex.Lock()
	former, found := t.hashes[name]
	t.mutex.Unlock()
	if found && former.file == now {
		return former.sum, nil
	}
	sum, err := SendFile(io.Discard, file, size)
	if err != nil {
		return "", err
	}
	t.mutex.Lock()
	defer t.mutex.Unlock()
	t.hashes[name] = hashed{file: now, sum: sum}
	return sum, nil
}

// HashFirst answers the sha256 of a copied file's first length bytes.
func (t *Tree) HashFirst(name string, length int64) (string, error) {
	file, size, err := t.Open(name)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }() // read only
	if size == length {
		return t.Hash(name)
	}
	return SendFile(io.Discard, file, length)
}

// Put writes a copied file: write fills it beside its place, and only what write ended without an
// error takes it, synced.
func (t *Tree) Put(name string, write func(io.Writer) error) error {
	root, err := t.root(name)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }() // a directory handle
	return putIn(root, name, write)
}

// put writes a file of this package's own at the top of the data directory.
func (t *Tree) put(name string, content []byte) error {
	root, err := os.OpenRoot(t.directory)
	if err != nil {
		return fmt.Errorf("replica: open the data directory: %w", err)
	}
	defer func() { _ = root.Close() }() // a directory handle
	return putIn(root, name, func(output io.Writer) error {
		_, err := output.Write(content)
		return err
	})
}

func putIn(root *os.Root, name string, write func(io.Writer) error) error {
	directory := path.Dir(name)
	if err := root.MkdirAll(directory, 0o750); err != nil {
		return fmt.Errorf("replica: create %s: %w", directory, err)
	}
	if directory != "." {
		if _, err := plain(root, directory); err != nil {
			return err
		}
	}
	// The name matches no copied file, so no list shows it; a follower's start removes what a
	// stopped copy left (RemoveLeftovers).
	staged := path.Join(directory, stagedPrefix+uuid.NewString())
	file, err := root.OpenFile(staged, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return fmt.Errorf("replica: create %s: %w", staged, err)
	}
	defer func() { _ = root.Remove(staged) }() // gone already once it took its place
	err = write(file)
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return fmt.Errorf("replica: write %s: %w", name, err)
	}
	if err := root.Rename(staged, name); err != nil {
		return fmt.Errorf("replica: put %s in place: %w", name, err)
	}
	// The entry, and those of the directories that may be new, up to the data directory.
	for ; ; directory = path.Dir(directory) {
		if err := syncDirectory(root, directory); err != nil {
			return err
		}
		if directory == "." {
			return nil
		}
	}
}

// stagedPrefix names a file being written beside its place.
const stagedPrefix = ".copy-"

// leftover are the paths where a copy writes beside a file's place, by the names it gives: the top
// of the data directory and a run's or project's directory of the copied files, nothing deeper,
// where a workspace or another's file may be called alike.
var leftover = func() *regexp.Regexp {
	const id = `[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`
	return regexp.MustCompile(`^((runs|blobs)/` + id + `/)?` + regexp.QuoteMeta(stagedPrefix) + id + `$`)
}()

// RemoveLeftovers removes what a copy that was stopped left beside its place. Nothing else may
// write here meanwhile. A link where a directory of the copied files belongs is refused: what is
// behind it is not the copies' to remove.
func (t *Tree) RemoveLeftovers() error {
	root, err := os.OpenRoot(t.directory)
	if err != nil {
		return fmt.Errorf("replica: open the data directory: %w", err)
	}
	defer func() { _ = root.Close() }() // a directory handle
	places := []string{"."}
	for _, top := range copiedRoots {
		information, err := root.Lstat(top)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("replica: inspect %s: %w", top, err)
		}
		if !information.IsDir() {
			return fmt.Errorf("replica: %s is no directory of its own, nothing below it is removed", top)
		}
		entries, err := fs.ReadDir(root.FS(), top)
		if err != nil {
			return fmt.Errorf("replica: list %s: %w", top, err)
		}
		for _, entry := range entries {
			if entry.IsDir() {
				places = append(places, path.Join(top, entry.Name()))
			}
		}
	}
	for _, place := range places {
		if err := removeLeftoversIn(root, place); err != nil {
			return fmt.Errorf("replica: remove the leftovers in %s: %w", place, err)
		}
	}
	return nil
}

func removeLeftoversIn(root *os.Root, place string) error {
	entries, err := fs.ReadDir(root.FS(), place)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := path.Join(place, entry.Name())
		if entry.Type().IsRegular() && leftover.MatchString(name) {
			if err := root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

// Remove removes a copied file, and its directories that it leaves empty; one that is not there is
// no error.
func (t *Tree) Remove(name string) error {
	root, err := t.root(name)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }() // a directory handle
	if _, err := plain(root, name); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	t.mutex.Lock()
	delete(t.hashes, name)
	t.mutex.Unlock()
	if err := root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("replica: remove %s: %w", name, err)
	}
	for directory := path.Dir(name); strings.Contains(directory, "/"); directory = path.Dir(directory) {
		if root.Remove(directory) != nil {
			break // not empty
		}
	}
	return nil
}

// root opens the data directory for a copied file's path.
func (t *Tree) root(name string) (*os.Root, error) {
	if !copied.MatchString(name) {
		return nil, fmt.Errorf("replica: %q is no copied file: %w", name, fs.ErrNotExist)
	}
	root, err := os.OpenRoot(t.directory)
	if err != nil {
		return nil, fmt.Errorf("replica: open the data directory: %w", err)
	}
	return root, nil
}

// plain answers name's information when neither it nor a directory on its way is a link.
func plain(root *os.Root, name string) (fs.FileInfo, error) {
	var information fs.FileInfo
	parts := strings.Split(name, "/")
	for index := range parts {
		var err error
		information, err = root.Lstat(path.Join(parts[:index+1]...))
		if err != nil {
			return nil, fmt.Errorf("replica: inspect %s: %w", name, err)
		}
		if information.Mode()&fs.ModeSymlink != 0 {
			return nil, fmt.Errorf("replica: %s leads through a link: %w", name, fs.ErrNotExist)
		}
	}
	return information, nil
}

func syncDirectory(root *os.Root, name string) error {
	directory, err := root.Open(name)
	if err == nil {
		err = errors.Join(directory.Sync(), directory.Close())
	}
	if err != nil {
		return fmt.Errorf("replica: sync %s: %w", name, err)
	}
	return nil
}
