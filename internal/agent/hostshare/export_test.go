package hostshare

import "github.com/google/uuid"

// GitDirectory is the store that takes the project's fetches.
func (s *Store) GitDirectory(project uuid.UUID) string {
	directory, _, err := s.current(project)
	if err != nil {
		panic(err)
	}
	return directory
}

// PanicAfterStart makes every later fetch of store panic once its process started.
func PanicAfterStart(store *Store) {
	store.afterStart = func(int) { panic("an injected panic after the fetch started") }
}

// AnnounceStart makes every later fetch of store call announce with its supervisor's pid once it
// started.
func AnnounceStart(store *Store, announce func(supervisor int)) {
	store.afterStart = announce
}

// BeforeAside makes store call hook before it takes a generation nobody reads out of its name.
func BeforeAside(store *Store, hook func()) {
	store.beforeAside = hook
}

// BoundStore replaces store's bounds: bytes, the first pack's multiple and packs.
func BoundStore(store *Store, bytes, wholes int64, packs int) {
	store.bounds = storeBounds{bytes: bytes, wholes: wholes, packs: packs}
}

// Transfers counts the hashes files keeps a turn of.
func Transfers(files Files) int {
	return files.(*serverFiles).turns.count() //nolint:forcetypeassert // NewServerFiles' only kind
}

// BeforeKeeping makes binaries call hook before it counts a file.
func BeforeKeeping(binaries *Binaries, hook func()) {
	binaries.beforeKeeping = hook
}
