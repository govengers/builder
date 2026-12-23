package hostshare

// PanicAfterStart makes every later fetch of store panic once its process started.
func PanicAfterStart(store *Store) {
	store.afterStart = func(int) { panic("an injected panic after the fetch started") }
}

// AnnounceStart makes every later fetch of store call announce with its supervisor's pid once it
// started.
func AnnounceStart(store *Store, announce func(supervisor int)) {
	store.afterStart = announce
}

// Transfers counts the hashes files keeps a turn of.
func Transfers(files Files) int {
	server := files.(*serverFiles) //nolint:forcetypeassert // NewServerFiles' only kind
	server.turnsMutex.Lock()
	defer server.turnsMutex.Unlock()
	return len(server.turns)
}

// BoundStore replaces store's bounds: bytes, the first pack's multiple and packs.
func BoundStore(store *Store, bytes, wholes int64, packs int) {
	store.bounds = storeBounds{bytes: bytes, wholes: wholes, packs: packs}
}
