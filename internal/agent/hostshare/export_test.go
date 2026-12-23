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
