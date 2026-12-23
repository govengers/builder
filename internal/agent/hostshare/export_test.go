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

// BoundStore replaces store's bounds: bytes, the largest pack's multiple and packs.
func BoundStore(store *Store, bytes, wholes int64, packs int) {
	store.bounds = storeBounds{bytes: bytes, wholes: wholes, packs: packs}
}
