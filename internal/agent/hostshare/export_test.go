package hostshare

// PanicAfterStart makes every later fetch of store panic once its process started.
func PanicAfterStart(store *Store) {
	store.afterStart = func() { panic("an injected panic after the fetch started") }
}

// AnnounceStart makes every later fetch of store call announce once its supervisor started.
func AnnounceStart(store *Store, announce func()) {
	store.afterStart = announce
}
