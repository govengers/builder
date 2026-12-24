package blobs

// FailSync makes every sync of a directory fail with err.
func (s *Store) FailSync(err error) { s.sync = func(string) error { return err } }
