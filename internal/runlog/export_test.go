package runlog

// CrashAfterWindow makes the index's Finalize fail once it appended the window, before it notes the
// index finalized: a crash at that point.
func CrashAfterWindow(x *Index, err error) { x.windowWritten = func() error { return err } }
