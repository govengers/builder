package runlog

// CrashAt makes the index fail with err at point ("build": a build part written, its state not;
// "entry": an entry written, its state not;
// "window": Finalize's beginning noted, nothing appended; "written": the window appended, not noted
// finalized): a crash there.
func CrashAt(x *Index, point string, err error) {
	x.crash = func(at string) error {
		if at == point {
			return err
		}
		return nil
	}
}
