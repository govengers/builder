package datadir

import "os"

// FileOf is the held lock's file, for a test that copies its descriptor or checks it was closed.
func FileOf(held *Held) *os.File { return held.file }
