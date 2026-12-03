//go:build !unix

package service

import "io/fs"

// identity is unknown where the file system gives no device and inode: nothing is removed there.
func identity(fs.FileInfo) (uint64, uint64, bool) { return 0, 0, false }
