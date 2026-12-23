package model

import (
	"io/fs"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

// The bounds of the files between agents (design B144).
const (
	MaximumBlobBytes     = int64(1) << 30
	MaximumRunBlobBytes  = int64(4) << 30
	MaximumBlobNameBytes = 1024
	// BlobDiskFloor is the free space of the data volume an upload leaves at least.
	BlobDiskFloor = int64(20) << 30
)

// BlobBounds are what an upload of a file between agents has to fit: one file, a run's files
// together, and the free space the data volume keeps.
type BlobBounds struct {
	FileBytes int64
	RunBytes  int64
	DiskFloor int64
}

// DefaultBlobBounds are the server's bounds.
func DefaultBlobBounds() BlobBounds {
	return BlobBounds{FileBytes: MaximumBlobBytes, RunBytes: MaximumRunBlobBytes, DiskFloor: BlobDiskFloor}
}

// RunBlob is one file of a run: a name of its own, the sha256 of its bytes and their count, and
// whether it is run as a program. Transient is a unit run's build's binary, gone once the run
// ended.
type RunBlob struct {
	Run        uuid.UUID
	Name       string
	SHA256     string
	Bytes      int64
	Executable bool
	Transient  bool
}

// BlobWriter is the assignment a file is written for: its id, the agent that holds it and its
// fence (B83).
type BlobWriter struct {
	Assignment uuid.UUID
	Agent      uuid.UUID
	Fence      int64
}

// IsBlobName says whether name is a clean relative path a run's file may have.
func IsBlobName(name string) bool {
	return len(name) <= MaximumBlobNameBytes && name != "." && fs.ValidPath(name) && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
}

// IsSHA256 says whether text is a sha256 in lowercase hex.
func IsSHA256(text string) bool {
	return len(text) == 64 && strings.Trim(text, "0123456789abcdef") == ""
}
