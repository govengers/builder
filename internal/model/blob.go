package model

import (
	"crypto/sha256"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// The bounds of the files between agents (design B144).
const (
	MaximumBlobBytes    = int64(1) << 30
	MaximumRunBlobBytes = int64(4) << 30
	// MaximumRunFiles bounds the files a run holds, however they are named.
	MaximumRunFiles      = 10_000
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

// PartFilesKept is how long after its split run ended a part keeps its files (B140): only a closing
// part reads them; until then a run of the same tree is answered with them.
const PartFilesKept = 24 * time.Hour

// PreparingFilesKept is how long after its split run ended a part others need keeps its files: they
// are large, and the next run of the tree builds them again.
const PreparingFilesKept = time.Hour

// BlobTrim is what a removal of files took (B144): the runs, oldest first, their rows and the
// bytes no run names any more.
type BlobTrim struct {
	Runs  []uuid.UUID
	Files int64
	Freed int64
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

// IsBlobName says whether name is a clean relative path without control bytes, the one rule for a
// run's file: where an agent collects it, where the server takes it and where it is placed again.
func IsBlobName(name string) bool {
	return len(name) <= MaximumBlobNameBytes && name != "." && fs.ValidPath(name) && utf8.ValidString(name) &&
		!strings.ContainsFunc(name, func(character rune) bool { return character < 0x20 || character == 0x7f })
}

// manifestOfTooMany is the manifest of more files than a run holds: they were not all read, so
// nothing is answered from them.
const manifestOfTooMany = "too many"

// FilesManifest names the files a run held when it ended: their number and one hash over their
// names, sizes, digests and executable flags in the names' order (B140). A run that holds others
// since, one fewer or one changed, answers no other.
func FilesManifest(files []RunBlob) string {
	if len(files) > MaximumRunFiles {
		return manifestOfTooMany
	}
	sorted := slices.SortedFunc(slices.Values(files), func(left, right RunBlob) int { return strings.Compare(left.Name, right.Name) })
	digest := sha256.New()
	for _, file := range sorted {
		fmt.Fprintf(digest, "%q %d %s %t\n", file.Name, file.Bytes, file.SHA256, file.Executable)
	}
	return fmt.Sprintf("%d:%x", len(sorted), digest.Sum(nil))
}

// IsSHA256 says whether text is a sha256 in lowercase hex.
func IsSHA256(text string) bool {
	return len(text) == 64 && strings.Trim(text, "0123456789abcdef") == ""
}
