package replica

import (
	"time"

	"github.com/google/uuid"
)

// HashQuery, on a file's path, asks for its sha256 alone.
const HashQuery = "sha256"

// VouchedHashQuery asks for the sha256 and, in the same answer, for the word that the server
// leads, confirmed, with complete copies as it answers: without that it refuses. Only on such an
// answer a standby short of room gives its own copy of the file up.
const VouchedHashQuery = "sha256-vouched"

// The routes of a replica, on the leader's own address: in no public Ingress.
const (
	ChangesPath = "/api/v1/replicas/changes"
	// StatePath answers State: what a follower asks right before it destroys something.
	StatePath = "/api/v1/replicas/state"
	// HandoverPath takes the value of the mark a standby has everything before (handover.go).
	HandoverPath = "/api/v1/replicas/handover"
	// RepositoriesPath is followed by <project id>.git and upload-pack's two requests.
	RepositoriesPath = "/api/v1/replicas/repositories/"
	// FilesPath is followed by a file's path below the data directory.
	FilesPath = "/api/v1/replicas/files/"
)

// A file's answer says how long it is before it begins and what it hashed to after it ended: an
// answer that was cut has no hash, so it never looks whole.
const (
	SizeHeader  = "Builder-Replica-Size"
	HashTrailer = "Builder-Replica-Sha256"
	// NotHereHeader marks the 404 of a replica that read the request and has no such file.
	NotHereHeader = "Builder-Replica-Not-Here"
)

// State is what a leader says of its own copies now.
type State struct {
	Complete bool `json:"complete"`
}

// Kind names what a line of the feed says.
type Kind string

const (
	// KindHead starts a feed: whether the leader's own copies are complete.
	KindHead Kind = "head"
	// KindProject is a project's repository: in the list, and afterwards when its refs changed or
	// it was collected.
	KindProject Kind = "project"
	// KindFile is a file: in the list and when a log ended or a file was put.
	KindFile Kind = "file"
	// KindRemoved is a file the leader removed.
	KindRemoved Kind = "removed"
	// KindListed ends the list: what it did not name is not at the leader.
	KindListed Kind = "listed"
	// KindAlive says that the feed lives; every change before its time was sent.
	KindAlive Kind = "alive"
)

// Line is one line of the feed, a JSON object.
type Line struct {
	Kind    Kind      `json:"kind"`
	Project uuid.UUID `json:"project,omitzero"`
	// Collected says of a project that the leader collected its repository.
	Collected bool   `json:"collected,omitempty"`
	Path      string `json:"path,omitempty"`
	Size      int64  `json:"size,omitempty"`
	// Unended says of a listed log that the leader has it but not whole and ended: a follower
	// neither copies it nor takes it for removed.
	Unended bool `json:"unended,omitempty"`
	// Complete and Time are of head, listed and alive; the time is the database's.
	Complete bool      `json:"complete,omitempty"`
	Time     time.Time `json:"time,omitzero"`
	// Mark, of an alive line, is the value to say back once everything before it is on the disk;
	// of a file line, once that file, Size bytes of it, is.
	Mark string `json:"mark,omitempty"`
}
