package model

import "github.com/google/uuid"

// PushedPackChunkBytes is the size of a chunk of a push's stored body (design B167).
const PushedPackChunkBytes = 1 << 20

// PushedRefs are the commits a run's pushed and accepted ref name, empty without the ref.
type PushedRefs struct {
	Pushed, Accepted string
}

// PushedPack is the header of a push's body in the record (B167): what standbys replay. The body
// is Chunks chunks of one receive, Bytes long, with the digest SHA256.
type PushedPack struct {
	ReceiveID uuid.UUID
	Chunks    int
	Bytes     int64
	SHA256    [32]byte
	// Tip and Tree are the commit the body brings and its tree: what the run is queued with.
	Tip  string
	Tree string
	// Parent is the commit the body leaves out, which a replay must have first; empty where the
	// body brings the commit whole.
	Parent string
}
