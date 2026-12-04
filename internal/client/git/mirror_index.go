package git

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"os"

	"golang.org/x/sys/unix"
)

// A pack's index, version 2 (gitformat-pack): a four-byte magic, the version, a fan-out table of
// 256 counts, then the object names sorted, 20 bytes each for SHA-1.
const (
	indexMagic       = "\xfftOc"
	indexVersion     = 2
	indexFanOut      = 8
	indexNames       = indexFanOut + 256*4
	indexNameLength  = 20
	indexHeaderBytes = indexNames
)

// packIndex is a pack's index mapped read-only: the validation looks objects up in its sorted
// names by binary search and marks the ones it met in a bit set, so the server's own memory holds
// one bit per object of the pack, never a set of ids (B111).
type packIndex struct {
	data   []byte
	count  int
	marked []uint64
}

// indexObjectCount reads the number of objects of a pack's index from its fan-out table, before
// anything else of it is read.
func indexObjectCount(path string) (int, error) {
	file, err := os.Open(path) //nolint:gosec // G304: an index of the server's scratch repository
	if err != nil {
		return 0, fmt.Errorf("git: open the pack's index: %w", err)
	}
	defer func() { _ = file.Close() }() // read only
	header := make([]byte, indexHeaderBytes)
	if _, err := file.ReadAt(header, 0); err != nil {
		return 0, fmt.Errorf("git: read the pack's index: %w", err)
	}
	return parseIndexHeader(header)
}

func parseIndexHeader(header []byte) (int, error) {
	if len(header) < indexHeaderBytes || string(header[:4]) != indexMagic || binary.BigEndian.Uint32(header[4:8]) != indexVersion {
		return 0, errors.New("git: the pack's index is not version 2")
	}
	return int(binary.BigEndian.Uint32(header[indexFanOut+255*4 : indexNames])), nil
}

// openPackIndex maps a pack's index; close unmaps it.
func openPackIndex(path string) (*packIndex, error) {
	file, err := os.Open(path) //nolint:gosec // G304: an index of the server's scratch repository
	if err != nil {
		return nil, fmt.Errorf("git: open the pack's index: %w", err)
	}
	defer func() { _ = file.Close() }() // the mapping outlives the descriptor
	information, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("git: stat the pack's index: %w", err)
	}
	if information.Size() < indexHeaderBytes {
		return nil, errors.New("git: the pack's index is too short")
	}
	data, err := unix.Mmap(int(file.Fd()), 0, int(information.Size()), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("git: map the pack's index: %w", err)
	}
	count, err := parseIndexHeader(data)
	if err == nil && len(data) < indexNames+count*indexNameLength {
		err = errors.New("git: the pack's index is shorter than its fan-out says")
	}
	if err == nil {
		err = checkFanOut(data)
	}
	if err != nil {
		_ = unix.Munmap(data)
		return nil, err
	}
	return &packIndex{data: data, count: count, marked: make([]uint64, (count+63)/64)}, nil
}

// checkFanOut requires the fan-out's 256 counts never to decrease, so that find never reads past
// the names the last count, which the length was checked against, covers. The index is the
// server's own index-pack's output: only a corrupt disk or a git bug can break this, and that
// must reject the fetch, never panic the leader.
func checkFanOut(data []byte) error {
	previous := uint32(0)
	for entry := range 256 {
		count := binary.BigEndian.Uint32(data[indexFanOut+entry*4:])
		if count < previous {
			return fmt.Errorf("git: the pack's index's fan-out decreases at entry %d", entry)
		}
		previous = count
	}
	return nil
}

func (p *packIndex) close() {
	_ = unix.Munmap(p.data) // a read-only mapping
}

// name is the index's object name at position.
func (p *packIndex) name(position int) []byte {
	start := indexNames + position*indexNameLength
	return p.data[start : start+indexNameLength]
}

// find answers the position of an object in the index; the fan-out narrows the search to the
// names of its first byte.
func (p *packIndex) find(id objectID) (int, bool) {
	if id.length != indexNameLength {
		return 0, false
	}
	wanted := id.bytes[:indexNameLength]
	low := 0
	if wanted[0] > 0 {
		low = int(binary.BigEndian.Uint32(p.data[indexFanOut+(int(wanted[0])-1)*4:]))
	}
	high := int(binary.BigEndian.Uint32(p.data[indexFanOut+int(wanted[0])*4:]))
	for low < high {
		middle := int(uint(low+high) >> 1)
		switch comparison := bytes.Compare(p.name(middle), wanted); {
		case comparison == 0:
			return middle, true
		case comparison < 0:
			low = middle + 1
		default:
			high = middle
		}
	}
	return 0, false
}

// lookup is find on a pack that may be absent: no pack holds nothing.
func (p *packIndex) lookup(id objectID) (int, bool) {
	if p == nil {
		return 0, false
	}
	return p.find(id)
}

// mark notes that the validation met the object at position.
func (p *packIndex) mark(position int) {
	p.marked[position/64] |= 1 << (position % 64)
}

// unmarked counts the objects of the pack the validation did not meet.
func (p *packIndex) unmarked() int {
	if p == nil {
		return 0
	}
	met := 0
	for _, word := range p.marked {
		met += bits.OnesCount64(word)
	}
	return p.count - met
}
