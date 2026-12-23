package git

import (
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"strings"
)

// The pkt-lines of a request that carry no payload, and the header's length.
const (
	pktFlush  = "0000"
	pktDelim  = "0001"
	pktHeader = 4
)

var errNotAFetch = errors.New("git: not a request of an agent's fetch")

// CheckFetchRequest admits what an agent's `git fetch` at depth 1 sends and nothing else (design
// B134): protocol version 2's command fetch with wants, haves and shallows by commit id, or the
// lone flush git probes a server with before a large request. upload-pack's other arguments and
// commands would answer by ref name, hidden refs or not: `deepen-not` says whether a ref exists,
// `want-ref` and `include-tag` follow refs.
func CheckFetchRequest(request []byte) error {
	rest := string(request)
	if rest == pktFlush {
		return nil
	}
	var line string
	var err error
	if line, rest, err = nextPacket(rest); err != nil || line != "command=fetch" {
		return errNotAFetch
	}
	for line != pktDelim {
		if line, rest, err = nextPacket(rest); err != nil || !isFetchCapability(line) {
			return errNotAFetch
		}
	}
	for {
		if line, rest, err = nextPacket(rest); err != nil {
			return errNotAFetch
		}
		if line == pktFlush && rest == "" {
			return nil
		}
		if !isFetchArgument(line) {
			return errNotAFetch
		}
	}
}

// nextPacket splits the first pkt-line off: its payload without the newline git may end it with,
// or the flush or delimiter itself.
func nextPacket(request string) (line, rest string, err error) {
	if len(request) < pktHeader {
		return "", "", errNotAFetch
	}
	header := request[:pktHeader]
	if header == pktFlush || header == pktDelim {
		return header, request[pktHeader:], nil
	}
	length, err := strconv.ParseUint(header, 16, 32)
	if err != nil || length <= pktHeader || length > uint64(len(request)) {
		return "", "", errNotAFetch
	}
	line = strings.TrimSuffix(request[pktHeader:length], "\n")
	if line == pktFlush || line == pktDelim {
		return "", "", errNotAFetch // a payload that spells a special packet
	}
	return line, request[length:], nil
}

func isFetchCapability(line string) bool {
	return line == pktDelim || strings.HasPrefix(line, "agent=") || line == "object-format=sha1" || line == "object-format=sha256"
}

func isFetchArgument(line string) bool {
	if slices.Contains([]string{"thin-pack", "no-progress", "ofs-delta", "done", "deepen 1"}, line) {
		return true
	}
	verb, id, found := strings.Cut(line, " ")
	return found && slices.Contains([]string{"want", "have", "shallow"}, verb) && isObjectID(id)
}

// isObjectID says whether id is a full SHA-1 or SHA-256 object id.
func isObjectID(id string) bool {
	_, err := hex.DecodeString(id)
	return err == nil && (len(id) == 40 || len(id) == 64)
}
