package git_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
)

// packets are lines as pkt-lines; "0000" and "0001" stay the special packets they are.
func packets(lines ...string) []byte {
	var request strings.Builder
	for _, line := range lines {
		if line == "0000" || line == "0001" {
			request.WriteString(line)
			continue
		}
		_, _ = fmt.Fprintf(&request, "%04x%s", len(line)+4, line)
	}
	return []byte(request.String())
}

// Only what an agent's fetch sends is admitted (B134): everything else upload-pack understands may
// answer by ref name.
func TestOnlyAnAgentsFetchIsAdmitted(t *testing.T) {
	t.Parallel()
	id, long := strings.Repeat("a1", 20), strings.Repeat("b2", 32)
	fetch := func(arguments ...string) []byte {
		lines := append([]string{"command=fetch", "agent=git/2.56.1", "object-format=sha1", "0001"}, arguments...)
		return packets(append(lines, "0000")...)
	}
	for name, request := range map[string][]byte{
		"a first fetch": fetch("thin-pack", "no-progress", "ofs-delta", "deepen 1", "want "+id, "done"),
		"a negotiation": fetch("shallow "+id, "deepen 1", "want "+long, "have "+id),
		"with newlines": packets("command=fetch\n", "object-format=sha256\n", "0001", "want "+long+"\n", "0000"),
		"no capability": packets("command=fetch", "0001", "done", "0000"),
	} {
		require.NoError(t, git.CheckFetchRequest(request), name)
	}
	for name, request := range map[string][]byte{
		"nothing":                nil,
		"git's probe":            packets("0000"),
		"deepen-not":             fetch("deepen-not refs/heads/main"),
		"deepen-since":           fetch("deepen-since 1"),
		"another depth":          fetch("deepen 2"),
		"want-ref":               fetch("want-ref refs/heads/main"),
		"include-tag":            fetch("include-tag"),
		"a want of a name":       fetch("want refs/heads/main"),
		"a short id":             fetch("want a1a1"),
		"a NUL after the id":     fetch("want " + id + "\x00"),
		"ls-refs":                packets("command=ls-refs", "0001", "0000"),
		"a server option":        packets("command=fetch", "server-option=x", "0001", "0000"),
		"no flush":               packets("command=fetch", "0001", "done"),
		"a second request":       append(fetch("done"), fetch("deepen-not main")...),
		"a length past the end":  []byte("00ffcommand=fetch"),
		"a length that is none":  []byte("zzzz"),
		"a response-end packet":  []byte("0002"),
		"a version 1 upload":     packets("want "+id+" side-band", "0000"),
		"a payload of a special": append(packets("command=fetch", "0001"), []byte("000800000000")...),
	} {
		require.Error(t, git.CheckFetchRequest(request), name)
	}
}
