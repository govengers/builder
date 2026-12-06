package units

// The framework's markers of test2json mode besides marker and escape (testing's markErrBegin and
// markErrEnd): they bracket a failure's report.
const (
	errorBegin = '\x0f'
	errorEnd   = '\x0e'
)

// Text turns a unit's test2json-mode stream (`-test.v=test2json`) back into Go's plain test text:
// the framework's markers go, and a marker or escape byte the test printed itself, which testing
// escaped, is its own byte again. The layout stays test2json mode's (subtests unindented, `=== NAME`
// lines), the text go test -json's Output fields carry; -test.v's own indents are not rebuilt. It takes the stream in pieces as the runner
// relays them; an escape at a piece's end waits for the next.
type Text struct {
	escaped bool
}

// Convert answers a piece of the stream as text.
func (t *Text) Convert(stream []byte) []byte {
	text := make([]byte, 0, len(stream))
	for _, character := range stream {
		switch {
		case t.escaped:
			text = append(text, character)
			t.escaped = false
		case character == escape:
			t.escaped = true
		case character == marker || character == errorBegin || character == errorEnd:
		default:
			text = append(text, character)
		}
	}
	return text
}
