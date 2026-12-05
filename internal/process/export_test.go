package process

// MaximumCaptured is the bound of a program's captured standard output and error.
const MaximumCaptured = maximumCaptured

// CapturingWriter is the writer that keeps a program's output when the invocation names none.
func CapturingWriter() any { return &limitedBuffer{limit: maximumCaptured} }

// HeldAfter writes total bytes in chunks of 32 KiB to a standard error's capture of the bound
// and answers the bytes it holds: its head and the capacity of its tail.
func HeldAfter(bound, total int) int {
	buffer := &limitedBuffer{limit: bound, keepTail: true}
	chunk := make([]byte, 32<<10)
	for written := 0; written < total; written += len(chunk) {
		_, _ = buffer.Write(chunk)
	}
	return buffer.buffer.Cap() + cap(buffer.tail)
}
