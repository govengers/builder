package process

// MaximumCaptured is the bound of a program's captured standard output and error.
const MaximumCaptured = maximumCaptured

// CapturingWriter is the writer that keeps a program's output when the invocation names none.
func CapturingWriter() any { return &limitedBuffer{limit: maximumCaptured} }
