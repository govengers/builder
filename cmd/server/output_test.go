package main

import (
	"os"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// Without standbys the server writes to the file itself: the development logs see a terminal.
func TestWithoutStandbysTheOutputIsStandardError(t *testing.T) {
	t.Parallel()
	output, closeOutput, err := newOutput(false, prometheus.NewRegistry())
	require.NoError(t, err)

	require.Same(t, os.Stderr, output)
	require.NoError(t, closeOutput())
}
