package controller

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestABodyPastItsFirstMebibyteMustKeepTheMinimumRate(t *testing.T) {
	body := bytes.Repeat([]byte("x"), 2*webhookMemoryPrefix)

	fast := &rateReader{reader: bytes.NewReader(body), began: time.Now()}
	read, err := io.ReadAll(fast)
	require.NoError(t, err)
	require.Len(t, read, len(body))

	// A mebibyte past the first within 2 s of grace and 2 s at 512 KiB/s: 10 s is too slow.
	slow := &rateReader{reader: bytes.NewReader(body), began: time.Now().Add(-10 * time.Second)}
	_, err = io.ReadAll(slow)
	require.ErrorIs(t, err, errTooSlow)

	// Within its first mebibyte no rate applies.
	small := &rateReader{reader: bytes.NewReader(body[:webhookMemoryPrefix]), began: time.Now().Add(-time.Minute)}
	_, err = io.ReadAll(small)
	require.NoError(t, err)
}
