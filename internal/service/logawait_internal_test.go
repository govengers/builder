package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A look at a waiting unit that hangs is cut by its bound and made again: the stream's context
// ends with its reader only.
func TestAHungLookAtAWaitingUnitIsCutAndMadeAgain(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	looks, found := 0, &LogReader{}

	reader, err := awaitLog(ctx, 50*time.Millisecond, func(look context.Context) (*LogReader, error) {
		if looks++; looks == 1 {
			<-look.Done() // the database does not answer
			return nil, look.Err()
		}
		return found, nil
	})

	require.NoError(t, err)
	require.Same(t, found, reader)
	require.Equal(t, 2, looks)
	require.NoError(t, ctx.Err(), "the look's own bound cut it")
}
