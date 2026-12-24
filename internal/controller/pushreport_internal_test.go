package controller

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

func packet(payload string) string { return fmt.Sprintf("%04x%s", 4+len(payload), payload) }

func TestTheReportIsHeldBackAndTheRestGoesOutAtOnce(t *testing.T) {
	keepalive, progress := packet("\x01"), packet("\x02checking\n")
	report := packet("\x01"+packet("unpack ok\n")) + "0000"
	var out bytes.Buffer
	held := &heldReport{to: &out}

	for _, b := range []byte(progress + keepalive + report) { // as a stream comes, in any pieces
		_, err := held.Write([]byte{b})
		require.NoError(t, err)
	}

	require.Equal(t, progress+keepalive, out.String())
	require.NoError(t, held.release())
	require.Equal(t, progress+keepalive+report, out.String())
}

func TestAPushThatIsNotTakenSaysWhyInsteadOfItsReport(t *testing.T) {
	var out bytes.Buffer
	held := &heldReport{to: &out}
	_, err := held.Write([]byte(packet("\x01"+packet("unpack ok\n")) + "0000"))
	require.NoError(t, err)

	require.True(t, held.refuse("no"))

	require.Equal(t, packet("\x03no\n"), out.String())
}

func TestAReportWithoutASideBandIsNotHeld(t *testing.T) {
	var out bytes.Buffer
	held := &heldReport{to: &out}
	report := packet("unpack ok\n") + "0000"

	_, err := held.Write([]byte(report))

	require.NoError(t, err)
	require.Equal(t, report, out.String())
	require.False(t, held.refuse("no"))
}

// The CLI tries a push again only where the refusal asks for it (B66): every refusal that can go
// through later carries the words, the final one does not.
func TestOnlyARefusalThatCanGoThroughLaterAsksForThePushAgain(t *testing.T) {
	require.Contains(t, notTaken(service.ErrNotKept), model.PushAgain)
	require.Contains(t, notTaken(errors.New("any other failure")), model.PushAgain)
	require.NotContains(t, notTaken(service.ErrKeptOtherwise), model.PushAgain)
}
