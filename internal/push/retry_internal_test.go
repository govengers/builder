package push

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/git"
	"github.com/govengers/builder/internal/model"
)

// attemptsOf answers how often retrying runs an attempt that fails once with stderr and then
// succeeds, or fails with it for good.
func attemptsOf(t *testing.T, stderr string) int {
	t.Helper()
	pusher, err := New(&Options{InitialBackoff: time.Millisecond})
	require.NoError(t, err)
	attempts := 0
	_ = pushSession{pusher: pusher}.retrying(context.Background(), func() error {
		attempts++
		if attempts > 1 {
			return nil
		}
		return &git.ExitError{Arguments: []string{"push"}, ExitCode: 128, Stderr: stderr}
	})
	return attempts
}

// Each way curl says that an answer was cut or a request not sent, alone: nothing else in the
// text would have it tried again.
func TestACutTransferIsTriedAgainByItsCurlCode(t *testing.T) {
	t.Parallel()
	for name, stderr := range map[string]string{
		"a transfer closed early":     "error: RPC failed; curl 18 x",
		"a failure receiving":         "error: RPC failed; curl 56 x",
		"a stream not closed cleanly": "error: RPC failed; curl 92 x",
		"a failure sending":           "error: RPC failed; curl 55 x",
		"a failure sending, in words": "fatal: unable to access: Send failure: x",
	} {
		require.Equal(t, 2, attemptsOf(t, stderr), name)
	}
}

// "push it again" after the server's prefix is the one refusal that is none. A sentence without it
// beside one with it still ends the push.
func TestOnlyARefusalThatAsksForThePushAgainIsNotFinal(t *testing.T) {
	t.Parallel()
	asks := "remote: builder: the push was not taken, push it again        "
	require.Equal(t, 2, attemptsOf(t, asks+"\nfatal: the remote end hung up unexpectedly"))
	require.Equal(t, 1, attemptsOf(t, "remote: builder: this run is kept with another commit, start a new run"))
	require.Equal(t, 1, attemptsOf(t, "remote: builder: a snapshot has at most one parent\n"+asks))
	require.Equal(t, 1, attemptsOf(t, "remote: fatal: pack exceeds maximum allowed size\n"+asks))
}

// A server that leaves in the middle of git's protocol leaves git with no status and no curl
// code to tell: its messages for that are all there is. A status it did get is asked first.
func TestAnAnswerThatEndsInTheProtocolIsNoAnswer(t *testing.T) {
	t.Parallel()
	for name, stderr := range map[string]string{
		"before the first reference": "fatal: Could not read from remote repository.\n\nPlease make sure you have the correct access rights\nand the repository exists.",
		"among the references":       "fatal: the remote end hung up upon initial contact",
		"before a byte":              "fatal: the remote end hung up unexpectedly",
		"before the report":          "send-pack: unexpected disconnect while reading sideband packet\nfatal: the remote end hung up unexpectedly",
	} {
		require.Equal(t, 2, attemptsOf(t, stderr), name)
	}
}

// The server's last word ends the push at the first answer, also where the connection broke
// behind it and curl says so.
func TestAFinalRefusalIsNotPushedAgain(t *testing.T) {
	t.Parallel()
	cut := "\nerror: RPC failed; curl 55 Send failure: Broken pipe"
	for name, refusal := range map[string]string{
		"a pack that is too large":   "remote: fatal: pack exceeds maximum allowed size (limit 524288000)\nerror: remote unpack failed: index-pack abnormal exit",
		"a ref the run may not make": "remote: builder: this push may create refs/runs/x only, not refs/heads/main",
		"a project that is gone":     "fatal: repository 'https://example.com/git/gone.git/' not found",
		"a key that is not taken":    "error: RPC failed; HTTP 401 curl 22",
		"a forbidden push":           "fatal: unable to access 'https://example.com/': The requested URL returned error: 403",
		"a route that is not there":  "error: RPC failed; HTTP 404 curl 22",
		"headers that are too large": "error: RPC failed; HTTP 431 curl 22\nfatal: the remote end hung up unexpectedly",
		"a host under a legal ban":   "fatal: unable to access 'https://example.com/': The requested URL returned error: 451",
	} {
		require.Equal(t, 1, attemptsOf(t, refusal+cut), name)
	}
	require.Equal(t, 2, attemptsOf(t, "error: remote unpack failed: unable to write"+cut), "an unpack that failed may pass")
	require.Equal(t, 2, attemptsOf(t, "remote: builder: refs/runs/x was pushed already; the commit 0123 is the one that runs"+model.PushAgain+cut),
		"a ref there is asked for again: the run may wait still")
}

// Each TLS library curl is built with names a certificate that does not verify in words of its own.
func TestEveryWordingOfAnUnverifiedCertificateIsRead(t *testing.T) {
	t.Parallel()
	for _, said := range []string{
		"SSL certificate problem: unable to get local issuer certificate",
		"SSL certificate verification failed: certificate signer not trusted. (CAfile: none CRLfile: none)",
		"SSL certificate OpenSSL verify result: self-signed certificate (18)",
		"server verification failed: certificate signer not trusted. (CAfile: none CRLfile: none)",
		"server certificate verification failed. CAfile: none CRLfile: none",
		"SSL: certificate subject name (default.example.com) does not match target host name 'builder.example.com'",
		"SSL: no alternative certificate subject name matches target host name 'builder.example.com'",
	} {
		require.True(t, unverifiedCertificate.MatchString("fatal: unable to access 'https://builder.example.com/': "+said), said)
	}
}
