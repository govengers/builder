package testdatabase

import (
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/stretchr/testify/require"
)

// A failed stop reports the server's own log, the first stop a test makes included: here a second
// stop fails (nothing runs), and its report carries the shutdown the test's first stop logged.
func TestAFailedStopReportsTheServersLogOfTheFirstStop(t *testing.T) {
	t.Parallel()
	database := NewRestartable(t)
	pid, err := database.postmaster()
	require.NoError(t, err, "the cleanup's kill recognises the real postmaster")
	require.Positive(t, pid)
	database.Stop(t)
	err = database.pgctl(t.Context(), 10*time.Second, "stop", "-m", "fast")
	require.Error(t, err)
	require.ErrorContains(t, err, "the server's log:")
	require.ErrorContains(t, err, "database system is shut down", "the shutdown of the test's first stop is in the log")
}

// A stop or start gets maximumOperation, or what the test's deadline leaves beside the whole
// cleanup; with less than minimumOperation left it is refused instead of running into go test's
// -timeout.
func TestAnOperationTheDeadlineCannotHoldIsRefused(t *testing.T) {
	t.Parallel()
	now := time.Now()
	bound, err := operationWithin(now, time.Time{}, false)
	require.NoError(t, err)
	require.Equal(t, maximumOperation, bound)
	bound, err = operationWithin(now, now.Add(cleanupReserve+30*time.Second), true)
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, bound)
	_, err = operationWithin(now, now.Add(cleanupReserve+minimumOperation-time.Second), true)
	require.ErrorContains(t, err, "the test's deadline leaves")
}

// standIn is the stand-in postmaster of a stalled cluster, reaped by a goroutine of its own as
// soon as it ends, so no wait for it can hang a test.
type standIn struct {
	done chan struct{}
	err  error // how it ended, set before done is closed
}

// ended answers whether the stand-in ended within, and how.
func (s *standIn) ended(within time.Duration) (bool, error) {
	select {
	case <-s.done:
		return true, s.err
	case <-time.After(within):
		return false, nil
	}
}

// stalled is a cluster whose pg_ctl never answers, with a stand-in postmaster whose command line
// names directory as its -D (a real postmaster's names its data directory), or none. The stand-in
// runs in a process group of its own, which the test's end kills and reaps whole, also when the
// test failed.
func stalled(t *testing.T, directory func(data string) string) (*Restartable, *standIn) {
	t.Helper()
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "bin"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, "bin", "pg_ctl"), []byte("#!/bin/sh\nexec sleep 1000\n"), 0o700)) //nolint:gosec // G306: a program
	data := filepath.Join(root, "data")
	require.NoError(t, os.Mkdir(data, 0o700))
	arguments := []string{"-c", "while :; do sleep 1; done", "postgres"}
	if directory != nil {
		arguments = append(arguments, "-D", directory(data))
	}
	postmaster := exec.Command("sh", arguments...) //nolint:noctx // the test's own stand-in, ended by the test
	postmaster.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	require.NoError(t, postmaster.Start())
	stand := &standIn{done: make(chan struct{})}
	go func() {
		stand.err = postmaster.Wait()
		close(stand.done)
	}()
	t.Cleanup(func() {
		_ = syscall.Kill(-postmaster.Process.Pid, syscall.SIGKILL) // the group: the stand-in and its sleep
		if ended, _ := stand.ended(5 * time.Second); !ended {
			t.Errorf("the stand-in postmaster %d outlived a SIGKILL of its group", postmaster.Process.Pid)
		}
	})
	require.NoError(t, os.WriteFile(filepath.Join(data, "postmaster.pid"), []byte(strconv.Itoa(postmaster.Process.Pid)+"\n"+data+"\n"), 0o600))
	return &Restartable{
		binaries: root, data: data, serverLog: filepath.Join(root, "postgres.log"), output: &lockedBuffer{},
		fastStop: time.Second, immediateStop: time.Second, killGrace: 100 * time.Millisecond, waitGrace: 100 * time.Millisecond,
	}, stand
}

// The cleanup ends within its bounds even when pg_ctl never answers: both stops give up, and the
// postmaster is killed.
func TestTheCleanupKillsAPostmasterWhosePgCtlStalls(t *testing.T) {
	t.Parallel()
	restartable, stand := stalled(t, func(data string) string { return data })
	began := time.Now()
	restartable.stopForGood()
	require.Less(t, time.Since(began), 2*(time.Second+restartable.killGrace+restartable.waitGrace)+5*time.Second, "both stops gave up within their bounds")
	ended, err := stand.ended(5 * time.Second)
	if !ended {
		t.Fatalf("the postmaster lives 5s after the cleanup: it was not found to kill (is ps refused here?); output: %s", restartable.output.String())
	}
	var exited *exec.ExitError
	require.True(t, errors.As(err, &exited), "the postmaster ended: %v", err)
	require.Equal(t, syscall.SIGKILL, exited.Sys().(syscall.WaitStatus).Signal(), "killed") //nolint:forcetypeassert // a WaitStatus on unix
}

// The kill is for this cluster's postmaster only: a process that names no data directory, or
// another one whose path merely begins with this one's, is left alone.
func TestTheCleanupKillsNoProcessThatIsNotThisClustersPostmaster(t *testing.T) {
	t.Parallel()
	for name, directory := range map[string]func(string) string{
		"none":   nil,
		"prefix": func(data string) string { return data + "-other" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			restartable, stand := stalled(t, directory)
			restartable.stopForGood()
			if ended, err := stand.ended(time.Second); ended { // it lives on; the test's end kills it
				t.Fatalf("the other process was killed: %v", err)
			}
		})
	}
}

// A data directory whose path holds whitespace is refused: ps would print it as several tokens,
// and the -D match would no longer name one path.
func TestADataPathWithWhitespaceIsRefused(t *testing.T) {
	t.Parallel()
	require.NoError(t, tokenPath("/tmp/TestA/001/data"))
	for _, path := range []string{"/tmp/a b/data", "/tmp/a\tb", "/tmp/a\nb"} {
		require.ErrorContains(t, tokenPath(path), "whitespace", path)
	}
}

// heldPort is a port the test listens on for its whole run, so a start on it is refused.
func heldPort(t *testing.T) uint32 {
	t.Helper()
	var configuration net.ListenConfig
	listener, err := configuration.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	return uint32(listener.Addr().(*net.TCPAddr).Port) //nolint:gosec,forcetypeassert // G115: a TCP port fits 32 bits; a TCP listener
}

// heldPicks is a picker whose first taken picks are held ports, then reservePort's; picks counts
// them.
func heldPicks(t *testing.T, taken int, picks *int) portPicker {
	t.Helper()
	return func() (*portReservation, error) {
		if *picks++; *picks <= taken {
			return &portReservation{port: heldPort(t)}, nil
		}
		return reservePort()
	}
}

// embedded-postgres refuses a start on a taken port with exactly the message portTaken matches:
// a bump of the dependency that rewords it fails here, not as a silent end of the retries.
func TestEmbeddedPostgresRefusesATakenPortSo(t *testing.T) {
	t.Parallel()
	port := heldPort(t)
	directory := t.TempDir()
	configuration := embeddedpostgres.DefaultConfig().Version(embeddedpostgres.V18).Port(port).
		RuntimePath(filepath.Join(directory, "runtime")).DataPath(filepath.Join(directory, "data"))
	err := embeddedpostgres.NewDatabase(configuration).Start()
	require.EqualError(t, err, takenPortMessage(port))
	require.True(t, portTaken(err, port))
	require.False(t, portTaken(err, port+1), "the port is part of the match")
}

// A first start whose port something outside the tests took is no failure: it takes another
// port, as often as it has to within portTries.
func TestAFirstStartTakesAnotherPortWhenItsPortIsTaken(t *testing.T) {
	t.Parallel()
	picks := 0
	restartable := newRestartable(t, heldPicks(t, 2, &picks))
	require.Equal(t, 3, picks, "both taken ports were replaced")
	require.GreaterOrEqual(t, restartable.port, uint32(portLow))
	require.Less(t, restartable.port, uint32(portHigh))
}

// A first start whose ports are all taken gives up after portTries, saying so.
func TestAFirstStartGivesUpAfterItsTries(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	restartable := &Restartable{binaries: binaries(directory), data: filepath.Join(directory, "data"), output: &lockedBuffer{}}
	picks := 0
	err := restartable.startFirst(heldPicks(t, portTries+1, &picks), filepath.Join(directory, "runtime"))
	require.ErrorContains(t, err, "ports were taken")
	require.True(t, portTaken(errors.Unwrap(err), restartable.port))
	require.Equal(t, portTries, picks)
}

// Clusters running at once never share a port: a cluster's port is reserved for every other one,
// in this process and in any other test process.
func TestTwoClustersNeverShareAPort(t *testing.T) {
	t.Parallel()
	first, second := NewRestartable(t), NewRestartable(t)
	require.NotEqual(t, first.port, second.port)
	for _, cluster := range []*Restartable{first, second} {
		_, err := tryReservePort(cluster.port)
		require.ErrorIs(t, err, errPortNotFree, "port %d is reserved while its cluster lives", cluster.port)
	}
}

// A restart keeps its cluster's port, and no other cluster takes it while the server is down; the
// port is given back at the test's end.
func TestARestartKeepsItsPortAndTheEndGivesItBack(t *testing.T) {
	t.Parallel()
	var port uint32
	t.Run("a cluster", func(t *testing.T) {
		restartable := NewRestartable(t)
		port = restartable.port
		restartable.Stop(t)
		_, err := tryReservePort(port)
		require.ErrorIs(t, err, errPortNotFree, "the stopped cluster keeps its port")
		restartable.Start(t)
		require.Equal(t, port, restartable.port)
	})
	again, err := tryReservePort(port)
	require.NoError(t, err, "the port is free again once its test ended")
	again.release()
}

// A postmaster that could not bind its port is a taken port too: PostgreSQL's own words.
func TestAPostmasterThatCouldNotBindIsATakenPort(t *testing.T) {
	t.Parallel()
	require.True(t, bindRefused(`2026-12-05 12:00:00 UTC [1] LOG:  could not bind IPv4 address "127.0.0.1": Address already in use`))
	require.True(t, bindRefused(`LOG:  could not bind IPv6 address "::1": Address already in use`))
	require.False(t, bindRefused(`LOG:  database system is ready to accept connections`))
}
