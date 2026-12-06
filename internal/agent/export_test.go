package agent

import "github.com/govengers/builder/internal/datadir"

// SlowSender makes host call sending before it writes each frame, as a slow connection would.
func SlowSender(host *Host, sending func()) { host.sending = sending }

// FailUnlocks makes the agent's release of its data directory's lock answer err, after the real
// release: the tests of a release that failed.
func FailUnlocks(a *Agent, err error) {
	a.release = func(lock *datadir.Held) error {
		_ = lock.Unlock()
		return err
	}
}
