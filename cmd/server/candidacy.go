package main

import (
	"errors"
	"time"

	"github.com/govengers/builder/internal/repository"
)

const (
	// copiesStayEligible is how long after its copies were last complete a standby may still lead:
	// under the two hours a replica keeps a file the leader's list lacks (B166).
	copiesStayEligible = 110 * time.Minute
	// leaderlessEnough is how long nobody leads before any standby may, whatever its copies are:
	// an installation without a leader is worse than one that lost what only the former one had.
	leaderlessEnough = time.Minute
)

// candidacy decides whether a standby without complete copies now may still take over (B166).
type candidacy struct {
	// leaderless is since when nobody else was seen to lead, under the epoch of epoch.
	leaderless time.Time
	epoch      int64
}

// A time of the copies later than the record's own says nothing (a database clock set back, a file
// written by hand).
//
// eligible takes what was just read of who leads, or the read's failure, until when the copies
// here were complete, and this process's time. It says yes in an installation nobody led yet, with
// copies that were complete not long ago by the database's time, and after a while without a leader.
func (c *candidacy) eligible(seen repository.LeaderView, failed error, copiedUntil, now time.Time) bool {
	switch {
	case errors.Is(failed, repository.ErrNoLeadership):
		return true
	case failed != nil:
		c.leaderless = time.Time{} // nothing was seen: the count starts again
		return false
	case seen.Epoch == 0:
		return true
	case seen.Held:
		c.leaderless = time.Time{}
	case c.leaderless.IsZero() || seen.Epoch != c.epoch: // another led in between
		c.leaderless, c.epoch = now, seen.Epoch
	}
	if !copiedUntil.IsZero() && !copiedUntil.After(seen.Now) && seen.Now.Sub(copiedUntil) < copiesStayEligible {
		return true
	}
	return !c.leaderless.IsZero() && now.Sub(c.leaderless) >= leaderlessEnough
}
