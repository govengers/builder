package protocol

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// The states of an image an agent is to pull (B145): it pulls it now, pulls it once the pulls
// before it are done, or waits after a failed one.
const (
	PullPulling  = "pulling"
	PullQueued   = "queued"
	PullRetrying = "retrying"
)

// MaximumPulls bounds the pulls a report names, so that they never carry it past the socket's
// limit.
const MaximumPulls = 256

// MaximumPullReason bounds the reason of a failed pull in a report, in bytes.
const MaximumPullReason = 200

// PoolPull is what an agent says of a target's image its runtime lacks. Failures counts its pulls
// that failed; Reason and RetryAt are the last one's, RetryAt nil where no further attempt comes.
type PoolPull struct {
	Image    string     `json:"image"`
	State    string     `json:"state"`
	Failures int        `json:"failures,omitempty"`
	Reason   string     `json:"reason,omitempty"`
	RetryAt  *time.Time `json:"retryAt,omitempty"`
}

func checkPulls(pulls []PoolPull) error {
	if len(pulls) > MaximumPulls {
		return fmt.Errorf("pool: at most %d pulls", MaximumPulls)
	}
	for _, pull := range pulls {
		if pull.Image == "" || pull.Failures < 0 || !slices.Contains([]string{PullPulling, PullQueued, PullRetrying}, pull.State) {
			return errors.New("pool: each pull names its image and a known state")
		}
		if len(pull.Reason) > MaximumPullReason {
			return fmt.Errorf("pool: the reason of the pull of %q is over %d bytes", pull.Image, MaximumPullReason)
		}
	}
	return nil
}
