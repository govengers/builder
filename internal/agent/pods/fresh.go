package pods

import (
	"context"
	"time"
)

// digestFresh is how long one answer of a registry about a reference serves the next questions: the
// parts of one run that start together ask once. A tag that moved is seen at most that much later.
// What a run names stays what it ran, since its pod is created by that digest.
const digestFresh = 5 * time.Second

// freshDigest is the last digest a registry answered for one reference. gate admits one question at
// a time: whoever waited for it takes its answer.
type freshDigest struct {
	gate   chan struct{}
	digest string
	at     time.Time
}

// shared answers the digest of value: the last answer while it is fresh, what ask answers
// otherwise, one question per reference at a time. A failure is kept for nobody.
func (p *Pods) shared(ctx context.Context, value string, ask func() (string, error)) (string, error) {
	held, _ := p.digests.LoadOrStore(value, &freshDigest{gate: make(chan struct{}, 1)})
	entry := held.(*freshDigest) //nolint:forcetypeassert // the map holds nothing else
	select {
	case entry.gate <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	defer func() { <-entry.gate }()
	if entry.digest != "" && time.Since(entry.at) < p.fresh {
		return entry.digest, nil
	}
	digest, err := ask()
	if err != nil {
		entry.digest = ""
		return "", err
	}
	entry.digest, entry.at = digest, time.Now()
	return digest, nil
}
