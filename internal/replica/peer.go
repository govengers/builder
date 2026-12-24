package replica

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/google/uuid"
)

// Fetch copies what another replica holds of one project into repositories, without removing any
// ref: what a new leader asks the others for (B166). peer is that replica's address, its
// process's name and the epoch of the record.
func (s *Signer) Fetch(ctx context.Context, peer Leader, repositories interface {
	Mirror(ctx context.Context, project uuid.UUID, url string, prune func() error) error
}, project uuid.UUID, stall time.Duration,
) error {
	address, err := url.Parse(peer.Address)
	if err != nil || address.Host == "" {
		return fmt.Errorf("replica: the address %q of a replica is no URL", peer.Address)
	}
	relay, err := startRelay(ctx, address.JoinPath("/"), s.transport(Audience{Name: peer.Name, Epoch: peer.Epoch}, stall))
	if err != nil {
		return err
	}
	defer relay.close()
	return repositories.Mirror(ctx, project, relay.repository(project), nil)
}
