package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"

	"github.com/govengers/builder/internal/leaderaddress"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/server"
)

// The leader's address in a cluster (design B164).

// validateLeaderAddress checks what LEADER_SERVICE needs of the other values.
func (c *configuration) validateLeaderAddress() error {
	if c.leaderService == "" {
		return nil
	}
	if c.podNamespace == "" {
		return errors.New("LEADER_SERVICE needs POD_NAMESPACE (design B164)")
	}
	if _, _, err := c.published(); err != nil {
		return err
	}
	return nil
}

// published is what the leader's slice names: the pod's address and the port of LISTEN_ADDRESS.
func (c *configuration) published() (netip.Addr, int32, error) {
	address, err := netip.ParseAddr(c.podAddress)
	if err != nil {
		return netip.Addr{}, 0, fmt.Errorf("LEADER_SERVICE needs POD_ADDRESS, the pod's IP address (design B164): %w", err)
	}
	_, listened, err := net.SplitHostPort(c.listenAddress)
	if err != nil {
		return netip.Addr{}, 0, fmt.Errorf("LEADER_SERVICE needs a port in LISTEN_ADDRESS: %w", err)
	}
	port, err := strconv.ParseUint(listened, 10, 16)
	if err != nil || port == 0 {
		return netip.Addr{}, 0, fmt.Errorf("LEADER_SERVICE needs a port number in LISTEN_ADDRESS, not %q", listened)
	}
	return address, int32(port), nil
}

// newLeaderAddress is the publisher of this server's address in LEADER_SERVICE's slice.
func newLeaderAddress(values *configuration, emitter wideevent.Emitter, metrics prometheus.Registerer) (*leaderaddress.Address, error) {
	address, port, err := values.published()
	if err != nil {
		return nil, err
	}
	api, err := values.clusterAPI()
	if err != nil {
		return nil, err
	}
	return leaderaddress.New(&leaderaddress.Options{
		API: api, Namespace: values.podNamespace, Service: values.leaderService, Address: address, Port: port,
		Emitter: emitter, Registerer: metrics, MetricsNamespace: server.Namespace,
	})
}

// peerAddress is host:port at which the other servers reach this one's replica routes: the pod's
// address and the port the listener really took; "" without POD_ADDRESS or a listener, so without
// standbys. The cluster's slice names the API's port instead (published).
func peerAddress(podAddress string, bound net.Addr) string {
	listening, ok := bound.(*net.TCPAddr)
	if podAddress == "" || !ok {
		return ""
	}
	return net.JoinHostPort(podAddress, strconv.Itoa(listening.Port))
}

// addressRunner keeps a server named as the leader of epoch until ctx ends (leaderaddress.Address).
type addressRunner interface {
	Run(ctx context.Context, epoch int64, superseded func(why error)) error
}

// announce keeps the clients of a cluster's Service sent here while this server leads (B164);
// without LEADER_SERVICE it does nothing.
func (f *front) announce(ctx context.Context, group *errgroup.Group, leader *leadership.Leader) {
	if f.address != nil {
		group.Go(recovering(func() error { return keepPublished(ctx, leader, f.address) }))
	}
}

// keepPublished names this server as the leader for exactly as long as it leads: a pause, a deposal
// and the server's stop end the writing, a resume begins it again. A slice of a higher epoch ends it
// with leaderaddress.ErrSuperseded, and with it the leadership, given up before anything is said, and the
// server, also where a pause came at the same time: the server does not resume.
func keepPublished(ctx context.Context, leader *leadership.Leader, address addressRunner) error {
	publishing, end := context.WithCancel(ctx)
	defer end()
	var superseded error
	err := leader.WhileLeading(publishing, func(leading context.Context) error {
		err := address.Run(leading, leader.Epoch(), leader.Depose)
		if errors.Is(err, leaderaddress.ErrSuperseded) {
			superseded = err
			end() // WhileLeading drops the error of work whose leadership paused
		}
		return err
	})
	if superseded != nil {
		return superseded
	}
	return err
}
