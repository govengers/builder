package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth/seal"
	"github.com/govengers/events/safehttp"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// originConfiguration is what the origin mirror reads (docs/deployment.md, design B116).
type originConfiguration struct {
	sealKeys                   string
	keys                       []seal.Key
	allowedNetworks            []string
	allowed                    []netip.Prefix
	fetchIntervalSeconds       int
	packMaximumMebibytes       int
	maximumBranches            int
	fetchesAtOnce              int
	repositoryMaximumMebibytes int
}

// validate checks the bounds and parses ORIGIN_ALLOWED_NETWORKS.
func (c *originConfiguration) validate() error {
	if c.fetchIntervalSeconds < 1 || c.packMaximumMebibytes < 1 || c.maximumBranches < 1 || c.fetchesAtOnce < 1 || c.repositoryMaximumMebibytes < 1 {
		return errors.New("ORIGIN_FETCH_INTERVAL_SECONDS, ORIGIN_PACK_MAXIMUM_MEBIBYTES, ORIGIN_MAXIMUM_BRANCHES, ORIGIN_FETCHES_AT_ONCE and ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES must be at least 1")
	}
	if c.repositoryMaximumMebibytes <= c.packMaximumMebibytes {
		return errors.New("ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES must be more than ORIGIN_PACK_MAXIMUM_MEBIBYTES: the protected step's reserve is one pack")
	}
	if c.sealKeys != "" {
		keys, err := seal.ParseKeys(c.sealKeys)
		if err != nil {
			return fmt.Errorf("SEAL_KEYS: %w", err)
		}
		if _, err := seal.New(&seal.Options{Keys: keys}); err != nil {
			return fmt.Errorf("SEAL_KEYS: %w", err)
		}
		c.keys = keys
	}
	c.allowed = nil
	for _, network := range c.allowedNetworks {
		prefix, err := netip.ParsePrefix(network)
		if err != nil {
			return fmt.Errorf("ORIGIN_ALLOWED_NETWORKS: %q: %w", network, err)
		}
		c.allowed = append(c.allowed, prefix.Masked())
	}
	return nil
}

func (c *originConfiguration) limits() model.FetchLimits {
	return model.NewFetchLimits(int64(c.packMaximumMebibytes))
}

// newOriginUpstream is the relay's client (EVT-005): govengers/events' safehttp, its timeout the
// fetch's budget and its response bound the session's answers, so neither cuts a fetch the
// relay's own counts allow; no redirect. ORIGIN_ALLOWED_NETWORKS is safehttp's allowlist (B110):
// set, the only destinations, private ones among them.
func newOriginUpstream(values *originConfiguration) (*http.Client, error) {
	limits := values.limits()
	return safehttp.New(&safehttp.Options{
		Timeout: limits.Budget, MaximumResponseBytes: limits.AnswerBytes, MaximumRedirects: 0,
		AllowPrivateNetworks: len(values.allowed) > 0, AllowedNetworks: values.allowed,
	})
}

// newOriginSecrets seals and opens the origins' secrets under SEAL_KEYS (EVT-006); without the
// setting it keeps none.
func newOriginSecrets(values *originConfiguration) (*service.OriginSecrets, error) {
	if len(values.keys) == 0 {
		return service.NewOriginSecrets(nil), nil
	}
	sealer, err := seal.New(&seal.Options{Keys: values.keys})
	if err != nil {
		return nil, fmt.Errorf("SEAL_KEYS: %w", err)
	}
	return service.NewOriginSecrets(sealer), nil
}

// requireSealKeys fails the start of a server without SEAL_KEYS while a project holds a sealed
// origin secret: it could open none of them (B116).
func requireSealKeys(values *originConfiguration, projects *repository.ProjectRepository) error {
	if len(values.keys) > 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	count, err := projects.CountWithSecrets(ctx)
	if err != nil {
		return err
	}
	if count > 0 {
		return fmt.Errorf("SEAL_KEYS is required: %d projects hold sealed origin secrets", count)
	}
	return nil
}

// originRequests hands the projects' fetch requests to the origin service, which is built after
// the project service: main sets it before anything runs.
type originRequests struct {
	origins atomic.Pointer[service.OriginService]
}

func (r *originRequests) Request(project uuid.UUID) {
	if origins := r.origins.Load(); origins != nil {
		origins.Request(project)
	}
}

// newMirror builds the step fetcher and the publisher, which the project service takes for a
// change of the origin (B110): its fence is the projects' rows, an import asks the housekeeping
// queue for a consolidation as an accept does (B75), and its lock is the projects' one.
func newMirror(
	values *originConfiguration, remote *git.Repositories, projects *repository.ProjectRepository, consolidations service.Consolidations, locks *service.ProjectLocks,
) (*service.MirrorFetcher, *service.MirrorPublisher, error) {
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: remote, MaximumBranches: values.maximumBranches})
	if err != nil {
		return nil, nil, err
	}
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: remote, Fence: projects, Locks: locks, Consolidations: consolidations,
		RepositoryMaximumBytes: int64(values.repositoryMaximumMebibytes) * mebibyte,
	})
	return fetcher, publisher, err
}

// newOrigins builds the origin service on the relay (B111, B112) and the webhook's controller.
func newOrigins(options *applicationOptions, businessServices *services, reached *clients, feedErrors func(err error)) (*service.OriginService, *controller.WebhookController, error) {
	upstream, err := newOriginUpstream(&options.Origin)
	if err != nil {
		return nil, nil, err
	}
	metrics, err := origin.NewMetrics(options.Metrics, server.Namespace)
	if err != nil {
		return nil, nil, err
	}
	relay, err := origin.NewRelay(&origin.Options{Upstream: upstream, Metrics: metrics})
	if err != nil {
		return nil, nil, err
	}
	originMetrics, err := service.NewOriginMetrics(options.Metrics, server.Namespace)
	if err != nil {
		return nil, nil, err
	}
	// The origins' own LISTEN connection (design B1): the projects' changes after their commits
	// (B112 (4)); its failures are recorded and counted with the engine's (LOG-002).
	feed, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, options.Pool.Config().ConnConfig.Copy())
		},
		OnError: feedErrors,
	})
	if err != nil {
		return nil, nil, err
	}
	dataDirectory := options.Execution.dataDirectory
	origins, err := service.NewOriginService(&service.OriginServiceOptions{
		Projects: businessServices.projectRecords, Repositories: reached.remote, Fetcher: businessServices.fetcher, Publisher: businessServices.publisher,
		Relay: func(ctx context.Context, target origin.Target) (service.RelaySession, error) {
			return relay.Open(ctx, target)
		},
		Leadership: options.Leader, Limits: options.Origin.limits(),
		Interval: time.Duration(options.Origin.fetchIntervalSeconds) * time.Second, AtOnce: options.Origin.fetchesAtOnce,
		FreeBytes: func() (int64, error) { return freeBytes(dataDirectory) }, Unavailable: reached.mirror,
		Metrics: originMetrics, Emitter: options.Emitter, ChangeFeed: options.Leader.Feed(feed), Secrets: businessServices.secrets,
	})
	if err != nil {
		return nil, nil, err
	}
	businessServices.origins.origins.Store(origins)
	webhooks, err := service.NewWebhookService(&service.WebhookServiceOptions{
		Targets: origins, Fetches: origins, SpoolDirectory: service.SpoolDirectory(dataDirectory),
		Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, nil, err
	}
	webhookController, err := controller.NewWebhookController(&controller.WebhookControllerOptions{WebhookService: webhooks})
	return origins, webhookController, err
}
