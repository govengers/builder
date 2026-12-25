package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth/seal"
	"github.com/govengers/events/safehttp"
	"github.com/govengers/livewire/postgresadapter"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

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
	// trustPerBranch and trustPerProject are B114's caps of the trust index.
	trustPerBranch  int
	trustPerProject int
}

// validate checks the bounds and parses ORIGIN_ALLOWED_NETWORKS.
func (c *originConfiguration) validate() error {
	if c.fetchIntervalSeconds < 1 || c.packMaximumMebibytes < 1 || c.maximumBranches < 1 || c.fetchesAtOnce < 1 || c.repositoryMaximumMebibytes < 1 {
		return errors.New("ORIGIN_FETCH_INTERVAL_SECONDS, ORIGIN_PACK_MAXIMUM_MEBIBYTES, ORIGIN_MAXIMUM_BRANCHES, ORIGIN_FETCHES_AT_ONCE and ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES must be at least 1")
	}
	if c.trustPerBranch < 1 || c.trustPerProject < c.trustPerBranch {
		return errors.New("TRUST_MAXIMUM_COMMITS_PER_BRANCH must be at least 1 and TRUST_MAXIMUM_COMMITS at least as large")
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
		prefix = prefix.Masked()
		if overlapsAny(privateNetworks, prefix) && !insideAny(slices.Concat(privateNetworks, reservedNetworks), prefix) {
			return fmt.Errorf("ORIGIN_ALLOWED_NETWORKS: %q holds private and public addresses at once: list the private networks as entries of their own", network)
		}
		c.allowed = append(c.allowed, prefix)
	}
	return nil
}

// privateNetworks are the networks safehttp opens only with its allowlist (RFC 1918, unique local,
// shared address space, benchmarking); reservedNetworks are some it refuses whatever the list
// says (loopback, link-local, multicast, "this network", reserved). An entry of
// ORIGIN_ALLOWED_NETWORKS holds either no private address or nothing but them, so a public entry
// never opens a private network (B110).
var (
	privateNetworks  = prefixes("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10", "198.18.0.0/15", "fc00::/7")
	reservedNetworks = prefixes("0.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16", "224.0.0.0/4", "240.0.0.0/4", "::/96", "fe80::/10", "fec0::/10", "ff00::/8")
)

func prefixes(networks ...string) []netip.Prefix {
	parsed := make([]netip.Prefix, len(networks))
	for index, network := range networks {
		parsed[index] = netip.MustParsePrefix(network)
	}
	return parsed
}

func overlapsAny(networks []netip.Prefix, prefix netip.Prefix) bool {
	return slices.ContainsFunc(networks, prefix.Overlaps)
}

// insideAny says whether one of the networks holds the whole prefix.
func insideAny(networks []netip.Prefix, prefix netip.Prefix) bool {
	return slices.ContainsFunc(networks, func(network netip.Prefix) bool {
		return network.Bits() <= prefix.Bits() && network.Contains(prefix.Addr())
	})
}

func (c *originConfiguration) limits() model.FetchLimits {
	return model.NewFetchLimits(int64(c.packMaximumMebibytes))
}

// newOriginRelay is the relay on newOriginUpstream's client, its refusals counted.
func newOriginRelay(values *originConfiguration, registerer prometheus.Registerer) (*origin.Relay, error) {
	upstream, err := newOriginUpstream(values)
	if err != nil {
		return nil, err
	}
	metrics, err := origin.NewMetrics(registerer, server.Namespace)
	if err != nil {
		return nil, err
	}
	return origin.NewRelay(&origin.Options{Upstream: upstream, Metrics: metrics})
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

// sealedProjects answer one sealed origin secret per key ID in use (repository.ProjectRepository).
type sealedProjects interface {
	SealedSecrets(ctx context.Context) ([]model.SealedSecret, error)
}

// requireSealKeys fails the start of a server whose SEAL_KEYS cannot open every current origin
// secret stored: it opens one per key ID in use and names the IDs it lacks, never a key (B116); a
// key only former webhook secrets name is reported degraded on the event startup.seal_keys. The
// read runs on the start's context, as the start's other reads do, and a failed read fails the
// start.
func requireSealKeys(ctx context.Context, secrets *service.OriginSecrets, projects sealedProjects, emitter wideevent.Emitter) error {
	we := wideevent.Begin(emitter, "startup.seal_keys")
	defer we.Emit()
	sealed, err := projects.SealedSecrets(ctx)
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		we.Bool("seal_keys.stopped", true) // the server stops: no failure of its start
		return err
	}
	if err != nil {
		we.Err("seal_keys.error", err)
		return err
	}
	we.Int("seal_keys.key_ids", len(sealed))
	degraded, err := secrets.CheckKeys(sealed)
	if len(degraded) > 0 {
		we.String("seal_keys.former_unopened", strings.Join(degraded, ", ")).Bool("degraded", true)
	}
	if err != nil {
		we.Err("seal_keys.error", err)
		return err
	}
	we.Success()
	return nil
}

// sealKeysRead is requireSealKeys at the start, whose read is bounded and, when the bound cut it,
// made again. The leadership's Run, which would resume a paused server, is not running yet.
func sealKeysRead(ctx context.Context, options *applicationOptions, secrets *service.OriginSecrets, projects sealedProjects) error {
	for {
		cut, err := withinBound(ctx, options.StartupBound, func(ctx context.Context) error {
			return requireSealKeys(ctx, secrets, projects, options.Emitter)
		})
		if !cut {
			return err
		}
	}
}

// originRequests hands the projects' fetch requests and the intake's waits to the origin service,
// which is built after both: main sets it before anything runs.
type originRequests struct {
	origins atomic.Pointer[service.OriginService]
}

func (r *originRequests) Request(project uuid.UUID) {
	if origins := r.origins.Load(); origins != nil {
		origins.Request(project)
	}
}

// Fetched is the origins as a new leader's source (B166).
func (r *originRequests) Fetched(ctx context.Context, project uuid.UUID) error {
	if origins := r.origins.Load(); origins != nil {
		return origins.Fetched(ctx, project)
	}
	return errors.New("the origin service has not started")
}

// Register, Await, News, Told, Waiting, Waits and Forget are the intake's waits for a commit (B113), asked only after
// Mirrors answered nil.
func (r *originRequests) Register(project, run uuid.UUID) service.OriginTicket {
	if origins := r.origins.Load(); origins != nil {
		return origins.Register(project, run)
	}
	return service.OriginTicket{}
}

func (r *originRequests) Await(run uuid.UUID, generation int64, ticket service.OriginTicket) service.OriginAnswer {
	if origins := r.origins.Load(); origins != nil {
		return origins.Await(run, generation, ticket)
	}
	return service.OriginAbsent
}

func (r *originRequests) News(run uuid.UUID) (string, bool) {
	if origins := r.origins.Load(); origins != nil {
		return origins.News(run)
	}
	return "", false
}

func (r *originRequests) Told(run uuid.UUID, failure string) {
	if origins := r.origins.Load(); origins != nil {
		origins.Told(run, failure)
	}
}

func (r *originRequests) Waiting() []uuid.UUID {
	if origins := r.origins.Load(); origins != nil {
		return origins.Waiting()
	}
	return nil
}

func (r *originRequests) Waits(run uuid.UUID) (model.CommitWait, bool) {
	if origins := r.origins.Load(); origins != nil {
		return origins.Waits(run)
	}
	return model.CommitWait{}, false
}

func (r *originRequests) Forget(run uuid.UUID) {
	if origins := r.origins.Load(); origins != nil {
		origins.Forget(run)
	}
}

func (r *originRequests) Mirrors() error {
	if origins := r.origins.Load(); origins != nil {
		return origins.Mirrors()
	}
	return errors.New("the origin service has not started")
}

// mirrorParts are what the publisher publishes with: the repositories, the projects' rows as its
// fence, the housekeeping queue for a consolidation after an import (B75), the projects' locks and
// the trust index it tells of withdrawals (B114).
type mirrorParts struct {
	remote         *git.Repositories
	projects       *repository.ProjectRepository
	consolidations service.Consolidations
	locks          *service.ProjectLocks
	trust          service.TrustWithdrawal
}

// newMirror builds the step fetcher and the publisher, which the project service takes for a
// change of the origin (B110).
func newMirror(values *originConfiguration, parts mirrorParts) (*service.MirrorFetcher, *service.MirrorPublisher, error) {
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: parts.remote, MaximumBranches: values.maximumBranches})
	if err != nil {
		return nil, nil, err
	}
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: parts.remote, Fence: parts.projects, Locks: parts.locks, Consolidations: parts.consolidations, Trust: parts.trust,
		RepositoryMaximumBytes: int64(values.repositoryMaximumMebibytes) * mebibyte,
	})
	return fetcher, publisher, err
}

// newOrigins builds the origin service on the relay (B111, B112) and the webhook's controller.
func newOrigins(options *applicationOptions, businessServices *services, reached *clients, feedErrors func(err error), woken func(runs []uuid.UUID)) (*service.OriginService, *controller.WebhookController, error) {
	relay, err := newOriginRelay(&options.Origin, options.Metrics)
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
		Connect: options.Leader.Listener(options.Pool),
		OnError: feedErrors,
	})
	if err != nil {
		return nil, nil, err
	}
	origins, err := service.NewOriginService(&service.OriginServiceOptions{
		Projects: businessServices.projectRecords, Repositories: reached.remote, Fetcher: businessServices.fetcher, Publisher: businessServices.publisher,
		Relay: func(ctx context.Context, target origin.Target) (service.RelaySession, error) {
			return relay.Open(ctx, target)
		},
		Leadership: options.Leader, Limits: options.Origin.limits(),
		Interval: time.Duration(options.Origin.fetchIntervalSeconds) * time.Second, AtOnce: options.Origin.fetchesAtOnce,
		Room: reached.room, Unavailable: reached.mirror,
		Metrics: originMetrics, Emitter: options.Emitter, ChangeFeed: options.Leader.Feed(feed), Secrets: businessServices.secrets,
		Ended: businessServices.trust.Ended, // the trust index follows every fetch's publication (B114)
		Woken: woken,                        // the intakes of the runs that wait for a commit (B113)
	})
	if err != nil {
		return nil, nil, err
	}
	businessServices.origins.origins.Store(origins)
	webhooks, err := service.NewWebhookService(&service.WebhookServiceOptions{
		Targets: origins, Fetches: origins,
		Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, nil, err
	}
	webhookController, err := controller.NewWebhookController(&controller.WebhookControllerOptions{WebhookService: webhooks})
	return origins, webhookController, err
}
