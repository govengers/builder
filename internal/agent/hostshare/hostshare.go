// Package hostshare is the agent's one seam to the server's data besides its socket (design B80).
// This file's use is (1), the objects: the agent copies the objects a run needs into its own store
// `<data>/agent/git/<project id>.git` by a fetch from its Source, never by borrowing them (B92).
// Two sources: the server's bare repository by path on the shared data directory (`<data>/git`,
// mounted read-only), under the server's hold for an agent's fetch (B117 (6)); and, for an agent
// on another host, the server's upload-pack routes (B134).
package hostshare

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

// Objects copies a run's objects into the agent's store and pins them there.
type Objects interface {
	// Fetch copies every tree and blob of each commit into the agent's store of the project, not
	// their history, and pins them by refs/pins/<pin>/<commit> in the same git process, so nothing
	// lands unpinned; a commit a pin of the store already names is pinned without asking the source
	// (B146). When it returns nil, each pinned commit's trees and blobs are complete in the
	// store (a fetch of the commits themselves at depth 1, no filter): a pack of a pinned tree
	// needs no walk. It answers the store's git directory.
	Fetch(ctx context.Context, project uuid.UUID, pin string, commits ...string) (string, error)
	// Unpin ends the pin's read, at once; its refs go with a later fetch, the objects only with
	// their store (B146). A pin is a directory of refs, refs/pins/<pin>/: nothing writes a ref
	// refs/pins/<pin> itself.
	Unpin(project uuid.UUID, pin string)
	// RemoveUnread removes the stores no pin reads that a fetch no longer takes, and what an earlier
	// removal left. It answers the stores it could not take out of their names.
	RemoveUnread(ctx context.Context) error
	// Idle lists the stores of the projects no pin reads, for an agent that gives way on a full disk
	// (B172), and RemoveReplaced removes the stores an interrupted removal left moved aside.
	Idle() ([]*IdleStore, error)
	RemoveReplaced(ctx context.Context) error
	// Load reads the stores an earlier agent left; the agent calls it once, holding its data
	// directory, before it takes work.
	Load() error
	// Repair brings the commit, pinned under pin, into a new store, or the one that already took
	// the place of the store the pin reads: for a checkout that failed to read it.
	Repair(ctx context.Context, project uuid.UUID, pin, commit string) error
	// UnpinAllBut deletes every pin of every project's newest store that keep does not keep, and
	// removes the older ones: what an
	// agent that ended between a fetch and its unpin left behind (B92). The agent calls it at its
	// start, before it offers a slot.
	UnpinAllBut(ctx context.Context, keep func(pin string) bool) error
}

// ErrNoRepository is a project the server has no repository of.
var ErrNoRepository = errors.New("hostshare: the server has no repository of the project")

// ErrCommitMissing is a commit the server's repository lacks: pruned, or never there. A fetch
// that fails so is tried again by its caller (B117).
var ErrCommitMissing = errors.New("hostshare: the server's repository lacks the commit")

// ErrCommitFinal marks an ErrCommitMissing no later fetch can heal (B134).
var ErrCommitFinal = errors.New("hostshare: no later fetch brings the commit")

// ErrTimedOut is a fetch its timeout process killed (B117: 10 minutes).
var ErrTimedOut = errors.New("hostshare: the fetch ran into its timeout")

// Options configure the Store. Source is where its fetches read, the server's repositories below
// DataDirectory when nil. DataDirectory (the shared root of B80) and Home (the empty home of
// every git process) are required and absolute, Registerer and Namespace take the store's gauge.
// Git is git's executable (default "git"). Supervisor is the command that supervises a fetch
// (default this executable's `agent fetch-supervisor`, Supervise), which kills it after Timeout
// (default 10 minutes) or when the agent goes: a process of its own, so neither a stopped nor a
// dead agent keeps the server's lock longer than that (B117 (6)).
type Options struct {
	DataDirectory string
	Home          string
	Registerer    prometheus.Registerer
	Namespace     string
	Git           string
	Supervisor    []string
	Timeout       time.Duration
	Source        Source
}

const defaultTimeout = 10 * time.Minute

// Store is Objects: a store per project, filled by fetches from its Source.
type Store struct {
	options Options
	source  Source
	bytes   prometheus.Gauge
	packs   prometheus.Gauge
	// handovers counts the stores left for a new one, by why (handOver).
	handovers *prometheus.CounterVec
	// fetching admits one git process per project's store at a time: git
	// writes a shallow store's `shallow` file under a lock of its own, which a second fetch at once
	// fails on, and every lock file found at the start of a turn is stale.
	fetching sync.Map // uuid.UUID -> chan struct{} of capacity 1
	// readers are the generation each caller's pin reads (generations.go).
	// retiring is held from the look at which generations are read until those that are not left
	// their names: a project whose generations all went numbers its next from the start again.
	retiring     sync.Mutex
	readersMutex sync.Mutex
	readers      map[reader]string
	// accounts are the stores' sizes, kept as running totals: every store is read whole once, at Load
	// (a new one at its first fetch), and every later fetch adds the files of its new pack.
	accountsMutex sync.Mutex
	accounts      map[string]*account // by the generation's directory
	// bounds are what a store may grow to before it is handed over to a new one (B146).
	bounds storeBounds
	// afterStart is a test's seam (export_test.go): it runs once a fetch's supervisor started, with
	// its pid.
	afterStart func(supervisor int)
	// beforeAside is another: it runs before a generation nobody reads is taken out of its name.
	beforeAside func()
}

// account is one store's size: its bytes, its packs and the files of its packs directory known.
type account struct {
	bytes int64
	packs int
	known map[string]bool
}

var _ Objects = (*Store)(nil)

// New checks the options and registers the store's gauge.
func New(options *Options) (*Store, error) {
	if options == nil || !filepath.IsAbs(options.DataDirectory) || !filepath.IsAbs(options.Home) || options.Registerer == nil {
		return nil, errors.New("hostshare: an absolute DataDirectory and Home, and a Registerer are required")
	}
	resolved := *options
	if resolved.Git == "" {
		resolved.Git = "git"
	}
	if len(resolved.Supervisor) == 0 {
		executable, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("hostshare: name the supervisor: %w", err)
		}
		resolved.Supervisor = []string{executable, "agent", SupervisorCommand}
	}
	if resolved.Timeout <= 0 {
		resolved.Timeout = defaultTimeout
	}
	store := &Store{options: resolved, afterStart: func(int) {}, beforeAside: func() {}, accounts: map[string]*account{}, readers: map[reader]string{}, bounds: defaultStoreBounds}
	store.bytes = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: resolved.Namespace, Subsystem: "agent", Name: "store_bytes",
		Help: "Bytes of the agent's object stores, all projects together; each fetch's own store is on its wide event. A store over its bounds hands over to a new one (design B146).",
	})
	store.packs = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: resolved.Namespace, Subsystem: "agent", Name: "store_packs",
		Help: "Packs of the agent's object stores, all projects together: one more per fetch of a commit the store lacked, until the store is handed over; each slows a preparation's lookups (design B146).",
	})
	store.handovers = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: resolved.Namespace, Subsystem: "agent", Name: "store_handovers_total",
		Help: "Projects' object stores left for a new, empty one: outgrown its bounds, or broken (it could not be fetched into or lacked objects). The wide event of the fetch or checkout names the project (design B146).",
	}, []string{"reason"})
	for _, reason := range []handover{outgrownStore, brokenStore} {
		store.handovers.WithLabelValues(string(reason)) // 0 rather than absent before the first
	}
	for _, collector := range []prometheus.Collector{store.bytes, store.packs, store.handovers} {
		if err := resolved.Registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("hostshare: register metrics: %w", err)
		}
	}
	store.source = resolved.Source
	if store.source == nil {
		store.source = &directorySource{store: store}
	}
	return store, nil
}

// Load implements Objects: it removes the replaced and half-made stores an earlier agent left and
// reads the size of every store; none of them fails the start. Only the agent that holds the data
// directory's lock may call it (B82): another one's stores change under it.
func (s *Store) Load() error {
	half, err := entriesNamed(s.stores(), ".", "")
	if err != nil {
		return err
	}
	for _, directory := range half {
		_ = os.RemoveAll(directory) // a replaced one that stays is read below, and tried again at the sweep
	}
	return s.readAll()
}

// pinPattern is a pin: one ref component, as a sandbox's or a run's id is.
var pinPattern = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z_-]{0,127}$`)

// commitPattern is a full object id.
var commitPattern = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

func checkPin(pin string, commits []string) error {
	if !pinPattern.MatchString(pin) {
		return fmt.Errorf("hostshare: %q is no pin", pin)
	}
	for _, commit := range commits {
		if !commitPattern.MatchString(commit) {
			return fmt.Errorf("hostshare: %q is no commit id", commit)
		}
	}
	return nil
}
