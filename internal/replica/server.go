package replica

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

const (
	// DefaultHeartbeat is how often a quiet feed says that it lives.
	DefaultHeartbeat = 3 * time.Second
	// DefaultBacklog bounds the changes waiting for one follower: one that falls behind it starts
	// over with the list.
	DefaultBacklog = 8192
)

// ErrLagged ends the feed of a follower that did not keep up.
var ErrLagged = errors.New("replica: the follower fell behind the feed")

// Listed are a replica's repositories. *git.Repositories satisfies it.
type Listed interface {
	Projects() ([]uuid.UUID, error)
}

// FeedOptions configures the Feed. Repositories, Files, Complete and Now are required.
type FeedOptions struct {
	Repositories Listed
	Files        *Tree
	// Complete says whether this server's own copies are complete: a follower removes nothing on
	// the word of one that is not.
	Complete func() bool
	// EndedLogs answers, of the logs named, those that ended, with the length the record holds: no
	// other log is for a follower to copy.
	EndedLogs func(ctx context.Context, names []string) (map[string]int64, error)
	// Now is the database's time.
	Now       func(ctx context.Context) (time.Time, error)
	Heartbeat time.Duration
	Backlog   int
}

// Feed is what the leader tells its followers: the list at each connection, then every change.
type Feed struct {
	options FeedOptions

	mutex     sync.Mutex
	followers map[*subscription]struct{}
	// handover, when set, is the wait for a standby's acknowledgement (handover.go).
	handover *handover
	// awaited are the waits for a standby's copy of a file, by their mark (copies.go).
	awaited map[string]*awaitedCopy
}

// NewFeed checks the options.
func NewFeed(options *FeedOptions) (*Feed, error) {
	if options == nil || options.Repositories == nil || options.Files == nil || options.Complete == nil || options.EndedLogs == nil || options.Now == nil {
		return nil, errors.New("replica: FeedOptions needs the Repositories, the Files, Complete, EndedLogs and Now")
	}
	feed := &Feed{options: *options, followers: map[*subscription]struct{}{}, awaited: map[string]*awaitedCopy{}}
	if feed.options.Heartbeat <= 0 {
		feed.options.Heartbeat = DefaultHeartbeat
	}
	if feed.options.Backlog <= 0 {
		feed.options.Backlog = DefaultBacklog
	}
	return feed, nil
}

// ProjectChanged tells the followers that a project's refs changed.
func (f *Feed) ProjectChanged(project uuid.UUID) {
	f.publish(Line{Kind: KindProject, Project: project})
}

// ProjectCollected tells the followers that a project's repository was collected.
func (f *Feed) ProjectCollected(project uuid.UUID) {
	f.publish(Line{Kind: KindProject, Project: project, Collected: true})
}

// FilePut tells the followers of a log that ended or a file that was put.
func (f *Feed) FilePut(name string, size int64) {
	f.publish(Line{Kind: KindFile, Path: name, Size: size})
}

// FileRemoved tells the followers that a file is gone.
func (f *Feed) FileRemoved(name string) {
	f.publish(Line{Kind: KindRemoved, Path: name})
}

// subscription is one follower's waiting changes. Lagged, it lost one: nothing it is told from then
// on may say that it has everything up to a time.
type subscription struct {
	lines  chan Line
	lagged atomic.Bool
	// asked is the value of a mark this follower is to say back.
	asked chan string
}

// publish never waits: a change is told from where the leader did its work.
func (f *Feed) publish(line Line) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.publishLocked(line)
}

// publishLocked is publish for a caller that holds the mutex.
func (f *Feed) publishLocked(line Line) {
	for follower := range f.followers {
		select {
		case follower.lines <- line:
		default:
			follower.lagged.Store(true)
			delete(f.followers, follower)
			close(follower.lines)
			f.lost(follower)
		}
	}
}

func (f *Feed) follow() (follower *subscription, leave func()) {
	follower = &subscription{lines: make(chan Line, f.options.Backlog), asked: make(chan string, 1)}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.followers[follower] = struct{}{}
	return follower, func() {
		f.mutex.Lock()
		defer f.mutex.Unlock()
		delete(f.followers, follower)
		f.lost(follower)
	}
}

// State is what the leader says of its copies now.
func (f *Feed) State() State { return State{Complete: f.options.Complete()} }

// Stream sends one follower the feed until ctx ends or send fails: head, the list of every project
// and file, listed, then every change, with a line of life in between. A change told while the
// list is made follows it, so nothing falls between the two.
func (f *Feed) Stream(ctx context.Context, send func(Line) error) error {
	follower, leave := f.follow()
	defer leave()
	// A mark says that everything before its time was sent: never after a change was lost.
	mark := func(kind Kind, moment time.Time, value string) error {
		if follower.lagged.Load() {
			return ErrLagged
		}
		return send(Line{Kind: kind, Complete: f.options.Complete(), Time: moment, Mark: value})
	}
	listed, err := f.options.Now(ctx)
	if err != nil {
		return fmt.Errorf("replica: the database's time: %w", err)
	}
	if err := mark(KindHead, listed, ""); err != nil {
		return err
	}
	if err := f.list(ctx, send); err != nil {
		return err
	}
	if err := mark(KindListed, listed, ""); err != nil {
		return err
	}
	return f.live(ctx, follower, send, mark)
}

// live sends every change as it is told, with a line of life in between and when the leader asks
// for an acknowledgement.
func (f *Feed) live(ctx context.Context, follower *subscription, send func(Line) error, mark func(Kind, time.Time, string) error) error {
	changes := follower.lines
	// The time first, then what waits: every change before the time is sent before it.
	alive := func(value string) error {
		moment, err := f.options.Now(ctx)
		if err != nil {
			return fmt.Errorf("replica: the database's time: %w", err)
		}
		if err := drain(changes, send); err != nil {
			return err
		}
		return mark(KindAlive, moment, value)
	}
	heartbeat := time.NewTicker(f.options.Heartbeat)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case line, open := <-changes:
			if !open {
				return ErrLagged
			}
			if err := send(line); err != nil {
				return err
			}
		case <-heartbeat.C:
			if err := alive(""); err != nil {
				return err
			}
		case value := <-follower.asked:
			if err := alive(value); err != nil {
				return err
			}
		}
	}
}

// drain sends the changes that wait now.
func drain(changes <-chan Line, send func(Line) error) error {
	for range len(changes) {
		line, open := <-changes
		if !open {
			return ErrLagged
		}
		if err := send(line); err != nil {
			return err
		}
	}
	return nil
}

func (f *Feed) list(ctx context.Context, send func(Line) error) error {
	projects, err := f.options.Repositories.Projects()
	if err != nil {
		return err
	}
	for _, project := range projects {
		if err := send(Line{Kind: KindProject, Project: project}); err != nil {
			return err
		}
	}
	files, err := f.options.Files.List()
	if err != nil {
		return err
	}
	var logs []string
	for _, file := range files {
		if isLog(file.Path) {
			logs = append(logs, file.Path)
		}
	}
	ended, err := f.options.EndedLogs(ctx, logs)
	if err != nil {
		return fmt.Errorf("replica: the ended logs: %w", err)
	}
	for _, file := range files {
		line := Line{Kind: KindFile, Path: file.Path, Size: file.Size}
		if length, over := ended[file.Path]; isLog(file.Path) && (!over || length != file.Size) {
			line = Line{Kind: KindFile, Path: file.Path, Unended: true}
		}
		if err := send(line); err != nil {
			return err
		}
	}
	return nil
}

// SendFile writes the first size bytes of file, as long as it was when it was opened, and answers
// their sha256 for the trailer; a file that became shorter is an error.
func SendFile(output io.Writer, file io.Reader, size int64) (string, error) {
	hash := sha256.New()
	if _, err := io.CopyN(io.MultiWriter(output, hash), file, size); err != nil {
		return "", fmt.Errorf("replica: send a file: %w", err)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
