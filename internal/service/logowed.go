package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"golang.org/x/sync/semaphore"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// An ended log of an agent that is shorter here than the record says is claimed by the dispatch,
// whose one copy takes the agent's bytes and another server's alike (design B163). The claim's
// timer is the only deadline: readers and merges wait while the log is claimed, and take what is
// there once it is not.

// LogSource is the other servers' copies of a log (design B163).
type LogSource interface {
	// LogBytes answers what the server with the longest copy of one generation of a log has of it
	// from offset from on, at most length bytes; all servers are asked at once.
	LogBytes(ctx context.Context, log uuid.UUID, generation, from, length int64) ([]byte, error)
}

// logSourceWait bounds how long the other servers are asked for a log.
const logSourceWait = 2 * time.Second

// logFetchRoom bounds the bytes asked for at once, so that the claims of many logs at a takeover do
// not fill the memory: each replica asked may hold its answer, 256 MiB with two others. Eight logs
// of unknown length are asked at once, and any number of short ones: a replica that hangs costs
// them its 2 s together, not one after another.
const logFetchRoom = 128 << 20

// OwedLog is the log of an ended run or execution of an agent, as the record has it.
type OwedLog struct {
	ID, Agent         uuid.UUID
	Generation, Fence int64
	// Length is the recorded length, nil where none is.
	Length  *int64
	EndedAt *time.Time
	// Lost is a log given up with its agent, which sends nothing more.
	Lost bool
}

// runLogOf is the log of an ended run, false for a units or split run's, which is the server's
// own, and for one that has not ended. A run no agent had names none and is never claimed.
func runLogOf(run model.Run) (OwedLog, bool) {
	if !run.State.Ended() || run.IsUnits() || run.Split() {
		return OwedLog{}, false
	}
	var agent uuid.UUID
	if run.AgentID != nil {
		agent = *run.AgentID
	}
	endedAt := run.FinishedAt
	if endedAt == nil {
		endedAt = run.CancelledAt
	}
	return OwedLog{
		ID: run.ID, Agent: agent, Generation: 1, Fence: run.Fence(), Length: run.Stages.LogBytes, EndedAt: endedAt, Lost: owesNoLogEnd(run),
	}, true
}

// assignmentLogOf is the log of an ended build's or unit's execution; false for one still held.
func assignmentLogOf(assignment model.Assignment) (OwedLog, bool) {
	if assignment.State == model.AssignmentStateAssigned {
		return OwedLog{}, false
	}
	return OwedLog{
		ID: assignment.ID, Agent: assignment.Agent, Generation: assignment.Fence, Fence: assignment.Fence,
		Length: assignment.LogBytes, EndedAt: assignment.EndedAt, Lost: lostItsLog(assignment.State, assignment.Outcome.Summary),
	}, true
}

// LogMender is what a server with standbys does about ended logs that are short here (design
// B163). A server without has none; the methods of a nil one do nothing.
type LogMender struct {
	logs   *runlog.Logs
	source LogSource
	// room is what is left of logFetchRoom.
	room *semaphore.Weighted
	// copies is told of a log that is whole before its end is recorded, nil where none is told.
	copies logCopies
	// claim is the dispatch's, nil on a server that dispatches to no agent.
	claim func(ctx context.Context, logs []OwedLog)
}

// NewLogMender mends the logs below logs; source is nil where no other server is asked.
func NewLogMender(logs *runlog.Logs, source LogSource) (*LogMender, error) {
	if logs == nil {
		return nil, errors.New("log mender: the logs are required")
	}
	return &LogMender{logs: logs, source: source, room: semaphore.NewWeighted(logFetchRoom)}, nil
}

// logCopies is what is told of a log to copy, by its runlog.Name.
type logCopies interface{ FilePut(name string, size int64) }

// TellCopies has copies told of each agent's log that is whole as its agent reports it finished, so
// that the standbys have it before anything waits for it (design B166).
func (m *LogMender) TellCopies(copies logCopies) { m.copies = copies }

// Claim has the dispatch claim every one of the logs that is not whole here, all at once.
func (m *LogMender) Claim(ctx context.Context, logs ...OwedLog) {
	if m == nil || m.claim == nil || len(logs) == 0 {
		return
	}
	m.claim(ctx, logs)
}

// Owing is how a claimed log stands.
type Owing struct {
	// waiting says that the log is claimed and shorter than recorded: changed and released close
	// when that may change.
	waiting           bool
	changed, released <-chan struct{}
	// want is the recorded length as far as a copy holds it, 0 where none is: what is missing
	// is counted from the size that is taken.
	want int64
}

// Owed says how a log stands, which Claim claimed: it looks only. One without a recorded length is
// never waited for.
func (m *LogMender) Owed(log OwedLog) (Owing, error) {
	if m == nil {
		return Owing{}, nil
	}
	look, err := m.logs.Look(log.ID, log.Generation, uuid.Nil)
	if err != nil || log.Length == nil {
		return Owing{}, err
	}
	want := min(*log.Length, m.logs.CopyBound())
	return Owing{waiting: look.Claimed && look.Size < want, changed: look.Changed, released: look.Released, want: want}, nil
}

// Replace takes a log the server writes itself, a split or units run's, from another server where
// that one is longer and this one shorter than the record's length, and says whether it did: its
// blocks can stand in another order there, so it is taken whole and never continued.
func (m *LogMender) Replace(ctx context.Context, run uuid.UUID, length int64) (replaced bool, err error) {
	if m == nil || m.source == nil {
		return false, nil
	}
	look, err := m.logs.Look(run, 1, uuid.Nil)
	if err != nil || look.Claimed || look.Size >= length {
		return false, err
	}
	replaced, err = m.logs.Place(ctx, run, func(put func([]byte) error) (err error) {
		// written within take: the memory's room is held until the bytes are on the disk
		m.fetch(ctx, OwedLog{ID: run, Generation: 1}, 0, length, func(fetched []byte) { err = put(fetched) })
		return err
	})
	if err != nil {
		return false, fmt.Errorf("replace the log of run %s: %w", run, err)
	}
	return replaced, nil
}

// fetch hands take what the other servers have of a log, if they have anything: nothing where none
// is asked or the question fails. It waits for room first, and the question's time begins then;
// the room is free again once take returns. Somebody who goes away meanwhile changes nothing.
func (m *LogMender) fetch(ctx context.Context, log OwedLog, from, length int64, take func([]byte)) {
	if m.source == nil {
		return
	}
	weight := min(max(length, 1), logFetchRoom)
	if err := m.room.Acquire(context.WithoutCancel(ctx), weight); err != nil {
		return // never: the context does not end
	}
	defer m.room.Release(weight)
	asking, cancel := context.WithTimeout(context.WithoutCancel(ctx), logSourceWait)
	defer cancel()
	fetched, err := m.source.LogBytes(asking, log.ID, log.Generation, from, length)
	if err != nil {
		wideevent.FromContext(ctx).Err("log.source_error", err).Bool("degraded", true)
		return
	}
	if len(fetched) > 0 {
		take(fetched)
	}
}

// RemoveOwnLogs removes this server's files of the logs it writes itself: those of the running
// split runs and of the units runs whose log is owed. A server that was not the leader has at most
// an old part of one, in an order that may differ; it writes them anew. It is run at a raise, before
// anything is served (B163).
func RemoveOwnLogs(ctx context.Context, runs *RunService, unitLogs *UnitLogService, logs *runlog.Logs) error {
	split, err := runs.SplitRunsDue(ctx)
	if err != nil {
		return err
	}
	owed, err := unitLogs.Pending(ctx)
	if err != nil {
		return err
	}
	for _, due := range split {
		if !due.State.Ended() { // an ended one's log is whole where it is, and not written again
			owed = append(owed, due.ID)
		}
	}
	for _, id := range owed {
		if err := os.Remove(logs.Path(id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove the log of run %s: %w", id, err)
		}
	}
	return nil
}
