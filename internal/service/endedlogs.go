package service

import (
	"context"
	"errors"
	"slices"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// logEndsPage bounds one question to the record about how logs stand.
const logEndsPage = 1000

// LogEndsRecord answers how the logs of these runs, builds and units stand, leaving out what it
// does not have.
type LogEndsRecord func(ctx context.Context, ids []uuid.UUID) ([]model.LogEnd, error)

// EndedLogs says which logs are over, and how long they are: what a leader names to its standbys
// (design B166).
type EndedLogs struct {
	record LogEndsRecord
	logs   *runlog.Logs
}

// NewEndedLogs reads the record beside the logs.
func NewEndedLogs(record LogEndsRecord, logs *runlog.Logs) (*EndedLogs, error) {
	if record == nil || logs == nil {
		return nil, errors.New("ended logs: the record and the logs are required")
	}
	return &EndedLogs{record: record, logs: logs}, nil
}

type namedLog struct {
	name       string
	id         uuid.UUID
	generation int64
}

// Lengths answers, of the logs named (runlog.Name), those that are over, each with the length a
// copy of it has: the recorded one, and the file's where none is recorded or the file stays
// shorter, once nobody claims to write it.
func (e *EndedLogs) Lengths(ctx context.Context, names []string) (map[string]int64, error) {
	logs := make([]namedLog, 0, len(names))
	ids := make([]uuid.UUID, 0, len(names))
	for _, name := range names {
		if id, generation, ok := runlog.ParseName(name); ok {
			logs = append(logs, namedLog{name, id, generation})
			ids = append(ids, id)
		}
	}
	ends := make(map[uuid.UUID]model.LogEnd, len(ids))
	for page := range slices.Chunk(ids, logEndsPage) {
		found, err := e.record(ctx, page)
		if err != nil {
			return nil, err
		}
		for _, end := range found {
			ends[end.ID] = end
		}
	}
	lengths := make(map[string]int64, len(logs))
	for _, log := range logs {
		if length, over := e.length(log, ends[log.id]); over {
			lengths[log.name] = length
		}
	}
	return lengths, nil
}

// length of one log that stands so in the record, false for one that is not over. A generation
// before the latest is over, its length recorded nowhere.
func (e *EndedLogs) length(log namedLog, end model.LogEnd) (int64, bool) {
	latest := log.generation == end.Generation
	if log.generation > end.Generation || latest && !end.Over {
		return 0, false
	}
	look, err := e.logs.Look(log.id, log.generation, uuid.Nil)
	if err != nil {
		return 0, false // a log being pruned, or one that cannot be read: nothing to copy now
	}
	if latest && end.Length != nil {
		if recorded := min(*end.Length, e.logs.CopyBound()); look.Size >= recorded {
			return recorded, true
		}
	}
	// what is here is all there is while nobody claims it: a copy of it is better than none
	return look.Size, !look.Claimed
}
