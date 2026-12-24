package main

import (
	"github.com/govengers/builder/internal/replica"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
)

// newFeed is what this server tells its followers while it leads: of the logs those the record
// has as over, record answering how they stand.
func (r *replication) newFeed(record copiesRecord, logs *runlog.Logs) (*replica.Feed, error) {
	ended, err := service.NewEndedLogs(record.logEnds, logs)
	if err != nil {
		return nil, err
	}
	r.nameLogs = ended.Sweep(service.LogSweep{
		Ended: record.logsOverSince, Size: r.files.Size, Emitter: r.emitter,
		Named: func(name string, size int64) { r.feed.FilePut(name, size) },
	})
	return replica.NewFeed(&replica.FeedOptions{
		Repositories: r.repositories, Files: r.files, Now: r.now, EndedLogs: ended.Lengths,
		Complete: func() bool { return r.holdsAll() && r.leader.Available() == nil },
	})
}
