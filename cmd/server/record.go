package main

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/replica"
	"github.com/govengers/builder/internal/repository"
)

// copiesRecord is the record as a replica asks it about its files (replica.Record), on the
// connection the leadership has on a standby too.
type copiesRecord struct {
	leader *leadership.Leader
	files  *repository.CopiesRepository
}

// comparedRecord is what a replication asks the record: what may go, and what a new leader
// compares its disk with.
type comparedRecord interface {
	replica.Record
	wanted(ctx context.Context) ([]replica.Wanted, error)
}

// Named answers which of these files the record names: a file between agents by its hash in its
// project (blobs/<project>/<sha256>), a log by its run, build or unit (runs/<id>/log).
func (c copiesRecord) Named(ctx context.Context, names []string) (map[string]bool, error) {
	blobs, logs := byOwner(names)
	named := map[string]bool{}
	err := c.leader.Read(ctx, func(ctx context.Context, connection *pgx.Conn) error {
		for project, hashes := range blobs {
			held, err := c.files.NamedBlobs(ctx, connection, project, hashes)
			if err != nil {
				return err
			}
			for _, hash := range held {
				named["blobs/"+project.String()+"/"+hash] = true
			}
		}
		if len(logs) == 0 {
			return nil
		}
		kept, err := c.files.KeptLogs(ctx, connection, slices.Collect(maps.Keys(logs)))
		for _, id := range kept {
			for _, name := range logs[id] {
				named[name] = true
			}
		}
		return err
	})
	return named, err
}

// byOwner sorts the names of copies by what the record knows them under: the hashes of the files
// between agents by project, the names of the logs by run, build or unit.
func byOwner(names []string) (blobs, logs map[uuid.UUID][]string) {
	blobs, logs = map[uuid.UUID][]string{}, map[uuid.UUID][]string{}
	for _, name := range names {
		parts := strings.Split(name, "/")
		if len(parts) != 3 {
			continue
		}
		id, err := uuid.Parse(parts[1])
		if err != nil {
			continue
		}
		if parts[0] == "blobs" {
			blobs[id] = append(blobs[id], parts[2])
		} else {
			logs[id] = append(logs[id], name)
		}
	}
	return blobs, logs
}

// Projects answers which of these projects there are.
func (c copiesRecord) Projects(ctx context.Context, ids []uuid.UUID) (there map[uuid.UUID]bool, err error) {
	there = map[uuid.UUID]bool{}
	err = c.leader.Read(ctx, func(ctx context.Context, connection *pgx.Conn) error {
		found, err := c.files.Projects(ctx, connection, ids)
		for _, id := range found {
			there[id] = true
		}
		return err
	})
	return there, err
}

// logEnds answers how the logs of these runs, builds and units stand.
func (c copiesRecord) logEnds(ctx context.Context, ids []uuid.UUID) (ends []model.LogEnd, err error) {
	err = c.leader.Read(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
		ends, err = c.files.LogEnds(ctx, connection, ids)
		return err
	})
	return ends, err
}

// logsOverSince answers the logs that ended within that long.
func (c copiesRecord) logsOverSince(ctx context.Context, within time.Duration) (ends []model.LogEnd, err error) {
	err = c.leader.Read(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
		ends, err = c.files.LogsOverSince(ctx, connection, within)
		return err
	})
	return ends, err
}

// wanted are all files between agents the record names, a page at a time.
func (c copiesRecord) wanted(ctx context.Context) ([]replica.Wanted, error) {
	var (
		wanted []replica.Wanted
		after  repository.WantedFile
		seen   = map[string]bool{}
	)
	for {
		var page []repository.WantedFile
		err := c.leader.Read(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
			page, err = c.files.WantedFiles(ctx, connection, after)
			return err
		})
		if err != nil || len(page) == 0 {
			return wanted, err
		}
		for _, file := range page {
			name := "blobs/" + file.Project.String() + "/" + file.SHA256
			if !seen[name] {
				seen[name] = true
				wanted = append(wanted, replica.Wanted{Name: name, Size: file.Bytes, Run: file.Run})
			}
		}
		after = page[len(page)-1]
	}
}
