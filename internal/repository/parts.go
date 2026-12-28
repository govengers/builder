package repository

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/query"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// topRunSQL is runSQL without the parts of split runs (design B136): the list of runs shows a
// split run, not the runs it is made of.
var topRunSQL = &query.ResourceSQL{
	From:     "(SELECT * FROM runs WHERE parent_run IS NULL) AS runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id",
	IDColumn: "runs.id",
}

// ListTopLevel is List without the parts of split runs.
func (r *RunRepository) ListTopLevel(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Run], error) {
	page, err := postgresadapter.ListPage(ctx, r.transactions.pool, topRunSQL, listQuery, hydrateRuns)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	return page, nil
}

// QueueSteps are what a run's queue does in its transaction.
type QueueSteps struct {
	// Move moves the run to queued.
	Move func(current model.Run) (model.Run, error)
	// PartsOf answers a split run's part runs, Unreadable ends a split run whose declaration
	// makes none.
	PartsOf    func(run model.Run) ([]model.Run, error)
	Unreadable func(current model.Run) (model.Run, error)
	// Then, when set, judges a run that is no split run once it is queued, and may move it on.
	Then func(ctx context.Context, queued model.Run) error
	// Pack, when set, is the header of the run's push, written in the queue's transaction (B167);
	// none for a run a newer one of its line replaced as it was queued.
	Pack *model.PushedPack
}

// Queue moves a run to queued as move says, and, in the same transaction, begins a split run
// (design B136): it runs at once, and its parts are inserted queued, in declared order, as
// partsOfRun answers them. A split run whose declaration makes no runs is ended as unreadable says
// instead. Queueing a run of a line replaces the older ones that have not started, or finds this
// one replaced already (B142). A repeat of the queue writes nothing and answers the run, also one that lost its
// guarded statement to the first (B66).
func (r *RunRepository) Queue(ctx context.Context, id uuid.UUID, steps QueueSteps) (*model.Run, error) {
	var queued *model.Run
	audited := map[string]string{"id": id.String()}
	change := Change{Operation: "queueRun", Parameters: audited}
	// the intake of a push has nobody to try it again for: its push would fail
	err := r.transactions.writeAgainOnDeadlock(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		delete(audited, "superseded") // of a try a deadlock undid
		current, next, err := decideMove(ctx, queries, id, steps.Move)
		if err != nil {
			return err
		}
		if next.State == current.State {
			queued = current
			return errNoChange
		}
		if next, err = lineMove(ctx, queries, *current, next); err != nil {
			return err
		}
		written, err := writeMove(ctx, queries, next, *current, toMoveRunParameters(next, *current))
		if err != nil {
			return err
		}
		if written == 0 {
			if queued, err = retryLostMove(ctx, queries, id, steps.Move); err != nil {
				return err
			}
			return errNoChange
		}
		if err := keepQueuedPack(ctx, queries, next, steps.Pack); err != nil {
			return err
		}
		if queued, err = afterQueue(ctx, queries, id, steps); err != nil {
			return err
		}
		return supersede(ctx, queries, next, audited)
	})
	if err != nil {
		return nil, fmt.Errorf("queue run %s: %w", id, mapError(err))
	}
	return queued, nil
}

// keepQueuedPack writes the header of the push of a run that is queued (B167).
func keepQueuedPack(ctx context.Context, queries *sqlc.Queries, queued model.Run, pack *model.PushedPack) error {
	if pack == nil || queued.State != model.RunStateQueued {
		return nil
	}
	return insertPushedPack(ctx, queries, queued.ProjectID, queued.ID, *pack)
}

// afterQueue is what follows a run's queue in its transaction: a split run begins, any other is
// judged by then.
func afterQueue(ctx context.Context, queries *sqlc.Queries, id uuid.UUID, steps QueueSteps) (*model.Run, error) {
	queued, err := getRun(ctx, queries, id)
	if err != nil {
		return nil, err
	}
	if queued.Split() {
		return beginSplit(ctx, queries, *queued, steps.PartsOf, steps.Unreadable)
	}
	if steps.Then == nil || queued.State != model.RunStateQueued { // a superseded run is not planned
		return queued, nil
	}
	if err := steps.Then(ctx, *queued); err != nil {
		return nil, err
	}
	return getRun(ctx, queries, id)
}

// beginSplit sets the queued split run running and inserts its parts, or ends it as unreadable
// says when its declaration makes none. Any other run is answered as it is.
func beginSplit(ctx context.Context, queries *sqlc.Queries, queued model.Run, partsOfRun func(run model.Run) ([]model.Run, error), unreadable func(current model.Run) (model.Run, error)) (*model.Run, error) {
	if !queued.Split() || queued.State != model.RunStateQueued {
		return &queued, nil
	}
	if len(queued.PartRuns("")) == 0 {
		return moveWithin(ctx, queries, queued.ID, unreadable)
	}
	// The parts whose trees the intake cut come with their counts (B141): partsOfRun answers them
	// as they are, and the counts chosen here are the ones of the parts made of the run's tree.
	counts, err := chooseShards(ctx, queries, queued, nil)
	if err != nil {
		return nil, err
	}
	parts, err := partsOfRun(queued.WithShards(counts))
	if err != nil {
		return nil, err
	}
	begun, err := moveWithin(ctx, queries, queued.ID, model.Run.Begun)
	if err != nil {
		return nil, err
	}
	return begun, insertPartRuns(ctx, queries, parts)
}

// The record a part's shard count is chosen from (B135).
const (
	shardHistoryDays = 30
	shardHistoryRuns = 50
)

// shardReads are the reads a part's shard count is chosen from.
type shardReads interface {
	ListShardTimings(ctx context.Context, arg sqlc.ListShardTimingsParams) ([]sqlc.ListShardTimingsRow, error)
	ListShardFailures(ctx context.Context, arg sqlc.ListShardFailuresParams) ([]sqlc.ListShardFailuresRow, error)
	ListShardCountsOfTree(ctx context.Context, arg sqlc.ListShardCountsOfTreeParams) ([]sqlc.ListShardCountsOfTreeRow, error)
	GetProjectMaximumRunning(ctx context.Context, id uuid.UUID) (*int64, error)
}

// ShardCounts are the shard counts of the split run's parts with a target (B135), by part name,
// for the ones the intake makes before the queue: trees names the tree of each part that runs on
// one of its own (B141).
func (r *RunRepository) ShardCounts(ctx context.Context, parent model.Run, trees map[string]string) (map[string]int, error) {
	counts, err := chooseShards(ctx, sqlc.New(r.transactions.database(ctx)), parent, trees)
	if err != nil {
		return nil, fmt.Errorf("choose the shards of the parts of run %s: %w", parent.ID, mapError(err))
	}
	return counts, nil
}

// chooseShards answers the shard counts of the split run's parts with a target: the count the
// same tree ran in before, or its shards could not be answered from the record, else the one
// model.ChooseShards takes from the part's record, at most the project's limit.
func chooseShards(ctx context.Context, queries shardReads, parent model.Run, trees map[string]string) (map[string]int, error) {
	targeted, names, commands := targetedParts(parent.Recipe.Parts)
	if len(targeted) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(commands)
	if err != nil {
		return nil, fmt.Errorf("encode the commands of the parts: %w", err)
	}
	// The times first, the tree's own counts second: a run of this tree that ends in between is
	// then in the second read, and its count wins over one chosen without it, so its shards are
	// still answered from the record.
	history, err := shardTimings(ctx, queries, parent, names, encoded)
	if err != nil {
		return nil, err
	}
	failed, err := shardFailures(ctx, queries, parent, names, encoded)
	if err != nil {
		return nil, err
	}
	keyed, hashes, err := keyTrees(parent, names, trees)
	if err != nil {
		return nil, err
	}
	earlier, err := queries.ListShardCountsOfTree(ctx, sqlc.ListShardCountsOfTreeParams{
		ProjectID: parent.ProjectID, Recipe: parent.Recipe.Name, Parts: names, Commands: encoded, Trees: keyed, TreeHashes: hashes,
		KilledForMemory: model.SummaryKilledForMemory,
	})
	if err != nil {
		return nil, fmt.Errorf("list the shards of the parts for the tree: %w", err)
	}
	limit, err := queries.GetProjectMaximumRunning(ctx, parent.ProjectID)
	if err != nil {
		return nil, fmt.Errorf("read the project's limit: %w", err)
	}
	counts := map[string]int{}
	for _, part := range targeted {
		most := part.Shards
		if limit != nil {
			most = min(most, int(*limit))
		}
		counts[part.Name] = model.ChooseShards(history[part.Name], failed[part.Name], part.Target, most)
		index := slices.IndexFunc(earlier, func(row sqlc.ListShardCountsOfTreeRow) bool { return row.Part == part.Name })
		if index >= 0 && int(earlier[index].Shards) <= most { // the limit goes before the record
			counts[part.Name] = int(earlier[index].Shards)
		}
	}
	return counts, nil
}

// targetedParts are the parts with a target, their names and their commands by name.
func targetedParts(parts []model.Part) (targeted []model.Part, names []string, commands map[string][]string) {
	commands = map[string][]string{}
	for _, part := range parts {
		if part.Target != 0 {
			targeted, names, commands[part.Name] = append(targeted, part), append(names, part.Name), part.Command
		}
	}
	return targeted, names, commands
}

// shardFailures are the highest counts of which a shard of the named parts did not finish.
func shardFailures(ctx context.Context, queries shardReads, parent model.Run, names []string, commands []byte) (map[string]int, error) {
	rows, err := queries.ListShardFailures(ctx, sqlc.ListShardFailuresParams{
		ProjectID: parent.ProjectID, Recipe: parent.Recipe.Name, Parts: names, Commands: commands,
	})
	if err != nil {
		return nil, fmt.Errorf("list the counts of the parts that did not finish: %w", err)
	}
	failed := map[string]int{}
	for _, row := range rows {
		failed[row.Part] = int(row.Shards)
	}
	return failed, nil
}

// keyTrees is the tree each of the named parts runs on, by name as one document, and those
// trees' hashes: the run's own tree where trees names none (B141).
func keyTrees(parent model.Run, names []string, trees map[string]string) (keyed []byte, hashes []string, err error) {
	byName := map[string]string{}
	for _, name := range names {
		byName[name] = cmp.Or(trees[name], parent.Tree)
		hashes = append(hashes, byName[name])
	}
	if keyed, err = json.Marshal(byName); err != nil {
		return nil, nil, fmt.Errorf("encode the trees of the parts: %w", err)
	}
	return keyed, hashes, nil
}

// shardTimings are the recorded times of the named parts, each the newest first.
func shardTimings(ctx context.Context, queries shardReads, parent model.Run, names []string, commands []byte) (map[string][]model.ShardTiming, error) {
	rows, err := queries.ListShardTimings(ctx, sqlc.ListShardTimingsParams{
		ProjectID: parent.ProjectID, Recipe: parent.Recipe.Name, Parts: names, Commands: commands, Days: shardHistoryDays, Maximum: shardHistoryRuns,
	})
	if err != nil {
		return nil, fmt.Errorf("list the times of the parts: %w", err)
	}
	history := map[string][]model.ShardTiming{}
	for _, row := range rows {
		history[row.Part] = append(history[row.Part], model.ShardTiming{Shards: int(row.Shards), Longest: time.Duration(row.LongestSeconds * float64(time.Second))})
	}
	return history, nil
}

func insertPartRuns(ctx context.Context, queries *sqlc.Queries, parts []model.Run) error {
	for _, part := range parts {
		if _, err := insertRunOfPart(ctx, queries, part); err != nil {
			return err
		}
	}
	return nil
}

// insertRunOfPart inserts a part's run queued, or ended red where its inputs matched nothing.
func insertRunOfPart(ctx context.Context, queries *sqlc.Queries, part model.Run) (uuid.UUID, error) {
	id, err := insertPartRun(ctx, queries, part)
	if err != nil || part.Summary != model.SummaryNoInputs {
		return id, err
	}
	// nothing to execute: red as it is queued (B141)
	_, err = moveWithin(ctx, queries, id, model.Run.MatchedNothing)
	return id, err
}

func insertPartRun(ctx context.Context, queries *sqlc.Queries, part model.Run) (uuid.UUID, error) {
	id := part.ID // set where the intake pinned the part's tree under it (B141)
	if id == uuid.Nil {
		var err error
		if id, err = uuid.NewV7(); err != nil { // ascending within the process: the declared order
			return uuid.Nil, fmt.Errorf("make a run id: %w", err)
		}
	}
	parameters := sqlc.InsertPartRunParams{
		ID: id, ProjectID: part.ProjectID, Recipe: part.Recipe.Name, Command: part.Recipe.Command,
		TimeoutSeconds: int32(part.Recipe.Timeout / time.Second), //nolint:gosec // G115: model.Part bounds the timeout to a day
		Kind:           string(part.Recipe.Kind), Image: part.Image, CommitHash: &part.Commit, TreeHash: &part.Tree,
		RequestedBy: part.RequestedBy, Fresh: part.Fresh, FirstInProject: part.First, LastOfAll: part.Last, ParentRun: part.ParentRun, Part: &part.Part,
		PartFiles: partFilesColumn(part.Files),
	}
	parameters.ShardIndex, parameters.ShardTotal = shardColumns(part.Shard)
	if totals := part.TreeTotals; totals != nil {
		parameters.TreeFiles, parameters.TreeBytes, parameters.TreeSubmodules = &totals.Files, &totals.Bytes, &totals.Submodules
	}
	return id, queries.InsertPartRun(ctx, parameters)
}

// partFilesColumn is a part's files as its column stores them, nil for none.
func partFilesColumn(files model.PartFiles) []byte {
	if files.None() {
		return nil
	}
	encoded, err := json.Marshal(files)
	if err != nil {
		panic("repository: encode a part's files: " + err.Error()) // strings and booleans only
	}
	return encoded
}

// partFilesOf reads a part's files, none for a null column; only partFilesColumn writes it.
func partFilesOf(column []byte) model.PartFiles {
	files := model.PartFiles{}
	if column != nil && json.Unmarshal(column, &files) != nil {
		return model.PartFiles{}
	}
	return files
}

// InsertClosing queues the closing part of the running split run (design B140) under the split
// run's lock, so a cancel is waited for and none is queued after it; a split run that has it
// already, or runs no more, is left as it is. The same transaction gives its run the other
// parts' files, so their contents live as long as it names them; files over a bound queue
// nothing and are a model.PartInputsError.
func (r *RunRepository) InsertClosing(ctx context.Context, closing model.Run) error {
	parent := *closing.ParentRun
	change := Change{Operation: "queueClosingPart", Parameters: map[string]string{"id": parent.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		state, err := queries.LockQueuedRun(ctx, parent)
		if err != nil || state != string(model.RunStateRunning) {
			return cmp.Or(err, errNoChange)
		}
		return queueClosing(ctx, queries, closing)
	})
	if err != nil {
		return fmt.Errorf("queue the closing part of run %s: %w", parent, mapError(err))
	}
	return nil
}

// UnderSplitLock runs work in one transaction that holds the split run's lock, the one its
// closing part and its followers are inserted under (B140, B168): none is inserted while work
// runs, and none after it where work ends the split run. work gets the split run's parts as they
// are there, by id, the one order their rows are locked in (B142); its writes join the
// transaction.
func (r *RunRepository) UnderSplitLock(ctx context.Context, parent uuid.UUID, work func(ctx context.Context, parts []model.Run) error) error {
	change := Change{Operation: "endSplitRun", Parameters: map[string]string{"id": parent.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		if _, err := queries.LockQueuedRun(ctx, parent); err != nil {
			return err
		}
		parts, err := splitParts(ctx, queries, parent)
		if err != nil {
			return err
		}
		slices.SortFunc(parts, func(first, second model.Run) int { return bytes.Compare(first.ID[:], second.ID[:]) })
		return work(ctx, parts)
	})
	if err != nil {
		return fmt.Errorf("end split run %s: %w", parent, mapError(err))
	}
	return nil
}

// InsertFollowers queues the runs of due followers of the running split run (design B168) under
// the split run's lock, in one transaction, and answers those it inserted: none of a part that
// has a run already, and none once the split run runs no more. Each run is given the files of the
// parts its follower needs, from the runs model.FollowerInputs takes them from; files it refuses
// queue nothing and are a model.PartInputsError.
func (r *RunRepository) InsertFollowers(ctx context.Context, parent uuid.UUID, followers []model.Insertion) ([]model.Run, error) {
	var inserted []model.Run
	change := Change{Operation: "queueFollowers", Parameters: map[string]string{"id": parent.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		inserted = nil // of a try that was undone
		state, err := queries.LockQueuedRun(ctx, parent)
		if err != nil || state != string(model.RunStateRunning) {
			return cmp.Or(err, errNoChange)
		}
		inserted, err = queueFollowers(ctx, queries, parent, followers)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("queue the followers of run %s: %w", parent, mapError(err))
	}
	return inserted, nil
}

// queueFollowers inserts the runs of the followers that have none, each follower with the files of
// the parts it needs, and answers them; errNoChange when every one has its runs. What all of them
// need is read once: the split run's lock is held.
func queueFollowers(ctx context.Context, queries *sqlc.Queries, parent uuid.UUID, followers []model.Insertion) ([]model.Run, error) {
	parts, err := splitParts(ctx, queries, parent)
	if err != nil {
		return nil, err
	}
	followers = slices.DeleteFunc(slices.Clone(followers), func(follower model.Insertion) bool {
		return len(follower.Runs) == 0 || slices.ContainsFunc(parts, func(part model.Run) bool { return part.Part == follower.Runs[0].Part })
	})
	if len(followers) == 0 {
		return nil, errNoChange
	}
	var names []string
	for _, follower := range followers {
		for _, needed := range follower.Needs {
			names = append(names, needed.Part)
		}
	}
	slices.Sort(names)
	names = slices.Compact(names)
	files, err := partBlobs(ctx, queries, parent, names)
	if err != nil {
		return nil, err
	}
	recorded, err := recordedFiles(ctx, queries, parts, names)
	if err != nil {
		return nil, err
	}
	var inserted []model.Run
	for _, follower := range followers {
		if err := queueFollower(ctx, queries, follower, recorded, files); err != nil {
			return nil, err
		}
		inserted = append(inserted, follower.Runs...)
	}
	return inserted, nil
}

// queueFollower inserts the runs of one follower with the files of the parts it needs: recorded and
// files are those of the parts any follower needs.
func queueFollower(ctx context.Context, queries *sqlc.Queries, follower model.Insertion, recorded []model.Run, files map[uuid.UUID][]model.RunBlob) error {
	inputs, held, err := model.FollowerInputs(follower.Runs[0].Part, follower.Needs, recorded, files)
	if err != nil {
		return err
	}
	for _, run := range follower.Runs {
		run.Files.Inputs = inputs
		id, err := insertRunOfPart(ctx, queries, run)
		if err != nil {
			return err
		}
		if err := putPartInputs(ctx, queries, id, held, true); err != nil {
			return err
		}
	}
	return nil
}

// recordedFiles are parts with what each of the giving ones that was answered from the record
// must hold: its source's files (B140, B168). A source that is gone records none. The sources are
// read at once.
func recordedFiles(ctx context.Context, queries *sqlc.Queries, parts []model.Run, giving []string) ([]model.Run, error) {
	recorded := slices.Clone(parts)
	answered := func(part model.Run) bool { return part.AnsweredFrom != nil && slices.Contains(giving, part.Part) }
	var sources []uuid.UUID
	for _, part := range recorded {
		if answered(part) {
			sources = append(sources, *part.AnsweredFrom)
		}
	}
	if len(sources) == 0 {
		return recorded, nil
	}
	rows, err := queries.ListRunsByID(ctx, sources) // at most model.MaximumPartRuns
	if err != nil {
		return nil, err
	}
	manifests := make(map[uuid.UUID]string, len(rows))
	for _, row := range rows {
		manifests[row.Run.ID] = toRun(row.Run, row.Project, nil).FilesManifest
	}
	for index, part := range recorded {
		if answered(part) {
			recorded[index].FilesManifest = manifests[*part.AnsweredFrom]
		}
	}
	return recorded, nil
}

// GivenWhole says, as a model.PartInputsError, why a follower's or the closing part's run of the
// split run was not given all the files it is owed (B140, B168), nil when every one was. Each
// source and file is read once, whatever the number of followers.
func (r *RunRepository) GivenWhole(ctx context.Context, parent model.Run) error {
	queries := sqlc.New(r.transactions.database(ctx))
	parts, err := splitParts(ctx, queries, parent.ID)
	if err != nil {
		return fmt.Errorf("list the parts of run %s: %w", parent.ID, mapError(err))
	}
	followers, closing, giving := givenRuns(parent, parts)
	if len(giving) == 0 {
		return nil
	}
	recorded, err := recordedFiles(ctx, queries, parts, giving)
	if err != nil {
		return fmt.Errorf("read the sources of run %s: %w", parent.ID, mapError(err))
	}
	files, err := partBlobs(ctx, queries, parent.ID, giving)
	if err != nil {
		return fmt.Errorf("list the files of run %s: %w", parent.ID, mapError(err))
	}
	for _, follower := range followers {
		if err := follower.run.GivenWhole(follower.needs, recorded, files); err != nil {
			return err
		}
	}
	if closing == nil {
		return nil
	}
	return closing.ClosingGivenWhole(recorded, files)
}

// givenRun is a follower's run and the parts it needs.
type givenRun struct {
	run   model.Run
	needs []string
}

// givenRuns are the runs of a split run's parts that are given files, the closing part's apart,
// and the names of the parts whose files that takes.
func givenRuns(parent model.Run, parts []model.Run) (followers []givenRun, closing *model.Run, giving []string) {
	needs := map[string][]string{}
	for _, part := range parent.Recipe.Parts {
		needs[part.Name] = part.Needs
	}
	declared, closes := parent.ClosingPart()
	for _, run := range parts {
		switch {
		case closes && run.Part == declared.Name:
			closing = &run
		case len(needs[run.Part]) > 0:
			followers = append(followers, givenRun{run: run, needs: needs[run.Part]})
			giving = append(giving, needs[run.Part]...)
		}
	}
	if closing != nil {
		for _, run := range parts {
			if !run.Files.Prepares && run.Part != closing.Part {
				giving = append(giving, run.Part)
			}
		}
	}
	slices.Sort(giving)
	return followers, closing, slices.Compact(giving)
}

// splitParts are the runs of a split run's parts, in id order, as a transaction reads them.
func splitParts(ctx context.Context, queries *sqlc.Queries, parent uuid.UUID) ([]model.Run, error) {
	rows, err := queries.ListPartRuns(ctx, parent)
	if err != nil {
		return nil, err
	}
	parts := make([]model.Run, 0, len(rows))
	for _, row := range rows {
		parts = append(parts, *toRun(row.Run, row.Project, nil))
	}
	return parts, nil
}

// queueClosing inserts the closing part's run with the other parts' files, unless it is there.
// Those of a preparing part are its followers' alone (B168).
func queueClosing(ctx context.Context, queries *sqlc.Queries, closing model.Run) error {
	parent := *closing.ParentRun
	parts, err := splitParts(ctx, queries, parent)
	if err != nil {
		return err
	}
	var giving []string
	for _, part := range parts {
		if part.Part == closing.Part {
			return errNoChange
		}
		if !part.Files.Prepares {
			giving = append(giving, part.Part)
		}
	}
	files, err := partBlobs(ctx, queries, parent, giving)
	if err != nil {
		return err
	}
	recorded, err := recordedFiles(ctx, queries, parts, giving)
	if err != nil {
		return err
	}
	inputs, held, err := model.ClosingInputs(recorded, files)
	if err != nil {
		return err
	}
	closing.Files.Inputs = inputs
	id, err := insertPartRun(ctx, queries, closing)
	if err != nil {
		return err
	}
	return putPartInputs(ctx, queries, id, held, false)
}

// putPartInputs names the files a part's run is given as its own.
func putPartInputs(ctx context.Context, queries *sqlc.Queries, run uuid.UUID, held []model.RunBlob, transient bool) error {
	columns := sqlc.PutPartInputsParams{RunID: run, Transient: transient}
	for _, blob := range held {
		columns.Names, columns.Hashes = append(columns.Names, blob.Name), append(columns.Hashes, blob.SHA256)
		columns.Sizes, columns.Executables = append(columns.Sizes, blob.Bytes), append(columns.Executables, blob.Executable)
	}
	return queries.PutPartInputs(ctx, columns)
}

// partBlobs are the files of the named parts of a split run, by part run; what only a build needed
// is not one of them.
func partBlobs(ctx context.Context, queries *sqlc.Queries, parent uuid.UUID, parts []string) (map[uuid.UUID][]model.RunBlob, error) {
	// one past the bound of each part says that its files, or a taker's together, are over it
	rows, err := queries.ListPartBlobs(ctx, sqlc.ListPartBlobsParams{Parent: parent, Parts: parts, Maximum: int32(max(len(parts), 1) * (model.MaximumClosingInputs + 1))}) //nolint:gosec // G115: model bounds the parts to 32
	if err != nil {
		return nil, err
	}
	files := map[uuid.UUID][]model.RunBlob{}
	for _, row := range rows {
		files[row.RunID] = append(files[row.RunID], model.RunBlob{Run: row.RunID, Name: row.Name, SHA256: row.Sha256, Bytes: row.Bytes, Executable: row.Executable})
	}
	return files, nil
}

// Parts reads a split run's parts in declared order with their assignments, which say whose log
// is whose (B163), none for any other run.
func (r *RunRepository) Parts(ctx context.Context, parent uuid.UUID) ([]model.Run, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	rows, err := queries.ListPartRuns(ctx, parent)
	if err != nil {
		return nil, fmt.Errorf("list the parts of run %s: %w", parent, mapError(err))
	}
	parts := make([]model.Run, 0, len(rows))
	for _, row := range rows {
		parts = append(parts, *withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName))
	}
	pointers := make([]*model.Run, len(parts))
	for index := range parts {
		pointers[index] = &parts[index]
	}
	if err := withAssignments(ctx, queries, pointers); err != nil {
		return nil, fmt.Errorf("list the parts of run %s: %w", parent, mapError(err))
	}
	return parts, nil
}

// SplitRunsBatch is the most split runs one call of WithParts reads.
const SplitRunsBatch = 100

// WithParts reads the runs of at most SplitRunsBatch ids and the parts of each, in declared
// order, in three reads whatever their number.
func (r *RunRepository) WithParts(ctx context.Context, ids []uuid.UUID) ([]model.Run, map[uuid.UUID][]model.Run, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	rows, err := queries.ListRunsByID(ctx, ids)
	if err != nil {
		return nil, nil, fmt.Errorf("list %d runs: %w", len(ids), mapError(err))
	}
	partRows, err := queries.ListPartRunsOf(ctx, ids)
	if err != nil {
		return nil, nil, fmt.Errorf("list the parts of %d runs: %w", len(ids), mapError(err))
	}
	runs := make([]model.Run, 0, len(rows))
	for _, row := range rows {
		runs = append(runs, *withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName))
	}
	read := make([]*model.Run, 0, len(partRows))
	for _, row := range partRows {
		read = append(read, withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName))
	}
	if err := withAssignments(ctx, queries, read); err != nil { // why a part left its first agent
		return nil, nil, fmt.Errorf("list the parts of %d runs: %w", len(ids), mapError(err))
	}
	parts := make(map[uuid.UUID][]model.Run, len(runs))
	for _, part := range read {
		parts[*part.ParentRun] = append(parts[*part.ParentRun], *part)
	}
	return runs, parts, nil
}

// MarkPartMerged records that an ended part is in its split run's log (design B138); a part
// marked already is left as it is.
func (r *RunRepository) MarkPartMerged(ctx context.Context, part uuid.UUID) error {
	change := Change{Operation: "mergePart", Parameters: map[string]string{"id": part.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		written, err := queries.MarkPartMerged(ctx, part)
		if err == nil && written == 0 {
			return errNoChange
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("mark part %s merged: %w", part, mapError(err))
	}
	return nil
}

// splitRunsPage is one page of SplitRunsDue.
const splitRunsPage = 1000

// SplitRunsDue answers every split run that is running, and every ended one with an open part,
// each with its state.
func (r *RunRepository) SplitRunsDue(ctx context.Context) ([]model.DueRun, error) {
	return r.SplitRunsDueEachPageWithin(ctx, nil)
}

// SplitRunsDueEachPageWithin is SplitRunsDue with each page within a bound of its own.
func (r *RunRepository) SplitRunsDueEachPageWithin(ctx context.Context, bound PageBound) ([]model.DueRun, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	var due []model.DueRun
	after := uuid.Nil
	for {
		reading, cancel := bound.of(ctx)
		page, err := queries.ListSplitRunsDue(reading, sqlc.ListSplitRunsDueParams{After: after, Maximum: splitRunsPage})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("list the split runs due: %w", mapError(err))
		}
		for _, row := range page {
			due = append(due, model.DueRun{ID: row.ID, State: model.RunState(row.State)})
		}
		if len(page) < splitRunsPage {
			return due, nil
		}
		after = page[len(page)-1].ID
	}
}

// partsColumn is a recipe's parts declaration as its column stores it, nil for none.
func partsColumn(recipe model.Recipe) []byte {
	if recipe.Parts == nil {
		return nil
	}
	return []byte(model.CanonicalParts(recipe.Parts))
}

// partsOf reads a stored parts declaration, nil for none. One that does not decode reads as an
// empty declaration, as unitsOf does.
func partsOf(column []byte) []model.Part {
	if column == nil {
		return nil
	}
	parts, err := model.ParseParts(column)
	if err != nil {
		return []model.Part{}
	}
	return parts
}

// shardColumns are a shard's columns, null for a run that is no shard.
func shardColumns(shard model.Shard) (index, total *int32) {
	if shard.Total == 0 {
		return nil, nil
	}
	return new(int32(shard.Index)), new(int32(shard.Total)) //nolint:gosec // G115: model bounds the shards to 32
}

// RunFiles are the names and hashes of a run's files.
func (r *RunRepository) RunFiles(ctx context.Context, run uuid.UUID) ([]model.RunBlob, error) {
	return runFiles(ctx, sqlc.New(r.transactions.database(ctx)), run)
}

// keepFilesManifest records what the run's files are as it ends (B140).
func keepFilesManifest(ctx context.Context, queries *sqlc.Queries, run uuid.UUID) error {
	files, err := runFiles(ctx, queries, run)
	if err != nil {
		return err
	}
	return queries.SetRunFilesManifest(ctx, sqlc.SetRunFilesManifestParams{ID: run, Manifest: model.FilesManifest(files)})
}

func runFiles(ctx context.Context, queries *sqlc.Queries, run uuid.UUID) ([]model.RunBlob, error) {
	rows, err := queries.ListRunBlobNames(ctx, sqlc.ListRunBlobNamesParams{RunID: run, Maximum: model.MaximumRunFiles + 1}) // one more says they are too many
	if err != nil {
		return nil, fmt.Errorf("list the files of run %s: %w", run, mapError(err))
	}
	files := make([]model.RunBlob, 0, len(rows))
	for _, row := range rows {
		files = append(files, model.RunBlob{Run: run, Name: row.Name, SHA256: row.Sha256, Bytes: row.Bytes, Executable: row.Executable})
	}
	return files, nil
}
