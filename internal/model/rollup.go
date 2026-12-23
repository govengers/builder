package model

import (
	"cmp"
	"slices"
	"time"

	"github.com/google/uuid"
)

// FixLoopLimit is how long a fix loop may stay open and still count as one (design B118): a loop
// open longer is abandoned, counted on the day it passed the limit, never as a fix loop.
const FixLoopLimit = 14 * 24 * time.Hour

// EveryProject is the scope of a rollup over every project.
var EveryProject = uuid.Nil

// RollupFact is what a day's rollup reads of one fact record (B41, B118).
type RollupFact struct {
	RunID        uuid.UUID
	FinishedAt   time.Time
	ProjectID    uuid.UUID
	Project      string
	Recipe       string
	Verdict      Verdict
	Replayed     bool
	SavedSeconds int64
	// VerdictMilliseconds is the run's time from its request to its verdict.
	VerdictMilliseconds int64
	// Stages are the milliseconds of each stage the run ended (B8), the time to verdict apart.
	Stages map[Stage]int64
	// Part is a part of a split run (B138): its stages count, the run and its verdict are the
	// split run's.
	Part bool
}

// LoopKey names the runs a fix loop follows: one recipe of one project.
type LoopKey struct {
	ProjectID uuid.UUID
	Recipe    string
}

// LoopState is the fix loop of a project's recipe at the end of a day: when the loop open then
// began, nil when none was.
type LoopState struct {
	LoopKey
	Project   string
	OpenSince *time.Time
}

// StageTotal is the time a scope's executed runs spent in one stage, and how many ended it.
type StageTotal struct {
	Milliseconds int64 `json:"milliseconds"`
	Runs         int   `json:"runs"`
}

// RunRollup is what one day's fact records of one scope add up to (B118). ProjectID is
// EveryProject (and Project "") for the rollup of every project.
type RunRollup struct {
	Day                   time.Time // the date of the server's TIME_ZONE, at midnight UTC (DateOf)
	ProjectID             uuid.UUID
	Project               string
	Runs                  int
	Green, Red, Errored   int
	Replayed              int
	SavedSeconds          int64
	TimeToVerdictMedianMs *int64
	TimeToVerdictP90Ms    *int64
	// Stages are of the executed runs only: a replayed run executed nothing (B74).
	Stages               map[Stage]StageTotal
	FixLoops             int
	FixLoopSeconds       int64
	FixLoopMedianSeconds *int64
	AbandonedLoops       int
}

// RollUpDay adds up the facts of the day from starts to ends (B118): facts are that day's, in
// order of their end per project and recipe; before is the loops' state at the end of the latest
// earlier day that changed it. It answers a rollup for every project and one per project that
// ran or abandoned a loop that day, and the loops' state of each project's recipe the day
// changed.
//
// A fix loop of a recipe of a project begins with its first red or errored run after a green one
// (or after no run at all) and ends with its next green run, replayed runs included: an errored
// run is a failure like a red one. A loop whose green run ends before FixLoopLimit has passed since
// its beginning is a fix loop of the day of its green run, its length the time between the two
// runs' ends; one still open at the instant FixLoopLimit has passed (a green exactly then
// included) is abandoned on the day of that instant, whether or when it ends: the two exclude each
// other. A day is counted up to now: an abandonment later today is not one yet.
func RollUpDay(starts, ends, now time.Time, facts []RollupFact, before []LoopState) ([]RunRollup, []LoopState) {
	// today is open: a loop abandoned later today is not abandoned yet
	if now.Before(ends) {
		ends = now
	}
	states := map[LoopKey]LoopState{}
	for _, state := range before {
		states[state.LoopKey] = state
	}
	byKey := groupFacts(facts)
	scopes := map[uuid.UUID]*scope{EveryProject: newScope("")}
	after := make([]LoopState, 0, len(byKey))
	for _, key := range dayKeys(byKey, states, starts, ends) {
		state := states[key]
		runs := byKey[key]
		if len(runs) > 0 {
			state.Project = runs[len(runs)-1].Project
		}
		own := scopes[key.ProjectID]
		if own == nil {
			own = newScope(state.Project)
			scopes[key.ProjectID] = own
		}
		whole := slices.DeleteFunc(slices.Clone(runs), func(run RollupFact) bool { return run.Part })
		open, loops, abandoned := followLoop(state.OpenSince, whole, starts, ends)
		for _, counted := range []*scope{scopes[EveryProject], own} {
			counted.count(runs, loops, abandoned)
		}
		after = append(after, LoopState{LoopKey: key, Project: state.Project, OpenSince: open})
	}
	rollups := make([]RunRollup, 0, len(scopes))
	for projectID, scope := range scopes {
		rollups = append(rollups, scope.rollup(starts, projectID))
	}
	slices.SortFunc(rollups, func(a, b RunRollup) int { return compareUUIDs(a.ProjectID, b.ProjectID) })
	return rollups, after
}

// dayKeys are the project's recipes a day changes, in order: those that ran that day, and those
// whose open loop passes FixLoopLimit that day.
func dayKeys(byKey map[LoopKey][]RollupFact, states map[LoopKey]LoopState, starts, ends time.Time) []LoopKey {
	keys := make([]LoopKey, 0, len(byKey))
	for key := range byKey {
		keys = append(keys, key)
	}
	for key, state := range states {
		if _, ran := byKey[key]; !ran && crosses(state.OpenSince, starts, ends) {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, compareKeys)
	return keys
}

// followLoop follows a recipe's loop through its runs of a day that runs from starts to ends,
// beginning open since openSince (nil when none was open): it answers the loop open at the day's
// end, the lengths of the fix loops that ended that day and whether a loop passed FixLoopLimit
// that day (1) or not (0).
func followLoop(openSince *time.Time, runs []RollupFact, starts, ends time.Time) (*time.Time, []time.Duration, int) {
	var loops []time.Duration
	abandoned := 0
	open := openSince
	// a loop open at the day's start passes the limit within the day, unless a green ends it first
	if crosses(open, starts, ends) {
		limit := open.Add(FixLoopLimit)
		closedFirst := slices.ContainsFunc(runs, func(run RollupFact) bool {
			return run.Verdict == VerdictGreen && run.FinishedAt.Before(limit)
		})
		if !closedFirst {
			abandoned = 1
		}
	}
	for _, run := range runs {
		switch {
		case run.Verdict != VerdictGreen && open == nil:
			began := run.FinishedAt
			open = &began
		case run.Verdict == VerdictGreen && open != nil:
			if length := run.FinishedAt.Sub(*open); length < FixLoopLimit {
				loops = append(loops, length)
			}
			open = nil
		}
	}
	return open, loops, abandoned
}

// crosses says whether a loop open since openSince passes FixLoopLimit within [starts, ends).
func crosses(openSince *time.Time, starts, ends time.Time) bool {
	if openSince == nil {
		return false
	}
	limit := openSince.Add(FixLoopLimit)
	return !limit.Before(starts) && limit.Before(ends)
}

func groupFacts(facts []RollupFact) map[LoopKey][]RollupFact {
	grouped := map[LoopKey][]RollupFact{}
	for _, fact := range facts {
		key := LoopKey{ProjectID: fact.ProjectID, Recipe: fact.Recipe}
		grouped[key] = append(grouped[key], fact)
	}
	for _, runs := range grouped {
		slices.SortFunc(runs, func(a, b RollupFact) int {
			return cmp.Or(a.FinishedAt.Compare(b.FinishedAt), compareUUIDs(a.RunID, b.RunID))
		})
	}
	return grouped
}

// scope adds up the runs and loops of one scope of a day.
type scope struct {
	project                   string
	runs, green, red, errored int
	replayed                  int
	saved                     int64
	toVerdict                 []time.Duration
	stages                    map[Stage]StageTotal
	loops                     []time.Duration
	abandoned                 int
}

func newScope(project string) *scope { return &scope{project: project, stages: map[Stage]StageTotal{}} }

func (s *scope) add(run RollupFact) {
	if run.Part {
		s.addAnswer(run) // its verdict is in its split run's; what it saved is its own
		s.addStages(run)
		return
	}
	s.runs++
	switch run.Verdict {
	case VerdictGreen:
		s.green++
	case VerdictRed:
		s.red++
	case VerdictErrored:
		s.errored++
	}
	s.toVerdict = append(s.toVerdict, time.Duration(run.VerdictMilliseconds)*time.Millisecond)
	s.addAnswer(run)
	s.addStages(run)
}

// addAnswer counts a run answered from the record and the time that saved (B74).
func (s *scope) addAnswer(run RollupFact) {
	if run.Replayed {
		s.replayed++
		s.saved += run.SavedSeconds
	}
}

// addStages adds what an executed run spent in its stages; a replayed one executed nothing.
func (s *scope) addStages(run RollupFact) {
	if run.Replayed {
		return
	}
	for stage, milliseconds := range run.Stages {
		total := s.stages[stage]
		s.stages[stage] = StageTotal{Milliseconds: total.Milliseconds + milliseconds, Runs: total.Runs + 1}
	}
}

// count adds a recipe's runs of the day, the fix loops that ended and the loops abandoned.
func (s *scope) count(runs []RollupFact, loops []time.Duration, abandoned int) {
	for _, run := range runs {
		s.add(run)
	}
	s.loops = append(s.loops, loops...)
	s.abandoned += abandoned
}

func (s *scope) rollup(starts time.Time, projectID uuid.UUID) RunRollup {
	var loopSeconds int64
	for _, length := range s.loops {
		loopSeconds += int64(length / time.Second)
	}
	return RunRollup{
		Day: DateOf(starts, starts.Location()), ProjectID: projectID, Project: s.project, Runs: s.runs, Green: s.green, Red: s.red, Errored: s.errored,
		Replayed: s.replayed, SavedSeconds: s.saved, TimeToVerdictMedianMs: in(Percentile(s.toVerdict, 0.5), time.Millisecond),
		TimeToVerdictP90Ms: in(Percentile(s.toVerdict, 0.9), time.Millisecond), Stages: s.stages, FixLoops: len(s.loops),
		FixLoopSeconds: loopSeconds, FixLoopMedianSeconds: in(Percentile(s.loops, 0.5), time.Second), AbandonedLoops: s.abandoned,
	}
}

// in is duration counted in unit, nil for none. The percentiles are Live's (Percentile, by the
// nearest rank), so today's figures and today's rollup agree.
func in(duration *time.Duration, unit time.Duration) *int64 {
	if duration == nil {
		return nil
	}
	return new(int64(*duration / unit))
}

func compareKeys(a, b LoopKey) int {
	return cmp.Or(compareUUIDs(a.ProjectID, b.ProjectID), cmp.Compare(a.Recipe, b.Recipe))
}

func compareUUIDs(a, b uuid.UUID) int {
	return cmp.Compare(a.String(), b.String())
}

// Insights is a scope's rollups of the days of an Insights read (B118), every day from the first
// to today (a day without runs empty), and every week of them, Monday first.
type Insights struct {
	TimeZone string
	Days     []RunRollup
	Weeks    []RunRollup
}

// InsightsOf lays out rollups, a scope's days from first to today in the read's time zone, as
// Insights: one per day, and one per seven days from first, which adds up the counts and sums of
// its days and carries no percentile (a median of medians is none).
func InsightsOf(first, today time.Time, timeZone string, rollups []RunRollup) *Insights {
	byDay := map[string]RunRollup{}
	for _, rollup := range rollups {
		byDay[rollup.Day.Format(time.DateOnly)] = rollup
	}
	insights := &Insights{TimeZone: timeZone}
	var week *RunRollup
	for index, day := 0, first; !day.After(today); index, day = index+1, day.AddDate(0, 0, 1) {
		rollup, ran := byDay[day.Format(time.DateOnly)]
		if !ran {
			rollup = RunRollup{Day: day, Stages: map[Stage]StageTotal{}}
		}
		insights.Days = append(insights.Days, rollup)
		if index%7 == 0 {
			insights.Weeks = append(insights.Weeks, RunRollup{Day: day, Stages: map[Stage]StageTotal{}})
			week = &insights.Weeks[len(insights.Weeks)-1]
		}
		week.addDay(rollup)
	}
	return insights
}

// addDay adds a day's counts and sums to a week.
func (r *RunRollup) addDay(day RunRollup) {
	r.Runs += day.Runs
	r.Green += day.Green
	r.Red += day.Red
	r.Errored += day.Errored
	r.Replayed += day.Replayed
	r.SavedSeconds += day.SavedSeconds
	for stage, total := range day.Stages {
		sum := r.Stages[stage]
		r.Stages[stage] = StageTotal{Milliseconds: sum.Milliseconds + total.Milliseconds, Runs: sum.Runs + total.Runs}
	}
	r.FixLoops += day.FixLoops
	r.FixLoopSeconds += day.FixLoopSeconds
	r.AbandonedLoops += day.AbandonedLoops
}
