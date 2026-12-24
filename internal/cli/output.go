package cli

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/snapshot"
	"github.com/govengers/builder/pkg/api"
)

// reporter writes what a verb has to say: for a person (the log on standard output, progress
// and summary on standard error) or as JSON events, one object per line on standard output.
type reporter interface {
	snapshotTaken(taken snapshot.Snapshot, duration time.Duration)
	requested(requested RequestedRun)
	pushed(requested RequestedRun, commit string, duration time.Duration)
	// pushingRef is a --ref run that ended because the server lacks its commit, which is pushed
	// to another run now.
	pushingRef(lacking Run)
	// refNotPushed is a commit of --ref the server lacks that cannot be pushed; the run's verdict
	// stands. It goes to standard error in both forms.
	refNotPushed(ref string, failure error)
	noLine(failure error)
	// maintenance is a push the server's object collection refused, tried again at until.
	maintenance(until time.Time)
	// requestFailing is the request of a run that failed and is sent again, for up to patience;
	// serverAnswers follows once an answer came.
	requestFailing(failure error, patience time.Duration)
	// pushFailing is a push that no server answers, tried again for up to patience.
	pushFailing(failure error, patience time.Duration)
	// following is a connection to the log stream of run that opened: at offset, the attempt-th
	// connection of this follow.
	following(runID string, offset int64, attempt int)
	// serverLost is a follow whose server gives no answer, tried again for patience; serverBack the
	// connection that opened after it. Each is one line on standard error, in both forms.
	serverLost(runID string, cause error, patience time.Duration)
	serverBack(runID string, offset int64, attempt int)
	// serverAnswers is the end of a loss before the follow: a read of `builder log` succeeded.
	serverAnswers()
	// searching is a request of a run that goes on although the CLI was to end, for why, for at
	// most recovery: the server may have made the run, which the CLI then cancels, or only names.
	searching(why string, cancels bool, recovery time.Duration)
	// awaiting is a run with --ref that waits for its commit, which the server fetches from the
	// project's origin (B113).
	awaiting(run Run)
	// log is the writer the log of run goes to; its Close flushes what it holds.
	log(runID string) io.WriteCloser
	ended(outcome runOutcome)
	// firstFailure is a followed units run's first red unit, told once while its log is followed
	// (B124); ended does not say it again.
	firstFailure(runID string, failure api.FirstFailure)
	// unitEnded is the end of a followed unit's or build's log (end.Kind): how it stands.
	unitEnded(runID, unit string, end follow.End, exit ExitCode)
	// partsUnread is a split run whose parts could not be read for its table; it goes to standard
	// error in both forms.
	partsUnread(runID string, failure error)
	// runUnread is an ended run that could not be read, so its times and summary are missing; it
	// goes to standard error in both forms.
	runUnread(runID string, failure error)
	detached(runID string)
	cancelled(run Run)
	listed(run Run)
	version(version string)
	failed(err error)
}

// runOutcome is how a followed run ended, with the durations the CLI measured or read.
type runOutcome struct {
	Run Run
	// Parts are an ended split run's parts, none of any other run.
	Parts     []Run
	Exit      ExitCode
	Durations durations
}

// durations are the stages of a run (B8). A stage that did not happen or is unknown is nil.
type durations struct {
	Snapshot *time.Duration
	Push     *time.Duration
	Queue    *time.Duration
	Run      *time.Duration
	Total    time.Duration
}

func reattachCommand(runID string) string {
	return "builder log " + runID
}

// humanReporter writes for a person.
type humanReporter struct {
	stdout io.Writer
	stderr io.Writer
	// mutex orders the lines: what a waiting run waits for is said beside the following, and so is
	// the first failure.
	mutex sync.Mutex
	// toldFailure says the first failure was said while the log was followed.
	toldFailure bool
}

func (h *humanReporter) snapshotTaken(taken snapshot.Snapshot, duration time.Duration) {
	h.line("snapshot %s (tree %s) in %s", short(taken.Commit), short(taken.Tree), roundDuration(duration))
}

func (h *humanReporter) requested(requested RequestedRun) {
	h.line("run %s requested: %s %s", requested.Run.ID, requested.Run.Project, requested.Run.Recipe)
}

func (h *humanReporter) pushed(requested RequestedRun, commit string, duration time.Duration) {
	h.line("pushed %s as %s in %s", short(commit), requested.RefName, roundDuration(duration))
}

func (h *humanReporter) pushingRef(lacking Run) {
	h.line("run %s: %s; %s is judged as a snapshot: its tree is pushed from this repository", lacking.ID, lacking.Summary, short(lacking.Commit))
}

func (h *humanReporter) noLine(failure error) {
	h.line("this run replaces no earlier one: %s", failure)
}

func (h *humanReporter) refNotPushed(ref string, failure error) {
	h.line("--ref %s cannot be pushed instead: %v", ref, failure)
}

func (h *humanReporter) maintenance(until time.Time) {
	h.line("the project's repository is under maintenance until %s at the latest; pushing again then", until.Local().Format(time.RFC3339))
}

func (h *humanReporter) requestFailing(failure error, patience time.Duration) {
	h.line("the request of the run failed, trying again for up to %s: %v", patience, failure)
}

func (h *humanReporter) pushFailing(failure error, patience time.Duration) {
	h.line("the push failed, trying again for up to %s: %v", patience, failure)
}

func (h *humanReporter) searching(why string, cancels bool, recovery time.Duration) {
	then := "name it"
	if cancels {
		then = "cancel it"
	}
	h.line("%s; the server may have made the run, asking up to %s to %s; Ctrl-C again to stop", why, recovery, then)
}

func (h *humanReporter) following(runID string, offset int64, attempt int) {
	if attempt == 1 {
		h.line("following run %s", runID)
		return
	}
	h.line("following run %s again from byte %d (attempt %d)", runID, offset, attempt)
}

func (h *humanReporter) awaiting(run Run) {
	why := ""
	if run.WaitingFailure != "" {
		why = "; the origin could not be fetched: " + run.WaitingFailure
	}
	h.line("run %s waits since %s for commit %s, which the server fetches from the project's origin%s",
		run.ID, run.CreatedAt.Local().Format(time.RFC3339), short(run.Commit), why)
}

func (h *humanReporter) log(string) io.WriteCloser {
	return nopCloser{Writer: h.stdout}
}

func (h *humanReporter) ended(outcome runOutcome) {
	h.line("%s", humanSummary(outcome))
	if moved := outcome.Run.Moved; moved != nil {
		h.line("moved from agent %s, which could not prepare its sandbox: %s", moved.AgentName, moved.Reason)
	}
	if failure := outcome.Run.FirstFailure; failure != nil && !h.toldFailure {
		h.line("%s", firstFailureLine(outcome.Run.ID, *failure))
	}
	if line := loadLine(outcome.Run); line != "" {
		h.line("%s", line)
	}
	for _, line := range stageTable(outcome.Run.StageDurations) {
		h.line("%s", line)
	}
	for _, line := range partTable(outcome.Run.Declared, outcome.Parts) {
		h.line("%s", line)
	}
}

func (h *humanReporter) firstFailure(runID string, failure api.FirstFailure) {
	h.toldFailure = true
	h.line("%s", firstFailureLine(runID, failure))
}

func (h *humanReporter) unitEnded(runID, unit string, end follow.End, _ ExitCode) {
	what := "unit " + unit
	if end.Kind == buildKind {
		what = "build"
	}
	verdict := verdictWord(Run{Verdict: Verdict(end.Verdict), TimedOut: end.TimedOut})
	h.line("%s of run %s: %s", what, runID, cmp.Or(verdict, end.State))
}

func (h *humanReporter) runUnread(runID string, failure error) {
	h.line("run %s could not be read, its times and summary are missing: %v", runID, failure)
}

func (h *humanReporter) partsUnread(runID string, failure error) {
	h.line("the parts of run %s could not be read: %v", runID, failure)
}

func (h *humanReporter) detached(runID string) {
	h.line("stopped following run %s; it goes on. Follow it again with: %s", runID, reattachCommand(runID))
}

func (h *humanReporter) cancelled(run Run) {
	if run.Summary != "" {
		h.line("run %s %s: %s", run.ID, run.State, run.Summary)
		return
	}
	h.line("run %s %s", run.ID, run.State)
}

func (h *humanReporter) listed(run Run) {
	verdict := verdictWord(run)
	if verdict == "" {
		verdict = "-"
	}
	agent := ""
	if run.Agent != "" {
		agent = "  " + oneLine(run.Agent)
	}
	switch run.WaitingFor {
	case string(model.WaitingForPush):
		agent += "  for its push"
	case string(model.WaitingForCommit):
		agent += "  for commit " + short(run.Commit)
	}
	_, _ = fmt.Fprintf(h.stdout, "%s  %-9s  %-9s  %s  %s  %s%s\n", run.ID, run.State, verdict, run.Project, run.Recipe, run.CreatedAt.Format(time.RFC3339), agent) // a failed write is recorded by CLI.Run, which then exits 4
}

// oneLine is text as it prints on one line without steering the terminal: a name that holds a
// control or another character that does not print is quoted with its escapes.
func oneLine(text string) string {
	if strings.IndexFunc(text, func(r rune) bool { return !unicode.IsGraphic(r) }) < 0 {
		return text
	}
	return strconv.QuoteToGraphic(text)
}

func (h *humanReporter) version(version string) {
	_, _ = fmt.Fprintf(h.stdout, "builder %s\n", version) // a failed write is recorded by CLI.Run, which then exits 4
}

func (h *humanReporter) failed(err error) {
	h.line("builder: %v", err)
}

func (h *humanReporter) line(format string, arguments ...any) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	_, _ = fmt.Fprintf(h.stderr, format+"\n", arguments...) // a failed write is recorded by CLI.Run, which then exits 4
}

// verdictWord is a run's verdict as a person reads it: "timed out" for a red by timeout
// (B132), empty without a verdict.
func verdictWord(run Run) string {
	if run.TimedOut {
		return "timed out"
	}
	return string(run.Verdict)
}

// humanSummary is the one line after a followed run: verdict, exit code, durations, summary.
func humanSummary(outcome runOutcome) string {
	run := outcome.Run
	parts := []string{string(run.State)}
	if word := verdictWord(run); word != "" {
		parts[0] = word
	}
	if run.ExitCode != nil {
		parts = append(parts, fmt.Sprintf("exit %d", *run.ExitCode))
	}
	parts = append(parts, "run "+run.ID)
	stages := []struct {
		name     string
		duration *time.Duration
	}{
		{"snapshot", outcome.Durations.Snapshot},
		{"push", outcome.Durations.Push},
		{"queue", outcome.Durations.Queue},
		{"run", outcome.Durations.Run},
		{"total", &outcome.Durations.Total},
	}
	for _, stage := range stages {
		if stage.duration != nil {
			parts = append(parts, stage.name+" "+roundDuration(*stage.duration).String())
		}
	}
	if run.SavedSeconds != nil {
		parts = append(parts, "saved "+(time.Duration(*run.SavedSeconds)*time.Second).String())
	}
	line := strings.Join(parts, "  ")
	if run.Summary != "" {
		line += "  " + run.Summary
	}
	return line
}

// stageTable is the server's stage times of a run (design B8), one aligned line per stage, under a
// heading; none without stages.
func stageTable(stages []StageDuration) []string {
	if len(stages) == 0 {
		return nil
	}
	width := len("stage")
	for _, stage := range stages {
		width = max(width, len(stage.Stage))
	}
	lines := []string{fmt.Sprintf("  %-*s  %10s", width, "stage", "time")}
	for _, stage := range stages {
		lines = append(lines, fmt.Sprintf("  %-*s  %10s", width, stage.Stage, roundDuration(time.Duration(stage.Milliseconds)*time.Millisecond)))
	}
	return lines
}

func roundDuration(duration time.Duration) time.Duration {
	if duration < time.Second {
		return duration.Round(time.Millisecond)
	}
	return duration.Round(10 * time.Millisecond)
}

func short(objectID string) string {
	const shortLength = 12
	if len(objectID) > shortLength {
		return objectID[:shortLength]
	}
	return objectID
}

type nopCloser struct{ io.Writer }

func (nopCloser) Close() error { return nil }

// jsonReporter writes one JSON object per line, each with its kind in "event" (docs/cli.md).
// Whatever ends the CLI with exit 4 (an error, a detach, a run whose end gives no verdict) is
// also said in one line of text on standard error, so a caller that reads only the exit code
// and standard error learns why.
type jsonReporter struct {
	encoder  *json.Encoder
	failures *outputFailures
	stderr   *humanReporter
	mutex    sync.Mutex // orders the events, as humanReporter's does the lines
	// toldFailure says the first failure's event was emitted.
	toldFailure bool
}

func newJSONReporter(stdout, stderr io.Writer, failures *outputFailures) *jsonReporter {
	encoder := json.NewEncoder(stdout)
	encoder.SetEscapeHTML(false)
	return &jsonReporter{encoder: encoder, failures: failures, stderr: &humanReporter{stdout: io.Discard, stderr: stderr}}
}

func (j *jsonReporter) snapshotTaken(taken snapshot.Snapshot, duration time.Duration) {
	j.emit(map[string]any{"event": "snapshot", "commit": taken.Commit, "tree": taken.Tree, "durationMs": duration.Milliseconds()})
}

func (j *jsonReporter) requested(requested RequestedRun) {
	j.emit(map[string]any{"event": "requested", "run": requested.Run.ID, "project": requested.Run.Project, "recipe": requested.Run.Recipe, "state": requested.Run.State})
}

func (j *jsonReporter) pushed(requested RequestedRun, commit string, duration time.Duration) {
	j.emit(map[string]any{"event": "pushed", "run": requested.Run.ID, "ref": requested.RefName, "commit": commit, "durationMs": duration.Milliseconds()})
}

func (j *jsonReporter) requestFailing(failure error, patience time.Duration) {
	j.stderr.requestFailing(failure, patience)
}

func (j *jsonReporter) pushFailing(failure error, patience time.Duration) {
	j.stderr.pushFailing(failure, patience)
}

func (j *jsonReporter) searching(why string, cancels bool, recovery time.Duration) {
	j.stderr.searching(why, cancels, recovery)
}

func (j *jsonReporter) pushingRef(lacking Run) {
	j.emit(map[string]any{"event": "pushingRef", "run": lacking.ID, "commit": lacking.Commit, "summary": lacking.Summary})
}

func (j *jsonReporter) noLine(failure error) {
	j.stderr.noLine(failure)
}

func (j *jsonReporter) refNotPushed(ref string, failure error) {
	j.stderr.refNotPushed(ref, failure)
}

func (j *jsonReporter) maintenance(until time.Time) {
	j.emit(map[string]any{"event": "maintenance", "until": until.UTC().Format(time.RFC3339)})
}

func (j *jsonReporter) following(runID string, offset int64, attempt int) {
	j.emit(map[string]any{"event": "following", "run": runID, "offset": offset, "attempt": attempt})
}

func (j *jsonReporter) awaiting(run Run) {
	j.emit(map[string]any{
		"event": "waiting", "run": run.ID, "waitingFor": run.WaitingFor, "commit": run.Commit,
		"since": run.CreatedAt.UTC().Format(time.RFC3339), "failure": nullable(run.WaitingFailure),
	})
}

func (j *jsonReporter) log(runID string) io.WriteCloser {
	return &logLines{emit: func(text string) error {
		return j.encode(map[string]any{"event": "log", "run": runID, "text": text})
	}}
}

func (j *jsonReporter) ended(outcome runOutcome) {
	run := outcome.Run
	event := map[string]any{
		"event": "end", "run": run.ID, "state": run.State, "verdict": nullable(string(run.Verdict)),
		"exitCode": run.ExitCode, "timedOut": run.TimedOut, "summary": run.Summary, "exit": outcome.Exit,
		"durationsMs":  durationsInMilliseconds(outcome.Durations),
		"stages":       stagesOrEmpty(run.StageDurations),
		"load":         run.Load,
		"firstFailure": run.FirstFailure,
		"replayed":     run.Replayed, "sourceRun": nullable(run.SourceRun), "savedSeconds": run.SavedSeconds,
	}
	for _, part := range outcome.Parts {
		j.emit(partEvent(run.ID, part))
	}
	if run.FirstFailure != nil && !j.toldFailure { // the log ended before the run's change arrived
		j.firstFailure(run.ID, *run.FirstFailure)
	}
	j.emit(event) // the last event of a followed run
	if outcome.Exit == ExitFailure {
		j.stderr.ended(outcome)
	}
}

func (j *jsonReporter) firstFailure(runID string, failure api.FirstFailure) {
	j.toldFailure = true
	j.emit(map[string]any{"event": "firstFailure", "run": runID, "firstFailure": failure})
}

func (j *jsonReporter) unitEnded(runID, unit string, end follow.End, exit ExitCode) {
	event := map[string]any{"event": "unitEnd", "run": runID, "unit": unit, "state": end.State, "verdict": nullable(end.Verdict), "timedOut": end.TimedOut, "exit": exit}
	if end.Attempt > 0 {
		event["attempt"] = end.Attempt
	}
	if end.Generation != nil {
		event["generation"] = *end.Generation
	}
	if end.Kind == buildKind {
		event["event"] = "buildEnd"
		delete(event, "unit")
	}
	j.emit(event)
}

func (j *jsonReporter) runUnread(runID string, failure error) {
	j.stderr.runUnread(runID, failure)
}

func (j *jsonReporter) partsUnread(runID string, failure error) {
	j.stderr.partsUnread(runID, failure)
}

func (j *jsonReporter) detached(runID string) {
	j.emit(map[string]any{"event": "detached", "run": runID, "reattach": reattachCommand(runID)})
	j.stderr.detached(runID)
}

func (j *jsonReporter) cancelled(run Run) {
	j.emit(map[string]any{"event": "cancelled", "run": run.ID, "state": run.State, "summary": run.Summary})
}

func (j *jsonReporter) listed(run Run) {
	j.emit(struct {
		Event string `json:"event"`
		Run
	}{Event: "run", Run: run})
}

func (j *jsonReporter) version(version string) {
	j.emit(map[string]any{"event": "version", "version": version})
}

func (j *jsonReporter) failed(err error) {
	j.emit(map[string]any{"event": "error", "message": err.Error(), "exit": exitCodeOfError(err)})
	j.stderr.failed(err)
}

// emit writes one event. A failure, of the encoding or of the write, is recorded for CLI.Run,
// which then exits 4; the verb goes on, so the caller still learns as much as can be written.
func (j *jsonReporter) emit(event any) {
	_ = j.encode(event) // recorded by encode
}

func (j *jsonReporter) encode(event any) error {
	j.mutex.Lock()
	defer j.mutex.Unlock()
	err := j.encoder.Encode(event)
	if err != nil {
		j.failures.record(fmt.Errorf("encode an event: %w", err))
	}
	return err
}

func nullable(value string) any {
	if value == "" {
		return nil
	}
	return value
}

// stagesOrEmpty is the stage times of the end event, an empty list rather than null.
func stagesOrEmpty(stages []StageDuration) []StageDuration {
	if stages == nil {
		return []StageDuration{}
	}
	return stages
}

func durationsInMilliseconds(measured durations) map[string]any {
	milliseconds := func(duration *time.Duration) any {
		if duration == nil {
			return nil
		}
		return duration.Milliseconds()
	}
	return map[string]any{
		"snapshot": milliseconds(measured.Snapshot),
		"push":     milliseconds(measured.Push),
		"queue":    milliseconds(measured.Queue),
		"run":      milliseconds(measured.Run),
		"total":    measured.Total.Milliseconds(),
	}
}

// maximumLogLine bounds a log event: a longer line is split, so one huge line cannot hold the
// whole log back.
const maximumLogLine = 64 << 10

// logLines cuts a byte stream into lines, without their line break, and emits each; Close emits
// a last line that has no line break. A line over maximumLogLine is cut at a character boundary
// at most that long. The JSON encoder writes bytes that are not valid UTF-8 as U+FFFD.
type logLines struct {
	emit    func(text string) error
	pending []byte
}

func (l *logLines) Write(data []byte) (int, error) {
	l.pending = append(l.pending, data...)
	for {
		end, next, complete := nextLine(l.pending)
		if !complete {
			return len(data), nil
		}
		if err := l.emit(string(bytes.TrimSuffix(l.pending[:end], []byte("\r")))); err != nil {
			return 0, err
		}
		l.pending = l.pending[next:]
	}
}

// nextLine answers where the first line of pending ends and where the next one starts, or false
// while no line is complete.
func nextLine(pending []byte) (end, next int, complete bool) {
	lineBreak := bytes.IndexByte(pending, '\n')
	if lineBreak >= 0 && lineBreak <= maximumLogLine {
		return lineBreak, lineBreak + 1, true
	}
	if len(pending) <= maximumLogLine {
		return 0, 0, false
	}
	cut := maximumLogLine
	for back := 0; back < utf8.UTFMax && cut > 0 && !utf8.RuneStart(pending[cut]); back++ {
		cut--
	}
	if !utf8.RuneStart(pending[cut]) {
		cut = maximumLogLine // no character starts nearby: the bytes are not UTF-8 anyway
	}
	return cut, cut, true
}

func (l *logLines) Close() error {
	if len(l.pending) == 0 {
		return nil
	}
	err := l.emit(string(l.pending))
	l.pending = nil
	return err
}

func (h *humanReporter) serverLost(runID string, cause error, patience time.Duration) {
	h.line("lost the server while following run %s, trying again for up to %s: %v", runID, patience, cause)
}

func (h *humanReporter) serverBack(runID string, offset int64, _ int) {
	h.line("the server is back; following run %s again from byte %d", runID, offset)
}

func (h *humanReporter) serverAnswers() {
	h.line("the server is back")
}

func (j *jsonReporter) serverAnswers() {
	j.stderr.serverAnswers()
}

func (j *jsonReporter) serverLost(runID string, cause error, patience time.Duration) {
	j.stderr.serverLost(runID, cause, patience)
}

// serverBack is a following event as any connection's, and the line on standard error.
func (j *jsonReporter) serverBack(runID string, offset int64, attempt int) {
	j.following(runID, offset, attempt)
	j.stderr.serverBack(runID, offset, attempt)
}

// firstFailureLine names a units run's first red unit and how to read its log.
func firstFailureLine(runID string, failure api.FirstFailure) string {
	line := "first failure: " + failure.Unit
	if len(failure.Tests) > 0 {
		line += " (" + strings.Join(failure.Tests, ", ") + ")"
	}
	return line + "; its log: " + reattachCommand(runID) + " --unit " + failure.Unit
}

// buildKind is the kind the end frame of a build's log names.
const buildKind = "build"
