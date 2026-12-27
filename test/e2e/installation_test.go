//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// installation is two servers with standbys, each with a directory of its own, on one database,
// one real agent on the runtime test/fakeengine, and in front of the servers what a cluster's
// Service is: a proxy to whichever is ready.
type installation struct {
	leader, standby *builder
	front           *builder // the address a caller and the agent use; it has no process
	admin           *apiclient.Client
	database        string
	agent, callers  *tap      // the agent's sockets and the callers' log streams
	agentLink       *cutProxy // the agent's way to the servers: cut, the agent is gone
}

// startInstallation starts the installation with a project of the recipes. The runner is Linux
// only, so the agent's runtime is too.
func startInstallation(t *testing.T, recipes ...api.Recipe) *installation {
	t.Helper()
	return startInstallationOn(t, func(database string) (string, string) { return database, database }, recipes...)
}

// startInstallationOn starts it with each server reaching the database as reach answers for it.
func startInstallationOn(t *testing.T, reach func(database string) (leader, standby string), recipes ...api.Recipe) *installation {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("NOT TESTED HERE: the agent's sandboxes run the runner, which is Linux only")
	}
	database := maintained.Database(t) + replicating
	started := &installation{database: database, agent: agentTap(), callers: callerTap()}
	leader, standby := reach(database)
	started.leader = startWith(t, launch{database: leader, data: t.TempDir(), until: "startup.lead", environment: standbys})
	recordWrites(t, database)
	started.standby = startWith(t, launch{database: standby, data: t.TempDir(), until: "startup.listen", environment: standbys})
	require.Equal(t, http.StatusServiceUnavailable, started.standby.status(t, "/api/ready"), "a standby is not ready")
	ready := dialTheReady(started.leader, started.standby)
	front := newCutProxyTo(t, started.callers.over(ready))
	started.front = &builder{serverURL: "http://" + front.address, baseURL: "http://" + front.address + "/api/v1"}
	started.admin = started.front.client(t, adminKey)
	_, err := started.admin.CreateProject(t.Context(),
		api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: recipes}, nil)
	require.NoError(t, err)
	key, err := started.admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "agent-1", Role: api.RoleAgent}, nil)
	require.NoError(t, err)
	started.agentLink = newCutProxyTo(t, started.agent.over(ready))
	startAgent(t, "http://"+started.agentLink.address, key.Key)
	return started
}

// frontProbe bounds the front's question whether a server is ready.
const frontProbe = time.Second

// dialTheReady dials whichever server answers ready. The servers are asked side by side, so one
// that stands still holds up no connection.
func dialTheReady(servers ...*builder) func(ctx context.Context) (net.Conn, error) {
	client := &http.Client{Timeout: frontProbe, Transport: &http.Transport{DisableKeepAlives: true}}
	return func(ctx context.Context) (net.Conn, error) {
		answers := make(chan string, len(servers))
		for _, server := range servers {
			go func() {
				if readyWith(ctx, client, server) {
					answers <- strings.TrimPrefix(server.serverURL, "http://")
					return
				}
				answers <- ""
			}()
		}
		for range servers {
			if address := <-answers; address != "" {
				return (&net.Dialer{}).DialContext(ctx, "tcp", address)
			}
		}
		return nil, errors.New("no server is ready")
	}
}

func readyWith(ctx context.Context, client *http.Client, server *builder) bool {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.serverURL+"/api/ready", http.NoBody)
	if err != nil {
		return false
	}
	response, err := client.Do(request)
	if err != nil {
		return false
	}
	_ = response.Body.Close() // the status is the whole answer
	return response.StatusCode == http.StatusOK
}

// ready says whether the server answers ready; unlike status it may run in a condition.
func ready(server *builder) bool {
	return readyWith(context.Background(), &http.Client{Timeout: time.Second}, server)
}

// startAgent starts the built agent on a runtime of its own; both end with the test.
// runtimeEnvironment adds variables (KEY=value) to the runtime's.
func startAgent(t *testing.T, serverURL, key string, runtimeEnvironment ...string) {
	t.Helper()
	binary, engine := os.Getenv("E2E_CLI"), os.Getenv("E2E_FAKEENGINE")
	require.NotEmpty(t, binary, "E2E_CLI names the builder binary: just test-e2e")
	require.NotEmpty(t, engine, "E2E_FAKEENGINE names the agent's runtime: just test-e2e")
	data, err := os.MkdirTemp("/tmp", "builder-") // short: a sandbox's runner socket lives below it
	require.NoError(t, err)
	t.Cleanup(func() { removeTree(t, data) })
	socket, cgroups := filepath.Join(data, "engine.sock"), filepath.Join(data, "cgroups")
	runtimeSaid := startProcess(t, "the runtime", 0, []string{engine},
		append([]string{"FAKEENGINE_SOCKET=" + socket, "FAKEENGINE_CGROUPS=" + cgroups}, runtimeEnvironment...)...)
	require.Eventually(t, func() bool { return strings.Contains(runtimeSaid.text(), "listening") }, 30*time.Second, 20*time.Millisecond)
	// a stopped agent ends with 128 plus SIGTERM, so that its host starts it again
	startProcess(t, "the agent", 128+int(syscall.SIGTERM), []string{binary, "agent"},
		"BUILDER_URL="+serverURL, "BUILDER_AGENT_KEY="+key, "DATA_DIRECTORY="+filepath.Join(data, "agent"), "METRICS_ADDRESS=127.0.0.1:0",
		"OBJECTS_FROM=server", "DOCKER_SOCKET="+socket, "CGROUP_ROOT="+cgroups, "AGENT_IMAGE=example.com/builder:e2e", "RUNS_AT_ONCE=2")
}

// startProcess runs a program until the test ends, keeping what it writes and saying it when the
// test failed. Stopped with SIGTERM then, it has to end with stopped.
func startProcess(t *testing.T, name string, stopped int, program []string, environment ...string) *serverEvents {
	t.Helper()
	said := &serverEvents{}
	command := exec.CommandContext(context.WithoutCancel(t.Context()), program[0], program[1:]...) //nolint:gosec // G204: the suite runs what the recipe built
	command.Env = append(os.Environ(), environment...)
	output := &lineWriter{events: said}
	command.Stdout, command.Stderr = output, output
	command.WaitDelay = 10 * time.Second
	dieWithTest(command)
	require.NoError(t, command.Start())
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = command.Wait() // the state it leaves behind is judged below
	}()
	t.Cleanup(func() {
		_ = command.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(stopTimeout):
			_ = command.Process.Kill()
			<-exited
			t.Errorf("%s did not stop on SIGTERM", name)
		}
		assert.Equal(t, stopped, command.ProcessState.ExitCode(), "%s's exit status after SIGTERM", name)
		if t.Failed() {
			t.Logf("%s wrote:\n%s", name, said.text())
		}
	})
	return said
}

// lineWriter hands whole lines to events.
type lineWriter struct {
	events *serverEvents
	mutex  sync.Mutex
	rest   []byte
}

func (w *lineWriter) Write(data []byte) (int, error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.rest = append(w.rest, data...)
	for {
		line, rest, found := bytes.Cut(w.rest, []byte("\n"))
		if !found {
			return len(data), nil
		}
		w.events.add(line)
		w.rest = rest
	}
}

// removeTree removes the agent's directory, its read-only parts included.
func removeTree(t *testing.T, root string) {
	t.Helper()
	_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			_ = os.Chmod(path, 0o700) //nolint:gosec // G302: a directory of this test, to remove it
		}
		return nil
	})
	require.NoError(t, os.RemoveAll(root))
}

// recordWrites has the test's database note every row a session writes, with the session's
// application_name, which names the server's process (B161), and the epoch there was when the
// writing transaction committed. It is the test's own, never a migration.
//
// The epoch is read at the commit, under an advisory lock the writers share and the raise of the
// epoch takes alone, both until their commit is through: a writer reads either before the raise
// begins to commit or once it has committed, so the record follows the order of the commits.
func recordWrites(t *testing.T, database string) {
	t.Helper()
	execute(t, database, `
		CREATE TABLE e2e_writes (
			id bigint GENERATED ALWAYS AS IDENTITY, at timestamptz NOT NULL DEFAULT clock_timestamp(),
			application text NOT NULL, relation text NOT NULL, operation text NOT NULL,
			process text, was text, epoch bigint);
		CREATE FUNCTION e2e_record() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO e2e_writes (application, relation, operation, process, was)
			VALUES (current_setting('application_name'), TG_TABLE_NAME, TG_OP,
				CASE WHEN TG_LEVEL = 'ROW' THEN to_jsonb(NEW)->>'process' END,
				CASE WHEN TG_LEVEL = 'ROW' THEN to_jsonb(OLD)->>'process' END);
			RETURN NULL;
		END $$;
		CREATE FUNCTION e2e_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock_shared(1701, 1);
			UPDATE e2e_writes SET epoch = (SELECT epoch FROM leadership) WHERE id = NEW.id;
			RETURN NULL;
		END $$;
		CREATE CONSTRAINT TRIGGER e2e_commit AFTER INSERT ON e2e_writes
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION e2e_commit();
		CREATE FUNCTION e2e_raise() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(1701, 1);
			RETURN NULL;
		END $$;
		CREATE CONSTRAINT TRIGGER e2e_raise AFTER UPDATE OF epoch ON leadership
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION e2e_raise();
		DO $$
		DECLARE found text;
		BEGIN
			-- a partitioned table's trigger is its partitions' too
			FOR found IN SELECT relname FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'p')
				AND NOT relispartition AND relname <> 'e2e_writes' LOOP
				EXECUTE format('CREATE TRIGGER e2e_record AFTER INSERT OR UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION e2e_record()', found);
				EXECUTE format('CREATE TRIGGER e2e_record_truncate AFTER TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION e2e_record()', found);
			END LOOP;
		END $$;`)
}

// writesOf are the writes of the former leader's sessions: how many committed before epoch
// raised was raised, and what committed after it. A process reports its own row on a session of
// its own (B165), which it may do whether it leads or not.
func writesOf(t *testing.T, database, former string, raised int64) (before int, late []string) {
	t.Helper()
	connection := connect(t, database)
	require.NoError(t, connection.QueryRow(t.Context(), `
		SELECT count(*) FILTER (WHERE epoch < $2),
			array_remove(array_agg(DISTINCT CASE WHEN epoch >= $2 AND NOT (
				relation = 'server_processes' AND application = $1 || ':r' AND operation IN ('INSERT', 'UPDATE')
				AND coalesce(process, was) = split_part($1, ':', 3) AND coalesce(was, process) = split_part($1, ':', 3))
				THEN application || ' wrote ' || relation END), NULL)
		FROM e2e_writes WHERE starts_with(application, $1)`, former, raised).Scan(&before, &late))
	return before, late
}

// requireNoWriteAfter fails the test when something the former leader wrote committed after
// another server raised the epoch, and when the record holds nothing of the former leader, which
// would prove nothing.
func (i *installation) requireNoWriteAfter(t *testing.T, former string, raised int64) {
	t.Helper()
	before, late := writesOf(t, i.database, former, raised)
	require.Positive(t, before, "no write of %s was recorded", former)
	require.Empty(t, late, "the former leader's commits after the raise of epoch %d", raised)
}

// deadlockDetected is PostgreSQL's code of a transaction a deadlock ended.
const deadlockDetected = "40P01"

// execute runs the statements as one transaction, again while the server's own transactions
// make it the one a deadlock ends.
func execute(t *testing.T, database, statements string) {
	t.Helper()
	connection, err := pgx.Connect(t.Context(), database)
	require.NoError(t, err)
	defer func() { require.NoError(t, connection.Close(context.WithoutCancel(t.Context()))) }()
	for range 10 {
		_, err = connection.Exec(t.Context(), statements)
		var refused *pgconn.PgError
		if !errors.As(err, &refused) || refused.Code != deadlockDetected {
			break
		}
	}
	require.NoError(t, err)
}

// leading is what a server said when it began to lead.
func leading(t *testing.T, server *builder) (session string, epoch int64) {
	t.Helper()
	return leadingWithin(t, server, takeover)
}

// lateTakeover is how long a case waits for a standby's lead before it gives up: longer than
// every bound, so that a takeover which takes too long fails on its bound, with its time.
const lateTakeover = 2 * takeover

func leadingWithin(t *testing.T, server *builder, wait time.Duration) (session string, epoch int64) {
	t.Helper()
	event := server.events.await(t, wait, leads)
	leadership, _ := event["leadership"].(map[string]any)
	session, _ = leadership["session"].(string)
	number, _ := leadership["epoch"].(float64)
	require.NotEmpty(t, session, "startup.lead names its session: %v", event)
	require.NotZero(t, number, "startup.lead names its epoch: %v", event)
	return session, int64(number)
}

// heldCommand is a recipe's command that writes twenty lines and then waits until the test lets
// it go, outside the sandbox, so that what the test does to the servers meanwhile happens while
// it runs. Every start of it is noted there too: a command run twice writes the same log.
type heldCommand struct {
	directory string
	quiet     bool // it writes nothing while it waits
	exit      int
}

func held(t *testing.T, exit int) heldCommand {
	t.Helper()
	return heldCommand{directory: t.TempDir(), exit: exit}
}

// heldMarker is the line after which the command waits.
const heldMarker = "held\n"

func (c heldCommand) recipe(name string) api.Recipe {
	ticks := "echo tick $t; t=$((t+1)); "
	if c.quiet {
		ticks = ""
	}
	script := `echo started >> "$0/starts"
i=0; while [ $i -lt 20 ]; do echo line $i; i=$((i+1)); sleep 0.1; done
echo held
t=0; while [ ! -e "$0/release" ]; do ` + ticks + `sleep 0.2; done
echo released
echo $t > "$0/ticks"
exit ` + strconv.Itoa(c.exit)
	return recipe(name, 180, "sh", "-c", script, c.directory)
}

func (c heldCommand) release(t *testing.T) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(c.directory, "release"), nil, 0o600))
}

// prefix is what the command wrote when it began to wait.
func (c heldCommand) prefix() string {
	var output strings.Builder
	for number := range 20 {
		output.WriteString("line " + strconv.Itoa(number) + "\n")
	}
	return output.String() + heldMarker
}

// requireOutput fails unless log is the command's whole output, byte for byte, as many lines
// as the command says it wrote, and the command was started once.
func (c heldCommand) requireOutput(t *testing.T, log string) {
	t.Helper()
	counted, err := os.ReadFile(filepath.Join(c.directory, "ticks"))
	require.NoError(t, err)
	ticks, err := strconv.Atoi(strings.TrimSpace(string(counted)))
	require.NoError(t, err)
	var expected strings.Builder
	expected.WriteString(c.prefix())
	for number := range ticks {
		expected.WriteString("tick " + strconv.Itoa(number) + "\n")
	}
	expected.WriteString("released\n")
	require.Equal(t, expected.String(), log)
	starts, err := os.ReadFile(filepath.Join(c.directory, "starts"))
	require.NoError(t, err)
	require.Equal(t, "started\n", string(starts), "the command was started once")
}

// following is a follow of a run's log by the product's own follower (internal/follow), which
// resumes and gives up as `builder run` does.
type following struct {
	mutex   sync.Mutex
	log     bytes.Buffer
	marker  string
	seen    chan struct{} // closed once the log contains marker
	done    chan struct{} // closed once the follow returned
	end     follow.End
	failure error
}

func (i *installation) follow(t *testing.T, run, marker string) *following {
	t.Helper()
	follower, err := follow.New(&follow.Options{ServerURL: i.front.serverURL, APIKey: adminKey})
	require.NoError(t, err)
	followed := &following{marker: marker, seen: make(chan struct{}), done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	go func() {
		defer close(followed.done)
		followed.end, followed.failure = follower.Follow(ctx, run, 0, followed, follow.Events{})
	}()
	t.Cleanup(func() {
		cancel()
		<-followed.done
	})
	return followed
}

func (f *following) Write(data []byte) (int, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.log.Write(data)
	select {
	case <-f.seen:
	default:
		if strings.Contains(f.log.String(), f.marker) {
			close(f.seen)
		}
	}
	return len(data), nil
}

func (f *following) text() string {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.log.String()
}

// awaitMarker waits for the marker in the log.
func (f *following) awaitMarker(t *testing.T) {
	t.Helper()
	select {
	case <-f.seen:
	case <-f.done:
		t.Fatalf("the follow ended before %q: %v\n%s", f.marker, f.failure, f.text())
	case <-time.After(takeover):
		t.Fatalf("%q did not come; the log holds:\n%s", f.marker, f.text())
	}
}

// ended waits for the follow's end and answers the log and the end frame.
func (f *following) ended(t *testing.T) (string, follow.End) {
	t.Helper()
	select {
	case <-f.done:
	case <-time.After(frameWait):
		t.Fatalf("the log did not end within %s; it holds:\n%s", frameWait, f.text())
	}
	require.NoError(t, f.failure, "the log holds:\n%s", f.text())
	return f.text(), f.end
}

// requireVerdict fails unless the end frame and the stored run both say that the command ended
// with exit and the run is judged by it.
func (i *installation) requireVerdict(t *testing.T, run string, ended follow.End, log string, exit int) {
	t.Helper()
	verdict := "green"
	if exit != 0 {
		verdict = "red"
	}
	stored, err := i.admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: uuid.MustParse(run)})
	require.NoError(t, err)
	require.Equal(t, "finished", ended.State, "%+v", ended)
	require.Equal(t, verdict, ended.Verdict, "the run's summary: %s", stored.Summary)
	require.NotNil(t, ended.ExitCode, "%+v", ended)
	require.Equal(t, exit, *ended.ExitCode)
	require.EqualValues(t, len(log), ended.Offset)
	require.Equal(t, api.RunState("finished"), stored.State)
	require.NotNil(t, stored.Verdict)
	require.Equal(t, api.Verdict(verdict), *stored.Verdict)
	require.NotNil(t, stored.ExitCode)
	require.Equal(t, exit, *stored.ExitCode)
}

// finishedRun is a run that ends green before a fault: its log is in the leader's directory, and
// whoever no longer leads has no business with it.
type finishedRun struct{ id string }

// finishedOutput is what the recipe "done" writes.
const finishedOutput = "done\n"

func (i *installation) finish(t *testing.T) finishedRun {
	t.Helper()
	run := i.front.submit(t, i.admin, "done").ID.String()
	log, ended := i.follow(t, run, "").ended(t)
	i.requireVerdict(t, run, ended, log, 0)
	require.Equal(t, finishedOutput, log)
	return finishedRun{id: run}
}

// requireHeld fails unless the files of a directory hold the run's whole log, which
// requireUnchanged then compares byte for byte.
func (r finishedRun) requireHeld(t *testing.T, files map[string]string) {
	t.Helper()
	require.Equal(t, finishedOutput, files["/runs/"+r.id+"/log"], "the finished run's log")
}

// requireSound checks what holds after every case: the run is judged by its command's exit, its
// ended log is the command's output as it was followed and as it is kept, one server is ready,
// every repository is whole and a further run ends green.
func (i *installation) requireSound(t *testing.T, run string, command heldCommand, followed *following) string {
	t.Helper()
	log, ended := followed.ended(t)
	command.requireOutput(t, log)
	i.requireVerdict(t, run, ended, log, command.exit)
	kept, again := i.follow(t, run, "").ended(t)
	require.Equal(t, log, kept, "the log as it is kept")
	i.requireVerdict(t, run, again, kept, command.exit)

	answering := 0
	for _, server := range []*builder{i.leader, i.standby} {
		if ready(server) {
			answering++
		}
	}
	require.Equal(t, 1, answering, "servers that answer ready")
	for _, server := range []*builder{i.leader, i.standby} {
		requireWholeRepositories(t, server.data)
	}
	next := i.front.submit(t, i.admin, "green").ID.String()
	nextLog, nextEnd := i.follow(t, next, "").ended(t)
	i.requireVerdict(t, next, nextEnd, nextLog, 0)
	return log
}

// requireTakeover waits for the standby to lead, within bound of the fault, with the next epoch.
func (i *installation) requireTakeover(t *testing.T, fault time.Time, bound time.Duration, epoch int64) (raised int64, led time.Time) {
	t.Helper()
	_, raised = leadingWithin(t, i.standby, lateTakeover)
	led = i.standby.events.readAt(t, leads)
	t.Logf("the standby led after %s", led.Sub(fault).Round(100*time.Millisecond))
	require.LessOrEqual(t, led.Sub(fault), bound, "the standby leads")
	require.Equal(t, epoch+1, raised, "one takeover, one epoch")
	return raised, led
}

// raisedAt is the database's time of the last raise of the epoch.
func (i *installation) raisedAt(t *testing.T) (raised time.Time) {
	t.Helper()
	require.NoError(t, connect(t, i.database).QueryRow(t.Context(), "SELECT acquired_at FROM leadership").Scan(&raised))
	return raised
}

func requireWholeRepositories(t *testing.T, data string) {
	t.Helper()
	require.NoError(t, filepath.WalkDir(data, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() || !strings.HasSuffix(path, ".git") {
			return err
		}
		output, err := exec.CommandContext(t.Context(), "git", "--git-dir="+path, "fsck", "--no-progress").CombinedOutput()
		require.NoError(t, err, "%s: %s", path, output)
		return fs.SkipDir
	}))
}

// filesOf are the files below a server's directory, its repositories' refs among them, each with
// what it holds. Not what may be there at one look and gone at the next: the file a server writes
// and removes again to check its disk, and the temporary file a write is renamed from.
func filesOf(t *testing.T, directory string) map[string]string {
	t.Helper()
	files := map[string]string{}
	probe := filepath.Join(directory, "probe")
	require.NoError(t, filepath.WalkDir(directory, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() || path == probe || strings.HasPrefix(entry.Name(), ".copy-") {
			return err
		}
		content, err := os.ReadFile(path) //nolint:gosec // G304: a file of this test's server
		if err != nil {
			return err
		}
		files[strings.TrimPrefix(path, directory)] = string(content)
		return nil
	}))
	return files
}

// copiedUntil is the file in which a server says until when its disk held what the record said.
const copiedUntil = "/copied-until"

// movedOnlyUntil fails unless copied-until says what it said or a later time, and no later than
// latest: a leader writes it once more for a confirmation the database answered while it still
// led, however late that write reaches the disk. A time past latest is refused also where the
// file did not change: it is no time of a confirmation.
func movedOnlyUntil(before, after string, latest time.Time) error {
	held, err := time.Parse(time.RFC3339Nano, before)
	if err != nil {
		return fmt.Errorf("copied-until before: %w", err)
	}
	holds, err := time.Parse(time.RFC3339Nano, after)
	if err != nil {
		return fmt.Errorf("copied-until after: %w", err)
	}
	if holds.Before(held) || holds.After(latest) {
		return fmt.Errorf("copied-until went from %s to %s, not forward and at most to %s", before, after, latest.UTC().Format(time.RFC3339Nano))
	}
	return nil
}

// requireUnchanged fails unless the server's directory holds the files it held; copied-until may
// have moved up to copiedBy, the last moment of a confirmation the server can have had. The logs
// of the runs under way, the server's own copies of the agent's, may have grown: a server that runs
// again reads the frames that waited for it on the socket. No byte it held may change. It answers
// those copies in the runs' order, each of which has to be a beginning of what the command wrote.
func requireUnchanged(t *testing.T, before map[string]string, directory string, copiedBy time.Time, running ...string) (copies []string) {
	t.Helper()
	after := filesOf(t, directory)
	for _, run := range running {
		runLog := "/runs/" + run + "/log"
		require.NotEmpty(t, before[runLog], "the former leader held the run's log")
		copies = append(copies, after[runLog])
		if strings.HasPrefix(after[runLog], before[runLog]) {
			after[runLog] = before[runLog]
		}
	}
	require.Equal(t, slices.Sorted(maps.Keys(before)), slices.Sorted(maps.Keys(after)), "the files of the former leader's directory")
	require.NoError(t, movedOnlyUntil(before[copiedUntil], after[copiedUntil], copiedBy), "the former leader changed %s", copiedUntil)
	after[copiedUntil] = before[copiedUntil]
	for path, held := range before {
		require.Equal(t, held, after[path], "the former leader changed %s", path)
	}
	return copies
}

// The one file a former leader may still write after the test looked at its directory, and how.
func TestCopiedUntilMayOnlyMoveForwardToTheFault(t *testing.T) {
	t.Parallel()
	held := time.Date(2026, 1, 2, 3, 4, 5, 600_000_000, time.UTC)
	latest := held.Add(time.Second)
	written := func(at time.Time) string { return at.Format(time.RFC3339Nano) }
	for name, tried := range map[string]struct {
		after string
		stays bool
	}{
		"the same":              {written(held), true},
		"earlier":               {written(held.Add(-time.Microsecond)), false},
		"later, up to the time": {written(latest), true},
		"too late":              {written(latest.Add(time.Microsecond)), false},
		"missing":               {"", false},
	} {
		err := movedOnlyUntil(written(held), tried.after, latest)
		assert.Equal(t, tried.stays, err == nil, "%s: %v", name, err)
	}
	assert.Error(t, movedOnlyUntil(written(held), written(held), held.Add(-time.Second)), "unchanged, and past the time")
}
