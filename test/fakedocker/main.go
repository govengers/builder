// Command fakedocker is the container runtime of the end-to-end suite, where no Docker exists:
// it answers the commands builder's runtime client sends (internal/client/docker) and runs a
// "container" as a process on the host, in the workspace's directory, with the job's
// environment. Its state lives in FAKEDOCKER_STATE. An image whose name contains "missing" does
// not exist; the digest of any other image is the SHA-256 of its name, as
// testapplication.DigestOf says.
//
// It is a test double, not a sandbox: nothing is isolated.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// container is what the fake keeps of a created container.
type container struct {
	Name       string            `json:"name"`
	Labels     map[string]string `json:"labels"`
	Workspace  string            `json:"workspace"`
	Environ    []string          `json:"environment"`
	Entrypoint string            `json:"entrypoint"`
	Arguments  []string          `json:"arguments"`
	PID        int               `json:"pid"`
	State      state             `json:"state"`
}

// state is the part of `docker inspect` builder reads.
type state struct {
	Status    string `json:"Status"`
	Running   bool   `json:"Running"`
	OOMKilled bool   `json:"OOMKilled"`
	ExitCode  int    `json:"ExitCode"`
	Error     string `json:"Error"`
	StartedAt string `json:"StartedAt"`
}

const neverStarted = "0001-01-01T00:00:00Z"

func main() {
	code, err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

func run(arguments []string) (int, error) {
	if len(arguments) == 0 {
		return 1, errors.New("no command")
	}
	directory := os.Getenv("FAKEDOCKER_STATE")
	if directory == "" {
		return 1, errors.New("FAKEDOCKER_STATE is not set")
	}
	fake := &runtime{directory: directory}
	switch strings.Join(arguments[:min(2, len(arguments))], " ") {
	case "image inspect":
		return fake.imageInspect(arguments[len(arguments)-1])
	case "container inspect":
		return fake.inspect(arguments[len(arguments)-1])
	case "network create":
		return 0, fake.networkCreate(arguments[2:])
	case "network ls":
		return 0, fake.list("network", arguments)
	case "network rm":
		return 0, fake.remove("network", slices.DeleteFunc(arguments[2:], func(argument string) bool { return strings.HasPrefix(argument, "-") }))
	}
	switch arguments[0] {
	case "pull":
		return fake.pull(arguments[len(arguments)-1])
	case "create":
		return 0, fake.create(arguments[1:])
	case "start":
		return fake.start(arguments[len(arguments)-1])
	case "stop":
		return 0, fake.stop(arguments[len(arguments)-1])
	case "version":
		fmt.Println("29.0.0-fake")
		return 0, nil
	case "events":
		return 0, fake.events(filter(arguments, "container="))
	case "ps":
		return 0, fake.list("container", arguments)
	case "rm":
		return 0, fake.remove("container", slices.DeleteFunc(arguments[1:], func(argument string) bool { return strings.HasPrefix(argument, "--") }))
	}
	return 1, fmt.Errorf("unknown command %q", arguments)
}

type runtime struct {
	directory string
}

func (r *runtime) imageInspect(image string) (int, error) {
	if strings.Contains(image, "missing") {
		fmt.Println("[]")
		return 1, fmt.Errorf("No such image: %s", image) //nolint:staticcheck // ST1005: the runtime's own words, which builder reads
	}
	sum := sha256.Sum256([]byte(image))
	fmt.Printf("[{\"Id\":\"sha256:%s\"}]\n", hex.EncodeToString(sum[:]))
	return 0, nil
}

func (r *runtime) pull(image string) (int, error) {
	if strings.Contains(image, "missing") {
		return 1, fmt.Errorf("pull access denied for %s", image)
	}
	return 0, nil
}

func (r *runtime) networkCreate(arguments []string) error {
	labels, rest := labels(arguments)
	name := rest[len(rest)-1]
	return r.save("network", &container{Name: name, Labels: labels})
}

func (r *runtime) create(arguments []string) error {
	labels, rest := labels(arguments)
	created := &container{Labels: labels, State: state{Status: "created", StartedAt: neverStarted}}
	for index := 0; index < len(rest); index++ {
		argument := rest[index]
		if !strings.HasPrefix(argument, "--") {
			created.Arguments = rest[index+1:]
			break
		}
		if argument == "--init" {
			continue
		}
		index++
		value := rest[index]
		switch argument {
		case "--name":
			created.Name = value
		case "--env":
			created.Environ = append(created.Environ, value)
		case "--entrypoint":
			created.Entrypoint = value
		case "--mount":
			if source, found := strings.CutPrefix(value, "type=bind,source="); found && strings.HasSuffix(source, ",target=/workspace") {
				created.Workspace = strings.TrimSuffix(source, ",target=/workspace")
			}
		}
	}
	if err := r.save("container", created); err != nil {
		return err
	}
	fmt.Println(created.Name)
	return nil
}

func (r *runtime) start(name string) (int, error) {
	started, err := r.load("container", name)
	if err != nil {
		return 1, err
	}
	command := exec.Command(started.Entrypoint, started.Arguments...) //nolint:gosec,noctx // G204: the fake runs what builder asked it to
	command.Dir, command.Env = started.Workspace, append(os.Environ(), started.Environ...)
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := command.Start(); err != nil {
		started.State = state{Status: "created", ExitCode: 127, Error: err.Error(), StartedAt: neverStarted}
		return 127, errors.Join(err, r.save("container", started))
	}
	started.PID, started.State = command.Process.Pid, state{Status: "running", Running: true, StartedAt: "2026-12-03T01:00:00Z"}
	if err := r.save("container", started); err != nil {
		return 1, err
	}
	err = command.Wait()
	current, loadError := r.load("container", name)
	if loadError != nil {
		return 137, nil //nolint:nilerr // removed while it ran: killed, as the runtime's attachment ends
	}
	current.State = state{Status: "exited", ExitCode: command.ProcessState.ExitCode(), StartedAt: started.State.StartedAt}
	if current.State.ExitCode < 0 {
		current.State.ExitCode = 137
	}
	var exitError *exec.ExitError
	if err != nil && !errors.As(err, &exitError) {
		return 1, err
	}
	return current.State.ExitCode, r.save("container", current)
}

func (r *runtime) inspect(name string) (int, error) {
	inspected, err := r.load("container", name)
	if err != nil {
		fmt.Println("[]")
		return 1, fmt.Errorf("No such container: %s", name) //nolint:staticcheck // ST1005: the runtime's own words
	}
	encoded, err := json.Marshal([]map[string]state{{"State": inspected.State}})
	if err != nil {
		return 1, err
	}
	fmt.Println(string(encoded))
	return 0, nil
}

func (r *runtime) stop(name string) error {
	stopped, err := r.load("container", name)
	if err != nil || stopped.PID == 0 {
		return err
	}
	_ = syscall.Kill(-stopped.PID, syscall.SIGKILL) // the process group may have ended already
	return nil
}

func (r *runtime) list(kind string, arguments []string) error {
	entries, err := os.ReadDir(filepath.Join(r.directory, kind))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	byLabel := slices.Contains(arguments, `{{.ID}} {{.Label "builder.run"}}`)
	for _, entry := range entries {
		found, err := r.load(kind, strings.TrimSuffix(entry.Name(), ".json"))
		if err != nil || !matches(found.Labels, arguments) {
			continue
		}
		if byLabel {
			fmt.Println(found.Name + " " + found.Labels["builder.run"])
		} else {
			fmt.Println(found.Name)
		}
	}
	return nil
}

// matches says whether labels meet every --filter label=<key>[=<value>] of arguments.
func matches(labels map[string]string, arguments []string) bool {
	for index, argument := range arguments {
		if argument != "--filter" || index+1 >= len(arguments) {
			continue
		}
		wanted, isLabel := strings.CutPrefix(arguments[index+1], "label=")
		if !isLabel {
			continue
		}
		key, value, withValue := strings.Cut(wanted, "=")
		got, present := labels[key]
		if !present || (withValue && got != value) {
			return false
		}
	}
	return true
}

func (r *runtime) remove(kind string, names []string) error {
	for _, name := range names {
		if kind == "container" {
			_ = r.stop(name) // a container that never ran has no process
		}
		if err := os.Remove(r.path(kind, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (r *runtime) path(kind, name string) string {
	return filepath.Join(r.directory, kind, filepath.Base(name)+".json")
}

func (r *runtime) save(kind string, saved *container) error {
	if err := os.MkdirAll(filepath.Join(r.directory, kind), 0o750); err != nil {
		return err
	}
	encoded, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	staged := r.path(kind, saved.Name) + "." + strconv.Itoa(os.Getpid())
	if err := os.WriteFile(staged, encoded, 0o600); err != nil { //nolint:gosec // G703: the fake's own state directory
		return err
	}
	return os.Rename(staged, r.path(kind, saved.Name))
}

func (r *runtime) load(kind, name string) (*container, error) {
	encoded, err := os.ReadFile(r.path(kind, name))
	if err != nil {
		return nil, err
	}
	var loaded container
	return &loaded, json.Unmarshal(encoded, &loaded)
}

// labels takes the --label flags out of arguments.
func labels(arguments []string) (map[string]string, []string) {
	found := map[string]string{}
	var rest []string
	for index := 0; index < len(arguments); index++ {
		if arguments[index] == "--label" && index+1 < len(arguments) {
			key, value, _ := strings.Cut(arguments[index+1], "=")
			found[key] = value
			index++
			continue
		}
		rest = append(rest, arguments[index])
	}
	return found, rest
}

// events prints the create event of the container once it exists and its die event once it
// exited, as the runtime streams them; a fake container is never killed for memory. It ends at
// the die, or when a container that existed is gone.
func (r *runtime) events(name string) error {
	created := false
	for range 30000 { // a test double waits on a file; at most 10 minutes
		watched, err := r.load("container", name)
		switch {
		case err != nil && created:
			return nil
		case err != nil:
		case !created:
			created = true
			fmt.Println("create " + name)
			fallthrough
		default:
			if watched.State.Status == "exited" {
				fmt.Println("die " + name)
				return nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

// filter is the value of the --filter <prefix>... of a command, without the prefix.
func filter(arguments []string, prefix string) string {
	for index, argument := range arguments {
		if argument == "--filter" && index+1 < len(arguments) && strings.HasPrefix(arguments[index+1], prefix) {
			return strings.TrimPrefix(arguments[index+1], prefix)
		}
	}
	return ""
}
