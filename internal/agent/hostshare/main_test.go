package hostshare_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/hostshare"
)

// The test binary is also the fetch's supervisor (as the agent's binary is, `builder agent
// fetch-supervisor`) and, for a test that kills an agent, an agent that fetches until it is killed.
const (
	variableAgent    = "BUILDER_HOSTSHARE_TEST_AGENT" // the data directory of an agent to play
	variableProject  = "BUILDER_HOSTSHARE_TEST_PROJECT"
	variableCommit   = "BUILDER_HOSTSHARE_TEST_COMMIT"
	variableGit      = "BUILDER_HOSTSHARE_TEST_GIT"
	variableUnpin    = "BUILDER_HOSTSHARE_TEST_UNPIN" // the pin the played agent unpins, instead of fetching
	announcedStarted = "the fetch started"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == "agent" && os.Args[2] == hostshare.SupervisorCommand {
		os.Exit(hostshare.Supervise(os.Args[3:], os.Stdin, os.Stderr))
	}
	if data := os.Getenv(variableAgent); data != "" {
		os.Exit(playAgent(data))
	}
	os.Exit(m.Run())
}

// playAgent fetches the commit with a git that never ends, says once its supervisor started, and
// waits to be killed; or unpins a pin with a git whose deletion is slow.
func playAgent(data string) int {
	store, err := hostshare.New(&hostshare.Options{
		DataDirectory: data, Home: os.TempDir(), Registerer: prometheus.NewRegistry(), Git: os.Getenv(variableGit),
	})
	if err != nil {
		fmt.Println(err)
		return 2
	}
	if pin := os.Getenv(variableUnpin); pin != "" {
		fmt.Println(store.Unpin(context.Background(), uuid.MustParse(os.Getenv(variableProject)), pin))
		return 1
	}
	hostshare.AnnounceStart(store, func(supervisor int) { fmt.Println(announcedStarted, supervisor) })
	_, err = store.Fetch(context.Background(), uuid.MustParse(os.Getenv(variableProject)), "played", os.Getenv(variableCommit))
	fmt.Println(err)
	return 1
}
