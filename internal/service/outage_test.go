//go:build outage

package service_test

import (
	"testing"
	"time"
)

// The real outage of docs/plan.md W8b and M3's done-when: the database away for 60 s of wall time
// under a running run. Not in the default run (it takes a minute): `just test-outage`.
func TestARunningRunSurvivesASixtySecondOutageOfTheDatabase(t *testing.T) {
	restartUnderARun(t, 60*time.Second)
}
