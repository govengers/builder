package runlog

import (
	"path"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// root is the logs' directory below the data directory.
const root = "runs"

// Name is one generation of a log as a path below the data directory, with slashes: how replicas
// name it to one another.
func Name(run uuid.UUID, generation int64) string {
	return path.Join(root, run.String(), fileName(generation))
}

// ParseName answers which log a name of Name's names, false for any other.
func ParseName(name string) (run uuid.UUID, generation int64, ok bool) {
	below, found := strings.CutPrefix(name, root+"/")
	directory, file, split := strings.Cut(below, "/")
	run, err := uuid.Parse(directory)
	if !found || !split || err != nil {
		return uuid.Nil, 0, false
	}
	generation = 1
	if suffix, later := strings.CutPrefix(file, "log."); later {
		generation, err = strconv.ParseInt(suffix, 10, 64)
	}
	return run, generation, err == nil && Name(run, generation) == name
}

func fileName(generation int64) string {
	if generation > 1 {
		return "log." + strconv.FormatInt(generation, 10)
	}
	return "log"
}
