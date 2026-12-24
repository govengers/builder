package replica

import (
	"context"
	"strconv"
	"time"
)

// QueueChanges puts changes of as many keys into a queue and works them off, as a first list does:
// after each job the oldest one left is asked for.
func QueueChanges(changes int) {
	jobs := newQueue(time.Millisecond)
	for number := range changes {
		jobs.add(&job{key: strconv.Itoa(number), sequence: uint64(number), since: time.Now(), run: func(context.Context, int) error { return nil }})
		jobs.oldest()
	}
	for range changes {
		next, _, _ := jobs.take()
		jobs.finish(next, nil)
		jobs.release(next.key)
		jobs.oldest()
	}
}
