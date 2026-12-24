package replica

import (
	"container/heap"
	"container/list"
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

// job is the latest thing to do with one project or file.
type job struct {
	key string
	// sequence is the place in the feed of the oldest change the job stands for.
	sequence uint64
	// since is when that change came.
	since     time.Time
	failures  int
	notBefore time.Time
	// listed is a job of the list a connection begins with: it waits behind every change told,
	// and of those of the list the one that came last is taken first.
	listed bool
	run    func(ctx context.Context, failures int) error
	// place is the job's index among the outstanding ones.
	place int
}

// outstanding are the jobs not done, waiting or running, as a heap: the first has the lowest
// sequence.
type outstanding []*job

func (o outstanding) Len() int                    { return len(o) }
func (o outstanding) Less(first, second int) bool { return o[first].sequence < o[second].sequence }
func (o outstanding) Swap(first, second int) {
	o[first], o[second] = o[second], o[first]
	o[first].place, o[second].place = first, second
}

func (o *outstanding) Push(added any) {
	pushed := added.(*job) //nolint:forcetypeassert // jobs only
	pushed.place = len(*o)
	*o = append(*o, pushed)
}

func (o *outstanding) Pop() any {
	last := (*o)[len(*o)-1]
	(*o)[len(*o)-1] = nil
	*o = (*o)[:len(*o)-1]
	return last
}

// errNothing is what a job answers that found nothing to copy: done, and nothing to say of it.
var errNothing = errors.New("replica: nothing to copy")

// queue runs jobs, one of a key at a time: what comes for a key while it waits or runs folds into
// one job. A failed job is tried again after retry. Changes told are run first come first, ahead of
// the list's jobs, which are run newest first: the list names the logs in their runs' order, so
// what ended last, which a reader is likeliest to want, comes first. Removals wait with the
// list's jobs.
type queue struct {
	retry time.Duration

	mutex sync.Mutex
	// told and listed hold the waiting jobs in the order they are taken; waiting finds them by
	// key.
	told, listed *list.List
	waiting      map[string]*list.Element
	running      map[string]*job
	pending      outstanding
	changed      chan struct{} // closed and replaced by every change
}

func newQueue(retry time.Duration) *queue {
	return &queue{retry: retry, told: list.New(), listed: list.New(), waiting: map[string]*list.Element{}, running: map[string]*job{}, changed: make(chan struct{})}
}

// add takes a change: it replaces what waits for its key.
func (q *queue) add(added *job) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if element, found := q.waiting[added.key]; found {
		former := element.Value.(*job) //nolint:forcetypeassert // jobs only
		added.sequence, added.failures, added.since = min(added.sequence, former.sequence), former.failures, former.since
		heap.Remove(&q.pending, former.place)
		added.listed = added.listed && former.listed
		if added.listed == former.listed {
			element.Value = added
		} else { // told now: it leaves the list's backlog
			q.listed.Remove(element)
			q.waiting[added.key] = q.told.PushBack(added)
		}
	} else {
		q.enqueue(added)
	}
	heap.Push(&q.pending, added)
	q.wake()
}

// enqueue puts a job where it waits; the mutex is held.
func (q *queue) enqueue(added *job) {
	if added.listed {
		q.waiting[added.key] = q.listed.PushFront(added)
	} else {
		q.waiting[added.key] = q.told.PushBack(added)
	}
}

// oldest is the sequence of the oldest change not done yet, the largest number with none.
func (q *queue) oldest() uint64 {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if len(q.pending) == 0 {
		return math.MaxUint64
	}
	return q.pending[0].sequence
}

// waitingSince is when the oldest change not done yet came, the zero time with none.
func (q *queue) waitingSince() time.Time {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if len(q.pending) == 0 {
		return time.Time{}
	}
	return q.pending[0].since
}

// work runs jobs until ctx ends; done is called after each, with its error, before the key's next
// job runs: what it says of a key is said in order.
func (q *queue) work(ctx context.Context, done func(key string, failures int, err error)) {
	for {
		next, changed, pause := q.take()
		if next == nil {
			timer := time.NewTimer(pause)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-changed:
			case <-timer.C:
			}
			timer.Stop()
			continue
		}
		if ctx.Err() != nil {
			return
		}
		err := next.run(ctx, next.failures)
		if ctx.Err() != nil {
			return // cut off with the connection: no failure of the job
		}
		done(next.key, q.finish(next, err), err)
		q.release(next.key)
	}
}

// take takes the first job that is due and whose key does not run; with none, what to wait for.
func (q *queue) take() (*job, <-chan struct{}, time.Duration) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	now, pause := time.Now(), time.Hour
	for _, order := range []*list.List{q.told, q.listed} {
		for element := order.Front(); element != nil; element = element.Next() {
			waiting := element.Value.(*job) //nolint:forcetypeassert // jobs only
			if q.running[waiting.key] != nil {
				continue
			}
			if until := waiting.notBefore.Sub(now); until > 0 {
				pause = min(pause, until)
				continue
			}
			order.Remove(element)
			delete(q.waiting, waiting.key)
			q.running[waiting.key] = waiting
			return waiting, nil, 0
		}
	}
	return nil, q.changed, pause
}

// finish takes the job off the outstanding ones and answers how often it failed; a failed one
// waits again, or lends its place in the feed to the job that came meanwhile. Its key stays taken
// until release.
func (q *queue) finish(done *job, err error) int {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	heap.Remove(&q.pending, done.place)
	if err != nil && !errors.Is(err, errNothing) {
		done.failures++
		if element, found := q.waiting[done.key]; found {
			newer := element.Value.(*job) //nolint:forcetypeassert // jobs only
			newer.sequence, newer.failures, newer.since = min(newer.sequence, done.sequence), done.failures, done.since
			newer.notBefore = time.Now().Add(q.retry)
			heap.Fix(&q.pending, newer.place)
		} else {
			done.notBefore = time.Now().Add(q.retry)
			done.listed = false // a failed one is tried behind the changes told, ahead of the list
			q.enqueue(done)
			heap.Push(&q.pending, done)
		}
	}
	return done.failures
}

// release frees the key for its next job.
func (q *queue) release(key string) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	delete(q.running, key)
	q.wake()
}

// wake is called with the mutex held.
func (q *queue) wake() {
	close(q.changed)
	q.changed = make(chan struct{})
}
