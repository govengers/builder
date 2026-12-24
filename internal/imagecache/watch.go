package imagecache

import (
	"strings"

	"github.com/google/uuid"
)

// Watch follows the uses of one image's caches, or of all of a project's, for what was listed of
// them: it tells without a look at the disk whether anything may have changed there since. It is
// one task's.
type Watch struct {
	uses  *Uses
	cache string // a Key, or the project alone
	// The record's as of the last Look: the changes, whether somebody uses the caches and whether a
	// cleanup has claimed them.
	changes uint64
	inUse   bool
	claimed bool
}

// WatchImage watches the image's caches of a project, by the name of their directory.
func (u *Uses) WatchImage(project uuid.UUID, name string) *Watch {
	return &Watch{uses: u, cache: Key(project, name)}
}

// WatchProject watches the use of any cache of the project, and with it that of its downloads.
func (u *Uses) WatchProject(project uuid.UUID) *Watch {
	return &Watch{uses: u, cache: project.String()}
}

// Look reads the record and says whether nobody uses the caches now.
func (w *Watch) Look() bool {
	w.changes, w.inUse, w.claimed = w.uses.state(w.cache)
	return !w.inUse
}

// Claim claims the caches as Uses.Claim or ClaimProject does.
func (w *Watch) Claim() (func(), bool) {
	if project, err := uuid.Parse(w.cache); err == nil {
		return w.uses.ClaimProject(project)
	}
	return w.uses.Claim(w.cache, func() bool { return true })
}

// state answers how many uses and claims of the cache, or uses of any cache of the project, ended
// so far, and whether one of either is under way: while the number stays and none is, the files are
// as they were.
func (u *Uses) state(cache string) (changes uint64, inUse, claimed bool) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	inUse = u.counts[cache] > 0
	if !strings.Contains(cache, "/") {
		inUse = u.mounted(cache)
	}
	_, claimed = u.held(cache)
	return u.changes[cache], inUse, claimed
}

// Listed is what the things listed of watched caches have in common: when they were last seen on
// the disk.
type Listed struct {
	*Watch
	seen    uint64
	doubted bool
}

// Listing is a thing seen on the disk after the watch's last Look.
func (w *Watch) Listing() Listed { return Listed{Watch: w, seen: w.changes} }

// Standing says by the watch's last Look whether the thing is out of the question, since somebody
// uses it, and else whether it is known to be as it was seen.
func (l *Listed) Standing() (gone, known bool) {
	return l.inUse, !l.doubted && !l.claimed && l.seen == l.changes
}

// Doubt asks for another look at the thing whatever the record says.
func (l *Listed) Doubt() { l.doubted = true }

// Seen notes that the thing was seen on the disk again after the watch's last Look.
func (l *Listed) Seen() { l.seen, l.doubted = l.changes, false }
