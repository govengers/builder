package service

import "github.com/google/uuid"

// partsToCome are the parts a split run that is under way has still to bring into the queue: those
// it has no runs of yet, as the parts that need others (B168), and those whose runs the record
// holds queued and that did not reach the queue yet. Work that goes last (B174) leaves them their
// places: they would else be taken for as long as that work runs while the run's first parts do.
type partsToCome struct {
	project     uuid.UUID
	projectName string
	unqueued    int
	expected    map[uuid.UUID]bool
}

func (p *partsToCome) count() int { return p.unqueued + len(p.expected) }

// expect sets what the split run has still to bring, the whole of it each time; queued are runs
// the owner does not hold yet. It says whether fewer are to come than before.
func (t *turns) expect(split, project uuid.UUID, projectName string, unqueued int, queued []uuid.UUID) (fewer bool) {
	before := 0
	if known := t.coming[split]; known != nil {
		before = known.count()
	}
	coming := &partsToCome{project: project, projectName: projectName, unqueued: unqueued, expected: map[uuid.UUID]bool{}}
	for _, run := range queued {
		if !t.has(run) {
			coming.expected[run] = true
		}
	}
	if coming.count() == 0 {
		delete(t.coming, split)
	} else {
		if t.coming == nil {
			t.coming = map[uuid.UUID]*partsToCome{}
		}
		t.coming[split] = coming
	}
	return coming.count() < before
}

// arrived notes that the split run's run is in the queue.
func (t *turns) arrived(split, run uuid.UUID) {
	if coming := t.coming[split]; coming != nil {
		delete(coming.expected, run)
	}
}

// ended forgets what an ended run had to bring, and that it was to come: one answered from the
// record never reaches the queue.
func (t *turns) ended(run uuid.UUID) {
	delete(t.coming, run)
	for _, coming := range t.coming {
		delete(coming.expected, run)
	}
}

// owed are the places the parts to come need of an agent that takes the projects takes accepts,
// each project's at most as many as it may still execute, and the names of those projects.
func (t *turns) owed(running map[uuid.UUID]int, takes func(projectName string) bool) (places int, projects []string) {
	byProject, names := map[uuid.UUID]int{}, map[uuid.UUID]string{}
	for _, coming := range t.coming {
		if takes(coming.projectName) {
			byProject[coming.project] += coming.count()
			names[coming.project] = coming.projectName
		}
	}
	for project, count := range byProject {
		if limit, limited := t.limits[project]; limited {
			count = min(count, max(limit-running[project], 0))
		}
		if count > 0 {
			places += count
			projects = append(projects, names[project])
		}
	}
	return places, projects
}
