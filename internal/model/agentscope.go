package model

import (
	"errors"
	"slices"
)

// KeyProjects are the only projects an agent key may take work of, by name, as an admin set them
// (B175); nil is every project. It is the server's border, PROJECTS (AgentProjects) the agent's
// wish: an empty list that is not nil takes nothing.
type KeyProjects []string

// Takes says whether a key bound to p may take work of the project.
func (p KeyProjects) Takes(project string) bool { return p == nil || slices.Contains(p, project) }

// Check refuses a list a key cannot be bound to: none named, too many, or a name no project can
// have.
func (p KeyProjects) Check() error {
	if len(p) == 0 {
		return errNoKeyProject
	}
	return AgentProjects(p).Check()
}

var errNoKeyProject = errors.New("no project is named")

// Sorted is p with every name once, in order; nil stays nil and an empty list empty.
func (p KeyProjects) Sorted() KeyProjects {
	if p == nil {
		return nil
	}
	sorted := append(KeyProjects{}, p...)
	slices.Sort(sorted)
	return slices.Compact(sorted)
}

// ProjectBinding is a change of a key's projects: exactly one of the two says what it becomes, so
// that a field left out never widens a key.
type ProjectBinding struct {
	Only         KeyProjects // nil: not given
	EveryProject bool
}

// Projects is what the binding sets, nil for every project; a *ValidationError when it says
// neither or both, or names a list no key can be bound to.
func (b ProjectBinding) Projects() (KeyProjects, error) {
	broken := violations{}
	switch {
	case (b.Only != nil) == b.EveryProject:
		broken.add("projects", "either projects or everyProject")
	case b.Only != nil:
		if err := b.Only.Check(); err != nil {
			broken.add("projects", err.Error())
		}
	}
	if err := broken.err(); err != nil {
		return nil, err
	}
	return b.Only.Sorted(), nil
}

// AgentScope is what one connection of an agent takes: the projects its key and its hello both
// allow. Only NewAgentScope makes one that takes anything.
type AgentScope struct {
	key   KeyProjects
	hello AgentProjects
	made  bool
}

// NewAgentScope is the scope of a connection of a key bound to key, whose hello names hello.
func NewAgentScope(key KeyProjects, hello AgentProjects) AgentScope {
	return AgentScope{key: key, hello: hello, made: true}
}

// KeyProjects are the projects the connection's key was bound to when it was admitted.
func (s AgentScope) KeyProjects() KeyProjects { return s.key }

// Takes says whether the connection takes work of the project.
func (s AgentScope) Takes(project string) bool {
	return s.KeyTakes(project) && s.hello.Takes(project)
}

// KeyTakes says whether the key allows the project, whatever the agent wishes: what it does not
// allow the agent cannot judge either.
func (s AgentScope) KeyTakes(project string) bool { return s.made && s.key.Takes(project) }

// Restricted says whether the connection takes less than every project.
func (s AgentScope) Restricted() bool { return !s.made || s.key != nil || len(s.hello) > 0 }
