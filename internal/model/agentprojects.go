package model

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// MaximumAgentProjects bounds the projects one agent names: its hello carries them.
const MaximumAgentProjects = 100

// AgentProjects are the projects an agent takes work of, by name, as its operator set them
// (PROJECTS, B158); none is every project.
type AgentProjects []string

// Takes says whether an agent restricted to p takes work of the project.
func (p AgentProjects) Takes(project string) bool { return len(p) == 0 || slices.Contains(p, project) }

// SummaryNoOtherAgent ends a run that left an agent which could not prepare its sandbox, once no
// other connected agent is there for it.
const SummaryNoOtherAgent = "no other agent takes the run"

// SummaryForeignProject ends a run that reached an agent which does not take its project (B158).
func SummaryForeignProject(project string) string {
	return SummaryLine(SummaryForeignProjectPrefix + project)
}

// SummaryForeignProjectPrefix is SummaryForeignProject without the project.
const SummaryForeignProjectPrefix = "the agent does not take project "

// Check refuses a list too long and a name no project can have.
func (p AgentProjects) Check() error {
	if len(p) > MaximumAgentProjects {
		return fmt.Errorf("%d projects: at most %d", len(p), MaximumAgentProjects)
	}
	for _, name := range p {
		if !projectNamePattern.MatchString(name) {
			return fmt.Errorf("%q is no project name", name)
		}
	}
	return nil
}

// ParseAgentProjects reads the setting PROJECTS: names separated by commas, the empty text for
// every project. Any other text that names no project is refused, never read as every project.
func ParseAgentProjects(setting string) (AgentProjects, error) {
	if setting == "" {
		return nil, nil
	}
	var projects AgentProjects
	for name := range strings.SplitSeq(setting, ",") {
		if name = strings.TrimSpace(name); name != "" {
			projects = append(projects, name)
		}
	}
	if len(projects) == 0 {
		return nil, errors.New("no project is named")
	}
	slices.Sort(projects)
	projects = slices.Compact(projects)
	return projects, projects.Check()
}
