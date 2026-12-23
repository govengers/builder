package model

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAnAgentsProjectsSetting(t *testing.T) {
	t.Parallel()
	for setting, want := range map[string]AgentProjects{"": nil, "one": {"one"}, "two,one , two,": {"one", "two"}} {
		projects, err := ParseAgentProjects(setting)
		require.NoError(t, err, setting)
		assert.Equal(t, want, projects, setting)
	}
	// a setting that names none, or no project name, must not read as every project
	for _, setting := range []string{" ", "\n", ",", " , ,", "One", "a b", "one;two"} {
		_, err := ParseAgentProjects(setting)
		assert.Error(t, err, setting)
	}
	many := make(AgentProjects, MaximumAgentProjects+1)
	for index := range many {
		many[index] = fmt.Sprintf("p%d", index)
	}
	assert.Error(t, many.Check())
	assert.NoError(t, many[1:].Check())
}

func TestAnAgentWithoutProjectsTakesEveryOne(t *testing.T) {
	t.Parallel()
	assert.True(t, AgentProjects(nil).Takes("one"))
	assert.True(t, AgentProjects{}.Takes("one"))
	assert.True(t, AgentProjects{"one"}.Takes("one"))
	assert.False(t, AgentProjects{"one"}.Takes("two"))
	assert.False(t, AgentProjects{"one"}.Takes(""))
}
