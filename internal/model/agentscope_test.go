package model_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A connection takes what its key and its hello both allow (B175).
func TestAgentScope(t *testing.T) {
	t.Parallel()
	for name, tried := range map[string]struct {
		scope            model.AgentScope
		a, b, keyA, keyB bool
		restricted       bool
	}{
		"the zero value":            {scope: model.AgentScope{}, restricted: true},
		"both open":                 {scope: model.NewAgentScope(nil, nil), a: true, b: true, keyA: true, keyB: true},
		"PROJECTS alone":            {scope: model.NewAgentScope(nil, model.AgentProjects{"a"}), a: true, keyA: true, keyB: true, restricted: true},
		"the key alone":             {scope: model.NewAgentScope(model.KeyProjects{"a"}, nil), a: true, keyA: true, restricted: true},
		"the intersection":          {scope: model.NewAgentScope(model.KeyProjects{"a", "b"}, model.AgentProjects{"b", "c"}), b: true, keyA: true, keyB: true, restricted: true},
		"an empty intersection":     {scope: model.NewAgentScope(model.KeyProjects{"a"}, model.AgentProjects{"b"}), keyA: true, restricted: true},
		"an empty list of the key":  {scope: model.NewAgentScope(model.KeyProjects{}, nil), restricted: true},
		"an empty list of the both": {scope: model.NewAgentScope(model.KeyProjects{}, model.AgentProjects{"a"}), restricted: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tried.a, tried.scope.Takes("a"))
			require.Equal(t, tried.b, tried.scope.Takes("b"))
			require.Equal(t, tried.keyA, tried.scope.KeyTakes("a"))
			require.Equal(t, tried.keyB, tried.scope.KeyTakes("b"))
			require.Equal(t, tried.restricted, tried.scope.Restricted())
		})
	}
}
