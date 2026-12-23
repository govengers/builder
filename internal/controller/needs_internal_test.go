package controller

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/pkg/api"
)

func TestNeedsAreRefusedUntilTheServerTakesThem(t *testing.T) {
	t.Parallel()
	recipes := []api.Recipe{{Name: "lint"}, {Name: "check", Parts: []api.RecipePart{{Name: "build"}, {Name: "service", Needs: []string{"build"}}}}}
	err := (&controllers{}).refuseNeeds(recipes)
	require.ErrorIs(t, err, model.ErrInvalid)
	var validation *model.ValidationError
	require.ErrorAs(t, err, &validation)
	require.Equal(t, map[string]string{"recipes[1].parts[1].needs": "this server does not run a part that needs another yet; leave needs out"}, validation.Fields)
	require.NoError(t, (&controllers{partNeeds: true}).refuseNeeds(recipes))
	require.NoError(t, (&controllers{}).refuseNeeds(recipes[:1]))
}
