package service_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

func TestAnUnknownOutcomeRefusesAPublicationThatReadTheRowBeforeIt(t *testing.T) {
	locks := service.NewProjectLocks()
	project := uuid.New()
	observed := locks.Observe(project) // the publication, before its read of the row
	locks.Unknown(project)             // a change attempts its commit meanwhile

	require.ErrorIs(t, locks.CheckGeneration(project, observed, 3, 3), model.ErrMirrorGenerationMoved,
		"its read may have come before the commit")
}

func TestAnUnknownOutcomeIsSettledByAPublicationThatReadTheRowAfterIt(t *testing.T) {
	locks := service.NewProjectLocks()
	project := uuid.New()
	locks.Unknown(project) // a change whose answer never came
	observed := locks.Observe(project)

	require.NoError(t, locks.CheckGeneration(project, observed, 4, 4), "the row it read is what the commit left")
	require.ErrorIs(t, locks.CheckGeneration(project, locks.Observe(project), 4, 3), model.ErrMirrorGenerationMoved,
		"and is noted: a fetch of the generation before is refused")
}

func TestACommittedGenerationRefusesAFetchOfAnother(t *testing.T) {
	locks := service.NewProjectLocks()
	project := uuid.New()
	require.NoError(t, locks.CheckGeneration(project, 0, 3, 3), "nothing noted: the fence decides")
	locks.Committed(project, 4)
	require.ErrorIs(t, locks.CheckGeneration(project, 0, 3, 3), model.ErrMirrorGenerationMoved)
	require.NoError(t, locks.CheckGeneration(project, 0, 4, 4))
}
