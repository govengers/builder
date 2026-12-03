package generated_test

import (
	"testing"

	"github.com/govengers/livewire/livewiretest"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/generated"
)

func TestCommittedClientsAreWhatGenerateWrites(t *testing.T) {
	t.Parallel()
	contract, err := controller.Contract()
	require.NoError(t, err)
	livewiretest.GeneratedIsCurrentStrict(t, contract, generated.Options("../.."))
}
