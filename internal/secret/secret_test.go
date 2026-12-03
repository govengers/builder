package secret_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/secret"
)

func TestGenerate(t *testing.T) {
	t.Parallel()
	first, err := secret.Generate(secret.PrefixAPIKey)
	require.NoError(t, err)
	second, err := secret.Generate(secret.PrefixAPIKey)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(first.Text, secret.PrefixAPIKey))
	require.Len(t, first.Text, len(secret.PrefixAPIKey)+43, "32 bytes in unpadded base64url")
	require.NotEqual(t, first.Text, second.Text)
	require.Equal(t, secret.Hash(first.Text), first.Hash)
	require.Len(t, first.Hash, 32)
}
