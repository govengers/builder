package controller_test

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
)

// A request with a member this server does not know is refused naming that member alone, which a
// CLI newer than its server reads to send the request again without it (B142).
func TestARunRequestWithAnUnknownMemberIsRefusedNamingIt(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, application.BaseURL()+"/runs",
		strings.NewReader(`{"project":"builder","recipe":"check","newer":"x"}`))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+testapplication.AdminKey)
	request.Header.Set("Content-Type", "application/json")

	response, err := application.Server.Client().Do(request)
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)

	require.Equal(t, http.StatusBadRequest, response.StatusCode, string(body))
	require.Contains(t, string(body), `"fields":{"newer":"unknown field"}`)
}
