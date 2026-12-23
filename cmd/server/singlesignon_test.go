package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTheSingleSignOnSettingsAreAllOrNone(t *testing.T) {
	t.Parallel()
	valid := singleSignOnConfiguration{
		Issuer: "https://issuer.example.com/realms/a", ClientID: "builder", ClientSecret: "secret", ExternalURL: "https://builder.example.com/",
		AdminRole: "builder-admin", MemberRole: "builder-user",
	}
	options, err := valid.options()
	require.NoError(t, err)
	require.Equal(t, "https://builder.example.com", options.ExternalURL)

	none := singleSignOnConfiguration{AdminRole: "builder-admin", MemberRole: "builder-user"}
	options, err = none.options()
	require.NoError(t, err)
	require.Nil(t, options)

	local := valid
	local.Issuer, local.ExternalURL = "http://127.0.0.1:8081", "http://localhost:8080"
	_, err = local.options()
	require.NoError(t, err)

	testCases := []struct {
		name   string
		change func(c *singleSignOnConfiguration)
		says   string
	}{
		{name: "without the secret", change: func(c *singleSignOnConfiguration) { c.ClientSecret = "" }, says: "OIDC_CLIENT_SECRET"},
		{name: "the issuer alone", change: func(c *singleSignOnConfiguration) { c.ClientID, c.ClientSecret, c.ExternalURL = "", "", "" }, says: "OIDC_CLIENT_ID, OIDC_CLIENT_SECRET, EXTERNAL_URL"},
		{name: "a plain issuer elsewhere", change: func(c *singleSignOnConfiguration) { c.Issuer = "http://issuer.example.com" }, says: "OIDC_ISSUER"},
		{name: "an external URL with a path", change: func(c *singleSignOnConfiguration) { c.ExternalURL = "https://example.com/builder" }, says: "EXTERNAL_URL"},
		{name: "an external URL without a scheme", change: func(c *singleSignOnConfiguration) { c.ExternalURL = "builder.example.com" }, says: "EXTERNAL_URL"},
		{name: "no admin role", change: func(c *singleSignOnConfiguration) { c.AdminRole = "" }, says: "OIDC_ADMIN_ROLE"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			changed := valid
			testCase.change(&changed)
			_, err := changed.options()
			require.ErrorContains(t, err, testCase.says)
		})
	}
}
