package main

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"

	"github.com/govengers/config/v2"

	"github.com/govengers/builder/internal/authentication"
)

// singleSignOnConfiguration is single sign-on at an identity provider (design B159,
// docs/deployment.md).
type singleSignOnConfiguration authentication.SingleSignOnOptions

// values declares the settings of single sign-on.
func (c *singleSignOnConfiguration) values() []config.Value {
	return []config.Value{
		config.String("OIDC_ISSUER").Default("").Into(&c.Issuer),
		config.String("OIDC_CLIENT_ID").Default("").Into(&c.ClientID),
		config.String("OIDC_CLIENT_SECRET").Default("").Sensitive().Into(&c.ClientSecret),
		config.String("EXTERNAL_URL").Default("").Into(&c.ExternalURL),
		config.String("OIDC_ADMIN_ROLE").Default("builder-admin").Into(&c.AdminRole),
		config.String("OIDC_MEMBER_ROLE").Default("builder-user").Into(&c.MemberRole),
	}
}

// options are the options of single sign-on, nil while none of its four settings is set. Some of
// them alone stop the start, and so does a URL single sign-on cannot work with: the provider
// itself is reached at its first use, so nothing later would.
func (c *singleSignOnConfiguration) options() (*authentication.SingleSignOnOptions, error) {
	var missing []string
	needed := []struct{ name, value string }{
		{"OIDC_ISSUER", c.Issuer}, {"OIDC_CLIENT_ID", c.ClientID}, {"OIDC_CLIENT_SECRET", c.ClientSecret}, {"EXTERNAL_URL", c.ExternalURL},
	}
	for _, setting := range needed {
		if setting.value == "" {
			missing = append(missing, setting.name)
		}
	}
	if len(missing) == len(needed) {
		return nil, nil //nolint:nilnil // no options: single sign-on is off
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("single sign-on needs %s as well", strings.Join(missing, ", "))
	}
	if issuer, err := url.Parse(c.Issuer); err != nil || !secure(issuer) {
		return nil, errors.New("OIDC_ISSUER must be an https URL, or http on a loopback host")
	}
	external, err := url.Parse(c.ExternalURL)
	if err != nil || external.Scheme != "http" && external.Scheme != "https" || external.Host == "" ||
		strings.TrimSuffix(c.ExternalURL, "/") != external.Scheme+"://"+external.Host {
		return nil, errors.New("EXTERNAL_URL must be an origin such as https://builder.example.com")
	}
	if c.AdminRole == "" || c.MemberRole == "" {
		return nil, errors.New("OIDC_ADMIN_ROLE and OIDC_MEMBER_ROLE must not be empty")
	}
	resolved := authentication.SingleSignOnOptions(*c)
	resolved.ExternalURL = strings.TrimSuffix(c.ExternalURL, "/")
	return &resolved, nil
}

// secure says whether a URL keeps what is sent to it: https, or http to this host.
func secure(target *url.URL) bool {
	if target.Host == "" {
		return false
	}
	host := target.Hostname()
	return target.Scheme == "https" || target.Scheme == "http" && (host == "localhost" || net.ParseIP(host).IsLoopback())
}
