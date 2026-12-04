//go:build e2e

package e2e

import (
	"encoding/pem"
	"net"
	"net/http/cgi" //nolint:gosec // G504 is about Go before 1.6.3; the test serves git's http-backend with it
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// privateAddress is an address of this machine that is not loopback: safehttp refuses loopback
// whatever the settings say, so the test's origin listens here and ORIGIN_ALLOWED_NETWORKS names it.
func privateAddress(t *testing.T) net.IP {
	t.Helper()
	addresses, err := net.InterfaceAddrs()
	require.NoError(t, err)
	for _, address := range addresses {
		if network, ok := address.(*net.IPNet); ok && network.IP.To4() != nil && !network.IP.IsLoopback() && network.IP.IsPrivate() {
			return network.IP
		}
	}
	t.Skip("no private IPv4 address to serve the origin on")
	return nil
}

func TestACreatedProjectMirrorsItsOriginEndToEnd(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("the server trusts the test origin's certificate through SSL_CERT_FILE, which Go reads on Linux")
	}
	work := t.TempDir()
	runCommand(t, work, "git", "init", "--quiet", "--initial-branch=main", ".")
	require.NoError(t, os.WriteFile(filepath.Join(work, "README"), []byte("mirrored\n"), 0o600))
	runCommand(t, work, "git", "add", "README")
	runCommand(t, work, "git", "-c", "user.name=a", "-c", "user.email=a@example.com", "commit", "--quiet", "-m", "first")
	head := runCommand(t, work, "git", "rev-parse", "HEAD")
	program, err := exec.LookPath("git")
	require.NoError(t, err)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", net.JoinHostPort(privateAddress(t).String(), "0"))
	require.NoError(t, err)
	origin := httptest.NewUnstartedServer(&cgi.Handler{Path: program, Args: []string{"http-backend"}, Env: []string{
		"GIT_PROJECT_ROOT=" + work, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "HOME=" + t.TempDir(),
	}})
	origin.Listener = listener
	origin.StartTLS()
	defer origin.Close()
	certificates := filepath.Join(t.TempDir(), "origin.pem")
	require.NoError(t, os.WriteFile(certificates, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: origin.Certificate().Raw}), 0o600))
	host, _, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	// A small pack limit: its scratch quota, which a fetch reserves on the data volume, fits a runner.
	server := start(t, "ORIGIN_ALLOWED_NETWORKS="+host+"/32", "SSL_CERT_FILE="+certificates,
		"ORIGIN_PACK_MAXIMUM_MEBIBYTES=16", "ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES=64")
	check := server.events.await(t, time.Minute, func(event map[string]any) bool { return event["name"] == "startup.mirror" })
	if mirror := check["mirror"].(map[string]any); mirror["available"] != true {
		t.Skipf("the server's git cannot mirror here (B111's start check): %v", mirror["error"])
	}
	admin := server.client(t, adminKey)

	project, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new(origin.URL + "/.git"), DefaultBranch: new("main"),
	}, nil)
	require.NoError(t, err)

	fetched := server.events.await(t, time.Minute, func(event map[string]any) bool {
		identified, isProject := event["project"].(map[string]any)
		return event["name"] == "origin.fetch" && isProject && identified["id"] == project.ID.String()
	})
	steps, _ := fetched["fetch"].(map[string]any)
	protected, _ := steps["protected"].(map[string]any)
	require.Equal(t, "published", protected["outcome"], "the fetch's event: %v", fetched)
	mirrored := runCommand(t, filepath.Join(server.data, "git", project.ID.String()+".git"), "git", "rev-parse", "refs/origin/heads/main")
	require.Equal(t, head, mirrored)

	_, err = admin.FetchOrigin(t.Context(), apiclient.FetchOriginParameters{Name: "mirrored"}, nil)
	require.NoError(t, err)
}

func runCommand(t *testing.T, directory string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), arguments[0], arguments[1:]...)
	command.Dir = directory
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	output, err := command.CombinedOutput()
	require.NoError(t, err, string(output))
	return strings.TrimSpace(string(output))
}
