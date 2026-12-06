//go:build e2e

package e2e

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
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
	"github.com/govengers/livewire"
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
	host, _, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	certificate, certificates := selfSigned(t, net.ParseIP(host))
	origin.Listener = listener
	origin.TLS = &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}
	origin.StartTLS()
	defer origin.Close()
	// A small pack limit: its scratch quota, which a fetch reserves on the data volume, fits a runner.
	sealKey := make([]byte, 32)
	_, err = rand.Read(sealKey)
	require.NoError(t, err)
	server := start(t, "ORIGIN_ALLOWED_NETWORKS="+host+"/32", "SSL_CERT_FILE="+certificates,
		"ORIGIN_PACK_MAXIMUM_MEBIBYTES=16", "ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES=64", "ORIGIN_FETCH_INTERVAL_SECONDS=1",
		"SEAL_KEYS=e2e:"+base64.StdEncoding.EncodeToString(sealKey))
	check := server.events.await(t, time.Minute, func(event map[string]any) bool { return event["name"] == "startup.mirror" })
	if mirror := check["mirror"].(map[string]any); mirror["available"] != true {
		t.Skipf("the server's git cannot mirror here (B111's start check): %v", mirror["error"])
	}
	admin := server.client(t, adminKey)

	project, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new(origin.URL + "/.git"), DefaultBranch: new("main"),
		Recipes: []api.Recipe{recipe("check", 60, "sh", "-c", "echo ok")},
	}, nil)
	require.NoError(t, err)

	fetched := server.events.await(t, time.Minute, func(event map[string]any) bool {
		identified, isProject := event["project"].(map[string]any)
		return event["name"] == "origin.fetch" && isProject && identified["id"] == project.ID.String()
	})
	steps, _ := fetched["fetch"].(map[string]any)
	protected, _ := steps["protected"].(map[string]any)
	require.Equal(t, "published", protected["outcome"], "the fetch's event: %v", fetched)
	repository := filepath.Join(server.data, "git", project.ID.String()+".git")
	require.Equal(t, head, runCommand(t, repository, "git", "rev-parse", "refs/origin/heads/main"))

	// A batch whose later call fails rolls back a change of the origin's URL that the engine's
	// transaction held (B110): the change's reset emptied the mirror before the rollback, the fetch
	// it requests whatever its commit's outcome brings the mirror back from the URL the row still
	// names, and the rolled-back generations refuse none of that fetch's publications. Nothing else
	// asks for a fetch here: a rolled-back change sends no notification.
	next := commitFile(t, work, "second")
	moving, err := apiclient.BatchUpdateProject(apiclient.UpdateProjectParameters{Name: "mirrored"}, api.UpdateProjectRequest{
		OriginURL: new(origin.URL + "/elsewhere.git"), DefaultBranch: new("main"),
	})
	require.NoError(t, err)
	failing, err := apiclient.BatchUpdateProject(apiclient.UpdateProjectParameters{Name: "missing"}, api.UpdateProjectRequest{Image: new("sandbox:2")})
	require.NoError(t, err)
	_, err = admin.Batch(t.Context(), []livewire.BatchCall{moving, failing}, nil)
	require.Error(t, err, "the batch's second call fails: the first one rolls back")
	read, err := admin.GetProjectsItem(t.Context(), apiclient.ProjectsItemParameters{Name: "mirrored"})
	require.NoError(t, err)
	require.Equal(t, origin.URL+"/.git", *read.OriginURL, "rolled back")

	require.Eventually(t, func() bool {
		return revParse(repository, "refs/origin/heads/main") == next
	}, time.Minute, 200*time.Millisecond, "the reset's fetch request brought the mirror back, at the origin's second commit")
	_, err = admin.FetchOrigin(t.Context(), apiclient.FetchOriginParameters{Name: "mirrored"}, nil)
	require.NoError(t, err)

	// A signed push delivery is the one thing that moves the mirror to the origin's third commit.
	third := commitFile(t, work, "third")
	rotated, err := admin.RotateOriginWebhookSecret(t.Context(), apiclient.RotateOriginWebhookSecretParameters{Name: "mirrored"}, nil)
	require.NoError(t, err)
	delivery := `{"ref":"refs/heads/main","before":"` + next + `","after":"` + third + `","forced":false}`
	require.Equal(t, http.StatusUnauthorized, deliver(t, server, "mirrored", "whsec_wrong", delivery))
	require.Eventually(t, func() bool { // the leader takes the rotated secret from the change feed
		return deliver(t, server, "mirrored", rotated.Secret, delivery) == http.StatusAccepted
	}, time.Minute, 100*time.Millisecond)
	require.Eventually(t, func() bool {
		return revParse(repository, "refs/origin/heads/main") == third
	}, time.Minute, 100*time.Millisecond, "the delivery's fetch publishes the third commit")
	require.Eventually(t, func() bool { // every fetch's end reaches the trust index (B114)
		return strings.Contains(server.metrics(t), "builder_trust_index_commits 3")
	}, time.Minute, 100*time.Millisecond, "the index covers main's three commits")
	before := queuedRun(t, admin, third)
	require.Equal(t, api.TrustClean, before.Trust, "the protected branch's head is clean (B114)")
	require.Equal(t, third, *before.TrustCommit)
	require.Equal(t, "main", *before.TrustBranch)
	older := queuedRun(t, admin, head)
	require.Equal(t, api.TrustClean, older.Trust, "an older commit of its first-parent history too")
	require.Equal(t, head, *older.TrustCommit)

	// A force push removes the second and third commits: the publication withdraws main's marks
	// before its refs move, and the fetch's end builds main again from the new head.
	runCommand(t, work, "git", "reset", "--quiet", "--hard", head)
	rewritten := commitFile(t, work, "rewritten")
	_, err = admin.FetchOrigin(t.Context(), apiclient.FetchOriginParameters{Name: "mirrored"}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return revParse(repository, "refs/origin/heads/main") == rewritten
	}, time.Minute, 100*time.Millisecond)
	require.Eventually(t, func() bool {
		metrics := server.metrics(t)
		return strings.Contains(metrics, "builder_trust_withdrawals_total 1") && strings.Contains(metrics, "builder_trust_index_commits 2")
	}, time.Minute, 100*time.Millisecond, "main withdrawn by the publication and built from the new head: the first and the rewritten commit")
	removed := queuedRun(t, admin, third)
	require.Equal(t, api.TrustSnapshot, removed.Trust, "a tree the force push removed from main is a snapshot")
	require.Nil(t, removed.TrustCommit)
	require.Nil(t, removed.TrustBranch)
	after := queuedRun(t, admin, rewritten)
	require.Equal(t, api.TrustClean, after.Trust)
	require.Equal(t, rewritten, *after.TrustCommit)
	kept, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: before.ID})
	require.NoError(t, err)
	require.Equal(t, api.TrustClean, kept.Trust, "a run's trust is the one of its queued move, never changed after")
	require.Equal(t, third, *kept.TrustCommit)

	// A pull request of two commits merged with a merge commit: main's first-parent chain holds the
	// merge, not the branch's intermediate commit. Another branch holds a commit of its own whose
	// tree is a protected commit's.
	runCommand(t, work, "git", "checkout", "--quiet", "-b", "feature")
	intermediate := commitFile(t, work, "intermediate")
	last := commitFile(t, work, "last")
	runCommand(t, work, "git", "checkout", "--quiet", "main")
	runCommand(t, work, "git", "-c", "user.name=a", "-c", "user.email=a@example.com", "merge", "--quiet", "--no-ff", "-m", "merge", "feature")
	merge := runCommand(t, work, "git", "rev-parse", "HEAD")
	copied := runCommand(t, work, "git", "-c", "user.name=a", "-c", "user.email=a@example.com", "commit-tree", "-m", "copy", rewritten+"^{tree}")
	runCommand(t, work, "git", "branch", "copy", copied)
	_, err = admin.FetchOrigin(t.Context(), apiclient.FetchOriginParameters{Name: "mirrored"}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return revParse(repository, "refs/origin/heads/main") == merge && revParse(repository, "refs/origin/heads/copy") == copied
	}, time.Minute, 100*time.Millisecond)
	require.Eventually(t, func() bool {
		return strings.Contains(server.metrics(t), "builder_trust_index_commits 3")
	}, time.Minute, 100*time.Millisecond, "main's chain: the first, the rewritten and the merge commit")
	require.Equal(t, api.TrustSnapshot, queuedRun(t, admin, intermediate).Trust, "a pull request's intermediate commit, on an unprotected branch")
	merged := queuedRun(t, admin, last)
	require.Equal(t, api.TrustClean, merged.Trust, "the branch's last commit has the merge's tree")
	require.Equal(t, merge, *merged.TrustCommit)
	twin := queuedRun(t, admin, copied)
	require.Equal(t, api.TrustClean, twin.Trust, "a tree is judged, not a commit: the copy has a protected commit's tree")
	require.Equal(t, rewritten, *twin.TrustCommit)
	require.Equal(t, "main", *twin.TrustBranch)

	metrics := server.metrics(t)
	require.Contains(t, metrics, `builder_runs_trust_total{trust="clean"} 5`)
	require.Contains(t, metrics, `builder_runs_trust_total{trust="snapshot"} 2`)
}

// commitFile commits a file named and holding name in the work tree, so each commit has a tree of
// its own, and answers the commit.
func commitFile(t *testing.T, work, name string) string {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(work, name), []byte(name+"\n"), 0o600))
	runCommand(t, work, "git", "add", name)
	runCommand(t, work, "git", "-c", "user.name=a", "-c", "user.email=a@example.com", "commit", "--quiet", "-m", name)
	return runCommand(t, work, "git", "rev-parse", "HEAD")
}

// queuedRun requests a check of the mirrored project at commit and answers the run once its
// intake queued it: its trust is recorded then (B114).
func queuedRun(t *testing.T, admin *apiclient.Client, commit string) api.RunItem {
	t.Helper()
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "mirrored", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	// the condition reads without require: a look still running when the wait ends must not fail the test
	require.Eventually(t, func() bool {
		read, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
		return err == nil && read.QueuedAt != nil
	}, time.Minute, 50*time.Millisecond)
	run, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	return *run
}

// deliver posts a push delivery signed as GitHub signs it and answers the status.
func deliver(t *testing.T, server *builder, project, secret, body string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.baseURL+"/hooks/projects/"+project+"/origin", strings.NewReader(body))
	require.NoError(t, err)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	request.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	return response.StatusCode
}

// selfSigned makes a certificate for address and answers it with the path of its PEM file, which
// the server trusts through SSL_CERT_FILE.
func selfSigned(t *testing.T, address net.IP) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "origin"}, IPAddresses: []net.IP{address},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "origin.pem")
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, path
}

// revParse answers the commit a ref of the repository names, empty when it names none.
func revParse(repository, ref string) string {
	command := exec.Command("git", "rev-parse", "--verify", "--quiet", ref) //nolint:noctx // a moment's read
	command.Dir = repository
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	output, err := command.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(output))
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
