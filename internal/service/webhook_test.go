package service_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/events"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// fixedTargets answer the webhook targets the test sets; nil is a leader still loading them.
type fixedTargets map[string]service.WebhookTarget

func (t fixedTargets) WebhookTarget(name string) (service.WebhookTarget, bool, error) {
	if t == nil {
		return service.WebhookTarget{}, false, service.ErrTargetsLoading
	}
	target, found := t[name]
	return target, found, nil
}

type requestedFetches struct {
	mutex     sync.Mutex
	requested []uuid.UUID
}

func (r *requestedFetches) Request(project uuid.UUID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.requested = append(r.requested, project)
}

type withdrawn struct {
	mutex    sync.Mutex
	branches []string
}

func (w *withdrawn) Withdraw(_ uuid.UUID, branches []string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.branches = append(w.branches, branches...)
}

type webhookHarness struct {
	service   *service.WebhookService
	fetches   *requestedFetches
	withdrawn *withdrawn
	project   uuid.UUID
	secret    string
	spool     string
}

func newWebhookHarness(t *testing.T, keys func(secret string) service.WebhookKeys) *webhookHarness {
	t.Helper()
	harness := &webhookHarness{fetches: &requestedFetches{}, withdrawn: &withdrawn{}, project: uuid.New(), secret: events.NewSecret(), spool: t.TempDir()}
	targets := fixedTargets{"mirrored": {
		Project: harness.project, Keys: keys(harness.secret),
		Selection: service.MirrorSelection{DefaultBranch: "main", Patterns: []model.BranchPattern{"main"}},
	}}
	var err error
	harness.service, err = service.NewWebhookService(&service.WebhookServiceOptions{
		Targets: targets, Fetches: harness.fetches, Withdrawals: harness.withdrawn, SpoolDirectory: harness.spool,
		Registerer: prometheus.NewRegistry(), Namespace: "builder",
	})
	require.NoError(t, err)
	return harness
}

func currentKey(secret string) service.WebhookKeys { return service.WebhookKeys{Current: secret} }

// gitHub signs a body as GitHub does.
func gitHub(secret, body string) http.Header {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	return http.Header{"X-Hub-Signature-256": {"sha256=" + hex.EncodeToString(mac.Sum(nil))}, "X-Github-Event": {"push"}}
}

func push(ref string, forced bool) string {
	return `{"ref":"` + ref + `","before":"` + strings.Repeat("a", 40) + `","after":"` + strings.Repeat("b", 40) +
		`","forced":` + strconv.FormatBool(forced) + `,"commits":[{"message":"x","added":["a"]}],"repository":{"name":"r"}}`
}

func (h *webhookHarness) receive(t *testing.T, header http.Header, name, body string) service.WebhookOutcome {
	t.Helper()
	outcome, err := h.service.Receive(header, name, strings.NewReader(body))
	require.NoError(t, err)
	return outcome
}

func TestASignedGitHubPushRequestsAFetch(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	body := push("refs/heads/feature", false)

	require.Equal(t, service.WebhookAccepted, harness.receive(t, gitHub(harness.secret, body), "mirrored", body))
	require.Equal(t, []uuid.UUID{harness.project}, harness.fetches.requested)
	require.Empty(t, harness.withdrawn.branches, "no forced push")

	require.Equal(t, service.WebhookReplayed, harness.receive(t, gitHub(harness.secret, body), "mirrored", body), "the same signed body again")
	require.Len(t, harness.fetches.requested, 1)
}

func TestEveryUnauthenticatedDeliveryIsTheSameAnswer(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	body := push("refs/heads/main", false)

	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, gitHub("another secret", body), "mirrored", body))
	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, gitHub(harness.secret, body), "missing", body), "an unknown project")
	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, http.Header{}, "mirrored", body), "no signature")
	tampered := strings.Replace(body, "main", "evil", 1)
	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, gitHub(harness.secret, body), "mirrored", tampered))
	require.Empty(t, harness.fetches.requested)
}

func TestALeaderStillLoadingItsTargetsAnswersLikeAStandby(t *testing.T) {
	webhooks, err := service.NewWebhookService(&service.WebhookServiceOptions{
		Targets: fixedTargets(nil), Fetches: &requestedFetches{}, SpoolDirectory: t.TempDir(), Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	body := push("refs/heads/main", false)

	outcome, err := webhooks.Receive(gitHub("any", body), "mirrored", strings.NewReader(body))

	require.NoError(t, err)
	require.Equal(t, service.WebhookNotLeader, outcome, "503, not a 401 that loses a verified delivery")
}

func TestAPingOrAnotherEventAsksForNothing(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	body := `{"zen":"Keep it logically awesome.","hook_id":1}`

	require.Equal(t, service.WebhookIgnored, harness.receive(t, gitHub(harness.secret, body), "mirrored", body))
	require.Empty(t, harness.fetches.requested)
}

func TestAForcedPushOfAProtectedBranchWithdrawsItsTrust(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	forced := push("refs/heads/main", true)
	unprotected := push("refs/heads/feature", true)

	require.Equal(t, service.WebhookAccepted, harness.receive(t, gitHub(harness.secret, forced), "mirrored", forced))
	require.Equal(t, service.WebhookAccepted, harness.receive(t, gitHub(harness.secret, unprotected), "mirrored", unprotected))

	require.Equal(t, service.WebhookAccepted,
		harness.receive(t, standard(t, harness.secret, "msg_forced", forced, time.Now()), "mirrored", forced), "B112 believes GitHub's forced only")

	require.Equal(t, []string{"main"}, harness.withdrawn.branches)
	require.Len(t, harness.fetches.requested, 3)
}

func TestTheFormerSecretIsAcceptedWithinItsDay(t *testing.T) {
	var former string
	harness := newWebhookHarness(t, func(secret string) service.WebhookKeys {
		former = events.NewSecret()
		return service.WebhookKeys{Current: secret, Former: former, FormerUntil: time.Now().Add(time.Hour)}
	})
	body := push("refs/heads/main", false)

	require.Equal(t, service.WebhookAccepted, harness.receive(t, gitHub(former, body), "mirrored", body))

	expired := newWebhookHarness(t, func(secret string) service.WebhookKeys {
		former = events.NewSecret()
		return service.WebhookKeys{Current: secret, Former: former, FormerUntil: time.Now().Add(-time.Minute)}
	})
	require.Equal(t, service.WebhookUnauthenticated, expired.receive(t, gitHub(former, body), "mirrored", body))
}

// standard signs a delivery as Standard Webhooks does, at a time.
func standard(t *testing.T, secret, id, body string, signedAt time.Time) http.Header {
	t.Helper()
	header := http.Header{}
	require.NoError(t, events.Sign(header, secret, id, signedAt, []byte(body)))
	return header
}

func TestAStandardWebhooksDeliveryIsVerifiedWithItsIdAndTime(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	body := push("refs/heads/main", false)

	require.Equal(t, service.WebhookAccepted, harness.receive(t, standard(t, harness.secret, "msg_1", body, time.Now()), "mirrored", body))
	require.Equal(t, service.WebhookReplayed, harness.receive(t, standard(t, harness.secret, "msg_1", body, time.Now()), "mirrored", body))
	require.Equal(t, service.WebhookUnauthenticated,
		harness.receive(t, standard(t, harness.secret, "msg_2", body, time.Now().Add(-10*time.Minute)), "mirrored", body), "outside the tolerance")
	header := standard(t, harness.secret, "msg_3", body, time.Now())
	header.Set("Webhook-Id", "msg_4")
	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, header, "mirrored", body), "the id is signed")
}

func TestALargeDeliveryIsSpooledAndTheSpoolEmptied(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	commits := strings.Repeat(`{"message":"`+strings.Repeat("m", 1000)+`","added":["a"]},`, 2100)
	body := `{"ref":"refs/heads/main","commits":[` + strings.TrimSuffix(commits, ",") + `],"before":"` + strings.Repeat("a", 40) +
		`","after":"` + strings.Repeat("b", 40) + `","forced":false}`
	require.Greater(t, len(body), 2<<20)

	require.Equal(t, service.WebhookAccepted, harness.receive(t, gitHub(harness.secret, body), "mirrored", body))

	entries, err := os.ReadDir(harness.spool)
	require.NoError(t, err)
	require.Empty(t, entries, "the spool file is removed")
}

func TestTheSpoolOfAFormerServerIsEmptiedAtTheStart(t *testing.T) {
	spool := t.TempDir()
	require.NoError(t, os.WriteFile(spool+"/delivery-left", []byte("x"), 0o600))

	_, err := service.NewWebhookService(&service.WebhookServiceOptions{
		Targets: fixedTargets{}, Fetches: &requestedFetches{}, SpoolDirectory: spool, Registerer: prometheus.NewRegistry(),
	})

	require.NoError(t, err)
	entries, err := os.ReadDir(spool)
	require.NoError(t, err)
	require.Empty(t, entries)
	_, err = service.NewWebhookService(&service.WebhookServiceOptions{})
	require.Error(t, err)
}
