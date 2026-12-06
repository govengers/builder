package service_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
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

func (w *withdrawn) Withdraw(_ uuid.UUID, heads map[string]string) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for branch := range heads {
		w.branches = append(w.branches, branch)
	}
}

type webhookHarness struct {
	service   *service.WebhookService
	fetches   *requestedFetches
	withdrawn *withdrawn
	project   uuid.UUID
	secret    string
}

func newWebhookHarness(t *testing.T, keys func(secret string) service.WebhookKeys) *webhookHarness {
	t.Helper()
	harness := &webhookHarness{fetches: &requestedFetches{}, withdrawn: &withdrawn{}, project: uuid.New(), secret: events.NewSecret()}
	targets := fixedTargets{"mirrored": {
		Project: harness.project, Keys: keys(harness.secret),
		Selection: service.MirrorSelection{DefaultBranch: "main", Patterns: []model.BranchPattern{"main"}},
	}}
	var err error
	harness.service, err = service.NewWebhookService(&service.WebhookServiceOptions{
		Targets: targets, Fetches: harness.fetches, Withdrawals: harness.withdrawn,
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
		Targets: fixedTargets(nil), Fetches: &requestedFetches{}, Registerer: prometheus.NewRegistry(),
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

func TestALargeDeliveryIsReadAsItStreams(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	commits := strings.Repeat(`{"message":"`+strings.Repeat("m", 1000)+`","added":["a"]},`, 2100)
	body := `{"ref":"refs/heads/main","commits":[` + strings.TrimSuffix(commits, ",") + `],"before":"` + strings.Repeat("a", 40) +
		`","after":"` + strings.Repeat("b", 40) + `","head_commit":{"message":"` + strings.Repeat("x", 3<<20) + `"},"forced":false}`
	require.Greater(t, len(body), 5<<20)

	require.Equal(t, service.WebhookAccepted, harness.receive(t, gitHub(harness.secret, body), "mirrored", body), "fields after a large value are read")
	require.Equal(t, []uuid.UUID{harness.project}, harness.fetches.requested)
}

func TestOnlyAPushOfBoundedFieldsAsksForAFetch(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	sha := func(c string) string { return strings.Repeat(c, 40) }
	for body, want := range map[string]service.WebhookOutcome{
		`{"ref":"refs\/heads\/main","before":"` + sha("a") + `","after":"` + sha("b") + `"}`:                                       service.WebhookAccepted,
		` { "ref" : "refs/heads/m\u00e4in" , "before":"` + sha("a") + `","after":"` + sha("c") + `","n":[1,{"x":"}"}],"z":null } `: service.WebhookAccepted,
		`{"ref":"refs/heads/` + strings.Repeat("r", 2000) + `","before":"` + sha("a") + `","after":"` + sha("d") + `"}`:            service.WebhookIgnored,
		`{"zen":"Keep it logically awesome.","hook_id":1}`:                                                                         service.WebhookIgnored,
		`["ref","refs/heads/main"]`:                            service.WebhookIgnored,
		`{"ref":"refs/heads/main","before":"` + sha("a") + `"`: service.WebhookIgnored,
	} {
		require.Equal(t, want, harness.receive(t, gitHub(harness.secret, body), "mirrored", body), body[:min(len(body), 60)])
	}
	require.Len(t, harness.fetches.requested, 2)
}

func TestNewWebhookServiceNeedsItsDependencies(t *testing.T) {
	_, err := service.NewWebhookService(&service.WebhookServiceOptions{})
	require.Error(t, err)
}

// flipped is a signature header with one byte of its HMAC changed: the same length, so only a
// comparison of every byte refuses it.
func flipped(t *testing.T, header http.Header) http.Header {
	t.Helper()
	changed := header.Clone()
	if signature := changed.Get("X-Hub-Signature-256"); signature != "" {
		last := signature[len(signature)-1]
		replacement := byte('0')
		if last == '0' {
			replacement = '1'
		}
		changed.Set("X-Hub-Signature-256", signature[:len(signature)-1]+string(replacement))
		return changed
	}
	version, encoded, _ := strings.Cut(changed.Get("Webhook-Signature"), ",")
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(t, err)
	decoded[len(decoded)-1] ^= 1
	changed.Set("Webhook-Signature", version+","+base64.StdEncoding.EncodeToString(decoded))
	return changed
}

func TestBothSecretsVerifyAndAOneByteChangeOfEitherSignatureIsRefused(t *testing.T) {
	var former string
	harness := newWebhookHarness(t, func(secret string) service.WebhookKeys {
		former = events.NewSecret()
		return service.WebhookKeys{Current: secret, Former: former, FormerUntil: time.Now().Add(time.Hour)}
	})
	deliveries := 0
	signed := func(format, secret string) (http.Header, string) {
		deliveries++
		body := push("refs/heads/feature-"+strconv.Itoa(deliveries), false)
		if format == "github" {
			return gitHub(secret, body), body
		}
		return standard(t, secret, "msg_"+strconv.Itoa(deliveries), body, time.Now()), body
	}

	for _, format := range []string{"github", "standard"} {
		for name, secret := range map[string]string{"current": harness.secret, "former": former} {
			header, body := signed(format, secret)
			require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, flipped(t, header), "mirrored", body), "%s, %s secret, one byte changed", format, name)
			require.Equal(t, service.WebhookAccepted, harness.receive(t, header, "mirrored", body), "%s, %s secret", format, name)
		}
	}
}

func TestADeliverySignedWithTheStandInOrAnEmptyKeyIsRefused(t *testing.T) {
	harness := newWebhookHarness(t, currentKey) // no former secret: its slot holds the stand-in
	standIn := harness.service.StandInKey()

	for name, header := range map[string]func(body string) http.Header{
		"github, the stand-in": func(body string) http.Header { return gitHub(string(standIn), body) },
		"github, an empty key": func(body string) http.Header { return gitHub("", body) },
		"standard, the stand-in": func(body string) http.Header {
			return standard(t, "whsec_"+base64.StdEncoding.EncodeToString(standIn), "msg_s", body, time.Now())
		},
	} {
		body := push("refs/heads/main", false)
		require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, header(body), "mirrored", body), name)
	}
	require.Empty(t, harness.fetches.requested)
	other := newWebhookHarness(t, currentKey)
	require.NotEqual(t, standIn, other.service.StandInKey(), "drawn at random, never a constant of the repository")
}

func TestOnlyAWellFormedSignatureVerifies(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	deliveries := 0
	body := func() string {
		deliveries++
		return push("refs/heads/feature-"+strconv.Itoa(deliveries), false)
	}

	unprefixed := body()
	header := gitHub(harness.secret, unprefixed)
	header.Set("X-Hub-Signature-256", strings.TrimPrefix(header.Get("X-Hub-Signature-256"), "sha256="))
	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, header, "mirrored", unprefixed), "the sha256= prefix is required")
	header.Set("X-Hub-Signature-256", "sha1="+header.Get("X-Hub-Signature-256"))
	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, header, "mirrored", unprefixed), "a sha1= signature is none")

	labelled := body()
	header = standard(t, harness.secret, "msg_label", labelled, time.Now())
	header.Set("Webhook-Signature", strings.Replace(header.Get("Webhook-Signature"), "v1,", "v2,", 1))
	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, header, "mirrored", labelled), "only the v1 label counts")

	second := body()
	header = standard(t, harness.secret, "msg_second", second, time.Now())
	header.Set("Webhook-Signature", "v1,"+base64.StdEncoding.EncodeToString(make([]byte, 32))+" "+header.Get("Webhook-Signature"))
	require.Equal(t, service.WebhookAccepted, harness.receive(t, header, "mirrored", second), "every signature is tried, the valid one second")
}

func TestTheWholeBodyIsSignedPastTheScannersEnd(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	ping := `[` + strings.Repeat(`"zen",`, 4000) + `"end"]` // the scanner stops at its first byte
	require.Greater(t, len(ping), 16<<10)

	require.Equal(t, service.WebhookIgnored, harness.receive(t, gitHub(harness.secret, ping), "mirrored", ping),
		"verified over every byte, though the scanner read only the first")

	pushed := push("refs/heads/main", false)
	appended := pushed + strings.Repeat(" ", 16<<10) + `{"junk":true}`
	require.Equal(t, service.WebhookUnauthenticated, harness.receive(t, gitHub(harness.secret, pushed), "mirrored", appended),
		"bytes after the push's object are signed too")
	require.Empty(t, harness.fetches.requested)
}

func TestAPushTheScannerCouldNotReadWholeAsksForNothing(t *testing.T) {
	harness := newWebhookHarness(t, currentKey)
	fields := `{"ref":"refs/heads/main","before":"` + strings.Repeat("a", 40) + `","after":"` + strings.Repeat("b", 40) + `","forced":true`

	for name, body := range map[string]string{
		"truncated after its fields":  fields + `,`,
		"malformed after its fields":  fields + ` "commits":[]}`,
		"a second ref over its bound": fields + `,"ref":"` + strings.Repeat("r", 2000) + `"}`,
	} {
		require.Equal(t, service.WebhookIgnored, harness.receive(t, gitHub(harness.secret, body), "mirrored", body), name)
	}
	require.Empty(t, harness.fetches.requested, "no fetch")
	require.Empty(t, harness.withdrawn.branches, "no withdrawal of the protected branch")
}
