package controller_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/govengers/events"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/service"
)

// webhookTargets answer one mirrored project; loading answers a leader that has not loaded them.
type webhookTargets struct {
	project service.WebhookTarget
	loading bool
}

func (t webhookTargets) WebhookTarget(name string) (service.WebhookTarget, bool, error) {
	if t.loading {
		return service.WebhookTarget{}, false, service.ErrTargetsLoading
	}
	return t.project, name == "mirrored", nil
}

type noFetches struct{}

func (noFetches) Request(uuid.UUID) {}

func webhookRouter(t *testing.T, targets webhookTargets) *gin.Engine {
	t.Helper()
	webhooks, err := service.NewWebhookService(&service.WebhookServiceOptions{
		Targets: targets, Fetches: noFetches{}, SpoolDirectory: t.TempDir(), Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	webhookController, err := controller.NewWebhookController(&controller.WebhookControllerOptions{WebhookService: webhooks})
	require.NoError(t, err)
	router := gin.New()
	webhookController.Register(router)
	return router
}

func deliver(t *testing.T, router http.Handler, project, secret string, body []byte) int {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/hooks/projects/"+project+"/origin", bytes.NewReader(body))
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	request.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	return recorder.Code
}

func TestTheWebhookRouteAnswersEachOutcomeItsStatus(t *testing.T) {
	secret := events.NewSecret()
	router := webhookRouter(t, webhookTargets{project: service.WebhookTarget{Project: uuid.New(), Keys: service.WebhookKeys{Current: secret}}})
	pushed := `{"ref":"refs/heads/main","before":"` + strings.Repeat("a", 40) + `","after":"` + strings.Repeat("b", 40) + `"}`
	ping := `{"zen":"z"}`

	require.Equal(t, http.StatusAccepted, deliver(t, router, "mirrored", secret, []byte(pushed)))
	require.Equal(t, http.StatusAccepted, deliver(t, router, "mirrored", secret, []byte(pushed)), "a replay too")
	require.Equal(t, http.StatusNoContent, deliver(t, router, "mirrored", secret, []byte(ping)))
	require.Equal(t, http.StatusUnauthorized, deliver(t, router, "mirrored", "wrong", []byte(ping)))
	require.Equal(t, http.StatusUnauthorized, deliver(t, router, "unknown", secret, []byte(ping)))

	loading := webhookRouter(t, webhookTargets{loading: true})
	require.Equal(t, http.StatusServiceUnavailable, deliver(t, loading, "mirrored", secret, []byte(pushed)))
}

func TestAWebhookBodyOverTheLimitIsRefused(t *testing.T) {
	secret := events.NewSecret()
	router := webhookRouter(t, webhookTargets{project: service.WebhookTarget{Project: uuid.New(), Keys: service.WebhookKeys{Current: secret}}})
	body := bytes.Repeat([]byte(" "), service.MaximumWebhookBytes+1)

	require.Equal(t, http.StatusRequestEntityTooLarge, deliver(t, router, "mirrored", secret, body))
}
