package service

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/events"
	"github.com/prometheus/client_golang/prometheus"
)

// WebhookFormat is how a delivery is signed (B112).
type WebhookFormat string

// The formats of version 1, and a delivery signed in neither.
const (
	WebhookGitHub   WebhookFormat = "github"   // X-Hub-Signature-256 over the body
	WebhookStandard WebhookFormat = "standard" // Standard Webhooks: webhook-id, webhook-timestamp and the body
	WebhookUnknown  WebhookFormat = "unknown"
)

// WebhookOutcome is what became of a delivery (B116's builder_origin_webhooks_total{outcome}).
type WebhookOutcome string

// The outcomes, a closed set (MET-004); not_leader is a leader whose targets are not loaded yet,
// answered like a standby (503).
const (
	WebhookAccepted        WebhookOutcome = "accepted"
	WebhookIgnored         WebhookOutcome = "ignored"
	WebhookUnauthenticated WebhookOutcome = "unauthenticated"
	WebhookReplayed        WebhookOutcome = "replayed"
	WebhookNotLeader       WebhookOutcome = "not_leader"
)

// The webhook's bounds (B112).
const (
	// MaximumWebhookBytes is a delivery's largest body: GitHub delivers up to 25 MB.
	MaximumWebhookBytes = 25 << 20
	// webhookMemoryBytes is the part of a body held in memory; a larger one is spooled.
	webhookMemoryBytes = 1 << 20
	// replayEntries and replayLifetime bound the replay state of one project.
	replayEntries  = 10000
	replayLifetime = time.Hour
)

// webhookTargets answer the project a webhook path names: its id, its secrets and what it protects.
// The origin service keeps them current from the projects' change feed (B112).
// Before the leader's first resync loaded them it answers ErrTargetsLoading.
type webhookTargets interface {
	WebhookTarget(name string) (WebhookTarget, bool, error)
}

// ErrTargetsLoading is a webhook delivery before the leader knows its projects: answered 503, as a
// standby's, not 401, which would lose a verified delivery.
var ErrTargetsLoading = errors.New("the leader is loading the webhook targets")

// WebhookTarget is a mirrored project as the webhook route sees it.
type WebhookTarget struct {
	Project   uuid.UUID
	Keys      WebhookKeys
	Selection MirrorSelection
}

// WebhookService takes the origins' deliveries (B112): it verifies a body on its raw bytes before it
// decodes anything, believes a delivery only as a request to fetch, and for GitHub's forced push of
// a protected branch as an early withdrawal of that branch's trust.
type WebhookService struct {
	targets     webhookTargets
	fetches     fetchRequester
	withdrawals TrustWithdrawal
	spool       string
	metrics     *prometheus.CounterVec
	now         func() time.Time

	// standIn stands in for a secret a path does not name, so that every delivery costs the same
	// work, two HMACs over its body, whether its project exists, has a mirror or was rotated (B112).
	// It is drawn at random per process: nobody can sign with it, whatever the code around it does.
	standIn []byte

	mutex  sync.Mutex
	replay map[uuid.UUID]*replayState
}

// WebhookServiceOptions are the dependencies of a WebhookService.
type WebhookServiceOptions struct {
	Targets webhookTargets // required
	Fetches fetchRequester // required
	// Withdrawals are told a forced push of a protected branch: W5b2's trust index; nil until then.
	Withdrawals TrustWithdrawal
	// SpoolDirectory holds the bodies over 1 MiB while they are verified; emptied at the start.
	SpoolDirectory string                // required
	Registerer     prometheus.Registerer // required
	Namespace      string
}

// NewWebhookService empties the spool directory of a former server and registers the metric.
func NewWebhookService(options *WebhookServiceOptions) (*WebhookService, error) {
	if options == nil || options.Targets == nil || options.Fetches == nil || options.SpoolDirectory == "" || options.Registerer == nil {
		return nil, errors.New("webhook service: Targets, Fetches, SpoolDirectory and Registerer are required")
	}
	if err := os.RemoveAll(options.SpoolDirectory); err != nil {
		return nil, fmt.Errorf("webhook service: empty %s: %w", options.SpoolDirectory, err)
	}
	if err := os.MkdirAll(options.SpoolDirectory, 0o750); err != nil {
		return nil, fmt.Errorf("webhook service: create %s: %w", options.SpoolDirectory, err)
	}
	metrics := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: options.Namespace, Subsystem: "origin", Name: "webhooks_total",
		Help: "Deliveries of the origins' webhooks, by format and outcome.",
	}, []string{"format", "outcome"})
	for _, format := range []WebhookFormat{WebhookGitHub, WebhookStandard, WebhookUnknown} {
		for _, outcome := range []WebhookOutcome{WebhookAccepted, WebhookIgnored, WebhookUnauthenticated, WebhookReplayed, WebhookNotLeader} {
			metrics.WithLabelValues(string(format), string(outcome))
		}
	}
	if err := options.Registerer.Register(metrics); err != nil {
		return nil, fmt.Errorf("webhook service: register metrics: %w", err)
	}
	standIn := make([]byte, 32)
	if _, err := rand.Read(standIn); err != nil {
		return nil, fmt.Errorf("webhook service: the stand-in key: %w", err)
	}
	return &WebhookService{
		standIn: standIn,
		targets: options.Targets, fetches: options.Fetches, withdrawals: options.Withdrawals, spool: options.SpoolDirectory,
		metrics: metrics, now: time.Now, replay: map[uuid.UUID]*replayState{},
	}, nil
}

// Receive takes one delivery to the path of the project name. body is the raw request body, which
// the caller bounds (MaximumWebhookBytes, a minimum rate); it is read whole, through two HMACs, before
// anything of it is decoded.
func (s *WebhookService) Receive(header http.Header, name string, body io.Reader) (WebhookOutcome, error) {
	format := webhookFormat(header)
	outcome, err := s.receive(header, name, format, body)
	if err == nil {
		s.metrics.WithLabelValues(string(format), string(outcome)).Inc()
	}
	return outcome, err
}

func (s *WebhookService) receive(header http.Header, name string, format WebhookFormat, body io.Reader) (WebhookOutcome, error) {
	target, found, err := s.targets.WebhookTarget(name)
	if errors.Is(err, ErrTargetsLoading) {
		return WebhookNotLeader, nil
	}
	now := s.now()
	current, former := target.Keys.Valid(now)
	signing := newWebhookSigning(format, header, [2]string{current, former}, s.standIn)
	stored, err := s.read(body, signing)
	if err != nil {
		return "", err
	}
	defer stored.discard()
	if !found || current == "" || !signing.verified(header, now) {
		return WebhookUnauthenticated, nil
	}
	if s.replayed(target.Project, signing.deliveryKey(header)) {
		return WebhookReplayed, nil
	}
	push, err := decodePush(stored)
	if err != nil || !push.isPush() {
		return WebhookIgnored, nil // a body that is no push asks for nothing
	}
	if branch, isBranch := strings.CutPrefix(push.Ref, headRefPrefix); isBranch && push.Forced && format == WebhookGitHub && s.withdrawals != nil && target.Selection.Protects(branch) {
		s.withdrawals.Withdraw(target.Project, []string{branch})
	}
	s.fetches.Request(target.Project)
	return WebhookAccepted, nil
}

// webhookFormat tells the format by its signature's header.
func webhookFormat(header http.Header) WebhookFormat {
	switch {
	case header.Get("X-Hub-Signature-256") != "":
		return WebhookGitHub
	case header.Get("Webhook-Signature") != "" && header.Get("Webhook-Id") != "" && header.Get("Webhook-Timestamp") != "":
		return WebhookStandard
	}
	return WebhookUnknown
}

// webhookSigning computes, while the body is read, the two HMACs (the current and the former
// secret, or the stand-in key for a secret that is absent) and the body's sha256, GitHub's
// deduplication key.
type webhookSigning struct {
	format  WebhookFormat
	macs    [2]hash.Hash
	present [2]bool
	digest  hash.Hash
}

func newWebhookSigning(format WebhookFormat, header http.Header, secrets [2]string, standIn []byte) *webhookSigning {
	signing := &webhookSigning{format: format, digest: sha256.New()}
	for index, secret := range secrets {
		key, present := signingKey(format, secret, standIn)
		signing.present[index] = present
		signing.macs[index] = hmac.New(sha256.New, key)
		if format == WebhookStandard {
			// Standard Webhooks signs "<id>.<timestamp>.<body>".
			_, _ = io.WriteString(signing.macs[index], header.Get("Webhook-Id")+"."+header.Get("Webhook-Timestamp")+".")
		}
	}
	return signing
}

// signingKey is a secret's HMAC key in the format: GitHub keys with the secret's text, Standard
// Webhooks with the bytes its whsec_ form encodes. An absent or undecodable secret is the stand-in.
func signingKey(format WebhookFormat, secret string, standIn []byte) ([]byte, bool) {
	if secret == "" {
		return standIn, false
	}
	if format != WebhookStandard {
		return []byte(secret), true
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil {
		return standIn, false
	}
	return decoded, true
}

func (s *webhookSigning) Write(data []byte) (int, error) {
	for _, mac := range s.macs {
		mac.Write(data)
	}
	s.digest.Write(data)
	return len(data), nil
}

// verified compares the delivery's signature in constant time with each HMAC of a present secret.
func (s *webhookSigning) verified(header http.Header, now time.Time) bool {
	switch s.format {
	case WebhookGitHub:
		signature, isSHA256 := strings.CutPrefix(header.Get("X-Hub-Signature-256"), "sha256=")
		expected, err := hex.DecodeString(signature)
		return isSHA256 && err == nil && s.matches(expected)
	case WebhookStandard:
		seconds, err := strconv.ParseInt(header.Get("Webhook-Timestamp"), 10, 64)
		if err != nil || now.Sub(time.Unix(seconds, 0)).Abs() > events.SignatureTolerance {
			return false
		}
		for signature := range strings.FieldsSeq(header.Get("Webhook-Signature")) {
			version, encoded, _ := strings.Cut(signature, ",")
			expected, err := base64.StdEncoding.DecodeString(encoded)
			if version == "v1" && err == nil && s.matches(expected) {
				return true
			}
		}
	case WebhookUnknown: // no signature header: nothing to compare
	}
	return false
}

func (s *webhookSigning) matches(expected []byte) bool {
	matched := false
	for index, mac := range s.macs {
		if hmac.Equal(mac.Sum(nil), expected) && s.present[index] {
			matched = true
		}
	}
	return matched
}

// deliveryKey is what deduplicates a delivery: GitHub's signed body's sha256 (its delivery id is not
// signed), Standard Webhooks' signed id.
func (s *webhookSigning) deliveryKey(header http.Header) string {
	if s.format == WebhookStandard {
		return "id:" + header.Get("Webhook-Id")
	}
	return "sha256:" + hex.EncodeToString(s.digest.Sum(nil))
}

// storedBody is a body read whole: in memory up to 1 MiB, spooled to a file beyond.
type storedBody struct {
	memory []byte
	file   *os.File
}

// read reads the body through the signing into memory or, past 1 MiB, into a spool file.
func (s *WebhookService) read(body io.Reader, signing *webhookSigning) (*storedBody, error) {
	reader := io.TeeReader(body, signing)
	head, err := io.ReadAll(io.LimitReader(reader, webhookMemoryBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read the delivery: %w", err)
	}
	if len(head) <= webhookMemoryBytes {
		return &storedBody{memory: head}, nil
	}
	file, err := os.CreateTemp(s.spool, "delivery-*")
	if err != nil {
		return nil, fmt.Errorf("spool the delivery: %w", err)
	}
	stored := &storedBody{file: file}
	_, err = file.Write(head)
	if err == nil {
		_, err = io.Copy(file, reader)
	}
	if err != nil {
		stored.discard()
		return nil, fmt.Errorf("spool the delivery: %w", err)
	}
	return stored, nil
}

// reader reads the stored body from its start.
func (b *storedBody) reader() (io.Reader, error) {
	if b.file == nil {
		return bytes.NewReader(b.memory), nil
	}
	if _, err := b.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("read the spooled delivery: %w", err)
	}
	return b.file, nil
}

// discard removes a spool file.
func (b *storedBody) discard() {
	if b.file == nil {
		return
	}
	_ = b.file.Close()
	_ = os.Remove(b.file.Name()) // the spool directory is emptied at the next start anyway
}

// pushPayload is what a push's payload says that the server believes (B112): a request to fetch,
// and for GitHub the forced flag.
type pushPayload struct {
	Ref    string
	Before string
	After  string
	Forced bool
}

// isPush says whether the payload has a push's shape: ref, before and after.
func (p pushPayload) isPush() bool {
	return p.Ref != "" && p.Before != "" && p.After != ""
}

// decodePush reads the top-level ref, before, after and forced of a verified body with a streaming
// decoder, skipping every other value without holding it.
func decodePush(stored *storedBody) (pushPayload, error) {
	reader, err := stored.reader()
	if err != nil {
		return pushPayload{}, err
	}
	decoder := json.NewDecoder(reader)
	var push pushPayload
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return push, errors.New("the delivery is no JSON object")
	}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return push, fmt.Errorf("decode the delivery: %w", err)
		}
		key, _ := token.(string)
		if err := push.decodeField(decoder, key); err != nil {
			return push, err
		}
	}
	return push, nil
}

// decodeField takes one top-level value: the four the server reads, every other skipped.
func (p *pushPayload) decodeField(decoder *json.Decoder, key string) error {
	targets := map[string]any{"ref": &p.Ref, "before": &p.Before, "after": &p.After, "forced": &p.Forced}
	if target, read := targets[key]; read {
		if err := decoder.Decode(target); err != nil {
			return fmt.Errorf("decode the delivery's %s: %w", key, err)
		}
		return nil
	}
	return skipValue(decoder)
}

// skipValue reads one JSON value token by token, holding none of it.
func skipValue(decoder *json.Decoder) error {
	depth := 0
	for {
		token, err := decoder.Token()
		if err != nil {
			return fmt.Errorf("decode the delivery: %w", err)
		}
		switch token {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
		if depth == 0 {
			return nil
		}
	}
}

// replayState is one project's deliveries of the last hour, at most 10 000, oldest first out; a
// restart empties it, a rotation keeps it (the body's hash does not depend on the secret).
type replayState struct {
	seen  map[string]time.Time
	order []string
}

// replayed records a delivery and says whether it was seen within the hour.
func (s *WebhookService) replayed(project uuid.UUID, key string) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	now := s.now()
	state, found := s.replay[project]
	if !found {
		state = &replayState{seen: map[string]time.Time{}}
		s.replay[project] = state
	}
	for len(state.order) > 0 && (len(state.order) >= replayEntries || now.Sub(state.seen[state.order[0]]) > replayLifetime) {
		delete(state.seen, state.order[0])
		state.order = state.order[1:]
	}
	if at, seen := state.seen[key]; seen && now.Sub(at) <= replayLifetime {
		return true
	}
	state.seen[key] = now
	state.order = append(state.order, key)
	return false
}

// SpoolDirectory is the webhook's spool below the data directory (B112).
func SpoolDirectory(dataDirectory string) string {
	return filepath.Join(dataDirectory, "tmp", "hooks")
}
