package replica

import (
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/govengers/auth/seal"
)

const (
	// signatureHeader carries `<unix seconds> <nonce> <mac>`.
	signatureHeader = "Builder-Replica-Signature"
	// signatureAge is how far a request's time may be from the receiver's.
	signatureAge = time.Minute
	// keyInfo separates the key of these requests from every other one derived of SEAL_KEYS.
	keyInfo = "builder replica request v1"
	// MaximumRequestBytes bounds a signed request's body: a fetch names every ref's tip it has.
	MaximumRequestBytes = 8 << 20
)

// Audience is the leader a request is for: the name of its process and its epoch.
type Audience struct {
	Name  string
	Epoch int64
}

// Signer signs the requests between replicas with HMAC-SHA256 over the installation, the leader
// asked (name and epoch), method, path, query, body hash, time and nonce, and admits each
// signature once. Every such request only reads. The keys are derived of SEAL_KEYS: the first
// signs, every one is accepted, so a key is rotated as SEAL_KEYS rotates.
type Signer struct {
	keys         [][]byte
	installation string
	now          func() time.Time

	mutex sync.Mutex
	// seen are the nonces admitted, until their signature is too old to be admitted anyway.
	seen   map[string]time.Time
	pruned time.Time
}

// NewSigner derives the keys for one installation; now is time.Now when nil.
func NewSigner(keys []seal.Key, installation string, now func() time.Time) (*Signer, error) {
	if installation == "" {
		return nil, errors.New("replica: the installation's id is required")
	}
	if len(keys) == 0 {
		return nil, errors.New("replica: SEAL_KEYS is required: the requests between replicas are signed under it")
	}
	signer := &Signer{installation: installation, now: now, seen: map[string]time.Time{}}
	if signer.now == nil {
		signer.now = time.Now
	}
	for _, key := range keys {
		derived, err := hkdf.Key(sha256.New, key.Secret, nil, keyInfo, sha256.Size)
		if err != nil {
			return nil, fmt.Errorf("replica: derive the key %s: %w", key.ID, err)
		}
		signer.keys = append(signer.keys, derived)
	}
	return signer, nil
}

// Sign puts the signature of the request and its body, for the leader asked, on the request.
func (s *Signer) Sign(request *http.Request, body []byte, asked Audience) {
	moment, nonce := strconv.FormatInt(s.now().Unix(), 10), rand.Text()
	request.Header.Set(signatureHeader, moment+" "+nonce+" "+hex.EncodeToString(s.mac(s.keys[0], asked, request, body, moment+"\n"+nonce)))
}

// Signed says whether the request claims a signature of now, before anything of it is read.
func (s *Signer) Signed(request *http.Request) bool {
	_, _, ok := s.claimed(request)
	return ok
}

// claimed reads the request's signature header: its fields and when it says it was signed.
func (s *Signer) claimed(request *http.Request) ([]string, time.Time, bool) {
	fields := strings.Fields(request.Header.Get(signatureHeader))
	if len(fields) != 3 {
		return nil, time.Time{}, false
	}
	seconds, err := strconv.ParseInt(fields[0], 10, 64)
	signed := time.Unix(seconds, 0)
	return fields, signed, err == nil && s.now().Sub(signed).Abs() <= signatureAge
}

// Verify says whether the request and its body carry a signature of one of the keys, of now, for
// this installation and for self, that was not admitted before.
func (s *Signer) Verify(request *http.Request, body []byte, self Audience) bool {
	fields, signed, ok := s.claimed(request)
	if !ok {
		return false
	}
	signature, err := hex.DecodeString(fields[2])
	if err != nil {
		return false
	}
	now := s.now()
	for _, key := range s.keys {
		if hmac.Equal(signature, s.mac(key, self, request, body, fields[0]+"\n"+fields[1])) {
			return s.admit(fields[1], now, signed.Add(signatureAge))
		}
	}
	return false
}

// admit takes a nonce once.
func (s *Signer) admit(nonce string, now, until time.Time) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if _, used := s.seen[nonce]; used {
		return false
	}
	// Once in a while: a first copy asks for every file, and each request would walk them all.
	if now.Sub(s.pruned) > signatureAge/4 {
		s.pruned = now
		for old, end := range s.seen {
			if now.After(end) {
				delete(s.seen, old)
			}
		}
	}
	s.seen[nonce] = until
	return true
}

// mac is over everything a request is for and, last, its stamp: its time and nonce.
func (s *Signer) mac(key []byte, audience Audience, request *http.Request, body []byte, stamp string) []byte {
	sum := sha256.Sum256(body)
	hash := hmac.New(sha256.New, key)
	_, _ = io.WriteString(hash, strings.Join([]string{ // a hash takes every write
		s.installation, audience.Name, strconv.FormatInt(audience.Epoch, 10), request.Method, request.URL.EscapedPath(), request.URL.RawQuery, hex.EncodeToString(sum[:]), stamp,
	}, "\n"))
	return hash.Sum(nil)
}
