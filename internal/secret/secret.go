// Package secret makes the credentials builder issues, API keys and push tokens, and their
// hashes. A credential is 32 random bytes behind a prefix that secret scanners recognise; its
// entropy needs no slow hash, so the database keeps its SHA-256 and a lookup is one index read.
// The released govengers/auth has no issued-key store yet (docs/dependencies.md).
package secret

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
)

// The prefixes of the credentials builder issues.
const (
	PrefixAPIKey    = "bld_"
	PrefixPushToken = "bldpush_"
)

// randomBytes is the entropy of a credential.
const randomBytes = 32

// Secret is a credential as issued: its text, shown once, and the hash the database keeps.
type Secret struct {
	Text string
	Hash []byte
}

// Generate makes a credential with the prefix.
func Generate(prefix string) (Secret, error) {
	random := make([]byte, randomBytes)
	if _, err := rand.Read(random); err != nil {
		return Secret{}, fmt.Errorf("generate a credential: %w", err)
	}
	text := prefix + base64.RawURLEncoding.EncodeToString(random)
	return Secret{Text: text, Hash: Hash(text)}, nil
}

// Hash is the SHA-256 of a presented credential, the key of its lookup.
func Hash(text string) []byte {
	sum := sha256.Sum256([]byte(text))
	return sum[:]
}

// Matches says whether a presented credential is the one of hash, compared in constant time.
func Matches(text string, hash []byte) bool {
	return len(hash) == sha256.Size && subtle.ConstantTimeCompare(Hash(text), hash) == 1
}
