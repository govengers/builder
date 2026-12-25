// Package netfailtest serves over TLS with a certificate that can be swapped for one nobody
// trusts and that names another host, as of a proxy that answers before it has loaded the
// server's.
package netfailtest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Server is a TLS test server. Every answer closes its connection, so each request has a
// handshake of its own.
type Server struct {
	*httptest.Server
	strangers  atomic.Int32
	handshakes atomic.Int32
}

// New answers a started Server, closed with the test.
func New(test testing.TB, handler http.Handler) *Server {
	test.Helper()
	stranger := certificate(test)
	server := &Server{Server: httptest.NewUnstartedServer(handler)}
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS12, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		server.handshakes.Add(1)
		if server.strangers.Add(-1) < 0 {
			return nil, nil //nolint:nilnil // the server's own configuration
		}
		return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{stranger}}, nil
	}}
	server.Config.SetKeepAlivesEnabled(false)
	server.StartTLS()
	test.Cleanup(server.Close)
	return server
}

// Stranger has the next count handshakes present the certificate nobody trusts.
func (s *Server) Stranger(count int) { s.strangers.Store(int32(count)) } //nolint:gosec // G115: a test's few

// Handshakes counts the handshakes begun.
func (s *Server) Handshakes() int { return int(s.handshakes.Load()) }

// Roots trusts the server's own certificate.
func (s *Server) Roots() *x509.CertPool {
	roots := x509.NewCertPool()
	roots.AddCert(s.Certificate())
	return roots
}

// Authority is the server's own certificate as PEM, for a program that reads it from a file.
func (s *Server) Authority() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
}

func certificate(test testing.TB) tls.Certificate {
	test.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(test, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "default.example.com"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: []string{"default.example.com"}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(test, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}
