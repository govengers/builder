package replica

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// relay signs git's requests: a fetch computes its own bodies, so it fetches from a listener on
// loopback, under a path only this process knows, that signs each request on its way to the
// leader.
type relay struct {
	server *http.Server
	served sync.WaitGroup
	url    string
}

func startRelay(ctx context.Context, leader *url.URL, transport http.RoundTripper) (*relay, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("replica: listen for git: %w", err)
	}
	prefix := "/" + rand.Text() + "/"
	proxy := &httputil.ReverseProxy{
		Transport: transport, FlushInterval: -1, ErrorLog: log.New(io.Discard, "", 0), // git reports what fails
		Rewrite: func(request *httputil.ProxyRequest) {
			target := leader.JoinPath(RepositoriesPath, strings.TrimPrefix(request.In.URL.Path, prefix))
			target.RawQuery = request.In.URL.RawQuery
			request.Out.URL, request.Out.Host = target, ""
		},
	}
	created := &relay{url: "http://" + listener.Addr().String() + prefix, server: &http.Server{
		ReadHeaderTimeout: time.Minute, ErrorLog: log.New(io.Discard, "", 0),
		Handler: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if !strings.HasPrefix(request.URL.Path, prefix) || strings.Contains(request.URL.Path, "..") {
				http.NotFound(writer, request)
				return
			}
			proxy.ServeHTTP(writer, request)
		}),
	}}
	created.served.Go(func() {
		if err := created.server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			_ = listener.Close() // the fetches fail and say so
		}
	})
	return created, nil
}

// repository is the URL git fetches a project's repository from.
func (r *relay) repository(project uuid.UUID) string { return r.url + project.String() + ".git" }

func (r *relay) close() {
	_ = r.server.Close() // the fetches ended with the session
	r.served.Wait()
}
