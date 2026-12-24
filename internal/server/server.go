// Package server builds builder's HTTP side: the gin router with its recovery, the wide-event
// middleware and the request metrics, the health routes, the API behind the API key with
// livewire's REST routes and socket, and the livewire Observer and StartUnit that turn the
// engine's outcomes into metrics and one wide event per socket or background unit of work
// (LOG-001, LOG-004).
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	authginadapter "github.com/govengers/auth/ginadapter"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/ginadapter"
	telemetryginadapter "github.com/govengers/telemetry/ginadapter"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	wideeventginadapter "github.com/govengers/wide-event-logger/ginadapter"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
)

// SocketPath is the route of the live socket.
const SocketPath = controller.BasePath + "/socket"

// VersionPath answers the running version, unauthenticated (OBS-002).
const VersionPath = controller.BasePath + "/version"

// Namespace prefixes every metric of builder.
const Namespace = "builder"

// probes are the health routes: no wide event and no request metrics (LAY-004).
var probes = []string{health.LivenessRoute, health.ReadinessRoute}

// Options configures the router; every field is required but Public, Agents, Authenticated, UI,
// TrustedOrigins and Available. Public mounts routes on the router's root outside the API key,
// with the wide events and the request metrics of every route: the git remote, which takes HTTP
// basic authentication with a run's push token (design B64). Authenticated mounts routes beside
// livewire's, behind the API key or the session: the log stream (B72). UI serves every GET outside
// the API, the session and the git routes: the embedded UI (internal/web, DEP-001); without it
// those paths answer 404 too. Available, when set, answers an error while the server cannot serve
// the API (a server that does not lead its installation, B81): every route but the health routes,
// the version, the agents' socket and the UI's files answers 503 then, the sign-in and the session
// included; sockets already open stay.
type Options struct {
	Engine         *livewire.Engine
	Authentication *authentication.Authentication
	Emitter        wideevent.Emitter
	Metrics        prometheus.Registerer
	Health         *health.Health
	Version        string
	Public         func(router gin.IRouter)
	// Agents mounts the agents' socket (B82) before the check of the leadership: a server that
	// does not lead closes an agent's dial with 4503 instead of answering 503.
	Agents        func(router gin.IRouter)
	Authenticated func(router gin.IRouter)
	UI            http.Handler
	// TrustedOrigins are the origins (ALLOWED_ORIGINS) a browser's write and socket may come from
	// besides the server's own.
	TrustedOrigins []string
	Available      func() error
	// Fence, when set, bounds a request's database work by the leadership (B81): a pause ends
	// its context. A socket's upgrade is not fenced: the socket outlives a pause, its units are
	// fenced one by one (NewUnitStarter).
	Fence func(ctx context.Context) (context.Context, context.CancelFunc)
}

// serverPaths are the paths the UI never answers: an unknown path at or below them is a JSON 404.
var serverPaths = []string{"/api", "/auth", "/git"}

// version is the body of VersionPath.
type version struct {
	Version string `json:"version"`
}

// NewRouter builds the router of the API; it fails without one of its options or when the
// request metrics are registered already.
func NewRouter(options *Options) (*gin.Engine, error) {
	if options == nil || options.Engine == nil || options.Authentication == nil || options.Emitter == nil || options.Metrics == nil || options.Health == nil {
		return nil, errors.New("server: Options needs the Engine, the Authentication, the Emitter, the Metrics and the Health")
	}
	wideEvents, err := wideEventMiddleware(options.Emitter, options.Version)
	if err != nil {
		return nil, err
	}
	// The socket and the log stream are left out: their request lives as long as the socket,
	// which livewire's prometheusadapter and the log's reader gauge measure. A request that
	// panics counts as 500.
	requestMetrics, err := telemetryginadapter.NewMetricsMiddleware(&telemetryginadapter.MetricsOptions{
		Registerer: options.Metrics, Namespace: Namespace, SkipRoutes: append([]string{SocketPath, controller.LogRoute, controller.UnitLogRoute, controller.BuildLogRoute}, probes...),
	})
	if err != nil {
		return nil, err
	}
	crossOrigin, err := newCrossOrigin(options.TrustedOrigins)
	if err != nil {
		return nil, err
	}
	router := gin.New()
	// The metrics are outside CutAnswers: a cut answer counts as the failed request it is.
	router.Use(recovery(), requestMetrics, controller.CutAnswers(), wideEvents, countQueries, crossOrigin)
	router.NoRoute(notFound(options.UI))
	telemetryginadapter.RegisterHealthRoutes(router, options.Health)
	router.GET(VersionPath, func(ginContext *gin.Context) { ginContext.JSON(http.StatusOK, version{Version: options.Version}) })
	if options.Agents != nil {
		options.Agents(router)
	}
	if options.Available != nil {
		router.Use(available(options.Available, options.Fence, options.UI))
	}
	// A browser's sign-in with a key and its session (docs/ui.md), outside the API's key; after
	// Available: a sign-in reads the keys and the sessions.
	authginadapter.RegisterRoutes(router, options.Authentication.Routes())
	if options.Public != nil {
		options.Public(router)
	}
	api := router.Group("", authginadapter.Middleware(options.Authentication.Middleware))
	if options.Authenticated != nil {
		options.Authenticated(api)
	}
	if err := ginadapter.RegisterRoutes(api, &ginadapter.Options{Engine: options.Engine}); err != nil {
		return nil, err
	}
	socket := ginadapter.SocketHandler(options.Engine)
	// Outside the authentication: the engine's IdentitySource names the socket, and a gone key
	// gets 4401 instead of a refused handshake. The socket's units of work get events of their
	// own (NewUnitStarter), so nothing writes to the upgrade's event after it was emitted (LOG-008).
	router.GET(SocketPath, func(ginContext *gin.Context) {
		ginContext.Request = ginContext.Request.WithContext(wideevent.NewContext(ginContext.Request.Context(), nil))
		socket(ginContext)
	})
	return router, nil
}

// wideEventMiddleware is the one event of every request, the probes' left out.
func wideEventMiddleware(emitter wideevent.Emitter, version string) (gin.HandlerFunc, error) {
	return wideeventginadapter.NewMiddleware(&wideeventginadapter.Options{
		Emitter:   emitter,
		SkipPaths: probes,
		PreEnricher: func(we *wideevent.Event, _ *gin.Context) {
			we.String("service.version", version) // OBS-002
		},
	})
}

// notFound answers what no route serves: a GET or HEAD outside the server's own paths is the UI's
// (registered last, API-010), anything else the one error body.
func notFound(ui http.Handler) gin.HandlerFunc {
	return func(ginContext *gin.Context) {
		request := ginContext.Request
		if servesUI(ui, request) {
			ginContext.Status(http.StatusOK) // gin presets 404 for what no route serves
			ui.ServeHTTP(ginContext.Writer, request)
			return
		}
		writeError(ginContext, livewire.NotFound())
	}
}

// isServerPath says whether path names the server's own routes, however it is written: cleaned
// and in any case, so neither "//api/x", "/x/../api" nor "/API" reaches the UI.
func isServerPath(raw string) bool {
	path := cleanPath(raw)
	for _, prefix := range serverPaths {
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			return true
		}
	}
	return false
}

// servesUI says whether the UI answers request: a GET or HEAD outside the server's own paths.
func servesUI(ui http.Handler, request *http.Request) bool {
	return ui != nil && (request.Method == http.MethodGet || request.Method == http.MethodHead) && !isServerPath(request.URL.Path)
}

// available answers 503 while the server cannot serve, and fences every request but a socket's
// upgrade, before authentication, which reads the record too; the error is recorded on the
// request's wide event. A request for the UI's files passes: they are embedded, and a page that
// loads during a pause shows the 503 of its first API request with a retry. A fenced request that
// ran into a pause and failed (a mutation whose commit's outcome is unknown pauses the server, and
// one the pause cut) answers the same 503 instead of its server error (pauseWriter).
func available(check func() error, fence func(ctx context.Context) (context.Context, context.CancelFunc), ui http.Handler) gin.HandlerFunc {
	return func(ginContext *gin.Context) {
		if servesUI(ui, ginContext.Request) {
			ginContext.Next() // the UI's files read no record; the page's own requests get the 503
			return
		}
		err := check()
		if err == nil {
			if fence != nil && !websocket.IsWebSocketUpgrade(ginContext.Request) {
				fenced, release := fence(ginContext.Request.Context())
				defer release()
				ginContext.Request = ginContext.Request.WithContext(fenced)
				ginContext.Writer = &pauseWriter{ResponseWriter: ginContext.Writer, request: ginContext.Request}
			}
			ginContext.Next()
			return
		}
		wideevent.FromContext(ginContext.Request.Context()).Err("server.unavailable", err)
		_, body := livewire.ResponseFor(err)
		ginContext.Header("Retry-After", retryAfterSeconds)
		ginContext.AbortWithStatusJSON(http.StatusServiceUnavailable, body)
	}
}

// retryAfterSeconds is what a 503 of a server that does not lead tells a client to wait: short,
// since another server leads within seconds.
const retryAfterSeconds = "1"

// pauseWriter answers a server error of a request that ran into a pause with the 503 and
// Retry-After every request of a paused server gets, never as final (B81): a mutation whose
// commit's outcome is unknown may have committed, and one the pause cut can be tried again; the
// client retries and learns the outcome then (B131). Whether the request ran into a pause is its
// own fence's word (the cause leadership.ErrNotLeading on its context), whenever it answers: a
// handler that outlasts the pause and answers after the resume is still the pause's, and a 5xx of
// a request the pause never touched stays as written, a panic's too. A 4xx, and an answer whose
// header already went out (a stream that then fails), pass as written.
type pauseWriter struct {
	gin.ResponseWriter
	request *http.Request
	// replaced says the answer is the 503: the handler's own status and body are dropped.
	replaced bool
}

func (w *pauseWriter) WriteHeader(status int) {
	err := context.Cause(w.request.Context())
	if status < http.StatusInternalServerError || w.replaced || w.Written() || !errors.Is(err, leadership.ErrNotLeading) {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	w.replaced = true
	wideevent.FromContext(w.request.Context()).Err("server.unavailable", err).Int("server.replaced_status", status)
	_, body := livewire.ResponseFor(err)
	encoded, encodeErr := json.Marshal(body)
	if encodeErr != nil {
		encoded = []byte(`{"code":"internal"}`)
	}
	header := w.Header()
	header.Del("Content-Length")
	header.Set("Content-Type", "application/json; charset=utf-8")
	header.Set("Retry-After", retryAfterSeconds)
	w.ResponseWriter.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.ResponseWriter.Write(encoded)
}

// Unwrap is the writer it wraps: http.ResponseController reaches the connection through it (a
// push's read deadlines, B81), as through gin's own.
func (w *pauseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *pauseWriter) Write(data []byte) (int, error) {
	if w.replaced {
		return len(data), nil // the handler's body of the error it answered is dropped
	}
	return w.ResponseWriter.Write(data)
}

func (w *pauseWriter) WriteString(data string) (int, error) {
	if w.replaced {
		return len(data), nil
	}
	return w.ResponseWriter.WriteString(data)
}

// recovery answers a panic with the one error body and prints nothing, so no header or API key
// reaches a log (LOG-009); the wide-event middleware inside it recorded the panic.
func recovery() gin.HandlerFunc {
	return func(ginContext *gin.Context) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			if err, isError := recovered.(error); isError && errors.Is(err, http.ErrAbortHandler) {
				panic(recovered)
			}
			if !ginContext.Writer.Written() {
				writeError(ginContext, fmt.Errorf("panic: %v", recovered))
			}
			ginContext.Abort()
		}()
		ginContext.Next()
	}
}

// writeError answers the one error body (API-001).
func writeError(ginContext *gin.Context, err error) {
	status, body := livewire.ResponseFor(err)
	ginContext.AbortWithStatusJSON(status, body)
}

// countQueries records the queries of a request on its wide event (db.*, LOG-004).
func countQueries(ginContext *gin.Context) {
	we := wideevent.FromContext(ginContext.Request.Context())
	if we == nil {
		ginContext.Next()
		return
	}
	ctx, queries := database.CountQueries(ginContext.Request.Context())
	ginContext.Request = ginContext.Request.WithContext(ctx)
	ginContext.Next()
	queries.Record(we)
}
