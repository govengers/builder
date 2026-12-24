package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/replica"
)

// The routes a standby copies the leader's data directory over (design B166).
const (
	ReplicaChangesRoute   = replica.ChangesPath
	ReplicaStateRoute     = replica.StatePath
	ReplicaAdvertiseRoute = replica.RepositoriesPath + ":project/info/refs"
	ReplicaUploadRoute    = replica.RepositoriesPath + ":project/git-upload-pack"
	ReplicaFilesRoute     = replica.FilesPath + "*path"
)

const (
	// replicaLineDuration bounds the writing of one line of the feed to a follower that does not
	// read.
	replicaLineDuration = 30 * time.Second
	feedType            = "application/x-ndjson"
)

// CopyRepositories serve a follower's fetch. *git.Repositories satisfies it.
type CopyRepositories interface {
	AdvertiseCopy(ctx context.Context, project uuid.UUID, output io.Writer) error
	UploadCopy(ctx context.Context, project uuid.UUID, input io.Reader, output io.Writer) error
}

// ReplicaControllerOptions configures the ReplicaController; every field is required.
type ReplicaControllerOptions struct {
	Signer       *replica.Signer
	Feed         *replica.Feed
	Repositories CopyRepositories
	Files        *replica.Tree
	// Self is what this server is as a leader: its process's name and its epoch. A request signed
	// for another is refused.
	Self func() replica.Audience
}

// ReplicaController serves the leader's side of the copies to requests signed by another replica.
// Everything else is answered 404: the routes tell nothing about themselves, and a server without
// standbys does not register them.
type ReplicaController struct{ options ReplicaControllerOptions }

// NewReplicaController checks the options.
func NewReplicaController(options *ReplicaControllerOptions) (*ReplicaController, error) {
	if options == nil || options.Signer == nil || options.Feed == nil || options.Repositories == nil || options.Files == nil || options.Self == nil {
		return nil, errors.New("controller: ReplicaControllerOptions needs the Signer, the Feed, the Repositories, the Files and Self")
	}
	return &ReplicaController{options: *options}, nil
}

// Register adds the routes to the router, outside the API key's middleware.
func (c *ReplicaController) Register(router gin.IRouter) {
	router.GET(ReplicaChangesRoute, c.signed(c.changes))
	router.GET(ReplicaStateRoute, c.signed(c.state))
	router.GET(ReplicaAdvertiseRoute, c.signed(c.advertise))
	router.POST(ReplicaUploadRoute, c.signed(c.upload))
	router.GET(ReplicaFilesRoute, c.signed(c.file))
}

// signed admits a request another replica signed and lets it take its time. Only the one POST has
// a body, and nothing is read of a request without a signature of now.
func (c *ReplicaController) signed(handle func(ginContext *gin.Context, body []byte)) gin.HandlerFunc {
	return func(ginContext *gin.Context) {
		ctx := ginContext.Request.Context()
		connection := http.NewResponseController(ginContext.Writer)
		if !c.options.Signer.Signed(ginContext.Request) {
			writeRouteError(ginContext, livewire.NotFound())
			return
		}
		var body []byte
		var err error
		if ginContext.Request.Method == http.MethodPost {
			if err := connection.SetReadDeadline(time.Now().Add(agentObjectsRequestDuration)); err != nil {
				wideevent.FromContext(ctx).Err("replica.deadline_error", err)
			}
			body, err = io.ReadAll(http.MaxBytesReader(ginContext.Writer, ginContext.Request.Body, replica.MaximumRequestBytes))
		}
		if err != nil || !c.options.Signer.Verify(ginContext.Request, body, c.options.Self()) {
			writeRouteError(ginContext, livewire.NotFound())
			return
		}
		// The server's timeouts are for API requests: a feed lives as long as its connection, and a
		// pack or a file takes what it takes.
		if err := errors.Join(connection.SetReadDeadline(time.Time{}), connection.SetWriteDeadline(time.Now().Add(agentObjectsDuration))); err != nil {
			wideevent.FromContext(ctx).Err("replica.deadline_error", err)
		}
		handle(ginContext, body)
	}
}

// state answers what the leader says of its copies now.
func (c *ReplicaController) state(ginContext *gin.Context, _ []byte) {
	ginContext.Header("Cache-Control", "no-store")
	ginContext.JSON(http.StatusOK, c.options.Feed.State())
}

// changes sends the feed until the follower leaves, falls behind or the server's context ends.
func (c *ReplicaController) changes(ginContext *gin.Context, _ []byte) {
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	header := ginContext.Writer.Header()
	header.Set("Content-Type", feedType)
	header.Set("Cache-Control", "no-cache")
	ginContext.Status(http.StatusOK)
	connection := http.NewResponseController(ginContext.Writer)
	stop := atContextsEnd(ctx, func() {
		_ = connection.SetWriteDeadline(time.Now()) // a write nobody takes ends
	})
	defer stop()
	lines := json.NewEncoder(flushingWriter{ginContext.Writer})
	var sent int64
	err := c.options.Feed.Stream(ctx, func(line replica.Line) error {
		if err := connection.SetWriteDeadline(time.Now().Add(replicaLineDuration)); err != nil {
			return err
		}
		if err := lines.Encode(line); err != nil {
			return err
		}
		sent++
		return nil
	})
	we.Int64("replica.lines", sent)
	if ctx.Err() == nil {
		we.Failure(err)
	}
}

func (c *ReplicaController) advertise(ginContext *gin.Context, _ []byte) {
	project, ok := replicaProject(ginContext)
	if !ok || ginContext.Query("service") != uploadPackService {
		writeRouteError(ginContext, livewire.NotFound())
		return
	}
	streamPack(ginContext, uploadPackAdvertisementType, func(ctx context.Context, output io.Writer) error {
		return c.options.Repositories.AdvertiseCopy(ctx, project, output)
	})
}

func (c *ReplicaController) upload(ginContext *gin.Context, body []byte) {
	project, ok := replicaProject(ginContext)
	if !ok || ginContext.ContentType() != uploadPackRequestType {
		writeRouteError(ginContext, livewire.NotFound())
		return
	}
	ginContext.Request.Body = io.NopCloser(bytes.NewReader(body))
	request, err := readUploadRequest(ginContext)
	if err != nil || len(request) > replica.MaximumRequestBytes {
		writeRouteError(ginContext, livewire.Invalid(map[string]string{"body": "the request could not be read"}))
		return
	}
	streamPack(ginContext, uploadPackResultType, func(ctx context.Context, output io.Writer) error {
		return c.options.Repositories.UploadCopy(ctx, project, bytes.NewReader(request), output)
	})
}

func replicaProject(ginContext *gin.Context) (uuid.UUID, bool) {
	name, isRepository := strings.CutSuffix(ginContext.Param("project"), ".git")
	project, err := uuid.Parse(name)
	return project, isRepository && err == nil && project.String() == name
}

// file sends one copied file: its size ahead, its hash once all of it is out. A failure after
// that aborts the connection.
func (c *ReplicaController) file(ginContext *gin.Context, _ []byte) {
	name := strings.TrimPrefix(ginContext.Param("path"), "/")
	if ginContext.Request.URL.RawQuery == replica.HashQuery {
		c.hash(ginContext, name)
		return
	}
	file, size, err := c.options.Files.Open(name)
	if err != nil {
		writeRouteError(ginContext, fileError(err))
		return
	}
	defer func() { _ = file.Close() }() // read only
	header := ginContext.Writer.Header()
	header.Set("Content-Type", "application/octet-stream")
	header.Set("Trailer", replica.HashTrailer)
	header.Set(replica.SizeHeader, strconv.FormatInt(size, 10))
	ginContext.Status(http.StatusOK)
	ginContext.Writer.Flush()
	hash, err := replica.SendFile(ginContext.Writer, file, size)
	if err != nil {
		wideevent.FromContext(ginContext.Request.Context()).Failure(err)
		panic(http.ErrAbortHandler)
	}
	header.Set(replica.HashTrailer, hash)
}

// hash sends a copied file's sha256, for a follower that has one of the same length.
func (c *ReplicaController) hash(ginContext *gin.Context, name string) {
	hash, err := c.options.Files.Hash(name)
	if err != nil {
		writeRouteError(ginContext, fileError(err))
		return
	}
	ginContext.String(http.StatusOK, hash)
}

// fileError is 404 for a path that is no file here.
func fileError(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return livewire.NotFound()
	}
	return err
}
