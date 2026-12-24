package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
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
	ReplicaHandoverRoute  = replica.HandoverPath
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
	// Leading says whether this server leads now: only a leader tells the feed and its state, a
	// standby serves what it has to the one that leads.
	Leading func() bool
	// Confirm commits that this server leads now, which a paused one does not know by itself.
	Confirm func(ctx context.Context) error
	// Period bounds what is said by the leading period it is said in: the context ends with its
	// loss.
	Period func(ctx context.Context) (context.Context, context.CancelFunc)
}

// ReplicaController serves the leader's side of the copies to requests signed by another replica.
// Everything else is answered 404: the routes tell nothing about themselves, and a server without
// standbys does not register them.
type ReplicaController struct{ options ReplicaControllerOptions }

// NewReplicaController checks the options.
func NewReplicaController(options *ReplicaControllerOptions) (*ReplicaController, error) {
	if options == nil || options.Signer == nil || options.Feed == nil || options.Repositories == nil || options.Files == nil || options.Self == nil || options.Leading == nil || options.Confirm == nil || options.Period == nil {
		return nil, errors.New("controller: ReplicaControllerOptions needs the Signer, the Feed, the Repositories, the Files, Self, Leading, Confirm and Period")
	}
	return &ReplicaController{options: *options}, nil
}

// Register adds the routes to the router, outside the API key's middleware.
func (c *ReplicaController) Register(router gin.IRouter) {
	router.GET(ReplicaChangesRoute, c.signed(c.leading(c.changes)))
	router.GET(ReplicaStateRoute, c.signed(c.leading(c.state)))
	router.POST(ReplicaHandoverRoute, c.signed(c.leading(c.handover)))
	router.GET(ReplicaAdvertiseRoute, c.signed(c.advertise))
	router.POST(ReplicaUploadRoute, c.signed(c.upload))
	router.GET(ReplicaFilesRoute, c.signed(c.file))
}

// signed admits a request another replica signed and lets it take its time. Only a POST has a
// body, and nothing is read of a request without a signature of now.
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

// leading serves a route on a leader only.
func (c *ReplicaController) leading(handle func(ginContext *gin.Context, body []byte)) func(*gin.Context, []byte) {
	return func(ginContext *gin.Context, body []byte) {
		if !c.options.Leading() {
			writeRouteError(ginContext, livewire.NotFound())
			return
		}
		handle(ginContext, body)
	}
}

// handover takes a standby's word that it has everything before the mark of that value: 404 for a
// value nothing waits for.
func (c *ReplicaController) handover(ginContext *gin.Context, body []byte) {
	if !c.options.Feed.Acknowledge(string(body)) {
		writeRouteError(ginContext, livewire.NotFound())
		return
	}
	ginContext.Status(http.StatusNoContent)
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
	if query := ginContext.Request.URL.RawQuery; query == replica.HashQuery || query == replica.VouchedHashQuery {
		c.hash(ginContext, name, query == replica.VouchedHashQuery)
		return
	}
	asked, err := replica.ByteRangeOf(ginContext.Request.URL.Query())
	if err != nil {
		writeRouteError(ginContext, livewire.NotFound())
		return
	}
	file, size, err := c.options.Files.Open(name)
	if err != nil {
		writeFileError(ginContext, err)
		return
	}
	defer func() { _ = file.Close() }() // read only
	if asked != nil {
		sendRange(ginContext, file, size, *asked)
		return
	}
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

// sendRange sends the bytes of a copied file from an offset on, at most length of them, with the
// file's size ahead. A log may grow meanwhile: what the size said is what is sent, and one that
// shrank aborts the connection.
func sendRange(ginContext *gin.Context, file *os.File, size int64, asked replica.ByteRange) {
	count := asked.Count(size)
	header := ginContext.Writer.Header()
	header.Set("Content-Type", "application/octet-stream")
	header.Set("Content-Length", strconv.FormatInt(count, 10))
	header.Set(replica.SizeHeader, strconv.FormatInt(size, 10))
	ginContext.Status(http.StatusOK)
	if _, err := io.CopyN(ginContext.Writer, io.NewSectionReader(file, asked.From, count), count); err != nil {
		wideevent.FromContext(ginContext.Request.Context()).Failure(err)
		panic(http.ErrAbortHandler)
	}
}

// hash sends a copied file's sha256, for a follower that has one of the same length. vouched
// asks for this server's word with it, taken after the hash, which may have taken long.
func (c *ReplicaController) hash(ginContext *gin.Context, name string, vouched bool) {
	hash, err := c.options.Files.Hash(name)
	if err != nil {
		writeFileError(ginContext, err)
		return
	}
	if vouched && !c.vouches(ginContext.Request.Context()) {
		ginContext.Status(http.StatusConflict)
		return
	}
	ginContext.String(http.StatusOK, hash)
}

// vouches says whether this server leads and has everything now: the confirmation is committed
// first, and only then, still in the same leading period, both are asked.
func (c *ReplicaController) vouches(ctx context.Context) bool {
	period, release := c.options.Period(ctx)
	defer release()
	if err := c.options.Confirm(period); err != nil {
		wideevent.FromContext(ctx).Err("replica.confirm_error", err)
		return false
	}
	return c.options.Leading() && c.options.Feed.State().Complete && period.Err() == nil
}

// writeFileError answers 404 for a path that is no file here, and says in a header that it is the
// file that is missing: every refusal is a 404 too.
func writeFileError(ginContext *gin.Context, err error) {
	if errors.Is(err, fs.ErrNotExist) {
		ginContext.Header(replica.NotHereHeader, "1")
		err = livewire.NotFound()
	}
	writeRouteError(ginContext, err)
}
