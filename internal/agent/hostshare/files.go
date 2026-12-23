package hostshare

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// Files are the files between agents (design B144): an assignment puts files of its run through
// the server and reads them back on whatever host, by their sha256.
type Files interface {
	// Put reads a regular file only, never through a link at path; what the directories of path
	// and destination are is the caller's to confine.
	//
	// Put gives the run the file at path under name, a clean relative path, and answers its sha256.
	Put(ctx context.Context, assignment uuid.UUID, name, path string, executable bool) (string, error)
	// Get writes the run's file of the hash to destination, replacing what is there; nothing is
	// written unless every byte of it arrived and its hash is the one asked for.
	Get(ctx context.Context, assignment uuid.UUID, sha256, destination string, executable bool) error
}

// The failures of a transfer a caller tells apart; anything else is the server's refusal.
var (
	// ErrNoFile is a file the run has none of, or an assignment the agent holds no longer.
	ErrNoFile = errors.New("hostshare: the server has no such file for the assignment")
	// ErrFileMismatch is bytes that do not have the hash they were asked by or sent as.
	ErrFileMismatch = errors.New("hostshare: the file does not have its hash")
	// ErrFileTooLarge is a file over the server's bound, or one that takes the run's files over it.
	ErrFileTooLarge = errors.New("hostshare: the file is over the server's bound")
	// ErrNoServerRoom is a server without the disk space for the file.
	ErrNoServerRoom = errors.New("hostshare: the server has no room for the file")
)

// filesPath is the server's route of the files below BUILDER_URL.
const filesPath = "/api/v1/agents/blobs/"

const (
	// fileStall ends a transfer in which no byte moved for this long, its answer awaited alike.
	fileStall = 90 * time.Second
	// fileContinueWait is how long a Put waits for the server to ask for the bytes, which it does
	// not when it has them.
	fileContinueWait = 30 * time.Second
	fileRetryFirst   = time.Second
	fileRetryCap     = 30 * time.Second
)

// ServerFilesOptions configure NewServerFiles: ServerURL is BUILDER_URL, Key the agent's key.
type ServerFilesOptions struct {
	ServerURL string
	Key       string
	// Stall and RetryFirst are fileStall and fileRetryFirst when zero.
	Stall      time.Duration
	RetryFirst time.Duration
}

// serverFiles is Files over the server's routes, one transfer per hash at a time.
type serverFiles struct {
	base       *url.URL
	key        string
	client     *http.Client
	stall      time.Duration
	retryFirst time.Duration
	// turns are the hashes with a transfer running or waiting.
	turnsMutex sync.Mutex
	turns      map[string]*fileTurn
}

// fileTurn is one hash's turn: its slot, and how many hold or wait for it.
type fileTurn struct {
	slot  chan struct{}
	users int
}

// NewServerFiles checks the options and builds the client: no proxy of the environment, no
// redirect.
func NewServerFiles(options *ServerFilesOptions) (Files, error) {
	if options == nil || options.ServerURL == "" || options.Key == "" {
		return nil, errors.New("hostshare: the files need the ServerURL and the Key")
	}
	base, err := parseServerURL(options.ServerURL)
	if err != nil {
		return nil, err
	}
	transport := serverTransport()
	transport.ExpectContinueTimeout = fileContinueWait
	transport.DisableCompression = true
	files := &serverFiles{
		turns: map[string]*fileTurn{}, base: base, key: options.Key, stall: options.Stall, retryFirst: options.RetryFirst,
		client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	if files.stall == 0 {
		files.stall = fileStall
	}
	if files.retryFirst == 0 {
		files.retryFirst = fileRetryFirst
	}
	return files, nil
}

// Put implements Files.
func (f *serverFiles) Put(ctx context.Context, assignment uuid.UUID, name, path string, executable bool) (string, error) {
	hash, size, err := hashFile(path)
	if err != nil {
		return "", fmt.Errorf("hostshare: put %q: %w", name, err)
	}
	query := url.Values{"assignment": {assignment.String()}, "name": {name}, "executable": {strconv.FormatBool(executable)}}
	err = f.transfer(ctx, hash, func(ctx context.Context, moved func()) error {
		return f.upload(ctx, hash, query, localFile{path: path, size: size}, moved)
	})
	if err != nil {
		return "", fmt.Errorf("hostshare: put %q: %w", name, err)
	}
	return hash, nil
}

// Get implements Files.
func (f *serverFiles) Get(ctx context.Context, assignment uuid.UUID, hash, destination string, executable bool) error {
	query := url.Values{"assignment": {assignment.String()}}
	err := f.transfer(ctx, hash, func(ctx context.Context, moved func()) error {
		return f.download(ctx, hash, query, localFile{path: destination, executable: executable}, moved)
	})
	if err != nil {
		return fmt.Errorf("hostshare: get %s: %w", hash, err)
	}
	return nil
}

// transfer runs attempt in the hash's turn until it succeeds, fails for good or ctx ends:
// ErrUnavailable is tried again, with a growing wait. attempt's ctx ends when nothing moved for
// the stall window; moved restarts it.
func (f *serverFiles) transfer(ctx context.Context, hash string, attempt func(ctx context.Context, moved func()) error) error {
	release, err := f.admit(ctx, hash)
	if err != nil {
		return err
	}
	defer release()
	wait := f.retryFirst
	for {
		bounded, cancel := context.WithCancel(ctx)
		stalled := time.AfterFunc(f.stall, cancel)
		err := attempt(bounded, func() { stalled.Reset(f.stall) })
		stalled.Stop()
		cancel()
		if !errors.Is(err, ErrUnavailable) || ctx.Err() != nil {
			return err
		}
		wideevent.FromContext(ctx).Err("files.retried", err)
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, ctx.Err())
		}
		wait = min(2*wait, fileRetryCap)
	}
}

// admit waits, until ctx ends, for the hash's turn and answers its release; the last user's takes
// the turn away.
func (f *serverFiles) admit(ctx context.Context, hash string) (func(), error) {
	f.turnsMutex.Lock()
	turn := f.turns[hash]
	if turn == nil {
		turn = &fileTurn{slot: make(chan struct{}, 1)}
		f.turns[hash] = turn
	}
	turn.users++
	f.turnsMutex.Unlock()
	leave := func() {
		f.turnsMutex.Lock()
		defer f.turnsMutex.Unlock()
		if turn.users--; turn.users == 0 {
			delete(f.turns, hash)
		}
	}
	select {
	case turn.slot <- struct{}{}:
		return func() { <-turn.slot; leave() }, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

// upload sends the file once; the server reads none of it when it has the hash.
func (f *serverFiles) upload(ctx context.Context, hash string, query url.Values, source localFile, moved func()) error {
	body := io.ReadCloser(http.NoBody)
	if source.size > 0 {
		file, err := openRegular(source.path)
		if err != nil {
			return err
		}
		body = movingBody{Reader: io.LimitReader(file, source.size), Closer: file, moved: moved}
	}
	response, err := f.send(ctx, hash, outgoing{method: http.MethodPut, query: query, body: body, size: source.size})
	if err != nil {
		return err
	}
	return response.Body.Close()
}

// download reads the file once into a temporary file beside destination and renames it over.
func (f *serverFiles) download(ctx context.Context, hash string, query url.Values, destination localFile, moved func()) (err error) {
	response, err := f.send(ctx, hash, outgoing{method: http.MethodGet, query: query, body: http.NoBody})
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }() // read to its end, or given up
	file, err := os.CreateTemp(filepath.Dir(destination.path), ".get-*")
	if err != nil {
		return err
	}
	kept := false
	defer func() {
		if !kept {
			err = errors.Join(err, os.Remove(file.Name()))
		}
	}()
	digest := sha256.New()
	received := &movingBody{Reader: response.Body, moved: moved}
	written := &writeFailure{writer: io.MultiWriter(file, digest)}
	_, err = io.Copy(written, received)
	mode := os.FileMode(0o644)
	if destination.executable {
		mode = 0o755
	}
	if err == nil {
		err = file.Chmod(mode)
	}
	err = errors.Join(err, file.Close())
	switch {
	case err != nil && written.err == nil:
		return fmt.Errorf("%w: %w", ErrUnavailable, err) // the answer was cut
	case err != nil:
		return err
	case hex.EncodeToString(digest.Sum(nil)) != hash:
		return ErrFileMismatch
	}
	if err := os.Rename(file.Name(), destination.path); err != nil {
		return err
	}
	kept = true
	return nil
}

// localFile is a file of the agent's host: its size for one that is sent, whether it is run as a
// program for one that is received.
type localFile struct {
	path       string
	size       int64
	executable bool
}

// outgoing is one request on the files' route.
type outgoing struct {
	method string
	query  url.Values
	body   io.ReadCloser
	size   int64
}

// send makes one request and names its failure; the answer of a success is the caller's to close.
func (f *serverFiles) send(ctx context.Context, hash string, asked outgoing) (*http.Response, error) {
	target := serverPath(f.base, filesPath+url.PathEscape(hash))
	target.RawQuery = asked.query.Encode()
	request, err := http.NewRequestWithContext(ctx, asked.method, target.String(), asked.body)
	if err != nil {
		return nil, errors.Join(err, asked.body.Close())
	}
	request.SetBasicAuth("agent", f.key)
	request.ContentLength = asked.size
	if asked.size > 0 {
		request.Header.Set("Expect", "100-continue")
	}
	response, err := f.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if response.StatusCode == http.StatusOK || response.StatusCode == http.StatusCreated {
		return response, nil
	}
	_ = response.Body.Close() // the status says it all
	switch status := response.StatusCode; {
	case status == http.StatusNotFound:
		return nil, ErrNoFile
	case status == http.StatusUnprocessableEntity:
		return nil, ErrFileMismatch
	case status == http.StatusRequestEntityTooLarge:
		return nil, ErrFileTooLarge
	case status == http.StatusInsufficientStorage:
		return nil, ErrNoServerRoom
	case status >= http.StatusInternalServerError:
		return nil, fmt.Errorf("%w: status %d", ErrUnavailable, status)
	default:
		return nil, fmt.Errorf("hostshare: the server refused the file with status %d", status)
	}
}

// openRegular opens the regular file at path: a sandbox's job may have made it, so no link is
// followed out of its directories and no pipe blocks the open.
func openRegular(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0) //nolint:gosec // G304: the caller's file, a regular one alone
	if err != nil {
		return nil, err
	}
	information, err := file.Stat()
	if err == nil && !information.Mode().IsRegular() {
		err = fmt.Errorf("%s is no regular file", path)
	}
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

// hashFile answers the sha256 and size of the file at path.
func hashFile(path string) (string, int64, error) {
	file, err := openRegular(path)
	if err != nil {
		return "", 0, err
	}
	digest := sha256.New()
	size, err := io.Copy(digest, file)
	if err := errors.Join(err, file.Close()); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(digest.Sum(nil)), size, nil
}

// movingBody tells moved of every read that brought bytes.
type movingBody struct {
	io.Reader
	io.Closer
	moved func()
}

func (b movingBody) Read(data []byte) (int, error) {
	read, err := b.Reader.Read(data)
	if read > 0 {
		b.moved()
	}
	return read, err
}

// writeFailure keeps its writer's failure, which a copy does not tell from its reader's.
type writeFailure struct {
	writer io.Writer
	err    error
}

func (w *writeFailure) Write(data []byte) (int, error) {
	written, err := w.writer.Write(data)
	w.err = errors.Join(w.err, err)
	return written, err
}
