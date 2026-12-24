package replica

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// What a new leader lacks of the files between agents it fetches from the other replicas (B166):
// the record says what there is, not a window of time.

// Wanted is one file the record names.
type Wanted struct {
	Name string
	Size int64
	Run  uuid.UUID
}

// FillOptions are what a Fill needs; all are required.
type FillOptions struct {
	Files  *Tree
	Signer *Signer
	// Record is asked right before a fetch whether the file is still named.
	Record Record
	// Peers are the other replicas that live now, each with the epoch of the record.
	Peers func(ctx context.Context) ([]Leader, error)
	// Fetched is told of each file that is here now.
	Fetched func(name string, size int64)
	// From Until on a file is asked for only where a living replica was never asked for it.
	Until time.Time
	// Asked keeps, per file, the replicas that were asked for it, each as it was; Fill writes it.
	// A file the disk here did not take has no entry: what was asked before says nothing of it.
	Asked map[string]string
	// Room is the data volume's ledger, and Floor what a fetch leaves free of it, as the
	// follower's copies do.
	Room  Room
	Floor int64
	// Stall ends a transfer that brings no byte.
	Stall time.Duration

	// clients are one per replica, kept until Close.
	mutex sync.Mutex
	// refused are, by file, the replicas that said in the running Fill that they lack it.
	refused map[string]string
	clients map[Leader]*http.Client
}

// Close closes the connections to the replicas.
func (o *FillOptions) Close() {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	for _, client := range o.clients {
		client.CloseIdleConnections()
	}
	o.clients = nil
}

func (o *FillOptions) client(peer Leader) *http.Client {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	client, found := o.clients[peer]
	if !found {
		client = &http.Client{Transport: o.Signer.transport(Audience{Name: peer.Name, Epoch: peer.Epoch}, o.Stall), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		if o.clients == nil {
			o.clients = map[Leader]*http.Client{}
		}
		o.clients[peer] = client
	}
	return client
}

// errNotWritten is a file this disk did not take.
var errNotWritten = errors.New("replica: the file could not be written here")

// errUnasked is a file no replica was asked for, since the record did not answer.
var errUnasked = errors.New("replica: the record was not asked")

// Missing answers which of the named files are not here with their size. It reads the tree once,
// not each name for itself.
func Missing(files *Tree, named []Wanted) ([]Wanted, error) {
	listed, err := files.List()
	if err != nil {
		return nil, err
	}
	here := make(map[string]int64, len(listed))
	for _, file := range listed {
		here[file.Path] = file.Size
	}
	var missing []Wanted
	for _, wanted := range named {
		if size, found := here[wanted.Name]; !found || size != wanted.Size {
			missing = append(missing, wanted)
		}
	}
	return missing, nil
}

// Filled is what one Fill came to: Left is still to be asked for, since some living replica has
// not answered about it, Fetched is here now, every replica said it does not have Absent, and the
// disk here did not take Unwritten (no room above its floor, or a failed write), though a replica
// may well have it.
type Filled struct{ Left, Fetched, Absent, Unwritten []Wanted }

// AskedAll says whether every one of peers was asked for the file.
func (o *FillOptions) AskedAll(name string, peers []Leader) bool {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	asked, ever := o.Asked[name]
	for _, peer := range peers {
		if !strings.Contains(asked+" ", " "+peer.Name+" ") {
			return false
		}
	}
	return ever
}

// RefusedAll says whether every one of peers said in the last Fill that it does not have the
// file.
func (o *FillOptions) RefusedAll(name string, peers []Leader) bool {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	for _, peer := range peers {
		if !strings.Contains(o.refused[name]+" ", " "+peer.Name+" ") {
			return false
		}
	}
	return true
}

// filesNamed bounds the files an error of Fill names.
const filesNamed = 100

// notTaken names the files the disk here did not take, the first filesNamed of them.
func notTaken(files []Wanted, last error) error {
	if len(files) < 2 {
		return last
	}
	named := make([]string, 0, filesNamed-1) // the last failure names one more
	for _, file := range files[:min(len(files), filesNamed-1)] {
		named = append(named, file.Name)
	}
	return fmt.Errorf("replica: %d files not taken, of them %s: %w", len(files), strings.Join(named, ", "), last)
}

// Fill asks the other replicas once for each missing file, copiesAtOnce at a time. An error is of
// the last failure.
func Fill(ctx context.Context, options *FillOptions, missing []Wanted) (Filled, error) {
	peers, err := options.Peers(ctx)
	if err != nil {
		return Filled{Left: missing}, err
	}
	var (
		filled           Filled
		mutex            sync.Mutex
		running          sync.WaitGroup
		failures, onDisk error
	)
	places := make(chan struct{}, copiesAtOnce)
	options.mutex.Lock()
	options.refused = map[string]string{}
	options.mutex.Unlock()
	for _, wanted := range missing {
		places <- struct{}{}
		skip := ctx.Err() != nil || (!time.Now().Before(options.Until) && options.AskedAll(wanted.Name, peers))
		if skip {
			<-places
			mutex.Lock()
			filled.Left = append(filled.Left, wanted)
			mutex.Unlock()
			continue
		}
		running.Go(func() {
			defer func() { <-places }()
			found, err := options.one(ctx, peers, wanted)
			mutex.Lock()
			defer mutex.Unlock()
			switch {
			case errors.Is(err, model.ErrNoRoom) || errors.Is(err, errNotWritten):
				filled.Unwritten, onDisk = append(filled.Unwritten, wanted), err
			case err != nil:
				filled.Left, failures = append(filled.Left, wanted), err
			case found:
				filled.Fetched = append(filled.Fetched, wanted)
			default:
				filled.Absent = append(filled.Absent, wanted)
			}
		})
	}
	running.Wait()
	// what is wrong here, before what a replica did
	return filled, cmp.Or(notTaken(filled.Unwritten, onDisk), failures)
}

// one brings one file from the first replica that has it. found is false without an error for a
// file the record names no more or every replica said it does not have; the former counts as here.
func (o *FillOptions) one(ctx context.Context, peers []Leader, wanted Wanted) (found bool, err error) {
	named, err := o.Record.Named(ctx, []string{wanted.Name})
	if err != nil {
		return false, fmt.Errorf("%w: %w", errUnasked, err)
	}
	if !named[wanted.Name] {
		return true, nil
	}
	// it may have come another way since the comparison: an upload, say; a disk that cannot say
	// fails the write below
	if size, here, err := o.Files.Size(wanted.Name); err == nil && here && size == wanted.Size {
		return true, nil
	}
	release, err := o.Room.ReserveAbove(wanted.Size, o.Floor)
	if err != nil {
		o.forget(wanted.Name)
		return false, fmt.Errorf("replica: no room for %s: %w", wanted.Name, err)
	}
	defer release()
	o.note(wanted.Name, "")
	var unanswered []error
	for _, peer := range peers {
		if ctx.Err() != nil {
			unanswered = append(unanswered, ctx.Err())
			break
		}
		err := o.fetch(ctx, peer, wanted)
		if errors.Is(err, errNotWritten) {
			// no other replica changes what this disk does
			o.forget(wanted.Name)
			return false, fmt.Errorf("replica: the file %s: %w", wanted.Name, err)
		}
		if ctx.Err() == nil { // a fetch the period's end cut asked nobody
			o.note(wanted.Name, peer.Name)
		}
		if err == nil {
			o.Fetched(wanted.Name, wanted.Size)
			return true, nil
		}
		if errors.Is(err, errNotThere) {
			o.refuse(wanted.Name, peer.Name)
		} else {
			unanswered = append(unanswered, err)
		}
	}
	return false, errors.Join(unanswered...)
}

// note keeps that the replica of that name was asked for the file; an empty name only that the
// file was up to be asked for, of however many there are.
func (o *FillOptions) note(name, peer string) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	asked := o.Asked[name]
	if peer != "" && !strings.Contains(asked+" ", " "+peer+" ") {
		asked += " " + peer
	}
	o.Asked[name] = asked
}

func (o *FillOptions) refuse(name, peer string) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.refused[name] += " " + peer
}

func (o *FillOptions) forget(name string) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	delete(o.Asked, name)
}

// fetch copies one file from a replica: it takes its place only with the size the record names and
// the hash its path names.
func (o *FillOptions) fetch(ctx context.Context, peer Leader, wanted Wanted) error {
	address, err := url.Parse(peer.Address)
	if err != nil || address.Host == "" {
		return fmt.Errorf("replica: the address %q of a replica is no URL", peer.Address)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address.JoinPath(FilesPath, wanted.Name).String(), nil)
	if err != nil {
		return fmt.Errorf("replica: ask for %s: %w", wanted.Name, err)
	}
	response, err := o.client(peer).Do(request)
	if err != nil {
		return fmt.Errorf("replica: ask for %s: %w", wanted.Name, err)
	}
	defer func() { _ = response.Body.Close() }()
	switch response.StatusCode {
	case http.StatusOK:
	default:
		// Only a replica that read the request says it lacks the file: a refused signature, an old
		// epoch and a clock that is off are answered 404 too, without the header.
		if response.StatusCode == http.StatusNotFound && response.Header.Get(NotHereHeader) != "" {
			return errNotThere
		}
		return fmt.Errorf("replica: the file %s: status %d", wanted.Name, response.StatusCode)
	}
	var theirs error // what the replica sent was wrong; any other failure is this disk's
	err = o.Files.Put(wanted.Name, func(output io.Writer) error {
		hash, here := sha256.New(), &noted{writer: output}
		read, err := io.Copy(io.MultiWriter(here, hash), io.LimitReader(response.Body, wanted.Size+1))
		switch sum := hex.EncodeToString(hash.Sum(nil)); {
		case here.err != nil:
			return here.err
		case err != nil:
			theirs = err
		case read != wanted.Size || sum != path.Base(wanted.Name):
			theirs = fmt.Errorf("replica: the file %s arrived cut or changed: %d of %d bytes", wanted.Name, read, wanted.Size)
		}
		return theirs
	})
	if err != nil && theirs == nil {
		return fmt.Errorf("%w: %w", errNotWritten, err)
	}
	return err
}

// noted keeps the error of its writer, which io.Copy answers like one of the reader.
type noted struct {
	writer io.Writer
	err    error
}

func (n *noted) Write(data []byte) (int, error) {
	written, err := n.writer.Write(data)
	n.err = cmp.Or(n.err, err)
	return written, err //nolint:wrapcheck // the writer's own
}
