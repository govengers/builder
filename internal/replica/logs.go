package replica

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// What this server's copy of a log lacks, another replica may have (B163): a standby's copy of an
// ended log, or the part a former leader took of one that was open. All are asked at once, for the
// bytes from an offset on, and the longest answer is taken.

// The query of a file's path that asks for the bytes of a log from an offset on, at most a length.
const (
	fromQuery   = "from"
	lengthQuery = "length"
)

// ByteRange is a range of a file: from an offset on, at most a length.
type ByteRange struct{ From, Length int64 }

// ByteRangeOf reads the range a request asks for of a file, nil for the whole file.
func ByteRangeOf(query url.Values) (*ByteRange, error) {
	if !query.Has(fromQuery) && !query.Has(lengthQuery) {
		return nil, nil //nolint:nilnil // no range is the whole file
	}
	from, fromError := strconv.ParseInt(query.Get(fromQuery), 10, 64)
	length, lengthError := strconv.ParseInt(query.Get(lengthQuery), 10, 64)
	if err := errors.Join(fromError, lengthError); err != nil || from < 0 || length < 0 {
		return nil, fmt.Errorf("replica: %q is no range of a file", query.Encode())
	}
	return &ByteRange{From: from, Length: length}, nil
}

// Count is how many bytes of a file of size the range has.
func (r ByteRange) Count(size int64) int64 { return max(0, min(r.Length, size-r.From)) }

// LogSources are the other replicas as a source of logs; both fields are required.
type LogSources struct {
	Signer *Signer
	// Peers are the other replicas that live now, each with the epoch of the record.
	Peers func(ctx context.Context) ([]Leader, error)
}

// LogBytes answers what the replica with the longest copy of one generation of a log has of it
// from offset from on, at most length bytes. All are asked at once and ctx bounds them all: one
// that does not answer within it is left out. An error is that of replicas that failed where none
// had a byte.
func (s *LogSources) LogBytes(ctx context.Context, log uuid.UUID, generation, from, length int64) ([]byte, error) {
	if length <= 0 {
		return nil, nil
	}
	peers, err := s.Peers(ctx)
	if err != nil {
		return nil, fmt.Errorf("replica: the replicas to ask for a log: %w", err)
	}
	ctx, enough := context.WithCancel(ctx)
	defer enough()
	type answer struct {
		bytes []byte
		err   error
	}
	answers := make(chan answer, len(peers))
	for _, peer := range peers {
		go func() {
			bytes, err := s.ask(ctx, peer, logFile(log, generation), from, length)
			answers <- answer{bytes, err}
		}()
	}
	var (
		longest  []byte
		failures []error
	)
	// Every asking ends with ctx: all are waited for, none outlives the call.
	for range peers {
		got := <-answers
		if got.err != nil {
			failures = append(failures, got.err)
		} else if len(got.bytes) > len(longest) {
			longest = got.bytes
		}
		if int64(len(longest)) == length {
			enough() // no other can have more
		}
	}
	if len(longest) > 0 {
		return longest, nil
	}
	return nil, errors.Join(failures...)
}

// logFile is the path of one generation of a log below the data directory, as runlog names it.
func logFile(log uuid.UUID, generation int64) string {
	name := "log"
	if generation > 1 {
		name += "." + strconv.FormatInt(generation, 10)
	}
	return path.Join("runs", log.String(), name)
}

// ask asks one replica; nothing and no error where it does not have the log. An answer whose
// length is not what the size it names leaves of the range is thrown away.
func (s *LogSources) ask(ctx context.Context, peer Leader, name string, from, length int64) ([]byte, error) {
	address, err := url.Parse(peer.Address)
	if err != nil || address.Host == "" {
		return nil, fmt.Errorf("replica: the address %q of a replica is no URL", peer.Address)
	}
	target := address.JoinPath(FilesPath, name)
	target.RawQuery = url.Values{fromQuery: {strconv.FormatInt(from, 10)}, lengthQuery: {strconv.FormatInt(length, 10)}}.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("replica: ask for %s: %w", name, err)
	}
	client := &http.Client{Transport: s.Signer.transport(Audience{Name: peer.Name, Epoch: peer.Epoch}, logStall), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("replica: ask for %s: %w", name, err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode == http.StatusNotFound && response.Header.Get(NotHereHeader) != "" {
		return nil, nil
	}
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("replica: the log %s: status %d", name, response.StatusCode)
	}
	size, err := strconv.ParseInt(response.Header.Get(SizeHeader), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("replica: the log %s: no size", name)
	}
	want := ByteRange{From: from, Length: length}.Count(size)
	// One buffer of what was said, never more than was asked for: nothing grows with what comes.
	bytes := make([]byte, want)
	if got, err := io.ReadFull(response.Body, bytes); err != nil {
		return nil, fmt.Errorf("replica: the log %s: %d bytes where %d were said: %w", name, got, want, err)
	}
	if more, _ := io.ReadFull(response.Body, make([]byte, 1)); more > 0 {
		return nil, fmt.Errorf("replica: the log %s: more than the %d bytes said", name, want)
	}
	return bytes, nil
}

// logStall ends an answer that brings no byte, where the caller's context set no nearer end.
const logStall = 10 * time.Second
