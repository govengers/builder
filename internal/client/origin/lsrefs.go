package origin

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// ErrProtocol is an answer that is not what protocol version 2 says.
var ErrProtocol = errors.New("origin: answer outside git's protocol version 2")

// Ref is one ref the origin listed.
type Ref struct {
	Name string // refs/heads/<branch>
	ID   string // the object id, 40 hexadecimal digits
}

// ListRefs lists the origin's refs whose names begin with one of prefixes, through protocol
// version 2's ls-refs with one ref-prefix line each (B111). The answer counts against the
// session's bound like git's own. With no prefix it lists every ref.
func (s *Session) ListRefs(ctx context.Context, prefixes []string) ([]Ref, error) {
	if err := s.expectVersion2(ctx); err != nil {
		return nil, err
	}
	var command bytes.Buffer
	writePacket(&command, "command=ls-refs\n")
	writePacket(&command, "agent="+userAgent+"\n")
	command.WriteString("0001")
	for _, prefix := range prefixes {
		writePacket(&command, "ref-prefix "+prefix+"\n")
	}
	command.WriteString("0000")
	body, err := s.request(ctx, uploadPackRoute, &command)
	if err != nil {
		return nil, err
	}
	defer body.close()
	return readRefs(body)
}

// expectVersion2 reads the capability advertisement and checks that it offers ls-refs.
func (s *Session) expectVersion2(ctx context.Context) error {
	body, err := s.request(ctx, advertisementRoute, nil)
	if err != nil {
		return err
	}
	defer body.close()
	reader := newPacketReader(body)
	line, err := reader.next()
	if err != nil {
		return err
	}
	if line.data == "# service=git-upload-pack\n" { // a server's v0 preamble, kept by some in v2
		if line, err = reader.next(); err != nil || line.kind != packetFlush {
			return fmt.Errorf("%w: no flush after the service line", ErrProtocol)
		}
		if line, err = reader.next(); err != nil {
			return err
		}
	}
	if line.data != "version 2\n" {
		return fmt.Errorf("%w: the origin does not answer in version 2", ErrProtocol)
	}
	lsRefs := false
	for {
		line, err := reader.next()
		switch {
		case err != nil:
			return err
		case line.kind == packetFlush:
			if !lsRefs {
				return fmt.Errorf("%w: the origin offers no ls-refs", ErrProtocol)
			}
			return nil
		}
		capability := strings.TrimSuffix(line.data, "\n")
		name, value, _ := strings.Cut(capability, "=")
		switch {
		case name == "ls-refs":
			lsRefs = true
		case name == "object-format" && value != "sha1":
			return fmt.Errorf("%w: object format %s", ErrProtocol, printable(value))
		}
	}
}

// readRefs reads ls-refs' answer: one line per ref, then a flush.
func readRefs(body io.Reader) ([]Ref, error) {
	reader := newPacketReader(body)
	var refs []Ref
	for {
		line, err := reader.next()
		switch {
		case err != nil:
			return nil, err
		case line.kind == packetFlush:
			return refs, nil
		case line.kind != packetData:
			return nil, fmt.Errorf("%w: a special packet in ls-refs' answer", ErrProtocol)
		}
		id, rest, found := strings.Cut(strings.TrimSuffix(line.data, "\n"), " ")
		name, _, _ := strings.Cut(rest, " ") // attributes follow the name
		if !found || !isObjectID(id) || name == "" {
			return nil, fmt.Errorf("%w: ls-refs line %q", ErrProtocol, printable(line.data))
		}
		refs = append(refs, Ref{Name: name, ID: id})
	}
}

// answerBody is an answer the relay itself reads.
type answerBody struct {
	*watchedReader
	response *http.Response
	cancel   context.CancelFunc
}

func (b *answerBody) close() {
	b.stop()
	b.cancel()
	_ = b.response.Body.Close() // abandoned or read to its end
}

// request sends one of the two routes with protocol version 2 and checks the answer's head.
func (s *Session) request(ctx context.Context, route route, body io.Reader) (*answerBody, error) {
	requestContext, cancel := context.WithCancel(ctx)
	if body == nil {
		body = http.NoBody
	}
	upstream, err := http.NewRequestWithContext(requestContext, route.method, s.upstreamURL(route.path, route.query), body)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("origin: build the request: %w", err)
	}
	upstream.Header.Set("Git-Protocol", "version=2")
	if route.method == http.MethodPost {
		upstream.Header.Set("Content-Type", requestType)
		upstream.Header.Set("Accept", resultType)
	}
	s.authorize(upstream)
	response, err := s.relay.upstream.Do(upstream)
	if err != nil {
		cancel()
		return nil, s.failed(&UpstreamError{Err: err})
	}
	if err := s.checkAnswer(response, route); err != nil {
		_ = response.Body.Close() // refused before reading
		cancel()
		return nil, s.failed(err)
	}
	return &answerBody{watchedReader: s.watched(response.Body, cancel), response: response, cancel: cancel}, nil
}

// checkAnswer is the relay's check of an answer's status and head.
func (s *Session) checkAnswer(response *http.Response, route route) error {
	if response.StatusCode != http.StatusOK {
		return &StatusError{Status: response.StatusCode}
	}
	if contentType := response.Header.Get("Content-Type"); contentType != route.answerType {
		return s.refusal(route.wrongAnswer, "content type "+printable(contentType))
	}
	if encoding := response.Header.Get("Content-Encoding"); encoding != "" && encoding != "identity" {
		return s.refusal(ReasonEncoding, "content encoding "+printable(encoding))
	}
	return nil
}

// failed records err as the session's failure and returns it.
func (s *Session) failed(err error) error {
	s.fail(err)
	return err
}

// The kinds of a pkt-line (git's protocol-common documentation).
type packetKind int

const (
	packetData packetKind = iota
	packetFlush
	packetDelimiter
	packetResponseEnd
)

type packet struct {
	kind packetKind
	data string
}

// maximumPacket is a pkt-line's largest length, its four digits included.
const maximumPacket = 65520

type packetReader struct {
	reader *bufio.Reader
}

func newPacketReader(reader io.Reader) *packetReader {
	return &packetReader{reader: bufio.NewReader(reader)}
}

func (r *packetReader) next() (packet, error) {
	var head [4]byte
	if _, err := io.ReadFull(r.reader, head[:]); err != nil {
		return packet{}, packetError(err)
	}
	length, err := strconv.ParseUint(string(head[:]), 16, 16)
	if err != nil {
		return packet{}, fmt.Errorf("%w: a packet's length %q", ErrProtocol, printable(string(head[:])))
	}
	switch {
	case length == 0:
		return packet{kind: packetFlush}, nil
	case length == 1:
		return packet{kind: packetDelimiter}, nil
	case length == 2:
		return packet{kind: packetResponseEnd}, nil
	case length < 4 || length > maximumPacket:
		return packet{}, fmt.Errorf("%w: a packet's length %d", ErrProtocol, length)
	}
	data := make([]byte, length-4)
	if _, err := io.ReadFull(r.reader, data); err != nil {
		return packet{}, packetError(err)
	}
	if message, isError := strings.CutPrefix(string(data), "ERR "); isError {
		return packet{}, fmt.Errorf("%w: the origin answered: %s", ErrProtocol, printable(message))
	}
	return packet{kind: packetData, data: string(data)}, nil
}

// packetError keeps the relay's own failures and calls an early end a protocol error.
func packetError(err error) error {
	var refusal *RefusalError
	var upstream *UpstreamError
	if errors.As(err, &refusal) || errors.As(err, &upstream) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrProtocol, err)
}

func writePacket(buffer *bytes.Buffer, data string) {
	fmt.Fprintf(buffer, "%04x%s", len(data)+4, data)
}

func isObjectID(id string) bool {
	if len(id) != 40 {
		return false
	}
	for _, digit := range id {
		if !strings.ContainsRune("0123456789abcdef", digit) {
			return false
		}
	}
	return true
}

// printable keeps at most 200 bytes of text the origin chose, without control characters.
func printable(text string) string {
	var kept strings.Builder
	for _, character := range text {
		if kept.Len() >= 200 {
			break
		}
		if character >= ' ' && character != 0x7f {
			kept.WriteRune(character)
		}
	}
	return kept.String()
}
