package service

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// maximumPushFieldBytes bounds the value of ref, before or after: a branch's ref or a commit's id
// is short, and a longer one is no push the server takes.
const maximumPushFieldBytes = 1024

// maximumPushKeyBytes bounds a top-level key the scanner compares; a longer one is skipped.
const maximumPushKeyBytes = 16

// simpleEscapes are the characters a one-letter escape stands for.
var simpleEscapes = map[byte]byte{'"': '"', '\\': '\\', '/': '/', 'b': '\b', 'f': '\f', 'n': '\n', 'r': '\r', 't': '\t'}

// errPushSyntax is a body whose JSON the scanner cannot read, or a field over its bound.
var errPushSyntax = errors.New("the delivery is no push the server reads")

// pushScanner reads a delivery's top-level ref, before, after and forced while the body streams
// through the HMACs (B112): it holds at most one bounded field value and nothing of any other
// value, so an unverified body costs no memory beyond the reader's buffer and no disk. What it
// read counts only once the signature verified.
type pushScanner struct {
	reader *bufio.Reader
	push   pushPayload
}

// scanPush reads the top-level object of a push; any other shape, or a field over its bound, is
// errPushSyntax, or the reader's error.
func scanPush(reader *bufio.Reader) (pushPayload, error) {
	scanner := &pushScanner{reader: reader}
	err := scanner.object()
	return scanner.push, err
}

func (s *pushScanner) object() error {
	if err := s.expect('{'); err != nil {
		return err
	}
	next, err := s.peek()
	if err != nil {
		return err
	}
	if next == '}' {
		_, err = s.next()
		return err
	}
	for {
		key, err := s.key()
		if err != nil {
			return err
		}
		if err := s.expect(':'); err != nil {
			return err
		}
		if err := s.field(key); err != nil {
			return err
		}
		separator, err := s.next()
		switch {
		case err != nil:
			return err
		case separator == '}':
			return nil
		case separator != ',':
			return errPushSyntax
		}
	}
}

// field takes the value of one top-level key: the four the server reads, every other skipped.
func (s *pushScanner) field(key string) error {
	next, err := s.peek()
	if err != nil {
		return err
	}
	targets := map[string]*string{"ref": &s.push.Ref, "before": &s.push.Before, "after": &s.push.After}
	// The last of duplicate keys counts, as with encoding/json; a value of another kind empties it.
	if target, read := targets[key]; read {
		*target = ""
		if next == '"' {
			_, _ = s.next()
			value, err := s.text(maximumPushFieldBytes)
			*target = validUTF8(value)
			return err
		}
	}
	if key == "forced" {
		s.push.Forced = false
		if next == 't' || next == 'f' {
			literal, err := s.literal()
			s.push.Forced = literal == "true"
			return err
		}
	}
	return s.skip()
}

// key reads an object's key; one over maximumPushKeyBytes answers empty, which names no field.
func (s *pushScanner) key() (string, error) {
	if err := s.expect('"'); err != nil {
		return "", err
	}
	key, err := s.text(maximumPushKeyBytes)
	if errors.Is(err, errPushSyntax) && key == "" {
		return "", s.skipText()
	}
	return key, err
}

// text reads a string after its opening quote, at most bound bytes of it decoded; past the bound it
// answers errPushSyntax with nothing kept.
func (s *pushScanner) text(bound int) (string, error) {
	var value []byte
	for {
		character, err := s.reader.ReadByte()
		if err != nil {
			return "", err
		}
		switch {
		case character == '"':
			return string(value), nil
		case character == '\\':
			if value, err = s.escaped(value); err != nil {
				return "", err
			}
		case character < 0x20:
			return "", errPushSyntax
		default:
			value = append(value, character)
		}
		if len(value) > bound {
			return "", errPushSyntax
		}
	}
}

// escaped appends the character an escape after its backslash stands for.
func (s *pushScanner) escaped(value []byte) ([]byte, error) {
	character, err := s.reader.ReadByte()
	if err != nil {
		return value, err
	}
	if replacement, found := simpleEscapes[character]; found {
		return append(value, replacement), nil
	}
	if character != 'u' {
		return value, errPushSyntax
	}
	unit, err := s.codeUnit()
	if err != nil {
		return value, err
	}
	code := rune(unit)
	if utf16.IsSurrogate(code) {
		code = s.pair(code)
	}
	return utf8.AppendRune(value, code), nil
}

// pair completes a surrogate with the escape that follows it; a lone one stands for U+FFFD and
// leaves what follows, as with encoding/json.
func (s *pushScanner) pair(high rune) rune {
	next, err := s.reader.Peek(6)
	if err != nil || next[0] != '\\' || next[1] != 'u' {
		return unicode.ReplacementChar
	}
	low, err := strconv.ParseUint(string(next[2:]), 16, 16)
	if err != nil {
		return unicode.ReplacementChar
	}
	code := utf16.DecodeRune(high, rune(low))
	if code != unicode.ReplacementChar {
		_, _ = s.reader.Discard(6)
	}
	return code
}

// validUTF8 replaces every byte that is no valid UTF-8 with U+FFFD, as encoding/json does.
func validUTF8(value string) string {
	if utf8.ValidString(value) {
		return value
	}
	fixed := make([]byte, 0, len(value)+8)
	for index := 0; index < len(value); {
		code, size := utf8.DecodeRuneInString(value[index:])
		if code == utf8.RuneError && size == 1 {
			fixed = utf8.AppendRune(fixed, unicode.ReplacementChar)
		} else {
			fixed = append(fixed, value[index:index+size]...)
		}
		index += size
	}
	return string(fixed)
}

func (s *pushScanner) codeUnit() (uint16, error) {
	digits := make([]byte, 4)
	if _, err := io.ReadFull(s.reader, digits); err != nil {
		return 0, err
	}
	unit, err := strconv.ParseUint(string(digits), 16, 16)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", errPushSyntax, err)
	}
	return uint16(unit), nil
}

// skipText reads a string after its opening quote and keeps none of it.
func (s *pushScanner) skipText() error {
	for {
		character, err := s.reader.ReadByte()
		switch {
		case err != nil:
			return err
		case character == '"':
			return nil
		case character == '\\':
			if _, err := s.reader.ReadByte(); err != nil {
				return err
			}
		}
	}
}

// skip reads one value of any kind and keeps none of it.
func (s *pushScanner) skip() error {
	depth := 0
	for {
		character, err := s.next()
		if err != nil {
			return err
		}
		switch character {
		case '"':
			err = s.skipText()
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		default:
			if depth == 0 {
				_ = s.reader.UnreadByte()
				_, err = s.literal()
			}
		}
		if err != nil || depth <= 0 {
			return err
		}
	}
}

// literal reads a number, true, false or null, up to the byte that ends it, of any length; it
// keeps at most the length of "false", and answers empty for a longer one (a number, never kept).
func (s *pushScanner) literal() (string, error) {
	var literal []byte
	long := false
	for {
		character, err := s.reader.ReadByte()
		if err != nil {
			return "", err
		}
		if character == ',' || character == '}' || character == ']' || isSpace(character) {
			if long {
				literal = nil
			}
			return string(literal), s.reader.UnreadByte()
		}
		if len(literal) == len("false") {
			long = true
			continue
		}
		literal = append(literal, character)
	}
}

// next answers the next byte that is no white space.
func (s *pushScanner) next() (byte, error) {
	for {
		character, err := s.reader.ReadByte()
		if err != nil || !isSpace(character) {
			return character, err
		}
	}
}

// peek answers the next byte that is no white space without reading it.
func (s *pushScanner) peek() (byte, error) {
	character, err := s.next()
	if err != nil {
		return 0, err
	}
	return character, s.reader.UnreadByte()
}

func (s *pushScanner) expect(want byte) error {
	character, err := s.next()
	if err != nil {
		return err
	}
	if character != want {
		return errPushSyntax
	}
	return nil
}

func isSpace(character byte) bool {
	return character == ' ' || character == '\t' || character == '\n' || character == '\r'
}
