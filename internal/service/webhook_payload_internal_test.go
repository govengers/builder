package service

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTheScannerReadsAPushsFieldsAndKeepsNothingElse(t *testing.T) {
	t.Parallel()
	for name, testCase := range map[string]struct {
		body string
		want pushPayload
		err  bool
	}{
		"plain":     {body: `{"ref":"r","before":"b","after":"a","forced":true}`, want: pushPayload{Ref: "r", Before: "b", After: "a", Forced: true}},
		"escapes":   {body: `{"ref":"a\"b\\c\/d\nä😀","forced":false}`, want: pushPayload{Ref: "a\"b\\c/d\nä😀"}},
		"nested":    {body: `{"x":{"ref":"inner","y":["}",{"z":"]"}]},"ref":"outer"}`, want: pushPayload{Ref: "outer"}},
		"long key":  {body: `{"` + strings.Repeat("k", 100) + `":"v","ref":"r"}`, want: pushPayload{Ref: "r"}},
		"not text":  {body: `{"ref":12,"after":"a"}`, want: pushPayload{After: "a"}},
		"empty":     {body: `{}`},
		"too long":  {body: `{"ref":"` + strings.Repeat("r", maximumPushFieldBytes+1) + `"}`, err: true},
		"no object": {body: `"ref"`, err: true},
		"truncated": {body: `{"ref":"r"`, err: true},
		"control":   {body: "{\"ref\":\"a\x01\"}", err: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			push, err := scanPush(bufio.NewReader(strings.NewReader(testCase.body)))
			if testCase.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, testCase.want, push)
		})
	}
}

// gitHubPush is a push delivery shaped as GitHub sends one (abridged values, every kind of field).
const gitHubPush = `{
  "ref": "refs/heads/main",
  "before": "6113728f27ae82c7b1a177c8d03f9e96e0adf246",
  "after": "59b20b8d5c6ff8d09518454d4dd8b7a30f095ab5",
  "repository": {"id": 186853002, "name": "repo", "full_name": "owner/repo", "private": false,
    "owner": {"name": "owner", "login": "owner", "id": 21031067}, "html_url": "https://example.com/owner/repo",
    "description": null, "fork": false, "created_at": 1557933565, "pushed_at": 1557933657, "size": 0,
    "topics": [], "default_branch": "main", "master_branch": "main"},
  "pusher": {"name": "owner", "email": "owner@example.com"},
  "sender": {"login": "owner", "id": 21031067, "type": "User", "site_admin": false},
  "created": false, "deleted": false, "forced": false, "base_ref": null,
  "compare": "https://example.com/owner/repo/compare/6113728f27ae...59b20b8d5c6f",
  "commits": [{"id": "59b20b8d5c6ff8d09518454d4dd8b7a30f095ab5", "tree_id": "f9d2a07e9488b91af2641b26b9407fe22a451433",
    "distinct": true, "message": "Update README.md\n\nwith a \"quoted\" line and a \\ backslash",
    "timestamp": "2019-05-15T15:20:41Z", "url": "https://example.com/owner/repo/commit/59b20b8",
    "author": {"name": "Owner", "email": "owner@example.com", "username": "owner"},
    "added": [], "removed": [], "modified": ["README.md"]}],
  "head_commit": {"id": "59b20b8d5c6ff8d09518454d4dd8b7a30f095ab5", "message": "Update README.md"}
}`

// FuzzScanPush holds the scanner to encoding/json: on any body encoding/json decodes as an object,
// ref, before, after and forced are what encoding/json reads for those top-level keys (within the
// fields' bound); on any body it neither panics nor reads past the body.
func FuzzScanPush(f *testing.F) {
	for _, seed := range []string{
		gitHubPush,
		`{"ref":"r","before":"b","after":"a","forced":true}`,
		`{"ref":"a\"b\\c\/d\nä😀","forced":false}`,
		`{"ref":"\ud800x","after":"\udc00A","before":"\ud83dA"}`,
		`{"x":{"ref":"inner","y":["}",{"z":"]"}]},"ref":"outer"}`,
		`{"ref":"first","ref":12,"forced":true,"forced":"yes"}`,
		`{"ref":"escaped key","after":null}`,
		"{\"ref\":\"\xff\xfe invalid utf-8\"}",
		`{"ref":"` + strings.Repeat("r", maximumPushFieldBytes+1) + `"}`,
		` {} `, `[]`, `"ref"`, `{"ref":"r"`, `{"ref":"r",}`, `{"a":1e400,"b":-0.0,"c":[[[]]]}`,
		`{"size":` + strings.Repeat("1", 70) + `,"ref":"r","forced":true}`,
		`{"ref":"r","n":1` + strings.Repeat("0", 64) + `e-3,"after":"a"}`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		source := &countingReader{reader: bytes.NewReader(body)}
		push, err := scanPush(bufio.NewReader(source))
		require.LessOrEqual(t, source.read, len(body), "the scanner reads no byte past the body")
		for _, field := range []string{push.Ref, push.Before, push.After} {
			require.LessOrEqual(t, len(field), 3*maximumPushFieldBytes, "a field holds at most its bound")
		}
		var object map[string]json.RawMessage
		if json.Unmarshal(body, &object) != nil {
			return // no object for encoding/json: the scanner only must not panic
		}
		var want pushPayload
		longest := 0
		for key, target := range map[string]*string{"ref": &want.Ref, "before": &want.Before, "after": &want.After} {
			var text string
			if json.Unmarshal(object[key], &text) == nil {
				*target = text
				longest = max(longest, len(text))
			}
		}
		_ = json.Unmarshal(object["forced"], &want.Forced)
		switch {
		case longest*3 <= maximumPushFieldBytes:
			require.NoError(t, err, "a body encoding/json decodes")
			require.Equal(t, want, push)
		case longest > 3*maximumPushFieldBytes:
			require.Error(t, err, "a field over its bound")
		}
	})
}

// countingReader counts the bytes read from it.
type countingReader struct {
	reader io.Reader
	read   int
}

func (r *countingReader) Read(buffer []byte) (int, error) {
	read, err := r.reader.Read(buffer)
	r.read += read
	return read, err
}
