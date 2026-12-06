package service

import (
	"bufio"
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
