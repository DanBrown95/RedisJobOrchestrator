package client

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMergePatch(t *testing.T) {
	// The examples from RFC 7396, appendix A, plus a few of our own.
	tests := []struct{ target, patch, want string }{
		{`{"a":"b"}`, `{"a":"c"}`, `{"a":"c"}`},
		{`{"a":"b"}`, `{"b":"c"}`, `{"a":"b","b":"c"}`},
		{`{"a":"b"}`, `{"a":null}`, `{}`},
		{`{"a":"b","b":"c"}`, `{"a":null}`, `{"b":"c"}`},
		{`{"a":["b"]}`, `{"a":"c"}`, `{"a":"c"}`},
		{`{"a":"c"}`, `{"a":["b"]}`, `{"a":["b"]}`},
		{`{"a":{"b":"c"}}`, `{"a":{"b":"d","c":null}}`, `{"a":{"b":"d"}}`},
		{`{"a":[{"b":"c"}]}`, `{"a":[1]}`, `{"a":[1]}`},
		{`["a","b"]`, `["c","d"]`, `["c","d"]`},
		{`{"a":"b"}`, `["c"]`, `["c"]`},
		{`{"a":"foo"}`, `null`, `null`},
		{`{"a":"foo"}`, `"bar"`, `"bar"`},
		{`{"e":null}`, `{"a":1}`, `{"e":null,"a":1}`},
		{`[1,2]`, `{"a":"b","c":null}`, `{"a":"b"}`},
		{`{}`, `{"a":{"bb":{"ccc":null}}}`, `{"a":{"bb":{}}}`},

		// No target at all: nulls in the patch are dropped.
		{``, `{"a":null,"b":1}`, `{"b":1}`},
		// Members the patch doesn't touch keep their exact values.
		{`{"big":12345678901234567890,"f":1.50}`, `{"x":true}`, `{"big":12345678901234567890,"f":1.50,"x":true}`},
	}
	for _, tt := range tests {
		got, err := mergePatch(json.RawMessage(tt.target), json.RawMessage(tt.patch))
		require.NoError(t, err, "%s + %s", tt.target, tt.patch)
		assert.JSONEq(t, tt.want, string(got), "%s + %s", tt.target, tt.patch)
	}

	got, err := mergePatch(json.RawMessage(`{"big":12345678901234567890}`), json.RawMessage(`{"x":1}`))
	require.NoError(t, err)
	assert.Contains(t, string(got), "12345678901234567890", "numbers aren't rounded through float64")
}
