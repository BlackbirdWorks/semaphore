package slogkit_test

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const msgOnly = `"msg":"m"}`

// Attributes given to With under a group: an empty attribute is dropped, an inline group is inlined, as log/slog does.
func TestWithGroupAttrsShapes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		format string
		want   string
		with   []slog.Attr
	}{
		{
			name: "empty attr json", format: protocol.FormatJSON, with: []slog.Attr{{}},
			want: msgOnly,
		},
		{
			name: "nil error json", format: protocol.FormatJSON, with: []slog.Attr{slogkit.Err(nil)},
			want: msgOnly,
		},
		{
			name: "empty attr logfmt", format: logfmt, with: []slog.Attr{{}},
			want: `msg=m` + "\n",
		},
		{
			name: "inline group json", format: protocol.FormatJSON,
			with: []slog.Attr{slog.Group("", slog.String("k", "v"))},
			want: `"msg":"m","g.k":"v"}`,
		},
		{
			name: "inline group logfmt", format: logfmt,
			with: []slog.Attr{slog.Group("", slog.String("k", "v"))},
			want: `msg=m g.k=v` + "\n",
		},
		{
			name: "inline group inside an inline group", format: protocol.FormatJSON,
			with: []slog.Attr{slog.Group("", slog.Group("", slog.Int("a", 1)), slog.Int("b", 2))},
			want: `"msg":"m","g.a":1,"g.b":2}`,
		},
		{
			name: "named group with an empty child", format: protocol.FormatJSON,
			with: []slog.Attr{{Key: "x", Value: slog.GroupValue(slog.Attr{}, slog.Int("a", 1))}},
			want: `"msg":"m","g.x.a":1}`,
		},
		{
			name: "empty named group", format: protocol.FormatJSON,
			with: []slog.Attr{slog.Group("x")},
			want: msgOnly,
		},
		{
			name: "plain attr stays", format: protocol.FormatJSON,
			with: []slog.Attr{slog.Int("n", 1), {}},
			want: `"msg":"m","g.n":1}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			logger, err := slogkit.New(tt.format, fixtures.LogLevelInfo, slogkit.WithWriter(&out))
			require.NoError(t, err)

			grouped := logger.Slog.WithGroup("g")
			args := make([]any, len(tt.with))

			for i := range tt.with {
				args[i] = tt.with[i]
			}

			grouped.With(args...).LogAttrs(context.Background(), slog.LevelInfo, "m")

			assert.Contains(t, out.String(), tt.want)
			assert.NotContains(t, out.String(), "..")
			assert.NotContains(t, out.String(), `"g."`)
			assert.NotContains(t, out.String(), "g.=")
		})
	}
}

// A backslash is quoted in logfmt (the escape doubles it), so the value reads back as it was.
func TestLogfmtQuotesBackslash(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		format string
		value  string
		want   string
	}{
		{name: "windows path", format: logfmt, value: `C:\temp\flags.yaml`, want: `p="C:\\temp\\flags.yaml"`},
		{name: "single backslash", format: logfmt, value: `\`, want: `p="\\"`},
		{name: "plain", format: logfmt, value: `abc`, want: `p=abc`},
		{name: "json", format: protocol.FormatJSON, value: `C:\temp`, want: `"p":"C:\\temp"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			logger, err := slogkit.New(tt.format, fixtures.LogLevelInfo, slogkit.WithWriter(&out))
			require.NoError(t, err)

			logger.Slog.LogAttrs(context.Background(), slog.LevelInfo, "m", slog.String("p", tt.value))

			assert.Contains(t, out.String(), tt.want)
		})
	}
}
