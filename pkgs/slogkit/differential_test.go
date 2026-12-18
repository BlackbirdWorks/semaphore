package slogkit_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const randomRecords = 150

var errRandom = errors.New("random failure")

// randomKeys holds keys that need care: the empty key (a group with it is inlined), the trace keys, keys with spaces,
// equal signs, quotes, control characters, invalid bytes and non-ASCII characters, and keys that repeat.
func randomKeys() []string {
	return []string{
		"a", "b", "a", "", slogkit.TraceIDKey, slogkit.SpanIDKey, "k ey", "k=v", "q\"uote", "\u00e9", "n.dot",
		"long_key_name", "bad\xffkey", "ctl\x01key", "trunc\xc3",
	}
}

func randomStrings() []string {
	return []string{
		"", "plain", "with space", "a=b", "quote\"d", "back\\slash", "nl\nx", "tab\tx", "ctl\x01x", "bad\xffbyte",
		"\u00e9\u65e5\U0001F600", "https://example.com/p?q=1",
	}
}

// randomValuer is a LogValuer with a fixed answer.
type randomValuer struct{ value slog.Value }

func (v randomValuer) LogValue() slog.Value { return v.value }

type randomSource struct {
	rnd     *rand.Rand
	keys    []string
	strings []string
}

func (s randomSource) key() string { return s.keys[s.rnd.IntN(len(s.keys))] }

func (s randomSource) str() string { return s.strings[s.rnd.IntN(len(s.strings))] }

func (s randomSource) attrs(depth int) []slog.Attr {
	list := make([]slog.Attr, s.rnd.IntN(5))
	for i := range list {
		list[i] = s.attr(depth)
	}

	return list
}

// attr returns an attribute of a basic kind, or, while depth is positive, of a kind that holds other attributes.
func (s randomSource) attr(depth int) slog.Attr {
	if depth > 0 && s.rnd.IntN(4) == 0 {
		return s.nested(depth)
	}

	key := s.key()

	switch s.rnd.IntN(6) {
	case 0:
		return slog.String(key, s.str())
	case 1:
		return slog.Int(key, s.rnd.IntN(2000)-1000)
	case 2:
		return slog.Uint64(key, s.rnd.Uint64())
	case 3:
		return slog.Float64(key, []float64{0, 0.1, -2.5, 1e21, math.NaN(), math.Inf(1)}[s.rnd.IntN(6)])
	case 4:
		return slog.Bool(key, s.rnd.IntN(2) == 0)
	default:
		return s.other(key)
	}
}

// other returns an attribute whose value is a duration, a time, an error, a URL, a list, bytes, a map or nil.
func (s randomSource) other(key string) slog.Attr {
	link := &url.URL{
		Scheme: "https", Host: "example.com", Path: "/p", User: url.UserPassword("u", "p"), RawQuery: "q=1",
	}

	switch s.rnd.IntN(8) {
	case 0:
		return slog.Duration(key, time.Duration(s.rnd.Int64N(1e10)))
	case 1:
		return slog.Time(key, recordTime().Add(time.Duration(s.rnd.Int64N(1e12))))
	case 2:
		return slog.Any(key, fmt.Errorf("get %q: %w: %s", link.String(), errRandom, s.str()))
	case 3:
		return slog.Any(key, link)
	case 4:
		return slog.Any(key, []string{s.str(), s.str(), s.str()}[:s.rnd.IntN(4)])
	case 5:
		return slog.Any(key, []byte(s.str()))
	case 6:
		return slog.Any(key, map[string]any{"k": s.str()})
	default:
		return slog.Any(key, nil)
	}
}

// nested returns a group, or a value that resolves to a group, a string, or another value that resolves.
func (s randomSource) nested(depth int) slog.Attr {
	key := s.key()

	switch s.rnd.IntN(4) {
	case 0:
		return slog.Attr{Key: key, Value: slog.GroupValue(s.attrs(depth - 1)...)}
	case 1:
		return slog.Attr{Key: key, Value: slog.AnyValue(randomValuer{slog.GroupValue(s.attrs(depth - 1)...)})}
	case 2:
		return slog.Attr{Key: key, Value: slog.AnyValue(randomValuer{slog.StringValue(s.str())})}
	default:
		return slog.Attr{Key: key, Value: slog.AnyValue(randomValuer{slog.AnyValue(randomValuer{slog.IntValue(7)})})}
	}
}

// randomOutput logs randomRecords records of a seeded generator through chains of WithAttrs and WithGroup, with and
// without a span in the context, and returns what the handler wrote.
func randomOutput(t *testing.T, format string, seed uint64) string {
	t.Helper()

	var out bytes.Buffer

	logger, err := slogkit.New(format, "debug", slogkit.WithWriter(&out))
	require.NoError(t, err)

	src := randomSource{
		rnd:     rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		keys:    randomKeys(),
		strings: randomStrings(),
	}
	levels := []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError, slogkit.LevelFatal}

	for i := range randomRecords {
		hdl := logger.Slog.Handler()

		for range src.rnd.IntN(4) {
			if src.rnd.IntN(2) == 0 {
				hdl = hdl.WithAttrs(src.attrs(1))
			} else {
				hdl = hdl.WithGroup([]string{"g", "h", ""}[src.rnd.IntN(3)])
			}
		}

		ctx := context.Background()
		if src.rnd.IntN(2) == 0 {
			ctx = spanContext()
		}

		rec := slog.NewRecord(recordTime().Add(time.Duration(i)*time.Millisecond), levels[src.rnd.IntN(len(levels))],
			"record "+strconv.Itoa(i)+" "+src.str(), 0)
		rec.AddAttrs(src.attrs(2)...)

		require.NoError(t, hdl.Handle(ctx, rec))
	}

	return out.String()
}

// TestHandler_RandomRecords pins the bytes of the output for seeded random records of both formats. The expectations
// were generated from the handler before the trace-ID lookup, the group prefix and the list of strings were reworked.
func TestHandler_RandomRecords(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		format string
		file   string
	}{
		{name: protocol.FormatJSON, format: protocol.FormatJSON, file: "random_json.txt"},
		{name: logfmt, format: logfmt, file: "random_logfmt.txt"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fixture.Assert(t, fixturesFS, tt.file, randomOutput(t, tt.format, 20261218))
		})
	}
}

// countingValuer counts how often it is resolved.
type countingValuer struct{ calls *atomic.Int64 }

func (v countingValuer) LogValue() slog.Value {
	v.calls.Add(1)

	return slog.StringValue("v")
}

// TestHandler_ValuerResolvedOnce checks that a LogValuer of a record is resolved once per record, with or without a
// span in the context and at the top level or under a group.
func TestHandler_ValuerResolvedOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		group  string
		traced bool
	}{
		{name: "no span"},
		{name: "span", traced: true},
		{name: "span under a group", traced: true, group: "g"},
	}

	for _, format := range []string{protocol.FormatJSON, logfmt} {
		for _, tt := range tests {
			t.Run(format+" "+tt.name, func(t *testing.T) {
				t.Parallel()

				logger, err := slogkit.New(format, "debug", slogkit.WithWriter(&bytes.Buffer{}))
				require.NoError(t, err)

				var calls atomic.Int64

				hdl := logger.Slog.Handler()
				if tt.group != "" {
					hdl = hdl.WithGroup(tt.group)
				}

				ctx := context.Background()
				if tt.traced {
					ctx = spanContext()
				}

				rec := slog.NewRecord(recordTime(), slog.LevelInfo, "m", 0)
				rec.AddAttrs(slog.Any("a", countingValuer{&calls}), slog.Any("b", countingValuer{&calls}))

				require.NoError(t, hdl.Handle(ctx, rec))
				assert.EqualValues(t, 2, calls.Load(), "each valuer once")
			})
		}
	}
}
