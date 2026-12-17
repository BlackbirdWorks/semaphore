package slogkit_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// valuer is a [slog.LogValuer] that resolves to a group.
type valuer struct{}

func (valuer) LogValue() slog.Value {
	return slog.GroupValue(slog.String("a", "1"), slog.Int("b", 2))
}

type nested struct {
	Name  string   `json:"name"`
	Link  *url.URL `json:"link"`
	Value url.URL  `json:"value"`
}

var goldenLine = regexp.MustCompile(`golden_test\.go:\d+`)

// goldenRecord is one record of the golden output.
type goldenRecord struct {
	msg    string
	group  string
	with   []slog.Attr
	attrs  []slog.Attr
	level  slog.Level
	traced bool
	noCall bool
}

func goldenRecords() []goldenRecord {
	link := &url.URL{Scheme: "https", Host: "example.com", Path: "/p", RawQuery: "q=1", Fragment: "frag"}

	return []goldenRecord{
		{msg: "debug", level: slog.LevelDebug - 4},
		{msg: "info", level: slog.LevelInfo},
		{msg: "warn", level: slog.LevelWarn},
		{msg: "error", level: slog.LevelError},
		{msg: "fatal", level: slogkit.LevelFatal},
		{msg: "", level: slog.LevelInfo},
		{msg: "no caller", level: slog.LevelInfo, noCall: true},
		{msg: "kinds", level: slog.LevelInfo, attrs: []slog.Attr{
			slog.String("s", "v"), slog.Int("i", -1), slog.Uint64("u", math.MaxUint64), slog.Bool("b", false),
			slog.Float64("f", 0.1), slog.Float64("nan", math.NaN()), slog.Float64("pinf", math.Inf(1)),
			slog.Float64("ninf", math.Inf(-1)), slog.Duration("d", 2*time.Second+3*time.Microsecond),
			slog.Time("t", time.Date(2025, 6, 7, 8, 9, 10, 11, time.UTC)),
		}},
		{msg: "quote\" slash\\ nl\n cr\r tab\t ctl\x01", level: slog.LevelInfo, attrs: []slog.Attr{
			slog.String(
				"uni",
				"\u00e9 \u65e5\u672c \U0001F600",
			),
			slog.String("bad", "a\xffb"),
			slog.String("eq", "a=b c"),
			slog.String("empty", ""),
			slog.String("k ey=\"", "v"),
		}},
		{msg: "valuer", level: slog.LevelInfo, attrs: []slog.Attr{
			slog.Any("v", valuer{}), slog.Any("g", slog.GroupValue(slog.String("x", "y"))),
		}},
		{msg: "groups", level: slog.LevelInfo, attrs: []slog.Attr{
			slog.Group("outer", slog.String("a", "1"), slog.Group("inner", slog.Int("b", 2)), slog.Group("empty")),
			slog.Group("", slog.String("inline", "yes")), {},
		}},
		{msg: "with group", level: slog.LevelInfo, group: "g1",
			with:  []slog.Attr{slog.String("w", "1")},
			attrs: []slog.Attr{slog.String("a", "1"), slog.Group("h", slog.Int("b", 2))}},
		{msg: "errors", level: slog.LevelError, attrs: []slog.Attr{
			slogkit.Err(errBoom), slogkit.Err(nil),
			slog.Any("wrapped", fmt.Errorf("get %q: %w", link.String(), errFail)),
		}},
		{msg: "urls", level: slog.LevelInfo, attrs: []slog.Attr{
			slog.Any("ptr", link), slog.Any("val", *link), slog.Any("nilptr", (*url.URL)(nil)),
			slog.Any("nested", nested{Link: link, Value: *link, Name: "n"}),
		}},
		{msg: "lists", level: slog.LevelInfo, attrs: []slog.Attr{
			slog.Any("strs", []string{"a", "b c", ""}), slog.Any("empty", []string{}),
			slog.Any("bytes", []byte("raw \"body\"")), slog.Any("nil", nil),
			slog.Any("ints", []int{1, 2}), slog.Any("map", map[string]any{"k": 1, "j": []string{"x"}}),
		}},
		{msg: "unsupported", level: slog.LevelInfo, attrs: []slog.Attr{
			slog.Any("fn", func() {}), slog.Any("ch", make(chan int)),
		}},
		{msg: "trace", level: slog.LevelInfo, traced: true,
			attrs: []slog.Attr{slog.String("a", "1")}},
		{msg: "trace attr", level: slog.LevelInfo, traced: true,
			attrs: []slog.Attr{slog.String(slogkit.TraceIDKey, "own")}},
		{msg: "trace with logger", level: slog.LevelInfo, traced: true,
			with: []slog.Attr{slog.String(slogkit.TraceIDKey, "logger")}},
		{msg: "trace grouped", level: slog.LevelInfo, traced: true, group: "g",
			attrs: []slog.Attr{slog.String(slogkit.TraceIDKey, "own")}},
	}
}

// TestHandler_Golden pins the bytes of the output of both formats for records of every kind. The expectations are
// generated with UPDATE_FIXTURES=1 and reviewed; the line number of the caller is not part of them.
func TestHandler_Golden(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		format string
		file   string
	}{
		{name: protocol.FormatJSON, format: protocol.FormatJSON, file: "golden_json.txt"},
		{name: logfmt, format: logfmt, file: "golden_logfmt.txt"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			logger, err := slogkit.New(tt.format, fixtures.LogLevelDebug, slogkit.WithWriter(&out))
			require.NoError(t, err)

			for _, rec := range goldenRecords() {
				hdl := logger.Slog.Handler()
				if len(rec.with) > 0 {
					hdl = hdl.WithAttrs(rec.with)
				}

				if rec.group != "" {
					hdl = hdl.WithGroup(rec.group)
				}

				var pc uintptr
				if !rec.noCall {
					pc = callerPC(t)
				}

				r := slog.NewRecord(recordTime(), rec.level, rec.msg, pc)
				r.AddAttrs(rec.attrs...)

				ctx := context.Background()
				if rec.traced {
					ctx = spanContext()
				}

				require.NoError(t, hdl.Handle(ctx, r), rec.msg)
			}

			fixture.Assert(t, fixturesFS, tt.file, goldenLine.ReplaceAllString(out.String(), "golden_test.go:N"))
		})
	}
}
